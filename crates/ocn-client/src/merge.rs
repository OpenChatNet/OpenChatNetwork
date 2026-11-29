use ocn_proto::v1::{CacheSyncResponse, MessageEnvelopeBody};
use ocn_proto::wire_sign::{domain_sha256, DOMAIN_MSG_ID};
use prost::Message;

use crate::store::{ApplyPageResult, ClientStore, ClientStoreError, CursorRecord, SyncPageMessage};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MergeSummary {
    pub inserted_messages: u32,
    pub duplicate_messages: u32,
    pub queued_events: u32,
}

pub fn merge_sync_response(
    store: &mut ClientStore,
    relay_id: &[u8],
    route_id: &[u8],
    response: &CacheSyncResponse,
    now_ms: u64,
) -> Result<MergeSummary, ClientStoreError> {
    if let Some(error) = &response.error {
        return Err(ClientStoreError::SyncFailed(error.code));
    }
    if relay_id.is_empty() || route_id.is_empty() {
        return Err(ClientStoreError::InvalidIdentifier);
    }
    let mut messages = Vec::with_capacity(response.items.len());
    for item in &response.items {
        let envelope = item.envelope.as_ref().ok_or(ClientStoreError::InvalidIdentifier)?;
        if envelope.message_id.len() != 32 {
            return Err(ClientStoreError::InvalidIdentifier);
        }
        // Verify message_id == SHA256("OCN-MSG-ID-V1" || body_bytes) before
        // inserting into message_dedup, preventing a malicious relay from
        // burning a real message_id with garbage body_bytes.
        let expected_id = domain_sha256(DOMAIN_MSG_ID, &envelope.body_bytes);
        if envelope.message_id.as_slice() != expected_id.as_slice() {
            return Err(ClientStoreError::InvalidIdentifier);
        }
        let body = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
            .map_err(|_| ClientStoreError::InvalidIdentifier)?;
        if body.route_id != route_id {
            return Err(ClientStoreError::InvalidIdentifier);
        }
        messages.push(SyncPageMessage {
            message_id: envelope.message_id.clone(),
            route_id: route_id.to_vec(),
            relay_id: relay_id.to_vec(),
            envelope_bytes: envelope.encode_to_vec(),
            created_at_ms: body.created_at_ms,
            stored_at_ms: now_ms,
            dedup_expires_at_ms: now_ms.saturating_add(86_400_000),
            event_type: body.message_type,
            event_payload: body.mls_payload.clone(),
        });
    }
    let cursor = CursorRecord {
        relay_id: relay_id.to_vec(),
        route_id: route_id.to_vec(),
        sync_id: response.sync_id.clone(),
        high_watermark: response.high_watermark,
        scan_sequence: response.next_scan_sequence,
        sync_complete: response.sync_complete,
        cache_gap: response.cache_gap,
        gap_through_sequence: (response.gap_through_sequence != 0).then_some(response.gap_through_sequence),
        updated_at_ms: now_ms,
    };
    Ok(map_result(store.apply_sync_page(&cursor, &messages)?))
}

fn map_result(result: ApplyPageResult) -> MergeSummary {
    MergeSummary {
        inserted_messages: result.inserted_messages,
        duplicate_messages: result.duplicate_messages,
        queued_events: result.queued_events,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
        use ocn_proto::v1::{CacheSyncItem, MessageEnvelope, MessageType, ProtocolVersion};

    fn envelope(id: u8, route: &[u8]) -> MessageEnvelope {
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: route.to_vec(),
            sender_peer_id: vec![8; 8],
            sender_device_id: vec![9; 32],
            epoch: 1,
            message_type: MessageType::MlsApplication as i32,
            created_at_ms: 10,
            ttl_seconds: 600,
            mls_payload: vec![id],
            sender_card: Vec::new(),
        };
        let body_bytes = body.encode_to_vec();
        let message_id = domain_sha256(DOMAIN_MSG_ID, &body_bytes).to_vec();
        MessageEnvelope { body_bytes, message_id, admission_ticket: None, signature: vec![1; 64] }
    }

    fn response(envelopes: Vec<MessageEnvelope>, high: u64, next: u64) -> CacheSyncResponse {
        CacheSyncResponse {
            items: envelopes.into_iter().enumerate().map(|(i, envelope)| CacheSyncItem { envelope: Some(envelope), local_sequence: i as u64 + 1 }).collect(),
            next_local_sequence: next,
            has_more: false,
            cache_gap: false,
            error: None,
            high_watermark: high,
            next_scan_sequence: next,
            gap_through_sequence: 0,
            sync_complete: true,
            sync_id: vec![7; 16],
        }
    }

    #[test]
    fn same_message_from_two_relays_is_one_business_message_with_two_cursors() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let route = vec![2; 32];
        let message = envelope(1, &route);
        let first = merge_sync_response(&mut store, &[1; 8], &route, &response(vec![message.clone()], 10, 10), 100).unwrap();
        let second = merge_sync_response(&mut store, &[2; 8], &route, &response(vec![message], 20, 20), 100).unwrap();
        assert_eq!(first.inserted_messages, 1);
        assert_eq!(second.duplicate_messages, 1);
        assert_eq!(store.get_cursor(&[1; 8], &route).unwrap().unwrap().scan_sequence, 10);
        assert_eq!(store.get_cursor(&[2; 8], &route).unwrap().unwrap().scan_sequence, 20);
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }

    #[test]
    fn different_messages_from_two_relays_are_both_persisted() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let route = vec![2; 32];
        let first = merge_sync_response(&mut store, &[1; 8], &route, &response(vec![envelope(1, &route)], 10, 10), 100).unwrap();
        let second = merge_sync_response(&mut store, &[2; 8], &route, &response(vec![envelope(2, &route)], 20, 20), 100).unwrap();
        assert_eq!(first.inserted_messages, 1);
        assert_eq!(second.inserted_messages, 1);
        assert_eq!(store.pending_events(10).unwrap().len(), 2);
    }

    #[test]
    fn relay_error_does_not_advance_cursor() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let response = CacheSyncResponse { error: Some(ocn_proto::v1::Error { code: 4005, ..Default::default() }), ..Default::default() };
        assert!(merge_sync_response(&mut store, &[1; 8], &[2; 32], &response, 100).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
    }

    #[test]
    fn repeated_same_relay_response_is_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let route = vec![2; 32];
        let response = response(vec![envelope(1, &route)], 10, 10);
        merge_sync_response(&mut store, &[1; 8], &route, &response, 100).unwrap();
        let second = merge_sync_response(&mut store, &[1; 8], &route, &response, 100).unwrap();
        assert_eq!(second.duplicate_messages, 1);
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }
}
