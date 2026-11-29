use std::path::Path;

use ocn_client::merge::merge_sync_response;
use ocn_client::store::{ApplyFailpoint, ClientStore, CursorRecord};
use ocn_proto::v1::{CacheSyncItem, CacheSyncResponse, MessageEnvelope, MessageEnvelopeBody, MessageType, ProtocolVersion};
use prost::Message;

fn route() -> Vec<u8> { vec![2; 32] }
fn relay(id: u8) -> Vec<u8> { vec![id; 8] }

fn envelope(id: u64) -> MessageEnvelope {
    let mut message_id = vec![0; 32];
    message_id[..8].copy_from_slice(&id.to_be_bytes());
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route(), sender_peer_id: vec![8; 8], sender_device_id: vec![9; 32],
        epoch: 1, message_type: MessageType::MlsApplication as i32,
        created_at_ms: id, ttl_seconds: 600, mls_payload: message_id.clone(),
        sender_card: Vec::new(),
    };
    let body_bytes = body.encode_to_vec();
    let message_id = ocn_proto::wire_sign::domain_sha256(ocn_proto::wire_sign::DOMAIN_MSG_ID, &body_bytes).to_vec();
    MessageEnvelope { body_bytes, message_id, admission_ticket: None, signature: vec![1; 64] }
}

fn page(relay_id: &[u8], _route_id: &[u8], start: u64, end: u64, high: u64) -> CacheSyncResponse {
    CacheSyncResponse {
        items: (start..=end).map(|id| CacheSyncItem { envelope: Some(envelope(id)), local_sequence: id }).collect(),
        next_local_sequence: end, has_more: end < high, cache_gap: false, error: None,
        high_watermark: high, next_scan_sequence: end, gap_through_sequence: 0,
        sync_complete: end == high, sync_id: relay_id.to_vec(),
    }
}

fn empty_page(relay_id: &[u8], high: u64, gap: bool) -> CacheSyncResponse {
    CacheSyncResponse {
        items: vec![], next_local_sequence: high, has_more: false, cache_gap: gap, error: None,
        high_watermark: high, next_scan_sequence: high, gap_through_sequence: gap.then_some(10).unwrap_or(0),
        sync_complete: true, sync_id: relay_id.to_vec(),
    }
}

fn count_business(path: &Path) -> u64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row("SELECT COUNT(*) FROM business_messages", [], |row| row.get(0)).unwrap()
}

#[test]
fn a_normal_pagination_persists_250_messages_and_finishes_at_h() {
    let mut store = ClientStore::open_in_memory().unwrap();
    for start in (1..=250).step_by(50) {
        merge_sync_response(&mut store, &relay(1), &route(), &page(&relay(1), &route(), start, start + 49, 250), 100).unwrap();
    }
    assert_eq!(store.pending_events(300).unwrap().len(), 250);
    assert_eq!(store.get_cursor(&relay(1), &route()).unwrap().unwrap().scan_sequence, 250);
}

#[test]
fn b_pagination_can_resume_after_client_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("client.db");
    {
        let mut store = ClientStore::open(&path).unwrap();
        merge_sync_response(&mut store, &relay(1), &route(), &page(&relay(1), &route(), 1, 50, 100), 100).unwrap();
    }
    {
        let mut store = ClientStore::open(&path).unwrap();
        assert_eq!(store.get_cursor(&relay(1), &route()).unwrap().unwrap().scan_sequence, 50);
        merge_sync_response(&mut store, &relay(1), &route(), &page(&relay(1), &route(), 51, 100, 100), 100).unwrap();
    }
    assert_eq!(count_business(&path), 100);
}

#[test]
fn c_failpoints_leave_no_partial_page_state() {
    for failpoint in [ApplyFailpoint::BeforeMessageWrite, ApplyFailpoint::BeforeCursorWrite, ApplyFailpoint::BeforeCommit] {
        let mut store = ClientStore::open_in_memory().unwrap();
        let cursor = CursorRecord { relay_id: relay(1), route_id: route(), sync_id: vec![1], high_watermark: 1, scan_sequence: 1, sync_complete: true, cache_gap: false, gap_through_sequence: None, updated_at_ms: 1 };
        let message = ocn_client::store::SyncPageMessage { message_id: vec![1; 32], route_id: route(), relay_id: relay(1), envelope_bytes: vec![1], created_at_ms: 1, stored_at_ms: 1, dedup_expires_at_ms: 2, event_type: 1, event_payload: vec![1] };
        assert!(store.apply_sync_page_with_failpoint(&cursor, &[message], Some(failpoint)).is_err());
        assert!(store.get_cursor(&relay(1), &route()).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }
}

#[test]
fn d_same_batch_from_two_relays_has_one_business_message_per_message_id() {
    let mut store = ClientStore::open_in_memory().unwrap();
    let first = page(&relay(1), &route(), 1, 50, 50);
    let second = page(&relay(2), &route(), 1, 50, 50);
    merge_sync_response(&mut store, &relay(1), &route(), &first, 100).unwrap();
    let summary = merge_sync_response(&mut store, &relay(2), &route(), &second, 100).unwrap();
    assert_eq!(summary.duplicate_messages, 50);
    assert_eq!(store.pending_events(100).unwrap().len(), 50);
}

#[test]
fn e_repeated_response_does_not_duplicate_events() {
    let mut store = ClientStore::open_in_memory().unwrap();
    let response = page(&relay(1), &route(), 1, 10, 10);
    merge_sync_response(&mut store, &relay(1), &route(), &response, 100).unwrap();
    let summary = merge_sync_response(&mut store, &relay(1), &route(), &response, 100).unwrap();
    assert_eq!(summary.duplicate_messages, 10);
    assert_eq!(store.pending_events(20).unwrap().len(), 10);
}

#[test]
fn f_relay_cursors_remain_independent_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("client.db");
    {
        let mut store = ClientStore::open(&path).unwrap();
        merge_sync_response(&mut store, &relay(1), &route(), &page(&relay(1), &route(), 1, 10, 10), 100).unwrap();
        merge_sync_response(&mut store, &relay(2), &route(), &page(&relay(2), &route(), 1, 5, 5), 100).unwrap();
    }
    let store = ClientStore::open(&path).unwrap();
    assert_eq!(store.get_cursor(&relay(1), &route()).unwrap().unwrap().scan_sequence, 10);
    assert_eq!(store.get_cursor(&relay(2), &route()).unwrap().unwrap().scan_sequence, 5);
}

#[test]
fn g_cache_gap_is_persisted_without_claiming_complete_recovery() {
    let mut store = ClientStore::open_in_memory().unwrap();
    let response = empty_page(&relay(1), 100, true);
    merge_sync_response(&mut store, &relay(1), &route(), &response, 100).unwrap();
    let cursor = store.get_cursor(&relay(1), &route()).unwrap().unwrap();
    assert!(cursor.cache_gap);
    assert_eq!(cursor.gap_through_sequence, Some(10));
}

#[test]
fn h_expired_messages_are_not_emitted_but_scan_cursor_advances() {
    let mut store = ClientStore::open_in_memory().unwrap();
    let response = empty_page(&relay(1), 100, false);
    merge_sync_response(&mut store, &relay(1), &route(), &response, 100).unwrap();
    assert!(store.pending_events(10).unwrap().is_empty());
    assert_eq!(store.get_cursor(&relay(1), &route()).unwrap().unwrap().scan_sequence, 100);
}
