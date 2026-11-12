#[cfg(test)]
mod tests {
    use prost::Message;
    use crate::v1::{CacheSyncRequest, CacheSyncResponse};

    #[test]
    fn scan_watermark_fields_round_trip() {
        let request = CacheSyncRequest {
            route_id: vec![1; 32],
            after_local_sequence: 10,
            max_messages: 100,
            max_bytes: 1_048_576,
            admission_ticket: None,
            high_watermark: 42,
            sync_id: vec![9; 16],
            wanted_message_ids: vec![vec![7; 32]],
            window_start_ms: 100,
            window_end_ms: 200,
        };
        let decoded = CacheSyncRequest::decode(request.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.high_watermark, 42);
        assert_eq!(decoded.sync_id, vec![9; 16]);
        assert_eq!(decoded.wanted_message_ids, vec![vec![7; 32]]);
        assert_eq!(decoded.window_start_ms, 100);
        assert_eq!(decoded.window_end_ms, 200);
    }

    #[test]
    fn sync_response_keeps_legacy_sequence_alias_equal_to_scan_sequence() {
        let response = CacheSyncResponse {
            next_local_sequence: 42,
            high_watermark: 42,
            next_scan_sequence: 42,
            gap_through_sequence: 18,
            sync_complete: true,
            sync_id: vec![9; 16],
            ..Default::default()
        };
        let decoded = CacheSyncResponse::decode(response.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.next_local_sequence, decoded.next_scan_sequence);
        assert_eq!(decoded.high_watermark, 42);
        assert_eq!(decoded.gap_through_sequence, 18);
        assert!(decoded.sync_complete);
    }
}

#[cfg(test)]
mod range_sync_tests {
    use prost::Message;
    use crate::v1::{RelayRangeSyncRequest, RelayRangeSyncResponse};

    #[test]
    fn range_sync_fields_round_trip() {
        let request = RelayRangeSyncRequest {
            route_id: vec![1; 32],
            window_start_ms: 10,
            window_end_ms: 20,
            known_message_ids: vec![vec![2; 32]],
            after_local_sequence: 4,
            high_watermark: 9,
            max_messages: 100,
            max_bytes: 1_048_576,
            sync_id: vec![3; 16],
            want_summary: true,
        };
        let decoded = RelayRangeSyncRequest::decode(request.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.after_local_sequence, 4);
        assert_eq!(decoded.high_watermark, 9);
        assert_eq!(decoded.max_messages, 100);
        assert_eq!(decoded.sync_id, vec![3; 16]);
        assert!(decoded.want_summary);

        let response = RelayRangeSyncResponse {
            high_watermark: 9,
            next_scan_sequence: 7,
            gap_through_sequence: 5,
            cache_gap: true,
            sync_complete: false,
            sync_id: vec![3; 16],
            returned_messages: 1,
            returned_bytes: 99,
            ..Default::default()
        };
        let decoded = RelayRangeSyncResponse::decode(response.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.next_scan_sequence, 7);
        assert!(decoded.cache_gap);
        assert_eq!(decoded.returned_bytes, 99);
    }
}
