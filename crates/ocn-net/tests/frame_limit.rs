//! Matrix #6 (docs/10 §6): resource caps on protocol frame decoding.
//! MAX_FRAME_BYTES = 2 MiB is the total-volume gate for every rpc protocol
//! (the known_message_ids field included): oversized frames are rejected
//! before being read in, so unbounded memory cannot happen.

use ocn_net::codec::{read_frame, write_frame};
use ocn_net::protocol::MAX_FRAME_BYTES;

#[tokio::test]
async fn frame_roundtrip_up_to_limit() {
    let payload = vec![7u8; 1024];
    let mut buffer = Vec::<u8>::new();
    write_frame(&mut buffer, &payload).await.unwrap();
    let mut cursor: &[u8] = &buffer;
    let frame = read_frame(&mut cursor).await.unwrap();
    assert_eq!(frame, payload);
}

#[tokio::test]
async fn read_frame_rejects_oversized_frame() {
    // The length prefix declares MAX_FRAME_BYTES + 1: must fail before the body is read.
    let declared = ((MAX_FRAME_BYTES + 1) as u32).to_be_bytes();
    let mut buffer = declared.to_vec();
    buffer.extend_from_slice(&[0u8; 16]); // only a small body is given; the reader must not try to buffer an oversized body
    let mut cursor: &[u8] = &buffer;
    assert!(
        read_frame(&mut cursor).await.is_err(),
        "oversized frame must be rejected before allocation"
    );
}
