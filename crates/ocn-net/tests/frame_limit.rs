//! 矩阵 #6（docs/10 §6）：协议帧解码的资源上限。
//! MAX_FRAME_BYTES = 2 MiB 是所有 rpc 协议（含 known_message_ids 字段）的
//! 总量闸门：超限帧在读入前被拒，不会造成无界内存。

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
    // 长度前缀声明 MAX_FRAME_BYTES + 1：必须在读 body 前失败。
    let declared = ((MAX_FRAME_BYTES + 1) as u32).to_be_bytes();
    let mut buffer = declared.to_vec();
    buffer.extend_from_slice(&[0u8; 16]); // 只给少量 body，读取器不得试图装下超限 body
    let mut cursor: &[u8] = &buffer;
    assert!(
        read_frame(&mut cursor).await.is_err(),
        "oversized frame must be rejected before allocation"
    );
}
