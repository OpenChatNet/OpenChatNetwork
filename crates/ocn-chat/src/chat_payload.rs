//! Chat payload codec (spec M5.1 §3): oneof channel carrying either a chat
//! message or a delivery ack inside MLS application bytes.

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct ChatMessage {
    #[prost(bytes, tag = "1")]
    pub body: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct DeliveryAck {
    /// Outer message_id of the message being acknowledged.
    #[prost(bytes, tag = "1")]
    pub ref_message_id: Vec<u8>,
    /// Acknowledging member's device_public_key (32B, spec Ruling: aligned
    /// with OcnMember identity).
    #[prost(bytes, tag = "2")]
    pub ack_member: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ChatPayload {
    #[prost(oneof = "chat_payload::Kind", tags = "1, 2")]
    pub kind: Option<chat_payload::Kind>,
}

// The nested module mirrors prost's standard oneof layout (spec M5.1 §3).
#[allow(clippy::module_inception)]
pub mod chat_payload {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Kind {
        #[prost(message, tag = "1")]
        Chat(super::ChatMessage),
        #[prost(message, tag = "2")]
        Ack(super::DeliveryAck),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("chat payload malformed")]
pub struct ChatPayloadError;

impl ChatPayload {
    pub fn chat(body: &[u8]) -> Self {
        Self {
            kind: Some(chat_payload::Kind::Chat(ChatMessage { body: body.to_vec() })),
        }
    }

    pub fn ack(ref_message_id: [u8; 32], ack_member: [u8; 32]) -> Self {
        Self {
            kind: Some(chat_payload::Kind::Ack(DeliveryAck {
                ref_message_id: ref_message_id.to_vec(),
                ack_member: ack_member.to_vec(),
            })),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ChatPayloadError> {
        <ChatPayload as prost::Message>::decode(bytes).map_err(|_| ChatPayloadError)
    }
}

#[cfg(test)]
mod tests {
    use super::chat_payload::Kind;
    use super::*;

    #[test]
    fn chat_payload_roundtrip_both_kinds() {
        let p = ChatPayload::chat(b"hello");
        let q = ChatPayload::decode(&p.encode()).expect("decode");
        assert!(
            matches!(q.kind, Some(Kind::Chat(ref m)) if m.body == b"hello"),
            "chat kind round-trips"
        );

        let p = ChatPayload::ack([3u8; 32], [4u8; 32]);
        let q = ChatPayload::decode(&p.encode()).expect("decode");
        assert!(
            matches!(q.kind, Some(Kind::Ack(ref a))
                if a.ref_message_id == vec![3u8; 32] && a.ack_member == vec![4u8; 32]),
            "ack kind round-trips"
        );
    }

    #[test]
    fn garbage_bytes_reject_without_panic() {
        // Truly malformed protobuf (invalid tag / truncated varint) errors;
        // well-formed-but-foreign bytes decode to kind=None and are dropped
        // by dispatch (pinned in missing_kind test).
        for bad in [&b"\xff\xff\xff"[..], &[0xffu8; 64][..], &b"\x0a\x05\x01"[..]] {
            assert!(ChatPayload::decode(bad).is_err(), "input {bad:?} must reject");
        }
    }

    #[test]
    fn missing_kind_is_decodable_but_rejected_by_callers() {
        // kind=None is a legal prost encoding of the empty message — decode
        // succeeds but dispatch (Task 7) must drop it. This pins decode only.
        let p = ChatPayload { kind: None };
        let q = ChatPayload::decode(&p.encode()).expect("decodes");
        assert!(q.kind.is_none());
    }
}
