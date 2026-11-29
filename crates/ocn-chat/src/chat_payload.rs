//! Chat payload codec (spec M5.1 §3): oneof channel carrying a chat message,
//! a delivery ack, a profile or a profile request (V1.1-B), the ticket
//! renewal traffic (V1.1-C), or the "invite accepted" notice (2026-11-29)
//! inside MLS application bytes.

use ocn_core::group_control::MemberTicketBinding;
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

/// The sender's own nickname and picture (V1.1-B profile sync, spec §3).
#[derive(Clone, PartialEq, prost::Message)]
pub struct ProfileMessage {
    /// Cleaned nickname (spec §8.2); empty = the user set none.
    #[prost(string, tag = "1")]
    pub nickname: String,
    /// JPEG or WebP bytes; empty = the user cleared the picture.
    #[prost(bytes, tag = "2")]
    pub avatar: Vec<u8>,
    /// `image/jpeg` or `image/webp`; empty exactly when `avatar` is.
    #[prost(string, tag = "3")]
    pub avatar_mime: String,
    /// Strictly monotonic per profile (spec §4.4).
    #[prost(uint64, tag = "4")]
    pub updated_at_ms: u64,
}

/// "Here is what I hold of yours; send it if it is newer" (spec §4.3).
#[derive(Clone, PartialEq, prost::Message)]
pub struct ProfileRequest {
    /// The `updated_at_ms` of the profile the sender holds, 0 if none.
    #[prost(uint64, tag = "1")]
    pub known_updated_at_ms: u64,
}

/// Fresh member tickets from the route's issuer, one per roster device
/// (V1.1-C spec §4). Silent: no timeline row, no event.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TicketRenewal {
    #[prost(message, repeated, tag = "1")]
    pub tickets: Vec<MemberTicketBinding>,
}

/// "My ticket is running low; send me a fresh one" (V1.1-C spec §4).
#[derive(Clone, PartialEq, prost::Message)]
pub struct TicketRenewRequest {}

/// "I have joined: your invite is accepted" (2026-11-29). Sent by the side
/// that processed the Welcome, right after it joins. The inviting side
/// establishes the conversation on it and words the line itself, so
/// nothing but the type travels; a peer on an older version drops it.
#[derive(Clone, PartialEq, prost::Message)]
pub struct InviteAccepted {}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ChatPayload {
    #[prost(oneof = "chat_payload::Kind", tags = "1, 2, 3, 4, 5, 6, 7")]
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
        #[prost(message, tag = "3")]
        Profile(super::ProfileMessage),
        #[prost(message, tag = "4")]
        ProfileRequest(super::ProfileRequest),
        #[prost(message, tag = "5")]
        TicketRenewal(super::TicketRenewal),
        #[prost(message, tag = "6")]
        TicketRenewRequest(super::TicketRenewRequest),
        #[prost(message, tag = "7")]
        InviteAccepted(super::InviteAccepted),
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

    pub fn profile(nickname: &str, avatar: &[u8], avatar_mime: &str, updated_at_ms: u64) -> Self {
        Self {
            kind: Some(chat_payload::Kind::Profile(ProfileMessage {
                nickname: nickname.to_string(),
                avatar: avatar.to_vec(),
                avatar_mime: avatar_mime.to_string(),
                updated_at_ms,
            })),
        }
    }

    pub fn profile_request(known_updated_at_ms: u64) -> Self {
        Self {
            kind: Some(chat_payload::Kind::ProfileRequest(ProfileRequest { known_updated_at_ms })),
        }
    }

    pub fn ticket_renewal(tickets: Vec<MemberTicketBinding>) -> Self {
        Self {
            kind: Some(chat_payload::Kind::TicketRenewal(TicketRenewal { tickets })),
        }
    }

    pub fn ticket_renew_request() -> Self {
        Self {
            kind: Some(chat_payload::Kind::TicketRenewRequest(TicketRenewRequest {})),
        }
    }

    pub fn invite_accepted() -> Self {
        Self {
            kind: Some(chat_payload::Kind::InviteAccepted(InviteAccepted {})),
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
    use ocn_proto::v1::GroupAdmissionTicket;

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

    #[test]
    fn profile_and_request_roundtrip() {
        let p = ChatPayload::profile("Ada", &[0xFF, 0xD8, 0xFF], "image/jpeg", 1_800_000_000_000);
        let q = ChatPayload::decode(&p.encode()).expect("decode");
        assert!(
            matches!(q.kind, Some(Kind::Profile(ref m))
                if m.nickname == "Ada"
                    && m.avatar == vec![0xFF, 0xD8, 0xFF]
                    && m.avatar_mime == "image/jpeg"
                    && m.updated_at_ms == 1_800_000_000_000),
            "profile kind round-trips"
        );
        // The "no picture" shape: empty bytes and an empty mime travel as written.
        let q = ChatPayload::decode(&ChatPayload::profile("", &[], "", 7).encode()).expect("decode");
        assert!(matches!(q.kind, Some(Kind::Profile(ref m)) if m.avatar.is_empty() && m.avatar_mime.is_empty()));

        let p = ChatPayload::profile_request(42);
        let q = ChatPayload::decode(&p.encode()).expect("decode");
        assert!(matches!(q.kind, Some(Kind::ProfileRequest(ref r)) if r.known_updated_at_ms == 42));
    }

    #[test]
    fn profile_rides_tag_3_and_the_request_tag_4_on_the_wire() {
        // Outer field headers: an embedded message is length-delimited, so
        // tag 3 is 0x1A and tag 4 is 0x22. Old clients decode neither and
        // see kind == None (spec §3.3).
        assert_eq!(ChatPayload::profile("Ada", &[], "", 1).encode()[0], 0x1A);
        assert_eq!(ChatPayload::profile_request(0).encode(), vec![0x22, 0x00]);
        assert_eq!(ChatPayload::profile_request(42).encode(), vec![0x22, 0x02, 0x08, 0x2A]);
    }

    #[test]
    fn chat_and_ack_wire_bytes_are_unchanged() {
        assert_eq!(ChatPayload::chat(b"hi").encode(), vec![0x0A, 0x04, 0x0A, 0x02, b'h', b'i']);
        let mut ack = vec![0x12, 0x44, 0x0A, 0x20];
        ack.extend_from_slice(&[3u8; 32]);
        ack.extend_from_slice(&[0x12, 0x20]);
        ack.extend_from_slice(&[4u8; 32]);
        assert_eq!(ChatPayload::ack([3u8; 32], [4u8; 32]).encode(), ack);
    }

    #[test]
    fn renewal_rides_tag_5_and_the_request_tag_6_on_the_wire() {
        // Outer field headers: tag 5 is 0x2A, tag 6 is 0x32 (length-delimited
        // messages). An old client decodes neither and sees kind == None.
        let binding = MemberTicketBinding {
            member_device_id: vec![9u8; 32],
            ticket: GroupAdmissionTicket { claims_bytes: vec![1, 2], signature: vec![3] },
        };
        let renewal = ChatPayload::ticket_renewal(vec![binding.clone()]);
        assert_eq!(renewal.encode()[0], 0x2A);
        assert_eq!(ChatPayload::ticket_renewal(vec![]).encode(), vec![0x2A, 0x00]);
        assert_eq!(ChatPayload::ticket_renew_request().encode(), vec![0x32, 0x00]);
        let decoded = ChatPayload::decode(&renewal.encode()).expect("decode");
        assert!(
            matches!(decoded.kind, Some(Kind::TicketRenewal(ref r)) if r.tickets[0].member_device_id == binding.member_device_id),
            "the renewal round-trips with its bindings"
        );
        let decoded = ChatPayload::decode(&ChatPayload::ticket_renew_request().encode()).expect("decode");
        assert!(matches!(decoded.kind, Some(Kind::TicketRenewRequest(_))));
    }

    #[test]
    fn the_invite_accepted_notice_rides_tag_7_with_nothing_in_it() {
        // Tag 7 is 0x3A (length-delimited); an old client decodes no kind
        // and drops it (2026-11-29).
        assert_eq!(ChatPayload::invite_accepted().encode(), vec![0x3A, 0x00]);
        let decoded = ChatPayload::decode(&ChatPayload::invite_accepted().encode()).expect("decode");
        assert!(matches!(decoded.kind, Some(Kind::InviteAccepted(_))));
    }
}
