//! Chat payload codec (spec M5.1 §3): oneof channel carrying a chat message,
//! a delivery ack, a profile or a profile request (V1.1-B), the ticket
//! renewal traffic (V1.1-C), the "invite accepted" notice (2026-11-29), or
//! the group-chat traffic (V1.2) inside MLS application bytes.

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

/// A group invitation card (V1.2 spec §3.1, tag 8): travels over a DM.
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupInvite {
    #[prost(bytes = "vec", tag = "1")]
    pub target_group_id: Vec<u8>,
    #[prost(string, tag = "2")]
    pub group_name: String,
}

/// The invited user asks the owner to join (tag 9): one fresh KeyPackage,
/// and the group asked for (R19: the owner may have invited this user to
/// several groups; the DM alone does not say which one is meant).
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupJoinRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub key_package: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub target_group_id: Vec<u8>,
}

/// The owner's answer (tag 10): a sealed Welcome pack (ocn-core
/// `seal_welcome_pack`) and the group's name.
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupWelcome {
    #[prost(bytes = "vec", tag = "1")]
    pub pack: Vec<u8>,
    #[prost(string, tag = "2")]
    pub group_name: String,
}

/// Group metadata broadcast in the group (tag 11): the name and its
/// stamp, or the dissolution (spec §5.6 / §5.7).
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupMeta {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(uint64, tag = "2")]
    pub updated_at_ms: u64,
    #[prost(bool, tag = "3")]
    pub dissolved: bool,
}

/// Body of a `CHAT_ROW_KIND_GROUP_INVITE` row (V1.2 spec §3.2).
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupInviteRowBody {
    #[prost(bytes = "vec", tag = "1")]
    pub target_group_id: Vec<u8>,
    #[prost(string, tag = "2")]
    pub group_name: String,
}

/// Body of a `CHAT_ROW_KIND_SYSTEM` row (V1.2 spec §3.2): the UI words the
/// line in the reader's language from `event`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct SystemRowBody {
    /// `SYSTEM_EVENT_*` below.
    #[prost(uint32, tag = "1")]
    pub event: u32,
    /// Who did it (the remover, the joiner, the renamer); empty = "you".
    #[prost(bytes = "vec", tag = "2")]
    pub actor_user_id: Vec<u8>,
    /// The old name of a `renamed` line; empty otherwise.
    #[prost(string, tag = "3")]
    pub from_name: String,
    /// The new name of a `renamed` line (final-review fix 2: the UI used to
    /// read it out of these very bytes); `None` on every other line and on
    /// a `renamed` row written before the field existed.
    #[prost(string, optional, tag = "4")]
    pub new_name: Option<String>,
}

/// You created the group.
pub const SYSTEM_EVENT_CREATED: u8 = 0;
/// Somebody (or you, over a Welcome) joined.
pub const SYSTEM_EVENT_JOINED: u8 = 1;
/// A member left on their own.
pub const SYSTEM_EVENT_LEFT: u8 = 2;
/// The owner removed a member.
pub const SYSTEM_EVENT_REMOVED: u8 = 3;
/// The owner renamed the group.
pub const SYSTEM_EVENT_RENAMED: u8 = 4;
/// The owner dissolved the group.
pub const SYSTEM_EVENT_DISSOLVED: u8 = 5;
/// A member joined while you were in the group (someone else's add).
pub const SYSTEM_EVENT_MEMBER_JOINED: u8 = 6;

/// An inline picture or voice note (V1.3 spec §4). It rides beside an
/// empty chat row and is stored beside it — never inside the row's body.
// `skip_debug`: prost's own Debug would dump the bytes; the manual one
// below prints their length only.
#[derive(Clone, PartialEq, prost::Message)]
#[prost(skip_debug)]
pub struct ChatMedia {
    /// `media_kind::*`: a plain int, so a kind this build does not know
    /// still decodes and the validator can refuse it.
    #[prost(int32, tag = "1")]
    pub kind: i32,
    #[prost(string, tag = "2")]
    pub mime: String,
    #[prost(bytes = "vec", tag = "3")]
    pub data: Vec<u8>,
    #[prost(uint32, optional, tag = "4")]
    pub width: Option<u32>,
    #[prost(uint32, optional, tag = "5")]
    pub height: Option<u32>,
    #[prost(uint32, optional, tag = "6")]
    pub duration_ms: Option<u32>,
}

/// The bytes are user content and can be half a megabyte: Debug prints
/// their length.
impl std::fmt::Debug for ChatMedia {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatMedia")
            .field("kind", &self.kind)
            .field("mime", &self.mime)
            .field("data", &format_args!("{} bytes", self.data.len()))
            .field("width", &self.width)
            .field("height", &self.height)
            .field("duration_ms", &self.duration_ms)
            .finish()
    }
}

/// `ChatMedia::kind`.
pub mod media_kind {
    pub const IMAGE: i32 = 1;
    pub const STICKER: i32 = 2;
    pub const VOICE: i32 = 3;
}

/// A file or an original picture (docs/15 §5). The bytes are not here:
/// they are encrypted chunk by chunk and parked on a relay for a day;
/// `decrypt_key` rides only inside this MLS message.
#[derive(Clone, PartialEq, prost::Message)]
#[prost(skip_debug)]
pub struct AttachmentMeta {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub mime: String,
    #[prost(uint64, tag = "4")]
    pub plain_size: u64,
    #[prost(uint64, tag = "5")]
    pub cipher_size: u64,
    #[prost(bytes = "vec", tag = "6")]
    pub cipher_hash: Vec<u8>,
    #[prost(bytes = "vec", tag = "7")]
    pub decrypt_key: Vec<u8>,
    #[prost(bytes = "vec", tag = "8")]
    pub nonce_salt: Vec<u8>,
    #[prost(uint32, tag = "9")]
    pub chunk_size: u32,
    #[prost(uint32, tag = "10")]
    pub chunk_count: u32,
    /// `attachment_kind::*`.
    #[prost(uint32, tag = "11")]
    pub kind: u32,
    #[prost(bytes = "vec", optional, tag = "12")]
    pub thumb: Option<Vec<u8>>,
    #[prost(string, tag = "13")]
    pub thumb_mime: String,
    #[prost(string, repeated, tag = "14")]
    pub locations: Vec<String>,
    #[prost(uint64, tag = "15")]
    pub expires_at_ms: u64,
}

/// Key material and user content: Debug prints their lengths.
impl std::fmt::Debug for AttachmentMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttachmentMeta")
            .field("version", &self.version)
            .field("name", &self.name)
            .field("mime", &self.mime)
            .field("plain_size", &self.plain_size)
            .field("cipher_size", &self.cipher_size)
            .field("cipher_hash", &self.cipher_hash.len())
            .field("decrypt_key", &self.decrypt_key.len())
            .field("nonce_salt", &self.nonce_salt.len())
            .field("chunk_size", &self.chunk_size)
            .field("chunk_count", &self.chunk_count)
            .field("kind", &self.kind)
            .field("thumb", &self.thumb.as_ref().map(Vec::len))
            .field("thumb_mime", &self.thumb_mime)
            .field("locations", &self.locations)
            .field("expires_at_ms", &self.expires_at_ms)
            .finish()
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ChatPayload {
    #[prost(
        oneof = "chat_payload::Kind",
        tags = "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13"
    )]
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
        #[prost(message, tag = "8")]
        GroupInvite(super::GroupInvite),
        #[prost(message, tag = "9")]
        GroupJoinRequest(super::GroupJoinRequest),
        #[prost(message, tag = "10")]
        GroupWelcome(super::GroupWelcome),
        #[prost(message, tag = "11")]
        GroupMeta(super::GroupMeta),
        #[prost(message, tag = "12")]
        Media(super::ChatMedia),
        #[prost(message, tag = "13")]
        Attachment(super::AttachmentMeta),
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

    pub fn group_invite(target_group_id: &[u8; 32], group_name: &str) -> Self {
        ChatPayload {
            kind: Some(chat_payload::Kind::GroupInvite(GroupInvite {
                target_group_id: target_group_id.to_vec(),
                group_name: group_name.to_owned(),
            })),
        }
    }

    pub fn group_join_request(key_package: &[u8], target_group_id: &[u8; 32]) -> Self {
        ChatPayload {
            kind: Some(chat_payload::Kind::GroupJoinRequest(GroupJoinRequest {
                key_package: key_package.to_vec(),
                target_group_id: target_group_id.to_vec(),
            })),
        }
    }

    pub fn group_welcome(pack: &[u8], group_name: &str) -> Self {
        ChatPayload {
            kind: Some(chat_payload::Kind::GroupWelcome(GroupWelcome {
                pack: pack.to_vec(),
                group_name: group_name.to_owned(),
            })),
        }
    }

    pub fn group_meta(name: &str, updated_at_ms: u64, dissolved: bool) -> Self {
        ChatPayload {
            kind: Some(chat_payload::Kind::GroupMeta(GroupMeta {
                name: name.to_owned(),
                updated_at_ms,
                dissolved,
            })),
        }
    }

    pub fn media(media: ChatMedia) -> Self {
        Self {
            kind: Some(chat_payload::Kind::Media(media)),
        }
    }

    pub fn attachment(meta: AttachmentMeta) -> Self {
        Self {
            kind: Some(chat_payload::Kind::Attachment(meta)),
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
    fn group_payloads_use_tags_8_to_11() {
        let id = [7u8; 32];
        assert_eq!(
            ChatPayload::group_invite(&id, "Ops").encode()[0], 0x42,
            "tag 8, length-delimited"
        );
        let encoded = ChatPayload::group_join_request(&[1, 2, 3], &id).encode();
        assert_eq!(encoded[0], 0x4A, "tag 9");
        assert_eq!(ChatPayload::group_welcome(&[9], "Ops").encode()[0], 0x52, "tag 10");
        let meta = ChatPayload::group_meta("Ops", 5, true).encode();
        assert_eq!(meta[0], 0x5A, "tag 11");
        let Some(chat_payload::Kind::GroupMeta(meta)) = ChatPayload::decode(&meta).expect("decodes").kind else {
            panic!("expected GroupMeta");
        };
        assert!(meta.dissolved && meta.updated_at_ms == 5 && meta.name == "Ops");
        let Some(chat_payload::Kind::GroupInvite(card)) = ChatPayload::decode(&ChatPayload::group_invite(&id, "Ops").encode())
            .expect("decodes")
            .kind
        else {
            panic!("expected GroupInvite");
        };
        assert_eq!(card.target_group_id, id.to_vec());
    }

    #[test]
    fn row_bodies_round_trip() {
        let card = GroupInviteRowBody { target_group_id: vec![7; 32], group_name: "Ops".into() };
        // Row bodies are plain prost messages: encode via encode_to_vec
        // (the inherent ChatPayload::encode does not exist on them).
        assert_eq!(GroupInviteRowBody::decode(card.encode_to_vec().as_slice()).expect("card"), card);
        let line = SystemRowBody { event: u32::from(SYSTEM_EVENT_RENAMED), actor_user_id: vec![2; 32], from_name: "Old".into(), new_name: None };
        let back = SystemRowBody::decode(line.encode_to_vec().as_slice()).expect("line");
        assert_eq!((back.event, back.from_name.as_str()), (u32::from(SYSTEM_EVENT_RENAMED), "Old"));
    }

    /// Final-review fix 2: the `renamed` line records the NEW name too (tag
    /// 4) — the UI used to read it out of the row's protobuf bytes. Wire-
    /// compatible: a row written before the field existed carries no tag 4
    /// and decodes to `None`.
    #[test]
    fn a_renamed_row_carries_the_new_name_and_old_rows_decode_without_it() {
        let line = SystemRowBody {
            event: u32::from(SYSTEM_EVENT_RENAMED),
            actor_user_id: vec![2; 32],
            from_name: "Old".into(),
            new_name: Some("New".into()),
        };
        let bytes = line.encode_to_vec();
        assert!(bytes.ends_with(&[0x22, 3, b'N', b'e', b'w']), "tag 4, length-delimited: {bytes:?}");
        let back = SystemRowBody::decode(bytes.as_slice()).expect("line");
        assert_eq!((back.from_name.as_str(), back.new_name.as_deref()), ("Old", Some("New")));
        let old = SystemRowBody { new_name: None, ..line.clone() };
        let back = SystemRowBody::decode(old.encode_to_vec().as_slice()).expect("old row");
        assert_eq!(back.new_name, None, "a row from before the field reads as None");
    }

    #[test]
    fn an_old_client_skips_the_new_tags() {
        // The wire rule the spec relies on (§3.1): an unknown field is
        // skipped, the oneof reads as None.
        let bytes = ChatPayload::group_meta("x", 1, false).encode();
        let mut trimmed = bytes.clone();
        trimmed[0] = 0x3A; // re-tag as field 7's key: InviteAccepted decodes with empty body
        assert!(ChatPayload::decode(&bytes).expect("decodes").kind.is_some());
        assert!(matches!(ChatPayload::decode(&trimmed).expect("decodes").kind, Some(Kind::InviteAccepted(_))));
    }

    #[test]
    fn the_invite_accepted_notice_rides_tag_7_with_nothing_in_it() {
        // Tag 7 is 0x3A (length-delimited); an old client decodes no kind
        // and drops it (2026-11-29).
        assert_eq!(ChatPayload::invite_accepted().encode(), vec![0x3A, 0x00]);
        let decoded = ChatPayload::decode(&ChatPayload::invite_accepted().encode()).expect("decode");
        assert!(matches!(decoded.kind, Some(Kind::InviteAccepted(_))));
    }

    #[test]
    fn media_rides_tag_12_and_round_trips() {
        let media = ChatMedia {
            kind: 3,
            mime: "audio/mp4".into(),
            data: vec![1, 2, 3],
            width: None,
            height: None,
            duration_ms: Some(1_500),
        };
        let payload = ChatPayload::media(media);
        let bytes = payload.encode();
        assert_eq!(bytes[0], 0x62, "field 12, length-delimited");
        let back = ChatPayload::decode(bytes.as_slice()).unwrap();
        assert_eq!(back, payload);
        assert_eq!(back.data().unwrap().duration_ms, Some(1_500));
    }

    #[test]
    fn an_old_client_skips_a_media_message() {
        // Same bytes, a tag no decoder knows: what an old client sees for tag 12.
        let mut bytes = ChatPayload::media(ChatMedia {
            kind: 1,
            mime: "image/jpeg".into(),
            data: vec![9; 300],
            width: Some(64),
            height: Some(64),
            duration_ms: None,
        })
        .encode();
        bytes[0] = 0x72; // field 14
        assert!(ChatPayload::decode(bytes.as_slice()).unwrap().kind.is_none());
    }

    fn attachment() -> AttachmentMeta {
        AttachmentMeta {
            version: 1,
            name: "report.pdf".into(),
            mime: "application/pdf".into(),
            plain_size: 300_000,
            cipher_size: 300_016,
            cipher_hash: vec![0xab; 32],
            decrypt_key: vec![0x11; 32],
            nonce_salt: vec![0x22; 8],
            chunk_size: 262_144,
            chunk_count: 2,
            kind: 1,
            thumb: None,
            thumb_mime: String::new(),
            locations: vec!["ocn-blob://relay/ab".into()],
            expires_at_ms: 1_800_000_000_000,
        }
    }

    #[test]
    fn attachment_rides_tag_13_and_round_trips() {
        let payload = ChatPayload::attachment(attachment());
        let bytes = payload.encode();
        assert_eq!(bytes[0], 0x6A, "field 13, length-delimited");
        assert_eq!(
            ChatPayload::decode(bytes.as_slice()).expect("decodes"),
            payload
        );
        let mut with_thumb = attachment();
        with_thumb.thumb = Some(vec![0xFF, 0xD8, 0xFF]);
        with_thumb.thumb_mime = "image/jpeg".into();
        let back = ChatPayload::decode(&ChatPayload::attachment(with_thumb.clone()).encode())
            .expect("decodes");
        assert_eq!(
            back,
            ChatPayload::attachment(with_thumb),
            "the thumb and its mime round-trip"
        );
    }

    #[test]
    fn an_old_client_skips_an_attachment_message() {
        // Tag 13 is 0x6A; the same bytes under a tag no old decoder knows
        // read as no kind at all (spec §9: silently dropped by an old client).
        let mut bytes = ChatPayload::attachment(attachment()).encode();
        bytes[0] = 0x72; // field 14
        assert!(ChatPayload::decode(bytes.as_slice())
            .expect("decodes")
            .kind
            .is_none());
    }

    impl ChatPayload {
        /// The media of a `Kind::Media` payload, for the tests.
        fn data(&self) -> Option<&ChatMedia> {
            match &self.kind {
                Some(chat_payload::Kind::Media(media)) => Some(media),
                _ => None,
            }
        }
    }
}
