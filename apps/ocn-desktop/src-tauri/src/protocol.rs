//! Wire protocol between the Tauri shell and the pump-task executor:
//! commands, replies, and the camelCase DTOs the frontend consumes
//! (Task 6/7). Ids are `[u8; 32]` internally and lowercase hex on the
//! JSON boundary.

use ocn_chat::chat::ChatEvent;
use serde::Serialize;

/// Lowercase hex encoding (no external dep — the boundary format is
/// trivial and pinned by tests).
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    }
}

/// Decode a lowercase (or uppercase) hex string into bytes.
pub fn unhex(s: &str) -> Result<Vec<u8>, CommandError> {
    let bytes = s.as_bytes();
    if bytes.len() % 2 != 0 {
        return Err(CommandError::new("bad_hex", "hex string has odd length"));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks(2) {
        let hi =
            nibble(pair[0]).ok_or_else(|| CommandError::new("bad_hex", "invalid hex digit"))?;
        let lo =
            nibble(pair[1]).ok_or_else(|| CommandError::new("bad_hex", "invalid hex digit"))?;
        out.push(hi << 4 | lo);
    }
    Ok(out)
}

/// Decode a 32-byte id (group/route/relay public key) from hex.
pub fn id32(s: &str) -> Result<[u8; 32], CommandError> {
    unhex(s)?
        .try_into()
        .map_err(|_| CommandError::new("bad_hex", "expected 32 bytes (64 hex chars)"))
}

/// Typed error crossing the Tauri command boundary. `code` is a stable
/// machine string the frontend switches on; `message` is display copy.
/// Never a Debug dump of inner errors (spec §4).
#[derive(Debug, Clone, Serialize)]
pub struct CommandError {
    pub code: String,
    pub message: String,
}

impl CommandError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: message.into(),
        }
    }
}

/// One command from the frontend; one variant per invoke_handler command.
/// Card bytes are already hex-decoded by the shim; ids stay raw internally.
pub enum Command {
    CreateIdentity,
    RestoreIdentity {
        mnemonic: String,
    },
    ImportBackup {
        mnemonic: String,
        backup_path: String,
    },
    Conversations,
    Timeline {
        group_id: [u8; 32],
    },
    SendMessage {
        group_id: [u8; 32],
        body: Vec<u8>,
    },
    ResolveGap {
        group_id: [u8; 32],
    },
    MyQr,
    AddContact {
        card_bytes: Vec<u8>,
    },
    PendingInvites,
    ResendInvites,
    RelayPanel,
    MeasureRtt {
        peer_id: [u8; 32],
    },
    SetRelayBlocked {
        peer_id: [u8; 32],
        blocked: bool,
    },
    IdentityInfo,
    ExportBackup {
        out_path: String,
    },
    ServiceStatus,
}

/// Manual Debug (R12 red line, ChatService::Debug precedent): the
/// mnemonic variants carry the plaintext recovery phrase — a derived
/// Debug would render it into any future dbg!/log line. Shape renders,
/// key material never does.
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Command::CreateIdentity => f.write_str("CreateIdentity"),
            Command::RestoreIdentity { .. } => {
                f.write_str("RestoreIdentity { mnemonic: <redacted> }")
            }
            Command::ImportBackup { backup_path, .. } => write!(
                f,
                "ImportBackup {{ mnemonic: <redacted>, backup_path: {backup_path:?} }}"
            ),
            Command::Conversations => f.write_str("Conversations"),
            Command::Timeline { group_id } => {
                write!(f, "Timeline {{ group_id: {:?} }}", hex(group_id))
            }
            Command::SendMessage { group_id, body } => write!(
                f,
                "SendMessage {{ group_id: {:?}, body: {} bytes }}",
                hex(group_id),
                body.len()
            ),
            Command::ResolveGap { group_id } => {
                write!(f, "ResolveGap {{ group_id: {:?} }}", hex(group_id))
            }
            Command::MyQr => f.write_str("MyQr"),
            Command::AddContact { card_bytes } => {
                write!(f, "AddContact {{ card_bytes: {} bytes }}", card_bytes.len())
            }
            Command::PendingInvites => f.write_str("PendingInvites"),
            Command::ResendInvites => f.write_str("ResendInvites"),
            Command::RelayPanel => f.write_str("RelayPanel"),
            Command::MeasureRtt { peer_id } => {
                write!(f, "MeasureRtt {{ peer_id: {:?} }}", hex(peer_id))
            }
            Command::SetRelayBlocked { peer_id, blocked } => write!(
                f,
                "SetRelayBlocked {{ peer_id: {:?}, blocked: {blocked} }}",
                hex(peer_id)
            ),
            Command::IdentityInfo => f.write_str("IdentityInfo"),
            Command::ExportBackup { out_path } => {
                write!(f, "ExportBackup {{ out_path: {out_path:?} }}")
            }
            Command::ServiceStatus => f.write_str("ServiceStatus"),
        }
    }
}

/// Executor reply; the command shim unwraps the expected variant into a DTO.
pub enum Reply {
    IdentityCreated { mnemonic: String },
    IdentityRestored,
    BackupImported,
    Conversations(Vec<ConversationDto>),
    Timeline(Vec<TimelineItemDto>),
    Sent { local_seq: u64 },
    GapResolved { merged: u32, gaps_remaining: bool },
    Qr(QrMatrixDto),
    AddContact { group_id: String },
    PendingInvites(Vec<PendingInviteDto>),
    Resent { attempted: u64 },
    RelayPanel(Vec<RelayViewDto>),
    Rtt { rtt_ms: u64 },
    Unit,
    Identity(IdentityDto),
    Backup { bytes: u64 },
    Status(StatusDto),
}

/// Manual Debug for the same R12 reason as `Command`: the fresh mnemonic
/// in `IdentityCreated` is the plaintext recovery phrase.
impl std::fmt::Debug for Reply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Reply::IdentityCreated { .. } => {
                f.write_str("IdentityCreated { mnemonic: <redacted> }")
            }
            Reply::IdentityRestored => f.write_str("IdentityRestored"),
            Reply::BackupImported => f.write_str("BackupImported"),
            Reply::Conversations(v) => f.debug_tuple("Conversations").field(v).finish(),
            Reply::Timeline(v) => f.debug_tuple("Timeline").field(v).finish(),
            Reply::Sent { local_seq } => write!(f, "Sent {{ local_seq: {local_seq} }}"),
            Reply::GapResolved {
                merged,
                gaps_remaining,
            } => write!(
                f,
                "GapResolved {{ merged: {merged}, gaps_remaining: {gaps_remaining} }}"
            ),
            Reply::Qr(dto) => f.debug_tuple("Qr").field(dto).finish(),
            Reply::AddContact { group_id } => {
                write!(f, "AddContact {{ group_id: {group_id} }}")
            }
            Reply::PendingInvites(v) => f.debug_tuple("PendingInvites").field(v).finish(),
            Reply::Resent { attempted } => write!(f, "Resent {{ attempted: {attempted} }}"),
            Reply::RelayPanel(v) => f.debug_tuple("RelayPanel").field(v).finish(),
            Reply::Rtt { rtt_ms } => write!(f, "Rtt {{ rtt_ms: {rtt_ms} }}"),
            Reply::Unit => f.write_str("Unit"),
            Reply::Identity(dto) => f.debug_tuple("Identity").field(dto).finish(),
            Reply::Backup { bytes } => write!(f, "Backup {{ bytes: {bytes} }}"),
            Reply::Status(dto) => f.debug_tuple("Status").field(dto).finish(),
        }
    }
}

/// A command plus the oneshot channel its reply travels back on.
pub struct Envelope {
    pub command: Command,
    pub reply_to: tokio::sync::oneshot::Sender<Result<Reply, CommandError>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationDto {
    pub group_id: String,
    pub kind: String,
    pub display_name: Option<String>,
    pub pending_peer: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineItemDto {
    pub local_seq: u64,
    /// Chat bodies are user text; invalid UTF-8 falls back lossy (never
    /// triggers in practice, and avoids a base64 dep).
    pub body: String,
    pub inbound: bool,
    pub state: u8,
    pub created_at_ms: u64,
}

impl From<ocn_chat::TimelineItem> for TimelineItemDto {
    fn from(item: ocn_chat::TimelineItem) -> Self {
        Self {
            local_seq: item.local_seq,
            body: String::from_utf8(item.body)
                .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()),
            inbound: item.inbound,
            state: item.state,
            created_at_ms: item.created_at_ms,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayViewDto {
    pub peer_id: String,
    pub short_id: String,
    pub label: Option<String>,
    pub blocked: bool,
    pub rtt_ms: Option<u64>,
    pub role: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingInviteDto {
    pub group_id: String,
    pub created_at_ms: u64,
    pub ttl_remaining_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QrMatrixDto {
    pub version: u16,
    pub size: u16,
    /// Row-major 0/1 modules (0 = light, 1 = dark), `size * size` entries.
    pub cells: Vec<u8>,
    pub card_hex: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityDto {
    pub user_id: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusDto {
    pub connected_relays: u32,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
}

/// `chat://event` payload: tagged with the snake_case event type, variant
/// fields camelCase (ruling: every DTO serializes camelCase).
#[derive(Debug, Clone, Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ChatEventDto {
    MessageNew {
        group_id: String,
        local_seq: u64,
        inbound: bool,
    },
    MessageState {
        group_id: String,
        local_seq: u64,
        state: u8,
    },
    AckCount {
        group_id: String,
        message_id: String,
        acks: u64,
    },
    GapDetected {
        group_id: String,
        through_sequence: u64,
    },
    ConversationUpdated {
        group_id: String,
    },
    ContactJoined {
        group_id: String,
    },
}

impl From<ChatEvent> for ChatEventDto {
    fn from(event: ChatEvent) -> Self {
        match event {
            ChatEvent::MessageNew {
                group_id,
                local_seq,
                inbound,
            } => ChatEventDto::MessageNew {
                group_id: hex(&group_id),
                local_seq,
                inbound,
            },
            ChatEvent::MessageStateChanged {
                group_id,
                local_seq,
                state,
            } => ChatEventDto::MessageState {
                group_id: hex(&group_id),
                local_seq,
                state,
            },
            ChatEvent::AckCount {
                group_id,
                message_id,
                acks,
            } => ChatEventDto::AckCount {
                group_id: hex(&group_id),
                message_id: hex(&message_id),
                acks,
            },
            ChatEvent::GapDetected {
                group_id,
                through_sequence,
            } => ChatEventDto::GapDetected {
                group_id: hex(&group_id),
                through_sequence,
            },
            ChatEvent::ConversationUpdated { group_id } => ChatEventDto::ConversationUpdated {
                group_id: hex(&group_id),
            },
            ChatEvent::ContactJoined { group_id } => ChatEventDto::ContactJoined {
                group_id: hex(&group_id),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_helpers_roundtrip() {
        assert_eq!(hex(&[0x00, 0x0f, 0xff]), "000fff");
        assert_eq!(unhex("000fff").unwrap(), vec![0x00, 0x0f, 0xff]);
        assert!(unhex("zz").is_err());
        assert!(unhex("0f0").is_err()); // odd length
        let id = id32(&"0a".repeat(32)).unwrap();
        assert_eq!(id, [0x0a; 32]);
        assert!(id32(&"0a".repeat(31)).is_err()); // not 32 bytes
    }

    #[test]
    fn chat_event_dto_serializes_tagged_camel_case() {
        let dto = ChatEventDto::GapDetected {
            group_id: hex(&[1; 32]),
            through_sequence: 9,
        };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["type"], "gap_detected");
        assert_eq!(value["groupId"], hex(&[1; 32]));
        assert_eq!(value["throughSequence"], 9);
        assert!(value.get("through_sequence").is_none());
    }

    #[test]
    fn debug_redacts_mnemonics() {
        // R12: the recovery phrase must never render through Debug.
        let phrase = "abandon ability cable \
                      abandon ability cable \
                      abandon ability cable \
                      abandon ability cable \
                      abandon ability cable \
                      abandon ability cable \
                      abandon ability cable \
                      art";
        let commands = vec![
            format!(
                "{:?}",
                Command::RestoreIdentity {
                    mnemonic: phrase.into()
                }
            ),
            format!(
                "{:?}",
                Command::ImportBackup {
                    mnemonic: phrase.into(),
                    backup_path: "/tmp/x.ocnbk".into(),
                }
            ),
        ];
        for rendered in commands {
            assert!(rendered.contains("<redacted>"), "{rendered}");
            for word in ["abandon", "ability", "cable", "art"] {
                assert!(!rendered.contains(word), "{word} leaked: {rendered}");
            }
        }
        let reply = format!(
            "{:?}",
            Reply::IdentityCreated {
                mnemonic: phrase.into()
            }
        );
        assert!(reply.contains("<redacted>"), "{reply}");
        for word in ["abandon", "ability", "cable", "art"] {
            assert!(!reply.contains(word), "{word} leaked: {reply}");
        }
    }

    #[test]
    fn timeline_dto_serializes_camel_case() {
        let dto = TimelineItemDto {
            local_seq: 1,
            body: "hi".into(),
            inbound: false,
            state: 0,
            created_at_ms: 42,
        };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["localSeq"], 1);
        assert_eq!(value["body"], "hi");
        assert_eq!(value["createdAtMs"], 42);
    }
}
