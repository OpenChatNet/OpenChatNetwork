//! The timeline, its row and view types, and gap events.
use super::*;

/// Domain separator of the session fingerprint (desktop UI round,
/// 2026-11-27): identities and message ids use the same hash function,
/// and none may collide with this.
const SESSION_FINGERPRINT_DOMAIN: &[u8] = b"OCN-SESSION-FP-V1";

/// One digest of who is in a conversation: every member's user id and
/// device key, sorted so each side derives the same bytes from the same
/// roster whatever order the group stores it in. Leaf positions are left
/// out on purpose: a ratchet step moves them, and must not change what
/// two people compare.
pub fn session_fingerprint_of(members: &[ocn_core::mls::OcnMember]) -> [u8; 32] {
    let mut pairs: Vec<[u8; 64]> = members
        .iter()
        .map(|m| {
            let mut pair = [0u8; 64];
            pair[..32].copy_from_slice(&m.user_id);
            pair[32..].copy_from_slice(&m.device_public_key);
            pair
        })
        .collect();
    pairs.sort_unstable();
    pairs.dedup();
    let mut hash = Sha256::new();
    hash.update(SESSION_FINGERPRINT_DOMAIN);
    for pair in &pairs {
        hash.update(pair);
    }
    hash.finalize().into()
}

/// One attachment on the timeline (docs/15 §7.2): what the file card
/// shows, the thumb bytes included, so a page reads each row once.
#[derive(Clone, PartialEq, Eq)]
pub struct AttachmentView {
    pub name: String,
    pub mime: String,
    pub plain_size: u64,
    /// `attachment_kind::FILE` or `attachment_kind::ORIGINAL`.
    pub kind: u32,
    /// `ATTACHMENT_UPLOADING` … `ATTACHMENT_FAILED`, as `ocn_client::store` numbers them.
    pub state: i32,
    pub transferred_bytes: u64,
    /// 0 while nothing has failed.
    pub fail_code: i32,
    pub expires_at_ms: u64,
    /// Computed against the clock at read time, never stored.
    pub expired: bool,
    pub thumb: Option<Vec<u8>>,
    /// Empty when there is no thumb (as `AttachmentMeta` keeps it).
    pub thumb_mime: String,
    /// Sent by the LAN direct transfer only: too big for the relays.
    pub direct_only: bool,
    /// How many members received it over the LAN; 0 on any other row.
    pub received_by: u32,
    /// How many others are in the conversation; 0 on rows that are not own direct sends.
    pub member_count: u32,
}

/// An attachment row as the timeline shows it. None when the stored meta
/// does not decode: the row then reads as an empty bubble.
fn attachment_view(row: &ChatAttachmentMeta, now: u64) -> Option<AttachmentView> {
    let meta = AttachmentMeta::decode(row.meta.as_slice()).ok()?;
    let direct_only = crate::attachment_direct::direct_only(&meta);
    Some(AttachmentView {
        name: meta.name,
        mime: meta.mime,
        plain_size: meta.plain_size,
        kind: meta.kind,
        state: row.transfer_state,
        transferred_bytes: row.transferred_bytes,
        fail_code: row.fail_code,
        expires_at_ms: meta.expires_at_ms,
        // 0 means no expiry was ever written (a staged send): there is
        // nothing out there to be past its time.
        expired: meta.expires_at_ms > 0 && meta.expires_at_ms <= now,
        direct_only,
        thumb: meta.thumb,
        thumb_mime: meta.thumb_mime,
        received_by: 0,
        member_count: 0,
    })
}

/// An attachment's view from the single-row read (`chat_get_attachment`
/// answers a `ChatAttachmentRow`): the row facts `attachment_view` reads.
pub(super) fn attachment_row_view(row: &ChatAttachmentRow, now: u64) -> Option<AttachmentView> {
    attachment_view(
        &ChatAttachmentMeta {
            local_seq: row.local_seq,
            meta: row.meta.clone(),
            transfer_state: row.transfer_state,
            transferred_bytes: row.transferred_bytes,
            fail_code: row.fail_code,
        },
        now,
    )
}

/// One message in a conversation's merged timeline (spec M5.3 R6), as
/// returned by `ChatCore::timeline`. `inbound` is derived from the row's
/// direction record (sender_device_pk present = received).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineItem {
    pub local_seq: u64,
    /// `CHAT_ROW_KIND_*` (ocn-client store): 0 a chat message, 1 the
    /// "invite accepted" notice, whose body is empty and whose words the
    /// UI supplies; 2 a group invite card (`group_invite` is set); 3 a
    /// system line (`system` is set, local only).
    pub kind: u8,
    pub body: Vec<u8>,
    pub inbound: bool,
    pub state: u8,
    /// Delivery acks recorded for this message (0 for inbound rows —
    /// peers ack our outbound, never the reverse; 0 in a group always).
    pub acks: u32,
    pub created_at_ms: u64,
    /// The MLS-authenticated sender (V1.2 spec §6.2): the own id on own
    /// rows, the actor on a system line; None on an inbound row the
    /// column predates (the UI reads the peer for a DM).
    pub sender_user_id: Option<[u8; 32]>,
    /// Remark > synced nickname > short id; None only for a sender id
    /// that is not 32 bytes.
    pub sender_name: Option<String>,
    /// When the sender's picture last changed (the frontend's cache
    /// stamp); None = no picture synced.
    pub sender_avatar_updated_at_ms: Option<u64>,
    /// Set on a kind 2 row: the card as the UI words it.
    pub group_invite: Option<GroupInviteView>,
    /// Set on a kind 3 row.
    pub system: Option<SystemView>,
    /// Set on a media message (V1.3 spec §3.4): its kind, mime and size
    /// facts. The bytes are not here — the UI reads them per row.
    pub media: Option<MediaMeta>,
    /// A file message's card; None on every other row.
    pub attachment: Option<AttachmentView>,
}

/// A group invite card on a DM's timeline (V1.2 spec §4.3 / §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupInviteView {
    pub target_group_id: [u8; 32],
    pub group_name: String,
    /// The inviter as this side names them.
    pub inviter_name: String,
    /// `GROUP_INVITE_*` (ocn-client store), read live from the invite row.
    pub status: u8,
}

/// A system line on a group's timeline (V1.2 spec §3.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemView {
    /// `SYSTEM_EVENT_*` (crate::chat_payload).
    pub event: u32,
    pub actor_user_id: [u8; 32],
    pub actor_name: String,
    /// Only on `renamed`: what the group was called.
    pub from_name: String,
    /// Only on `renamed`: what the group is called now (final-review fix 2 —
    /// the UI used to read it out of the row's protobuf bytes). Empty on
    /// every other line, and on a `renamed` row from before the field
    /// existed.
    pub new_name: String,
}

/// Short hex label for a user with no remark and no synced nickname.
pub fn display_name_for(user_id: &[u8]) -> String {
    user_id[..4].iter().map(|b| format!("{b:02x}")).collect()
}

/// `(user_id, device_pk)` from a leaf credential's identity bytes (the
/// OCN shape is the two concatenated); None for any other shape.
pub(super) fn credential_owner(identity: &[u8]) -> Option<([u8; 32], [u8; 32])> {
    let user: [u8; 32] = identity.get(..32)?.try_into().ok()?;
    let device: [u8; 32] = identity.get(32..64)?.try_into().ok()?;
    Some((user, device))
}


impl ChatCore {
    /// Call after a sync against `relay_id`: every listed route whose cursor
    /// carries a gap becomes a GapDetected event (spec Ruling 7) for the
    /// conversation owning that route. Routes without a cursor, without a
    /// gap, or not backed by a local conversation report nothing.
    pub fn gap_events(
        &self,
        relay_id: &[u8; 32],
        routes: &[[u8; 32]],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut group_of_route = std::collections::HashMap::new();
        for record in self.mls.store().mls_list_conversations()? {
            if let Ok(route) = <[u8; 32]>::try_from(record.route_id.as_slice()) {
                group_of_route.insert(route, record.group_id);
            }
        }
        let mut events = Vec::new();
        for route in routes {
            let Some(cursor) = self.store().get_cursor(relay_id, route)? else {
                continue;
            };
            if !cursor.cache_gap {
                continue;
            }
            let (Some(group_bytes), Some(through_sequence)) = (
                group_of_route.get(route).cloned(),
                cursor.gap_through_sequence,
            ) else {
                continue;
            };
            let Ok(group_id) = <[u8; 32]>::try_from(group_bytes.as_slice()) else {
                continue;
            };
            events.push(ChatEvent::GapDetected { group_id, through_sequence });
        }
        Ok(events)
    }

    /// Merged send/receive timeline for one conversation (spec R6), every
    /// row: both directions live in chat_outbound; inbound rows carry a
    /// sender_device_pk, outbound rows have NULL.
    pub fn timeline(&self, group_id: [u8; 32]) -> Result<Vec<TimelineItem>, ChatError> {
        self.timeline_window(group_id, ChatRowWindow::all())
    }

    /// One page of the timeline (ten-thousand-record conversations,
    /// 2026-12-06): the newest `limit` rows older than `before_seq`,
    /// oldest first. The page is what the panel opens on; the rows before
    /// its first one are the next page.
    pub fn timeline_page(&self, group_id: [u8; 32], before_seq: Option<u64>, limit: u32) -> Result<Vec<TimelineItem>, ChatError> {
        self.timeline_window(group_id, ChatRowWindow::page(before_seq, limit))
    }

    /// The conversation's last row, or None for one without history: what
    /// the list previews, read without the rows before it.
    pub fn timeline_last(&self, group_id: [u8; 32]) -> Result<Option<TimelineItem>, ChatError> {
        Ok(self.timeline_page(group_id, None, 1)?.into_iter().next())
    }

    /// The rows of one window of a conversation, as timeline items. The
    /// senders' names and avatar stamps are read once per sender inside
    /// the window: a page costs a handful of lookups, not one per row.
    fn timeline_window(&self, group_id: [u8; 32], window: ChatRowWindow) -> Result<Vec<TimelineItem>, ChatError> {
        let store = self.store();
        let rows = store.chat_list_outbound_light(group_id, window)?;
        let peer = store
            .chat_get_conversation(group_id)?
            .filter(|row| row.kind == "dm")
            .and_then(|row| row.peer_user_id);
        // The facts read beside the rows cover the window's rows alone.
        let facts = rows.first().map(|row| window.from_row(row.local_seq)).unwrap_or(window);
        let senders: HashMap<u64, [u8; 32]> = store.chat_sender_user_ids(group_id, facts)?.into_iter().collect();
        let media: HashMap<u64, MediaMeta> = store
            .chat_list_media_meta(group_id, facts)?
            .into_iter()
            .map(|meta| (meta.local_seq, meta.into()))
            .collect();
        let mut attachments: HashMap<u64, AttachmentView> = store
            .chat_list_attachment_meta(group_id, facts)?
            .into_iter()
            .filter_map(|row| attachment_view(&row, self.now()).map(|view| (row.local_seq, view)))
            .collect();
        // Who received an own file over the LAN (LAN direct transfer spec §7.2).
        let own: Vec<u64> = rows.iter().filter(|row| row.sender_device_pk.is_none()).map(|row| row.local_seq).collect();
        self.stamp_direct_counts(group_id, own.iter(), &mut attachments);
        let own = self.user_id();
        let mut named: HashMap<[u8; 32], (String, Option<u64>)> = HashMap::new();
        rows.into_iter()
            .map(|r| {
                // Per-row ack count via the existing store accessor
                // (M5.3 §8 acceptance: the timeline shows ack counts).
                let count = store.chat_count_acks(r.message_id)?;
                let inbound = r.sender_device_pk.is_some();
                let sender = match senders.get(&r.local_seq) {
                    Some(sender) => Some(*sender),
                    // A row the column predates: the peer on a DM, the
                    // own id on anything we sent.
                    None => if inbound { peer } else { Some(own) },
                };
                let (name, stamp) = match sender {
                    Some(sender) => match named.get(&sender) {
                        Some(found) => found.clone(),
                        None => {
                            let found = (self.user_display(&sender)?, self.user_avatar_stamp(&sender)?);
                            named.insert(sender, found.clone());
                            found
                        }
                    },
                    None => (String::new(), None),
                };
                let sender_name = sender.map(|_| name);
                let sender_avatar_updated_at_ms = stamp;
                let item = TimelineItem {
                    local_seq: r.local_seq,
                    kind: r.kind,
                    body: r.body.clone(),
                    inbound,
                    state: r.state,
                    acks: u32::try_from(count).unwrap_or(u32::MAX),
                    created_at_ms: r.created_at_ms,
                    sender_user_id: sender,
                    sender_name,
                    sender_avatar_updated_at_ms,
                    group_invite: (r.kind == CHAT_ROW_KIND_GROUP_INVITE)
                        .then(|| self.invite_view(&r.body))
                        .flatten(),
                    system: (r.kind == CHAT_ROW_KIND_SYSTEM).then(|| self.system_view(&r.body)).flatten(),
                    media: media.get(&r.local_seq).cloned(),
                    attachment: attachments.get(&r.local_seq).cloned(),
                };
                Ok(item)
            })
            .collect()
    }

    /// A kind 2 row decoded, with the invite's live status; None when
    /// the body does not decode or the invite row is gone.
    fn invite_view(&self, body: &[u8]) -> Option<GroupInviteView> {
        let row = GroupInviteRowBody::decode(body).ok()?;
        let target_group_id = <[u8; 32]>::try_from(row.target_group_id.as_slice()).ok()?;
        let invite = self.store().chat_get_group_invite(target_group_id).ok().flatten()?;
        let inviter_name = self.user_display(&invite.inviter_user_id).ok()?;
        Some(GroupInviteView {
            target_group_id,
            group_name: row.group_name,
            inviter_name,
            status: invite.status,
        })
    }

    /// A kind 3 row decoded; None when the body does not decode.
    fn system_view(&self, body: &[u8]) -> Option<SystemView> {
        let row = SystemRowBody::decode(body).ok()?;
        let actor_user_id = <[u8; 32]>::try_from(row.actor_user_id.as_slice()).ok()?;
        Some(SystemView {
            event: row.event,
            actor_name: self.user_display(&actor_user_id).ok()?,
            actor_user_id,
            from_name: row.from_name,
            new_name: row.new_name.unwrap_or_default(),
        })
    }

    /// The session security fingerprint (desktop UI round, 2026-11-27):
    /// what two people compare over another channel. It moves when
    /// someone joins or a device key is replaced, not with the epochs.
    /// A group this service does not hold is `UnknownGroup`.
    pub fn session_fingerprint(&self, group_id: [u8; 32]) -> Result<[u8; 32], ChatError> {
        Ok(session_fingerprint_of(
            &self.mls.members(group_id).map_err(ChatError::Mls)?,
        ))
    }
}
