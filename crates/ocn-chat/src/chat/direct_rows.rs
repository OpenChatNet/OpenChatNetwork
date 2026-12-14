//! The LAN direct transfer's rules over the rows (spec §5–§8): which file
//! a LAN peer may pull from this device, which waiting row a pull takes
//! next, and how a pull's reports, a stop and the fallback to the relays
//! land on the rows.
use std::collections::HashMap;
use std::path::PathBuf;

use libp2p::PeerId;

use super::timeline::AttachmentView;
use super::*;
use crate::attachment::{AttachmentKey, ATTACHMENT_FAIL_HASH, ATTACHMENT_HASH_BYTES, ATTACHMENT_MAX_PLAIN_BYTES};
use crate::attachment_direct::{
    direct_only, has_direct_location, parse_p2p_location, relay_fetchable,
    ATTACHMENT_FAIL_NOT_OFFERED, ATTACHMENT_WAIT_NOT_ON_LAN, ATTACHMENT_WAIT_SENDER,
};
use crate::direct::{DirectStop, DirectTarget};
use crate::transfer::material_of;

/// How long a row left waiting for its sender is not looked at again.
pub(super) const DIRECT_RETRY_INTERVAL_MS: u64 = 60_000;

/// What a peer's `head` found here.
pub(super) enum DirectHead {
    Offered {
        local_seq: u64,
        /// Behind a pointer: the meta is large, and `Missing` is the
        /// common answer.
        meta: Box<AttachmentMeta>,
        key: AttachmentKey,
        kept_path: PathBuf,
    },
    Missing,
}

/// A file row's conversation and the cipher hash its direct address
/// names.
pub(super) type DirectOwnShape = Option<([u8; 32], [u8; ATTACHMENT_HASH_BYTES])>;

/// What the relay download does with a row that carries a direct address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayVerdict {
    Take,
    Leave,
    ParkNotOnLan,
}

/// The transport peer of a device key; None for a key that is not Ed25519.
pub(crate) fn device_peer(device_pk: &[u8; 32]) -> Option<PeerId> {
    ocn_net::peer_id_from_ed25519(device_pk)
}

/// The device key behind a transport peer; None for any other key type.
pub(crate) fn device_key_of(peer: &PeerId) -> Option<[u8; 32]> {
    let digest = libp2p::multihash::Multihash::<64>::from_bytes(&peer.to_bytes()).ok()?.digest().to_vec();
    let key = libp2p::identity::PublicKey::try_decode_protobuf(&digest).ok()?;
    Some(key.try_into_ed25519().ok()?.to_bytes())
}

/// Take out every direct address that does not name `sender_device_pk`
/// (spec §5): a relay copy stays as it is.
pub(super) fn drop_foreign_direct_locations(meta: &mut AttachmentMeta, sender_device_pk: &[u8; 32]) {
    let sender = device_peer(sender_device_pk);
    meta.locations.retain(|location| match parse_p2p_location(location) {
        None => true,
        Some((peer, _)) => Some(peer) == sender,
    });
}

/// Whether the relay download takes a row that carries a direct address:
/// only while this device's switch is off and the relays hold a copy it
/// may fetch. Without one the row waits for the switch to turn on.
pub(super) fn relay_verdict(meta: Option<&AttachmentMeta>, lan_direct: bool) -> RelayVerdict {
    let Some(meta) = meta.filter(|meta| has_direct_location(meta)) else {
        return RelayVerdict::Take;
    };
    // A file too big for the relay upload has no copy there, whatever
    // its size lets the relay download fetch: only the direct way.
    let on_relay = relay_fetchable(meta) && !direct_only(meta);
    match (lan_direct, on_relay) {
        (true, _) => RelayVerdict::Leave,
        (false, true) => RelayVerdict::Take,
        (false, false) => RelayVerdict::ParkNotOnLan,
    }
}

/// Whether a row's file is too big for the relays: it only ever goes direct.
pub(super) fn over_relay_limit(meta_bytes: &[u8]) -> bool {
    AttachmentMeta::decode(meta_bytes)
        .map(|meta| meta.plain_size > ATTACHMENT_MAX_PLAIN_BYTES)
        .unwrap_or(false)
}

impl ChatCore {
    /// Turn the LAN direct transfer on or off for this run (spec §4).
    /// Nothing is persisted here: the caller owns the setting.
    pub fn set_lan_direct(&mut self, enabled: bool) {
        self.lan_direct = enabled;
    }

    /// Whether the LAN direct transfer is on for this run.
    pub fn lan_direct_on(&self) -> bool {
        self.lan_direct
    }

    /// Whether `peer` is a device of `group_id` as this device holds it
    /// (spec §5): the key behind the peer must be a member's device key.
    pub(super) fn direct_authorized(&self, group_id: [u8; 32], peer: &PeerId) -> bool {
        let Some(key) = device_key_of(peer) else {
            return false;
        };
        self.mls
            .members(group_id)
            .map(|members| members.iter().any(|member| member.device_public_key == key))
            .unwrap_or(false)
    }

    /// Whether `peer` is a device this device shares any conversation with:
    /// who may be told at all whether a file is here (spec §5).
    pub(super) fn direct_knows_device(&self, peer: &PeerId) -> bool {
        let Some(key) = device_key_of(peer) else {
            return false;
        };
        let Ok(records) = self.mls.store().mls_list_conversations() else {
            return false;
        };
        records.iter().any(|record| {
            <[u8; 32]>::try_from(record.group_id.as_slice())
                .ok()
                .and_then(|group_id| self.mls.members(group_id).ok())
                .is_some_and(|members| members.iter().any(|member| member.device_public_key == key))
        })
    }

    /// What a peer asking for `cipher_hash` may pull (spec §5): a file this
    /// device sent, READY and kept, in a group the peer's device belongs to.
    /// Every refusal reads the same: not sent here, not for this peer, not
    /// on disk any more.
    pub(super) fn direct_head(&self, peer: &PeerId, cipher_hash: &[u8]) -> Result<DirectHead, ChatError> {
        let Ok(hash) = <[u8; ATTACHMENT_HASH_BYTES]>::try_from(cipher_hash) else {
            return Ok(DirectHead::Missing);
        };
        for att in self.store().chat_own_attachments_in_state(ATTACHMENT_READY)? {
            let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
            if meta.cipher_hash != hash {
                continue;
            }
            let group_id = self.row_group(att.local_seq)?.ok_or(ChatError::Malformed)?;
            if !self.direct_authorized(group_id, peer) {
                return Ok(DirectHead::Missing);
            }
            let Some((key, _)) = material_of(&meta) else {
                return Ok(DirectHead::Missing);
            };
            let Some(kept_path) = self.kept_file(&att.file_id) else {
                return Ok(DirectHead::Missing);
            };
            let offered = DirectHead::Offered { local_seq: att.local_seq, meta: Box::new(meta), key, kept_path };
            return Ok(offered);
        }
        Ok(DirectHead::Missing)
    }

    /// How many others are in the conversation (spec §7.2): a file card's
    /// denominator. 0 for a group this device does not hold.
    pub(super) fn direct_member_count(&self, group_id: [u8; 32]) -> usize {
        self.mls.members(group_id).map(|members| members.len().saturating_sub(1)).unwrap_or(0)
    }

    /// Every other member's device as a transport peer.
    pub(super) fn direct_member_peers(&self, group_id: [u8; 32]) -> Vec<PeerId> {
        let own = self.identity.device.public_key();
        self.mls
            .members(group_id)
            .map(|members| {
                members
                    .iter()
                    .filter(|member| member.device_public_key != own)
                    .filter_map(|member| device_peer(&member.device_public_key))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// A row's meta and the sender its direct address names; None for a
    /// row that is not a direct one sent by that device.
    fn direct_row_of(&self, att: &ChatAttachmentRow) -> Result<Option<(AttachmentMeta, PeerId)>, ChatError> {
        let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        let sender = self
            .store()
            .chat_get_outbound(att.local_seq)?
            .and_then(|row| row.sender_device_pk)
            .and_then(|pk| <[u8; 32]>::try_from(pk.as_slice()).ok())
            .and_then(|pk| device_peer(&pk));
        let Some(sender) = sender else {
            return Ok(None);
        };
        let offered = meta
            .locations
            .iter()
            .any(|location| parse_p2p_location(location).is_some_and(|(peer, _)| peer == sender));
        Ok(offered.then_some((meta, sender)))
    }

    /// The oldest file a pull may take next (spec §6): an inbound REMOTE row
    /// whose direct address names the device that sent it. A row left
    /// waiting for its sender is not looked at again for a minute. None
    /// when the switch is off, without an attachments directory, or when
    /// nothing waits.
    pub(super) fn next_direct_download(&self, now: u64) -> Result<Option<DirectTarget>, ChatError> {
        if !self.lan_direct {
            return Ok(None);
        }
        let Some(dir) = self.attachment_dir.as_deref() else {
            return Ok(None);
        };
        for att in self.store().chat_inbound_attachments_in_state(ATTACHMENT_REMOTE)? {
            let waiting = att.fail_code == ATTACHMENT_WAIT_SENDER && att.updated_at_ms + DIRECT_RETRY_INTERVAL_MS > now;
            if waiting {
                continue;
            }
            let Some((meta, sender)) = self.direct_row_of(&att)? else {
                continue;
            };
            let Some((key, cipher_hash)) = material_of(&meta) else {
                continue;
            };
            let part_path = dir.join(format!("{}.part", att.file_id));
            let bitmap_path = dir.join(format!("{}.bitmap", att.file_id));
            return Ok(Some(DirectTarget {
                local_seq: att.local_seq,
                file_id: att.file_id,
                sender,
                cipher_hash,
                meta,
                key,
                part_path,
                bitmap_path,
            }));
        }
        Ok(None)
    }

    /// The sender and cipher hash a waiting direct row names: who is told
    /// when its file arrived.
    pub(super) fn direct_sender_of(&self, local_seq: u64) -> Option<(PeerId, [u8; ATTACHMENT_HASH_BYTES])> {
        let att = self.store().chat_get_attachment(local_seq).ok()??;
        let (meta, sender) = self.direct_row_of(&att).ok()??;
        Some((sender, <[u8; ATTACHMENT_HASH_BYTES]>::try_from(meta.cipher_hash.as_slice()).ok()?))
    }

    /// Own rows still UPLOADING that are too big for the relays: each waits
    /// for its direct-only message to go out (spec §5).
    pub(super) fn direct_offers_pending(&self) -> Result<Vec<u64>, ChatError> {
        Ok(self
            .store()
            .chat_own_attachments_in_state(ATTACHMENT_UPLOADING)?
            .into_iter()
            .filter(|att| over_relay_limit(&att.meta))
            .map(|att| att.local_seq)
            .collect())
    }

    /// An own direct-only row after its message went out (spec §5): READY
    /// with `9007` while the receiver is not on this LAN, READY alone once
    /// it is. What was pulled so far stays counted. The event, only when
    /// the row's code changes.
    pub(super) fn direct_offered(&mut self, local_seq: u64, waiting: bool, now: u64) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        let code = if waiting { ATTACHMENT_WAIT_SENDER } else { 0 };
        if att.transfer_state != ATTACHMENT_READY || att.fail_code == code {
            return Ok(None);
        }
        self.store().chat_set_attachment_state(local_seq, ATTACHMENT_READY, att.transferred_bytes, code, now)?;
        self.attachment_event(&att, ATTACHMENT_READY, att.transferred_bytes, code)
    }

    /// The conversation and the cipher hash of one of this device's file
    /// rows: where a direct-only message goes, and what its address names.
    pub(super) fn direct_own_shape(&self, local_seq: u64) -> Result<DirectOwnShape, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        let hash = AttachmentMeta::decode(att.meta.as_slice())
            .ok()
            .and_then(|meta| <[u8; ATTACHMENT_HASH_BYTES]>::try_from(meta.cipher_hash.as_slice()).ok());
        Ok(self.row_group(local_seq)?.zip(hash))
    }

    /// Put a direct row back to waiting with a wait code (`9007`, `9008`),
    /// or clear the code with 0. The event, only when the stored code changes.
    pub(super) fn direct_wait(&mut self, local_seq: u64, code: i32, now: u64) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if att.transfer_state != ATTACHMENT_REMOTE || att.fail_code == code {
            return Ok(None);
        }
        self.store().chat_set_attachment_state(local_seq, ATTACHMENT_REMOTE, 0, code, now)?;
        self.attachment_event(&att, ATTACHMENT_REMOTE, 0, code)
    }

    /// A pull's byte count: what the card shows while the file lands.
    /// Sent, never stored — the row stays REMOTE so a restart does not
    /// mistake it for a dead job's.
    pub(super) fn set_direct_progress(&self, local_seq: u64, transferred_bytes: u64) -> Result<ChatEvent, ChatError> {
        let group_id = self.row_group(local_seq)?.ok_or(ChatError::Malformed)?;
        Ok(ChatEvent::DirectState { group_id, local_seq, transferred_bytes, received_by: 0 })
    }

    /// A pull wrote the whole file (spec §6): the half file becomes
    /// `<file_id>` and the row is READY. The row gone meanwhile, or no
    /// longer the waiting one the pull held, the file goes with it.
    pub(super) fn direct_pulled(&mut self, local_seq: u64, file_id: &str, now: u64) -> Result<Option<ChatEvent>, ChatError> {
        let waiting = self
            .store()
            .chat_get_attachment(local_seq)?
            .filter(|att| att.file_id == file_id && att.transfer_state == ATTACHMENT_REMOTE);
        let Some(att) = waiting else {
            self.discard_attachment_files(file_id);
            return Ok(None);
        };
        let Some(dir) = self.attachment_dir.as_deref() else {
            return Ok(None);
        };
        let _ = std::fs::remove_file(dir.join(format!("{file_id}.bitmap")));
        if let Err(err) = std::fs::rename(dir.join(format!("{file_id}.part")), dir.join(file_id)) {
            tracing::warn!(local_seq, error = %err, "a finished direct pull could not be moved into place");
            return Ok(self
                .attachment_download_failed(local_seq, file_id, ATTACHMENT_FAIL_ALL_RELAYS)?
                .into_iter()
                .next());
        }
        self.store().chat_set_attachment_state(local_seq, ATTACHMENT_READY, att.plain_size, 0, now)?;
        self.attachment_event(&att, ATTACHMENT_READY, att.plain_size, 0)
    }

    /// The own card while a peer pulls (spec §7.2): the bytes served so
    /// far, and the first of them ends the "waiting" show.
    pub(super) fn direct_served(&mut self, local_seq: u64, served_bytes: u64, now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(Vec::new());
        };
        if att.transfer_state != ATTACHMENT_READY {
            return Ok(Vec::new());
        }
        let Some(group_id) = self.row_group(local_seq)? else {
            return Ok(Vec::new());
        };
        let bytes = att.transferred_bytes.saturating_add(served_bytes).min(att.plain_size);
        self.store().chat_set_attachment_state(local_seq, ATTACHMENT_READY, bytes, 0, now)?;
        let mut events = Vec::new();
        if att.fail_code != 0 {
            events.extend(self.attachment_event(&att, ATTACHMENT_READY, bytes, 0)?);
        }
        let received_by = self.received_count(group_id, local_seq)?;
        events.push(ChatEvent::DirectState { group_id, local_seq, transferred_bytes: bytes, received_by });
        Ok(events)
    }

    /// A receiver said the file arrived (spec §7.2, ★3): its device is
    /// counted once, and the card reads as received. The event, only when
    /// the device was not counted before.
    pub(super) fn direct_note_received(&mut self, local_seq: u64, device_pk: &[u8; 32], now: u64) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if att.transfer_state != ATTACHMENT_READY || !self.store().chat_attachment_add_receiver(local_seq, device_pk, now)? {
            return Ok(None);
        }
        let Some(group_id) = self.row_group(local_seq)? else {
            return Ok(None);
        };
        self.store().chat_set_attachment_state(local_seq, ATTACHMENT_READY, att.plain_size, 0, now)?;
        let received_by = self.received_count(group_id, local_seq)?;
        Ok(Some(ChatEvent::DirectState { group_id, local_seq, transferred_bytes: att.plain_size, received_by }))
    }

    /// How many devices are recorded as having received `local_seq`.
    fn received_count(&self, group_id: [u8; 32], local_seq: u64) -> Result<u32, ChatError> {
        Ok(self.store().chat_attachment_received_counts(group_id)?.get(&local_seq).copied().unwrap_or(0))
    }

    /// Put "who received it" on the own file cards of a page (spec §7.2):
    /// `own` are the page's own rows. A failed count read leaves them at 0.
    pub(super) fn stamp_direct_counts<'a>(
        &self,
        group_id: [u8; 32],
        own: impl Iterator<Item = &'a u64>,
        views: &mut HashMap<u64, AttachmentView>,
    ) {
        let mut own = own.peekable();
        if own.peek().is_none() {
            return;
        }
        let counts = match self.store().chat_attachment_received_counts(group_id) {
            Ok(counts) => counts,
            Err(err) => {
                tracing::warn!(error = %err, "who received the page's files was not read");
                return;
            }
        };
        let member_count = u32::try_from(self.direct_member_count(group_id)).unwrap_or(u32::MAX);
        for local_seq in own {
            if let Some(view) = views.get_mut(local_seq) {
                view.received_by = counts.get(local_seq).copied().unwrap_or(0);
                view.member_count = member_count;
            }
        }
    }

    /// A pull stopped (spec §8). `true` when the relays are to fetch the
    /// row instead — its direct address is dropped, so the relay download
    /// takes it as an ordinary waiting row. Otherwise the row says why it
    /// waits or failed.
    pub(super) fn direct_stopped(
        &mut self,
        local_seq: u64,
        file_id: &str,
        stop: DirectStop,
        now: u64,
    ) -> Result<(bool, Vec<ChatEvent>), ChatError> {
        if !self.store().chat_get_attachment(local_seq)?.is_some_and(|att| att.file_id == file_id) {
            return Ok((false, Vec::new()));
        }
        let relay = stop != DirectStop::NotOffered && self.let_relays_finish(local_seq, now)?;
        let events = if relay {
            // The direct address is gone: the card moves even though the
            // wait code was already clear.
            self.store().chat_set_attachment_state(local_seq, ATTACHMENT_REMOTE, 0, 0, now)?;
            let att = self.store().chat_get_attachment(local_seq)?.ok_or(ChatError::Malformed)?;
            self.attachment_event(&att, ATTACHMENT_REMOTE, 0, 0)?.into_iter().collect()
        } else {
            match stop {
                DirectStop::NotOnLan => self.direct_wait(local_seq, ATTACHMENT_WAIT_SENDER, now)?.into_iter().collect(),
                DirectStop::SwitchedOff => self.direct_wait(local_seq, ATTACHMENT_WAIT_NOT_ON_LAN, now)?.into_iter().collect(),
                DirectStop::NotOffered => self.attachment_download_failed(local_seq, file_id, ATTACHMENT_FAIL_NOT_OFFERED)?,
                DirectStop::Corrupt => self.attachment_download_failed(local_seq, file_id, ATTACHMENT_FAIL_HASH)?,
            }
        };
        Ok((relay, events))
    }

    /// Hand the row to the relays, dropping its direct addresses, when
    /// they can fetch what is left: whether they can.
    fn let_relays_finish(&mut self, local_seq: u64, now: u64) -> Result<bool, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(false);
        };
        let Ok(mut meta) = AttachmentMeta::decode(att.meta.as_slice()) else {
            return Ok(false);
        };
        if !has_direct_location(&meta) {
            return Ok(false);
        }
        meta.locations.retain(|location| parse_p2p_location(location).is_none());
        // Nothing left to fetch from: a direct-only file never reached
        // the relays, whatever its size lets their download take.
        if meta.locations.is_empty() || !relay_fetchable(&meta) {
            return Ok(false);
        }
        self.store().chat_set_attachment_meta(local_seq, &meta.encode_to_vec(), now)?;
        Ok(true)
    }

    /// The user's retry of a direct row: a file to fetch goes back to
    /// waiting, a file this device sends back to its offer. None for a row
    /// that is neither waiting nor failed, or not a direct one at all.
    pub(super) fn direct_retry(&mut self, local_seq: u64, now: u64) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let direct = AttachmentMeta::decode(att.meta.as_slice()).is_ok_and(|meta| has_direct_location(&meta));
        if !direct || !matches!(att.transfer_state, ATTACHMENT_REMOTE | ATTACHMENT_FAILED) {
            return Ok(None);
        }
        let state = if row.sender_device_pk.is_none() { ATTACHMENT_UPLOADING } else { ATTACHMENT_REMOTE };
        self.store().chat_set_attachment_state(local_seq, state, 0, 0, now)?;
        self.attachment_event(&att, state, 0, 0)
    }
}
