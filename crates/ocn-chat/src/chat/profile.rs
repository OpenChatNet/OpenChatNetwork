//! Profile exchange and settings, stickers and media reads.
use super::*;
use super::send::{hex_preview};
use super::timeline::{attachment_row_view};

impl ChatCore {
    /// Profile traffic runs on DMs and on groups alike (V1.2 spec §6.1).
    /// A DM behaves exactly as before — a pending one included, the
    /// joiner's push must land before the notice flips the row. A row not
    /// written yet defers to the member count, like `is_dm`.
    fn profile_scope(&self, group_id: [u8; 32]) -> bool {
        match self.store().chat_get_conversation(group_id) {
            Ok(Some(row)) => row.kind == "dm" || (row.kind == "group" && !row.pending_peer),
            _ => self.is_dm(group_id),
        }
    }

    /// One `conversation_updated` per DM with `peer`: all that a stored
    /// profile or a local picture announces (spec §7).
    fn dm_events_for(&self, peer: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        Ok(self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .filter(|row| row.kind == "dm" && row.peer_user_id == Some(peer))
            .map(|row| ChatEvent::ConversationUpdated { group_id: row.group_id })
            .collect())
    }

    pub fn own_profile_row(&self) -> Result<Option<ChatProfileRow>, ChatError> {
        Ok(self.store().chat_get_profile(self.user_id())?)
    }

    /// The wire form of a stored profile: every push and reply is the
    /// whole current profile, never a delta (spec §4.1).
    fn profile_payload(row: &ChatProfileRow) -> ChatPayload {
        let avatar = row.avatar.clone().unwrap_or_default();
        let avatar_mime = row.avatar_mime.clone().unwrap_or_default();
        ChatPayload::profile(&row.nickname, &avatar, &avatar_mime, row.updated_at_ms)
    }

    /// Profile traffic (spec §4.2): a lost envelope is recovered by the
    /// pull, never retried.
    pub(super) fn queue_profile_payload(&mut self, group_id: [u8; 32], payload: &ChatPayload) {
        self.queue_payload(group_id, payload, "the peer's pull recovers it");
    }

    /// Push the own profile to one conversation (spec §4.1, V1.2 §6.1).
    /// False when it is not an established DM with a known peer or a live
    /// group, or when there is no profile to push; true when an envelope
    /// was queued for transport.
    pub(super) fn queue_profile_push(&mut self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        let Some(row) = self.store().chat_get_conversation(group_id)? else {
            return Ok(false);
        };
        let in_scope = match row.kind.as_str() {
            "dm" => !row.pending_peer && row.peer_user_id.is_some(),
            // A live group only (V1.2 spec §6.1): nothing is pushed to a
            // group this side left or was removed from.
            "group" => {
                self.store().chat_removed(group_id)?.unwrap_or(REMOVED_NO) == REMOVED_NO
                    && self.group_is_live(group_id)?
            }
            _ => false,
        };
        if !in_scope {
            return Ok(false);
        }
        let Some(own) = self.own_profile_row()? else {
            return Ok(false);
        };
        self.queue_profile_payload(group_id, &Self::profile_payload(&own));
        Ok(true)
    }

    /// Validate and store a received profile (spec §3.2). The key is the
    /// MLS-authenticated sender. A stamp that is not strictly newer than
    /// the stored one is a replay: no write, no event.
    pub(super) fn on_profile(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
        profile: &ProfileMessage,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        // Any failed check drops the whole message: no write, no event,
        // no reply (spec §3.2). The log carries neither the nickname nor
        // the picture bytes.
        let rejected = if !self.profile_scope(group_id) {
            Some("not a dm or a group")
        } else if profile.updated_at_ms == 0 {
            Some("zero stamp is reserved for the identity-card hint")
        } else if profile.updated_at_ms > self.now() + PROFILE_FUTURE_SLACK_MS {
            Some("stamp too far in the future")
        } else {
            check_picture(&profile.avatar_mime, &profile.avatar, RECEIVE_AVATAR_MAX_BYTES)
                .err()
                .map(|_| "unusable picture")
        };
        if let Some(reason) = rejected {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                user_id = %hex_preview(&sender),
                reason,
                "profile dropped"
            );
            return Ok(Vec::new());
        }
        let has_picture = !profile.avatar.is_empty();
        let row = ChatProfileRow {
            user_id: sender,
            nickname: clean_nickname(&profile.nickname),
            avatar: has_picture.then(|| profile.avatar.clone()),
            avatar_mime: has_picture.then(|| profile.avatar_mime.clone()),
            updated_at_ms: profile.updated_at_ms,
            received_at_ms: self.now(),
        };
        if !self.store().chat_put_profile_if_newer(&row)? {
            return Ok(Vec::new());
        }
        // A row written before this release may still lack its peer.
        if let Some(mut conv) = self.store().chat_get_conversation(group_id)? {
            if conv.peer_user_id.is_none() && conv.kind == "dm" {
                conv.peer_user_id = Some(sender);
                self.store().chat_upsert_conversation(&conv)?;
            }
        }
        // A profile heard in a group refreshes that group too (V1.2 spec
        // §6.1); the DMs with the sender refresh either way.
        let mut events = self.dm_events_for(sender)?;
        if matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group") {
            events.push(ChatEvent::GroupUpdated { group_id });
        }
        Ok(events)
    }

    /// Answer a pull (spec §4.3): only with a stamp strictly newer than
    /// what the peer holds.
    pub(super) fn on_profile_request(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
        request: &ProfileRequest,
    ) -> Result<(), ChatError> {
        if !self.profile_scope(group_id) {
            return Ok(());
        }
        // Cooldown (spec §4.3): a request inside 60 s of the last reply is
        // not answered; the peer asks again on its next run. Keyed by the
        // peer in a DM, by the group in a group (V1.2 spec §6.1): one
        // broadcast per group per minute, whoever asks.
        let now = self.now();
        let cooldown_key = if self.is_dm(group_id) { sender } else { group_id };
        if let Some(last) = self.profile_sync.last_reply_ms.get(&cooldown_key) {
            if now.saturating_sub(*last) < PROFILE_REPLY_COOLDOWN_MS {
                return Ok(());
            }
        }
        let Some(own) = self.own_profile_row()? else {
            return Ok(());
        };
        if own.updated_at_ms <= request.known_updated_at_ms {
            return Ok(());
        }
        self.profile_sync.last_reply_ms.insert(cooldown_key, now);
        self.queue_profile_payload(group_id, &Self::profile_payload(&own));
        Ok(())
    }

    /// The first inbound Chat from a peer this run asks for their profile
    /// (spec §4.3): in a DM or a live group, once per peer per run,
    /// carrying the stamp we hold.
    pub(super) fn maybe_queue_profile_request(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
    ) -> Result<(), ChatError> {
        if !self.profile_scope(group_id) {
            return Ok(());
        }
        if !self.profile_sync.asked.insert(sender) {
            return Ok(());
        }
        let known = self
            .store()
            .chat_get_profile(sender)?
            .map(|row| row.updated_at_ms)
            .unwrap_or(0);
        self.queue_profile_payload(group_id, &ChatPayload::profile_request(known));
        Ok(())
    }

    /// Replace the own nickname and picture (V1.1-B spec §7
    /// `set_own_profile`). Both are taken from this call alone: `None`
    /// clears. The stamp never moves backwards (spec §4.4). Returns one
    /// `conversation_updated` per established DM the profile was pushed to.
    pub fn set_own_profile(
        &mut self,
        now_ms: u64,
        nickname: Option<&str>,
        avatar: Option<(&[u8], &str)>,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        // Empty bytes mean "no picture", same as None.
        let avatar = avatar.filter(|(bytes, _)| !bytes.is_empty());
        if let Some((bytes, mime)) = avatar {
            check_picture(mime, bytes, OWN_AVATAR_MAX_BYTES)?;
        }
        let prev = self
            .own_profile_row()?
            .map(|row| row.updated_at_ms)
            .unwrap_or(0);
        let row = ChatProfileRow {
            user_id: self.user_id(),
            nickname: clean_nickname(nickname.unwrap_or_default()),
            avatar: avatar.map(|(bytes, _)| bytes.to_vec()),
            avatar_mime: avatar.map(|(_, mime)| mime.to_string()),
            updated_at_ms: now_ms.max(prev.saturating_add(1)),
            received_at_ms: now_ms,
        };
        self.store().chat_put_profile_if_newer(&row)?;
        let mut events = Vec::new();
        for conv in self.store().chat_list_conversations()? {
            if self.queue_profile_push(conv.group_id)? {
                events.push(ChatEvent::ConversationUpdated {
                    group_id: conv.group_id,
                });
            }
        }
        Ok(events)
    }

    /// Set or clear the picture this user chose for a contact (V1.1-B
    /// spec §7 `set_contact_avatar`). An unknown conversation, or one that
    /// is not a DM, is `NotFound`.
    pub fn set_local_avatar(
        &mut self,
        group_id: [u8; 32],
        avatar: Option<(&[u8], &str)>,
        now_ms: u64,
    ) -> Result<(), ChatError> {
        let Some(row) = self.store().chat_get_conversation(group_id)? else {
            return Err(ChatError::NotFound);
        };
        if row.kind != "dm" {
            return Err(ChatError::NotFound);
        }
        let avatar = avatar.filter(|(bytes, _)| !bytes.is_empty());
        if let Some((bytes, mime)) = avatar {
            check_picture(mime, bytes, OWN_AVATAR_MAX_BYTES)?;
        }
        self.store().chat_set_local_avatar(group_id, avatar, now_ms)?;
        Ok(())
    }

    /// Backfill `peer_user_id` on DM rows that predate the column, and
    /// drop display names that were only the default short id (V1.1-B
    /// spec §5.3). Rows whose MLS group is gone are skipped and retried
    /// at the next start; one transaction for everything that qualifies.
    pub fn migrate_conversation_peers(&mut self) -> Result<(), ChatError> {
        let own = self.user_id();
        let mut fills = Vec::new();
        for row in self.store().chat_list_conversations()? {
            if row.kind != "dm" || row.peer_user_id.is_some() {
                continue;
            }
            let Ok(members) = self.mls.members(row.group_id) else {
                continue;
            };
            let peers: Vec<[u8; 32]> = members
                .into_iter()
                .map(|member| member.user_id)
                .filter(|user_id| *user_id != own)
                .collect();
            if let [peer] = peers.as_slice() {
                fills.push((row.group_id, *peer));
            }
        }
        Ok(self.store().chat_backfill_conversation_peers(&fills)?)
    }

    /// One user's synced picture (V1.2 spec §7.3): the group timeline
    /// shows a sender's avatar by their id, not by a conversation row.
    /// None when nothing is synced for them.
    pub fn user_picture(&self, user_id: [u8; 32]) -> Result<Option<(Vec<u8>, String)>, ChatError> {
        let Some(profile) = self.store().chat_get_profile(user_id)? else {
            return Ok(None);
        };
        let Some((bytes, mime)) = profile.avatar.zip(profile.avatar_mime) else {
            return Ok(None);
        };
        Ok(Some((bytes, mime)))
    }

    /// Remark on the DM with `user_id`, else their synced nickname, else
    /// the short id (V1.2 spec §6.2).
    pub(super) fn user_display(&self, user_id: &[u8; 32]) -> Result<String, ChatError> {
        let remark = self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .find(|row| row.kind == "dm" && row.peer_user_id == Some(*user_id))
            .and_then(|row| row.display_name.filter(|name| !name.is_empty()));
        if let Some(remark) = remark {
            return Ok(remark);
        }
        if let Some(profile) = self.store().chat_get_profile(*user_id)? {
            if !profile.nickname.is_empty() {
                return Ok(profile.nickname);
            }
        }
        Ok(display_name_for(user_id))
    }

    /// When the user's picture last changed (the frontend's cache stamp);
    /// None = no picture synced.
    pub(super) fn user_avatar_stamp(&self, user_id: &[u8; 32]) -> Result<Option<u64>, ChatError> {
        Ok(self
            .store()
            .chat_get_profile(*user_id)?
            .filter(|p| p.avatar.is_some())
            .map(|p| p.updated_at_ms))
    }

    /// Collect a sticker (V1.3 spec §3.2): validated as the sticker it
    /// will be sent as, keyed by its digest. `false` means the digest was
    /// already in the library.
    pub fn sticker_add(
        &mut self,
        mime: &str,
        data: &[u8],
        width: u32,
        height: u32,
    ) -> Result<(i64, bool), ChatError> {
        media::check_media(&ChatMedia {
            kind: media_kind::STICKER,
            mime: mime.to_string(),
            data: data.to_vec(),
            width: Some(width),
            height: Some(height),
            duration_ms: None,
        })?;
        let digest = media::sticker_digest(data);
        Ok(self.store().sticker_add(&digest, mime, width, height, data, now_ms())?)
    }

    /// The library, oldest first.
    pub fn sticker_list(&self) -> Result<Vec<ChatStickerMeta>, ChatError> {
        Ok(self.store().sticker_list()?)
    }

    /// A sticker's bytes and mime, for the panel's tiles.
    pub fn sticker_data(&self, sticker_id: i64) -> Result<Option<(Vec<u8>, String)>, ChatError> {
        Ok(self.store().sticker_get(sticker_id)?.map(|row| (row.bytes, row.mime)))
    }

    /// Take a sticker out; false when it was already gone.
    pub fn sticker_remove(&self, sticker_id: i64) -> Result<bool, ChatError> {
        Ok(self.store().sticker_remove(sticker_id)?)
    }

    /// One media message's bytes and mime, for display and "save as". An
    /// attachment row answers its thumb (docs/15 §7.1 `media_data`): the
    /// page's ordinary picture loader shows it, whatever the transfer
    /// state. None on a row that carries neither.
    pub fn media_data(&self, local_seq: u64) -> Result<Option<(Vec<u8>, String)>, ChatError> {
        if let Some(media) = self.store().chat_get_media(local_seq)? {
            return Ok(Some((media.bytes, media.mime)));
        }
        let thumb = self
            .store()
            .chat_get_attachment(local_seq)?
            .and_then(|att| attachment_row_view(&att, self.now()))
            .and_then(|view| view.thumb.map(|thumb| (thumb, view.thumb_mime)));
        Ok(thumb)
    }

    /// The plain file of a READY original picture (docs/15 §7.1
    /// `attachment_data`): what the viewer opens. Any other row — a plain
    /// file, one still transferring, a row with no attachment — is None.
    /// `AttachmentFileGone` when the row says READY and the file is not
    /// on disk.
    pub fn attachment_original(&self, local_seq: u64) -> Result<Option<Vec<u8>>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if att.transfer_state != ATTACHMENT_READY {
            return Ok(None);
        }
        let Some(view) = attachment_row_view(&att, self.now()) else {
            return Ok(None);
        };
        if view.kind != crate::attachment::attachment_kind::ORIGINAL {
            return Ok(None);
        }
        let path = self
            .kept_file(&att.file_id)
            .ok_or(ChatError::AttachmentFileGone)?;
        std::fs::read(&path)
            .map(Some)
            .map_err(|_| ChatError::AttachmentFileGone)
    }

    /// The nickname our card signs: the own profile's, or none.
    pub(super) fn card_nickname(&self) -> Result<String, ChatError> {
        Ok(self
            .own_profile_row()?
            .map(|row| row.nickname)
            .unwrap_or_default())
    }

}
