//! Conversation rows: listing, deleting, and telling one DM per pair.
use super::*;

impl ChatCore {
    /// Whether a group is a DM, by its conversation row; a row that is
    /// not written yet defers to the member count.
    pub(super) fn is_dm(&self, group_id: [u8; 32]) -> bool {
        match self.store().chat_get_conversation(group_id) {
            Ok(Some(row)) => row.kind == "dm",
            _ => self
                .mls
                .members(group_id)
                .map(|members| members.len() <= 2)
                .unwrap_or(false),
        }
    }

    /// The established DM with `peer` (V1.2 spec §4.1/§4.2): `NotFound`
    /// when there is none.
    pub(super) fn established_dm_of(&self, peer: [u8; 32]) -> Result<[u8; 32], ChatError> {
        self.store()
            .chat_list_conversations()?
            .into_iter()
            .find(|row| row.kind == "dm" && !row.pending_peer && row.peer_user_id == Some(peer))
            .map(|row| row.group_id)
            .ok_or(ChatError::NotFound)
    }

    /// Every listed or hidden DM with `peer`, resolved through the
    /// recorded peer or, on old rows, the group's members.
    pub(super) fn other_dms_of(&self, peer: [u8; 32]) -> Vec<[u8; 32]> {
        self.store()
            .chat_list_conversations()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row.kind == "dm")
                    .filter(|row| row.peer_user_id == Some(peer) || self.dm_peer_of(row.group_id) == Some(peer))
                    .map(|row| row.group_id)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The groups among `group_ids` that have an established conversation
    /// row (spec 2026-11-28 §5.1): pending invites are skipped, unknown ids
    /// ignored, each group once, in the order given.
    fn established_targets(&self, group_ids: &[[u8; 32]]) -> Result<Vec<[u8; 32]>, ChatError> {
        let store = self.store();
        let mut targets = Vec::new();
        for group_id in group_ids {
            if targets.contains(group_id) {
                continue;
            }
            if let Some(row) = store.chat_get_conversation(*group_id)? {
                if !row.pending_peer {
                    targets.push(*group_id);
                }
            }
        }
        Ok(targets)
    }

    /// Clear the history of the named established conversations (spec §5.1):
    /// their stored messages and acks — and, on disk, their attachment
    /// files. Purely local: no
    /// envelope, no event. Answers how many conversations were touched and
    /// what went.
    pub fn clear_history(
        &self,
        group_ids: &[[u8; 32]],
    ) -> Result<(u32, ChatClearStats), ChatError> {
        let targets = self.established_targets(group_ids)?;
        self.forget_attachment_files(&targets)?;
        let stats = self.store().chat_clear_history(&targets)?;
        Ok((targets.len() as u32, stats))
    }

    /// Take the named established conversations off the chats list (spec
    /// §3.2): the history goes, the row stays with `hidden` set. The MLS
    /// group, the route and the contact stay; an inbound Chat puts the
    /// conversation back (the Chat arm of `receive_envelope_tracked`).
    /// A group row is never deleted (V1.2 R18): `restore_conversation_row`
    /// would relabel a two-member group "dm" when the next message came.
    /// A group this side is done with — removed, dissolved, left — takes
    /// its dead MLS state and invite row along.
    pub fn delete_conversations(
        &mut self,
        group_ids: &[[u8; 32]],
    ) -> Result<(u32, ChatClearStats), ChatError> {
        let targets = self.established_targets(group_ids)?;
        self.forget_attachment_files(&targets)?;
        let store = self.store();
        let stats = store.chat_clear_history(&targets)?;
        // Two steps, not one transaction (ruling P18): a crash in between
        // leaves a cleared conversation that is still listed.
        let mut flagged = 0u32;
        for group_id in &targets {
            if store.chat_set_hidden(*group_id, true)? {
                flagged += 1;
            }
        }
        let mut done: Vec<[u8; 32]> = Vec::new();
        for group_id in &targets {
            let is_group = matches!(store.chat_get_conversation(*group_id)?, Some(row) if row.kind == "group");
            if !is_group {
                continue;
            }
            let removed = store.chat_removed(*group_id)?.unwrap_or(REMOVED_NO) != REMOVED_NO;
            let active = matches!(
                self.mls.conversation_row(group_id).map_err(ChatError::Mls)?,
                Some(record) if record.status == MlsConversationStatus::Active
            );
            if removed || !active {
                done.push(*group_id);
            }
        }
        for group_id in &done {
            self.mls.forget_group(*group_id).map_err(ChatError::Mls)?;
            self.store().chat_delete_group_invite(*group_id)?;
        }
        Ok((flagged, stats))
    }

    /// The one other member of a two-member group; None for anything
    /// else, and for a group MLS does not know.
    pub(super) fn dm_peer_of(&self, group_id: [u8; 32]) -> Option<[u8; 32]> {
        let members = self.mls.members(group_id).ok()?;
        let own = self.user_id();
        let mut peers = members.into_iter().map(|member| member.user_id).filter(|user_id| *user_id != own);
        let peer = peers.next()?;
        peers.next().is_none().then_some(peer)
    }

    /// Delete a contact (2026-11-29), by person: every DM with the peer
    /// of `group_id` goes with its history, our pending invites to them,
    /// our application to them, their waiting request and their profile;
    /// a tombstone then drops what they send on the old chats
    /// (`apply_handled`) until a new invite is accepted on either side.
    /// Purely local: the peer is not told and keeps their side. Group
    /// chats with them are untouched. `NotFound` when `group_id` is no
    /// conversation, `NotADm` when it is a group.
    pub fn delete_contact(&mut self, group_id: [u8; 32]) -> Result<ContactDeleted, ChatError> {
        let store = self.store();
        // A row from before peers were recorded answers through MLS.
        let peer_of = |row: &ChatConversationRow| row.peer_user_id.or_else(|| self.dm_peer_of(row.group_id));
        let row = store.chat_get_conversation(group_id)?.ok_or(ChatError::NotFound)?;
        if row.kind != "dm" {
            return Err(ChatError::NotADm);
        }
        let Some(peer) = peer_of(&row) else {
            return Err(ChatError::NotFound);
        };
        let rows: Vec<ChatConversationRow> = store
            .chat_list_conversations()?
            .into_iter()
            .filter(|row| row.kind == "dm" && peer_of(row) == Some(peer))
            .collect();
        let groups: Vec<[u8; 32]> = rows.iter().map(|row| row.group_id).collect();
        self.forget_attachment_files(&groups)?;
        let stats = store.chat_clear_history(&groups)?;
        for row in &rows {
            if row.pending_peer {
                store.chat_discard_pending_invite(row.group_id)?;
            } else {
                store.chat_delete_conversation(row.group_id)?;
            }
        }
        // Their waiting request goes for good rather than declined: a
        // declined row would refuse their next Welcome (★2), and that
        // Welcome is how the link is rebuilt.
        for request in store.chat_list_invite_requests()? {
            if request.status == CHAT_INVITE_PENDING && request.inviter_user_id == peer {
                store.chat_delete_invite_request(request.sender_device_pk)?;
            }
        }
        store.chat_delete_profile(peer)?;
        // Last: a crash above leaves a half-deleted contact, not a contact
        // deleted on paper alone.
        store.chat_add_deleted_contact(peer, self.now())?;
        // Our application to them, if one waits, goes too (spec §7.7).
        // Collected after the last `store` use above, so the mutable
        // calls below do not overlap that borrow.
        let outgoing: Vec<[u8; 32]> = self
            .store()
            .chat_list_contact_requests()?
            .into_iter()
            .filter(|row| row.target_user_id == peer)
            .map(|row| row.target_device_pk)
            .collect();
        for target in outgoing {
            if let Err(err) = self.cancel_contact_request(target) {
                tracing::warn!(error = %err, "an application to the deleted contact stayed; its expiry takes it");
            }
        }
        Ok(ContactDeleted {
            conversations: rows.len() as u32,
            messages: stats.messages,
            bytes: stats.bytes,
        })
    }

    /// Whether the user deleted this contact and no new invite was
    /// accepted since (2026-11-29).
    /// Forget used-card records older than `CARD_MEMORY_MS`; answers how
    /// many went. Runs at start and before every add.
    pub fn purge_used_cards(&self, now_ms: u64) -> Result<u64, ChatError> {
        Ok(self.store().chat_purge_cards_before(now_ms.saturating_sub(CARD_MEMORY_MS))?)
    }

    pub fn is_deleted_contact(&self, user_id: [u8; 32]) -> Result<bool, ChatError> {
        Ok(self.store().chat_is_deleted_contact(user_id)?)
    }

    /// Make sure a group has a conversation row. Two callers: the joiner
    /// of a Welcome, who lists the new conversation from the moment it
    /// joins (M5.1), and the peer who joins after the user removed the
    /// invite (V1.1-A acceptance batch 1, spec §5). An existing row is
    /// left alone. A DM gets the peer's user id as its peer; anything
    /// else gets none. The kind follows the member count: two or fewer
    /// members are a DM, more are a group. Answers whether a row was
    /// written.
    pub(super) fn restore_conversation_row(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        if self.store().chat_get_conversation(group_id)?.is_some() {
            return Ok(false);
        }
        let members = self.mls.members(group_id).map_err(ChatError::Mls)?;
        let own = self.user_id();
        let peers: Vec<[u8; 32]> = members
            .iter()
            .map(|member| member.user_id)
            .filter(|user_id| *user_id != own)
            .collect();
        let peer = match peers.as_slice() {
            [peer] => Some(*peer),
            _ => None,
        };
        let kind = if members.len() <= 2 { "dm" } else { "group" };
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: kind.into(),
            // `display_name` is the user's remark only (V1.1-B spec §5.2);
            // the shown name is resolved from the peer's profile.
            display_name: None,
            note: None,
            pending_peer: false,
            created_at_ms: now_ms(),
            peer_user_id: peer,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        Ok(true)
    }

    /// One conversation per contact, for stores that predate the gate
    /// (2026-11-29): at open, each contact's listed DMs collapse to one.
    /// The keeper is the newest standing chat (a ticket inside its
    /// validity — what the gate answers to a repeat add); with none, the
    /// newest of the rest, so a newer invite replaces an expired chat
    /// (V1.1-C) and an older one gives way to the chat the peer answered.
    /// An invite past its TTL is never the keeper: it goes as the gate
    /// would send it. The other chats go off the list, the other invites go
    /// with their rows. Answers how many rows changed.
    pub(super) fn dedupe_dms(&mut self) -> Result<u32, ChatError> {
        let now_ms = now_ms();
        let invites = self.store().chat_list_pending_invites()?;
        let invite_age = |row: &ChatConversationRow| {
            let created_at_ms = invites
                .iter()
                .find(|invite| invite.group_id == row.group_id)
                .map(|invite| invite.created_at_ms)
                .unwrap_or(row.created_at_ms);
            now_ms.saturating_sub(created_at_ms) >= INVITE_TTL_MS
        };
        let mut by_peer: BTreeMap<[u8; 32], Vec<ChatConversationRow>> = BTreeMap::new();
        for row in self.store().chat_list_conversations()? {
            if row.kind == "dm" && !row.hidden {
                if let Some(peer) = row.peer_user_id {
                    by_peer.entry(peer).or_default().push(row);
                }
            }
        }
        let newest = |rows: Vec<&ChatConversationRow>| {
            rows.into_iter()
                .max_by_key(|row| (row.created_at_ms, row.group_id))
                .map(|row| row.group_id)
        };
        let mut changed = 0u32;
        for rows in by_peer.into_values() {
            if rows.len() < 2 {
                continue;
            }
            let candidates: Vec<&ChatConversationRow> = rows
                .iter()
                .filter(|row| !(row.pending_peer && invite_age(row)))
                .collect();
            let standing: Vec<&ChatConversationRow> = candidates
                .iter()
                .copied()
                .filter(|row| !row.pending_peer && !self.ticket_expired(row.group_id, now_ms))
                .collect();
            let keep = if !standing.is_empty() {
                newest(standing)
            } else {
                newest(candidates)
            }
            .expect("two rows name one to keep");
            for row in &rows {
                if row.group_id == keep {
                    continue;
                }
                if row.pending_peer {
                    self.store().chat_discard_pending_invite(row.group_id)?;
                } else {
                    self.store().chat_set_hidden(row.group_id, true)?;
                }
                changed += 1;
            }
        }
        Ok(changed)
    }

    /// The moment a DM with `peer` becomes the one (2026-11-29, final
    /// review): this contact's other DMs go off the list, and an invite
    /// of ours to them still waiting goes with its row — it would keep
    /// resending a second conversation. A failed write is logged by the
    /// caller: the chat stands.
    pub(super) fn supersede_other_dms(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        let peer = self
            .store()
            .chat_get_conversation(group_id)?
            .filter(|row| row.kind == "dm")
            .and_then(|row| row.peer_user_id);
        let Some(peer) = peer else {
            return Ok(());
        };
        for row in self.store().chat_list_conversations()? {
            if row.kind == "dm" && row.peer_user_id == Some(peer) && row.group_id != group_id {
                if row.pending_peer {
                    self.store().chat_discard_pending_invite(row.group_id)?;
                } else if !row.hidden {
                    self.store().chat_set_hidden(row.group_id, true)?;
                }
            }
        }
        Ok(())
    }

}
