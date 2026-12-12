//! What a group goes through after the join: proposals, removal, leaving, dissolving.
use super::*;
use super::send::{hex_preview};

impl ChatCore {
    /// V1.2 spec §4.6: the owner's Welcome on the DM. A pack that does not
    /// open is dropped with a log line (a spent or foreign package).
    pub fn on_group_welcome(
        &mut self,
        dm_group_id: [u8; 32],
        inviter: [u8; 32],
        welcome: &GroupWelcome,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let Ok((group_id, _epoch)) = self.mls.join_from_welcome_pack(&welcome.pack) else {
            // Expected traffic, not a fault (review M2): the owner's R20
            // re-Welcome arrives once a minute until our resend is acked,
            // and every replay after the join lands here.
            tracing::debug!(dm_group_id = %hex_preview(&dm_group_id), "group welcome did not open; dropped");
            return Ok(Vec::new());
        };
        // The pack's issuer must be the MLS-authenticated sender of the
        // Welcome: anything else is a group somebody else tried to put us in.
        match self.group_owner_user_id(group_id) {
            Ok(owner) if owner == inviter => {}
            _ => {
                tracing::warn!(group_id = %hex_preview(&group_id), "group welcome names another owner; the group is forgotten");
                if let Err(err) = self.mls.forget_group(group_id) {
                    tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "forgotten group stays in memory for this session");
                }
                return Ok(Vec::new());
            }
        }
        let now = self.now();
        let name = clean_group_name(&welcome.group_name).unwrap_or_else(|| display_name_for(&group_id));
        self.ensure_group_row(group_id, &name, now)?;
        if !self.store().chat_set_group_invite_status(group_id, GROUP_INVITE_JOINED)? {
            tracing::debug!(group_id = %hex_preview(&group_id), "joined a group with no invite row; status not written");
        }
        self.land_system_row(group_id, SYSTEM_EVENT_JOINED, self.user_id(), "", None, now)?;
        // The group learns this side at once, and this side asks for the
        // roster's profiles (V1.2 spec §6.1): push, then the ask.
        self.queue_profile_push(group_id)?;
        self.queue_profile_payload(group_id, &ChatPayload::profile_request(0));
        let mut events = vec![
            ChatEvent::GroupJoined { group_id },
            ChatEvent::GroupInviteChanged { dm_group_id, target_group_id: group_id },
        ];
        // The owner may already have committed again past our join (R17).
        events.extend(self.drain_after_advance(group_id)?);
        Ok(events)
    }

    /// V1.2 spec §5.1: a membership commit landed. Group rows only — a DM
    /// behaves as before (nothing to write). This side removed: the row
    /// says so and the events tell the shell to stop. Otherwise a system
    /// line per removed member (`left` when the commit covered the
    /// member's own signed Remove proposal — a leave, R26 — else
    /// `removed`, actor = the author), `member_joined` per joiner, and the
    /// owner rotates the route when somebody else removed somebody (Q2).
    pub(super) fn on_commit_applied(
        &mut self,
        group_id: [u8; 32],
        joined: Vec<ocn_core::mls::OcnMember>,
        removed: Vec<ocn_core::mls::OcnMember>,
        author: Option<ocn_core::mls::OcnMember>,
        left: &[ocn_core::mls::OcnMember],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group") {
            return Ok(Vec::new());
        }
        // R27: a leave waiting for its cover is already gone locally — ANY
        // commit here writes no system rows and emits no
        // `RemovedFromGroup`. If the commit did not cover us (the MLS row
        // is still Active: the epoch raced our proposal, or a covering
        // commit was rolled back), re-propose at the new epoch at once.
        if self.store().chat_removed(group_id)? == Some(REMOVED_LEAVING) {
            let covered = !matches!(
                self.mls.conversation_row(&group_id),
                Ok(Some(record)) if record.status == MlsConversationStatus::Active
            );
            if covered {
                self.leave_last_resend.remove(&group_id);
            } else {
                self.repropose_leave(group_id);
                self.leave_last_resend.insert(group_id, self.now());
            }
            return Ok(Vec::new());
        }
        let own = self.user_id();
        let now = self.now();
        if removed.iter().any(|m| m.user_id == own) {
            let dissolved = self.store().chat_removed(group_id)? == Some(REMOVED_DISSOLVED);
            if !dissolved {
                self.store().chat_set_removed(group_id, REMOVED_KICKED)?;
            }
            return Ok(vec![
                ChatEvent::RemovedFromGroup { group_id, dissolved },
                ChatEvent::GroupUpdated { group_id },
            ]);
        }
        let mut events = Vec::new();
        let mut lines = 0usize;
        for member in &removed {
            let is_leave = left.iter().any(|l| l.user_id == member.user_id);
            let event = if is_leave { SYSTEM_EVENT_LEFT } else { SYSTEM_EVENT_REMOVED };
            let actor = if is_leave {
                member.user_id
            } else {
                author.as_ref().map(|a| a.user_id).unwrap_or(member.user_id)
            };
            self.land_system_row(group_id, event, actor, "", None, now)?;
            lines += 1;
        }
        for member in &joined {
            self.land_system_row(group_id, SYSTEM_EVENT_MEMBER_JOINED, member.user_id, "", None, now)?;
            lines += 1;
        }
        if lines > 0 {
            events.push(ChatEvent::GroupUpdated { group_id });
        }
        let author_id = author.as_ref().map(|a| a.user_id);
        if !removed.is_empty() && author_id != Some(own) && self.anchors_route(group_id)? {
            if let Some(event) = self.rotate_route(group_id, now)? {
                events.push(event);
            }
        }
        Ok(events)
    }

    /// V1.2 spec §5.3: install the staged rotation. A failure is logged
    /// and dropped: the old route keeps working until `retire_old_route`,
    /// and the owner's tick re-sends the control.
    pub(super) fn on_group_control(&mut self, group_id: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        match self
            .mls
            .apply_group_control(group_id, &self.identity.device.public_key())
        {
            Ok(_) => Ok(vec![ChatEvent::RouteRotated { group_id }]),
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "group control not installed; the owner's tick resends it");
                Ok(Vec::new())
            }
        }
    }

    /// Install the staged rotation for this device and report it; None
    /// when it was refused (logged).
    fn install_control(&mut self, group_id: [u8; 32]) -> Option<ChatEvent> {
        match self
            .mls
            .apply_group_control(group_id, &self.identity.device.public_key())
        {
            Ok(_) => Some(ChatEvent::RouteRotated { group_id }),
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "group control not installed; the tick resends it");
                None
            }
        }
    }

    /// V1.2 spec §5.4: our commit lost; propose it again at the new epoch
    /// and finish what it started — a fresh control for a removal, the
    /// re-sealed Welcome for an add. A side with nothing pending only sees
    /// its stale `removed` flag go (Review Focus 2) — except a leaver
    /// (R27): the rollback rebuilt the pre-image with it still in the
    /// tree, so the leave proposal is re-sent at the new epoch and the
    /// `REMOVED_LEAVING` marker stays (the group is still not live).
    pub(super) fn on_rolled_back(&mut self, group_id: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        let is_group = matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group");
        let active = matches!(
            self.mls.conversation_row(&group_id).map_err(ChatError::Mls)?,
            Some(record) if record.status == MlsConversationStatus::Active
        );
        if is_group && active {
            match self.store().chat_removed(group_id)?.unwrap_or(0) {
                // R27: the rolled-back commit consumed the proposal that
                // would have covered us. Never touch the marker; propose
                // again at once (the tick's net then keeps it alive).
                REMOVED_LEAVING => {
                    self.repropose_leave(group_id);
                    self.leave_last_resend.insert(group_id, self.now());
                    return Ok(events);
                }
                flag if flag != 0 => {
                    self.store().chat_set_removed(group_id, REMOVED_NO)?;
                    events.push(ChatEvent::GroupUpdated { group_id });
                }
                _ => {}
            }
        }
        let signer = OcnSigner::new(&self.identity.device);
        let Some(commit) = self.mls.repropose_pending(&signer, group_id).map_err(ChatError::Mls)? else {
            return Ok(events);
        };
        self.pending_envelopes.push(commit);
        let packs = self
            .mls
            .take_pending_welcome_packs_with_hash(group_id)
            .map_err(ChatError::Mls)?;
        if !packs.is_empty() {
            let name = self
                .store()
                .chat_get_conversation(group_id)?
                .and_then(|row| row.display_name)
                .unwrap_or_else(|| display_name_for(&group_id));
            for (hash, pack) in packs {
                // The re-sealed Welcome replaces the one kept on the
                // request row (R20), then rides the requester's DM again.
                let Some(row) = self.store().chat_get_group_request(hash)? else {
                    tracing::warn!(group_id = %hex_preview(&group_id), "a re-sealed Welcome has no request to ride; dropped");
                    continue;
                };
                self.store()
                    .chat_put_group_request(&ChatGroupRequestRow { welcome_pack: pack.clone(), ..row })?;
                self.queue_group_welcome(row.dm_group_id, &pack, &name);
            }
            return Ok(events);
        }
        if self.mls.pending_route(group_id).map_err(ChatError::Mls)?.is_some() {
            let control = self
                .mls
                .group_control_envelope(&signer, &self.identity.root, group_id, self.now())
                .map_err(ChatError::Mls)?;
            self.pending_envelopes.push(control);
            events.extend(self.install_control(group_id));
        }
        Ok(events)
    }

    /// V1.2 spec §5.5 / R26: a member queued a Remove proposal on its own
    /// leaf — the owner covers it with a rotation; a non-owner just keeps
    /// the proposal queued for the covering commit. A group this side is
    /// no longer on (stale or replayed proposal), and a proposal for
    /// someone already gone or for the owner itself, is noise.
    pub(super) fn on_leave_proposal(
        &mut self,
        group_id: [u8; 32],
        leaver: [u8; 32],
        leaf: u32,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !self.group_is_live(group_id)? {
            return Ok(Vec::new());
        }
        if !self.anchors_route(group_id)? {
            return Ok(Vec::new());
        }
        match self.remove_member(group_id, leaver, self.now(), SYSTEM_EVENT_LEFT, true, Some(leaf)) {
            Ok(events) => Ok(events),
            Err(ChatError::NotFound | ChatError::CannotAddSelf) => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    }

    /// V1.2 spec §5.2: the owner removes every leaf of `member_user_id`
    /// and rotates the route in one go (Task 7 composes the MLS side).
    /// The command side writes its own `removed` line (spec §5.1) and
    /// forgets the member's answered join requests. The commit and the
    /// control wait in the queue; the commit stays "pending" (R5) until a
    /// relay takes it.
    pub fn kick_member(
        &mut self,
        group_id: [u8; 32],
        member_user_id: [u8; 32],
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.remove_member(group_id, member_user_id, now, SYSTEM_EVENT_REMOVED, false, None)
    }

    /// The one removal command over both shapes: an owner kick (`removed`,
    /// the commit carries the owner's own Remove proposals) and the owner
    /// covering a leave (`left`, R26 — the commit covers the leaver's own
    /// signed proposal, nothing of our own, so it does not outrank it and
    /// read as a kick). An explicit `leaf` covers ONLY that leaf — the
    /// proposal is signed on one leaf, and a multi-leaf user must not have
    /// its other devices dragged out with it. With `None` every leaf of
    /// `member_user_id` goes. The roster check runs BEFORE the MLS call:
    /// the covering commit consumes the whole proposal store, so with two
    /// leavers close together the second one is already gone and must be a
    /// no-op, not a failed rotation.
    fn remove_member(
        &mut self,
        group_id: [u8; 32],
        member_user_id: [u8; 32],
        now: u64,
        event: u8,
        covering: bool,
        leaf: Option<u32>,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        if member_user_id == self.user_id() {
            return Err(ChatError::CannotAddSelf);
        }
        let victims: Vec<u32> = match leaf {
            Some(leaf) => {
                // The proposal names one leaf; if that leaf is no longer in
                // the roster (its proposal was already consumed by an
                // earlier covering commit) there is nothing to do.
                if !self.group_members(group_id)?.iter().any(|m| m.leaf_index == leaf) {
                    return Err(ChatError::NotFound);
                }
                vec![leaf]
            }
            None => self
                .group_members(group_id)?
                .into_iter()
                .filter(|m| m.user_id == member_user_id)
                .map(|m| m.leaf_index)
                .collect(),
        };
        if victims.is_empty() {
            return Err(ChatError::NotFound);
        }
        let signer = OcnSigner::new(&self.identity.device);
        let out = if covering {
            self.mls
                .kick_and_rotate_covering(&signer, &self.identity.root, group_id, &victims, rand::random(), now)
        } else {
            self.mls
                .kick_and_rotate(&signer, &self.identity.root, group_id, &victims, rand::random(), now)
        }
        .map_err(ChatError::Mls)?;
        if let Some(commit) = out.commit_envelope {
            self.pending_envelopes.push(commit);
        }
        self.pending_envelopes.push(out.control_envelope);
        self.store().chat_delete_group_requests_of(group_id, member_user_id)?;
        let actor = if event == SYSTEM_EVENT_LEFT { member_user_id } else { self.user_id() };
        self.land_system_row(group_id, event, actor, "", None, now)?;
        Ok(vec![
            ChatEvent::RouteRotated { group_id },
            ChatEvent::GroupUpdated { group_id },
        ])
    }

    /// V1.2 spec §5.5, rulings R26 + R27: leave by signing a Remove
    /// proposal on our own leaf — OpenMLS refuses a commit that removes
    /// its author, so the OWNER covers the proposal with a commit and the
    /// group's roster drops us only once the owner has been online to do
    /// it. One proposal on the group route, no rotation. Locally the MLS
    /// row STAYS Active (a member that remains in the tree is still
    /// cryptographically a member — the pump keeps following the route so
    /// the covering commit lands), the history and the listing go, our
    /// invite row goes, and `removed` moves to `REMOVED_LEAVING`: every
    /// command refuses from here, inbound group traffic is dropped, and
    /// the safety net below re-proposes if the proposal went stale. When
    /// the covering commit lands, the row goes Inactive and this side is
    /// done (no rows, no `RemovedFromGroup` — the group was already gone).
    pub fn leave_group(&mut self, group_id: [u8; 32], _now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        if self.anchors_route(group_id)? {
            return Err(ChatError::OwnerCannotLeave);
        }
        let signer = OcnSigner::new(&self.identity.device);
        let proposal = self.mls.leave_proposal(&signer, group_id).map_err(ChatError::Mls)?;
        self.pending_envelopes.push(proposal);
        // The safety net starts counting from this proposal, not from 0.
        self.leave_last_resend.insert(group_id, self.now());
        self.store().chat_set_removed(group_id, REMOVED_LEAVING)?;
        self.forget_attachment_files(std::slice::from_ref(&group_id))?;
        self.store().chat_clear_history(std::slice::from_ref(&group_id))?;
        self.store().chat_set_hidden(group_id, true)?;
        self.store().chat_delete_group_invite(group_id)?;
        Ok(vec![ChatEvent::GroupLeft { group_id }])
    }

    /// V1.2 spec §5.6: the owner dissolves. The notice (an application
    /// message, 600s TTL) goes first so online members read `dissolved`
    /// before the removal commit takes them out; then everyone else is
    /// removed with a rotation, and the owner's own side is dropped —
    /// history, listing. A group that already emptied out (everyone left
    /// or was covered) skips the notice and the removal: there is nobody to
    /// notify, only the teardown runs. The row stays hidden with
    /// `removed = DISSOLVED`, so nothing can be commanded on it again.
    ///
    /// The MLS state is NOT dropped here (final-review fix 3): the removal
    /// commit rides the R5 pending-commit path and the row that holds it
    /// must outlive the submit. `maintain_routes` re-sends the commit every
    /// tick; the acceptance path forgets the group once a relay took it.
    pub fn dissolve_group(&mut self, group_id: [u8; 32], now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        let own = self.user_id();
        let victims: Vec<u32> = self
            .group_members(group_id)?
            .into_iter()
            .filter(|m| m.user_id != own)
            .map(|m| m.leaf_index)
            .collect();
        if victims.is_empty() {
            // The owner is alone (everyone else left or was covered): there
            // is nobody to notify, nothing to remove, so no commit to wait
            // for — tear the local side down to the end.
            self.tear_down_dissolved(group_id)?;
            self.finish_dissolve(group_id)?;
            return Ok(vec![ChatEvent::GroupLeft { group_id }]);
        }
        self.queue_payload(
            group_id,
            &ChatPayload::group_meta("", now, true),
            "a dissolve notice is lost on the wire; the removal commit still tells the members",
        );
        let signer = OcnSigner::new(&self.identity.device);
        let out = self
            .mls
            .kick_and_rotate(&signer, &self.identity.root, group_id, &victims, rand::random(), now)
            .map_err(ChatError::Mls)?;
        if let Some(commit) = out.commit_envelope {
            self.pending_envelopes.push(commit);
        }
        self.pending_envelopes.push(out.control_envelope);
        self.tear_down_dissolved(group_id)?;
        Ok(vec![ChatEvent::GroupLeft { group_id }])
    }

    /// The owner side of a dissolve (spec §5.6): `removed = DISSOLVED`, the
    /// `dissolve_pending` marker, the history and the listing gone, the
    /// invite row gone. The row stays hidden so nothing can be commanded
    /// on it. The MLS state stays until [`ChatCore::finish_dissolve`].
    fn tear_down_dissolved(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        self.forget_attachment_files(std::slice::from_ref(&group_id))?;
        self.store().chat_set_removed(group_id, REMOVED_DISSOLVED)?;
        self.store().chat_set_dissolve_pending(group_id, true)?;
        let store = self.store();
        store.chat_clear_history(std::slice::from_ref(&group_id))?;
        store.chat_set_hidden(group_id, true)?;
        store.chat_delete_group_invite(group_id)?;
        Ok(())
    }

    /// Fix 3, the second half of the owner's teardown: forget the MLS state
    /// once no commit of ours is waiting for a relay. While one is, this is
    /// a no-op — the tick keeps re-sending it, the acceptance path comes
    /// back here. Idempotent, so a crash between the acceptance and this
    /// call is healed by the next tick (the marker outlives the process).
    pub(super) fn finish_dissolve(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        if self.mls.pending_commit(group_id).map_err(ChatError::Mls)?.is_some() {
            return Ok(());
        }
        self.mls.forget_group(group_id).map_err(ChatError::Mls)?;
        self.store().chat_set_dissolve_pending(group_id, false)?;
        Ok(())
    }

    /// V1.2 spec §5.7: the owner renames. Local first, then the group
    /// hears (a `GroupMeta` application message — never retried), and the
    /// `renamed` line records what it was.
    pub fn rename_group(&mut self, group_id: [u8; 32], name: &str, now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        let name = clean_group_name(name).ok_or(ChatError::InvalidGroupName)?;
        let from = self
            .store()
            .chat_group_meta(group_id)?
            .and_then(|(name, _)| name)
            .unwrap_or_default();
        self.store().chat_set_group_meta(group_id, &name, now)?;
        self.queue_payload(
            group_id,
            &ChatPayload::group_meta(&name, now, false),
            "a rename is lost on the wire; nothing retries it",
        );
        self.land_system_row(group_id, SYSTEM_EVENT_RENAMED, self.user_id(), &from, Some(name.as_str()), now)?;
        Ok(vec![ChatEvent::GroupUpdated { group_id }])
    }

    /// V1.2 spec §5.7 / §5.6, the receiving side: only the owner's meta
    /// counts, and only a stamp newer than the last one and no further
    /// than a day ahead. A dissolve sets `removed = 2` at once (R16);
    /// a rename writes the name and the `renamed` line. Everything else
    /// is dropped silently.
    pub(super) fn on_group_meta(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
        meta: &GroupMeta,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group") {
            return Ok(Vec::new());
        }
        if self.group_owner_user_id(group_id).ok() != Some(sender) {
            tracing::debug!(group_id = %hex_preview(&group_id), "group meta from a non-owner dropped");
            return Ok(Vec::new());
        }
        let now = self.now();
        if meta.updated_at_ms <= self.store().chat_group_meta(group_id)?.map_or(0, |(_, stamp)| stamp)
            || meta.updated_at_ms > now.saturating_add(META_FUTURE_SLACK_MS)
        {
            tracing::debug!(group_id = %hex_preview(&group_id), stamp = meta.updated_at_ms, "group meta with a stale or future stamp dropped");
            return Ok(Vec::new());
        }
        if meta.dissolved {
            self.store().chat_set_removed(group_id, REMOVED_DISSOLVED)?;
            // The stamp moves (it orders later metas), but the member keeps
            // the group's name: the row stays for the history and the shell
            // still renders its title.
            let keep = self
                .store()
                .chat_group_meta(group_id)?
                .and_then(|(name, _)| name)
                .unwrap_or_default();
            self.store().chat_set_group_meta(group_id, &keep, meta.updated_at_ms)?;
            self.land_system_row(group_id, SYSTEM_EVENT_DISSOLVED, sender, "", None, now)?;
            return Ok(vec![
                ChatEvent::RemovedFromGroup { group_id, dissolved: true },
                ChatEvent::GroupUpdated { group_id },
            ]);
        }
        let Some(name) = clean_group_name(&meta.name) else {
            return Ok(Vec::new());
        };
        // Defensive: a group this side already tore down (the dissolve
        // notice landed) takes no further metas — the removal commit is the
        // only thing left to hear. Unreachable from a legitimate owner (its
        // own `send_row` refuses a torn-down group).
        if self.store().chat_removed(group_id)?.unwrap_or(REMOVED_NO) != REMOVED_NO {
            tracing::debug!(group_id = %hex_preview(&group_id), "group meta for a torn-down group dropped");
            return Ok(Vec::new());
        }
        let from = self
            .store()
            .chat_group_meta(group_id)?
            .and_then(|(name, _)| name)
            .unwrap_or_default();
        self.store().chat_set_group_meta(group_id, &name, meta.updated_at_ms)?;
        self.land_system_row(group_id, SYSTEM_EVENT_RENAMED, sender, &from, Some(name.as_str()), now)?;
        Ok(vec![ChatEvent::GroupUpdated { group_id }])
    }

    /// R27 safety net: the leave proposal again. A proposal that reaches
    /// the owner after the epoch moved is `Ignored` there; the re-proposal
    /// at the current epoch is what gets covered. Failures are logged:
    /// the next window tries again.
    pub(super) fn repropose_leave(&mut self, group_id: [u8; 32]) {
        let signer = OcnSigner::new(&self.identity.device);
        match self.mls.leave_proposal(&signer, group_id) {
            Ok(proposal) => {
                self.pending_envelopes.push(proposal);
                tracing::debug!(group_id = %hex_preview(&group_id), "the leave proposal was re-sent (R27)");
            }
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the leave proposal was not re-sent; retried on the next window");
            }
        }
    }

    /// R5: our commit no relay confirmed yet goes out again.
    pub(super) fn resend_pending_commit(&mut self, group_id: [u8; 32]) {
        match self.mls.pending_commit(group_id) {
            Ok(Some(commit)) => self.pending_envelopes.push(commit),
            Ok(None) => {}
            Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the pending commit was not re-sent this tick"),
        }
    }

    /// Rebuild the welcome envelope for a pending invite (spec M5.2 §2.5)
    /// using the invitee's stored `invite_submit` ticket.
    pub fn rebuild_welcome_envelope(
        &self,
        row: &ChatPendingInviteRow,
        now_ms: u64,
    ) -> Result<MessageEnvelope, ChatError> {
        let ticket = GroupAdmissionTicket::decode(row.invite_ticket.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: row.invite_route_id.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: self.mls.epoch(row.group_id).unwrap_or(0),
            message_type: MessageType::MlsWelcome as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: row.mls_payload.clone(),
            sender_card: row.sender_card.clone(),
        };
        Ok(ocn_core::envelope::build_envelope(&self.identity.device, &body, ticket))
    }

    /// Scan a group invite QR: open the card, external-join via the exported
    /// GroupInfo, and return the commit envelope the caller must broadcast to
    /// the existing members plus the joined group id.
    pub fn join_group_from_qr(
        &mut self,
        card_bytes: &[u8],
    ) -> Result<(MessageEnvelope, [u8; 32]), ChatError> {
        let (group_info, ticket) = crate::card::open_group_invite_card(card_bytes)?;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        let envelope = self
            .mls
            .external_join(&signer, &credential, &group_info, &ticket)
            .map_err(ChatError::Mls)?;
        // external_join returns only the envelope; recover the group id from
        // the freshly landed conversation row via the route the ticket set.
        let body = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let route: [u8; 32] = body
            .route_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)?;
        let group_id: [u8; 32] = self
            .store()
            .mls_list_conversations()?
            .into_iter()
            .find(|r| r.route_id.as_slice() == route.as_slice())
            .and_then(|r| r.group_id.try_into().ok())
            .ok_or(ChatError::Malformed)?;
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: "group".into(),
            display_name: None,
            note: None,
            pending_peer: false,
            created_at_ms: now_ms(),
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        Ok((envelope, group_id))
    }
}
