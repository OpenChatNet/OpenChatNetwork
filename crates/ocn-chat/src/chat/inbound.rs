//! Receiving an envelope and landing what it carries.
use super::*;
use super::send::{hex_preview, envelope_msg_id};

impl ChatCore {
    /// What an inbound Chat and the peer's "invite accepted" notice share
    /// (2026-11-29): the row lands at R4 with the MLS-authenticated peer
    /// device key, the conversation row comes back if it was removed, the
    /// pending flag goes, a hidden conversation is listed again (and, for
    /// a DM, the contact's other chats leave the list in its place), the
    /// auto-ack is queued, and the peer is asked for its profile (and
    /// for tickets). A media message passes its bytes and lands through
    /// chat_insert_inbound_media. An attachment passes its meta and lands through
    /// chat_insert_inbound_attachment. Answers the row's seq.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn land_inbound(
        &mut self,
        group_id: [u8; 32],
        envelope: &MessageEnvelope,
        body: &[u8],
        kind: u8,
        auth_sender_pk: [u8; 32],
        peer_user_id: [u8; 32],
        landed: Landed<'_>,
    ) -> Result<u64, ChatError> {
        // A peer who joins after their invite was removed has no
        // conversation row any more (spec §5): bring one back before the
        // message lands.
        let row_was_missing = self.restore_conversation_row(group_id)?;
        let inbound_seq = match landed {
            Landed::Media(media) => self.store().chat_insert_inbound_media(
                group_id,
                envelope_msg_id(envelope)?,
                media,
                &auth_sender_pk,
                now_ms(),
            )?,
            Landed::Attachment { file_id, meta } => self.store().chat_insert_inbound_attachment(
                group_id,
                envelope_msg_id(envelope)?,
                &file_id,
                &meta.encode_to_vec(),
                meta.plain_size,
                &auth_sender_pk,
                now_ms(),
            )?,
            Landed::Plain => self.store().chat_insert_inbound_of_kind(
                group_id,
                envelope_msg_id(envelope)?,
                body,
                kind,
                &auth_sender_pk,
                now_ms(),
            )?,
        };
        // The MLS-authenticated sender, for the timeline's name row
        // (V1.2 spec §6.2). Rows the column predates keep NULL.
        self.store().chat_set_row_sender_user_id(inbound_seq, peer_user_id)?;
        self.clear_pending_peer(group_id)?;
        // The peer accepted an invite whose row was gone (replaced after
        // its TTL, or refused as a repeat by the gate): that chat is the
        // one now (2026-11-29, final review).
        if row_was_missing && kind == CHAT_ROW_KIND_INVITE_ACCEPTED {
            self.supersede_other_dms(group_id)?;
        }
        // A conversation the user took off the chats list comes back with
        // the message (spec 2026-11-28 §5.2). An Ack or a Profile does not
        // bring it back, and nothing here touches the ticket: a removed
        // conversation that is expired comes back expired (spec §5.4).
        // One conversation per contact (2026-11-29): the chat the contact
        // writes on is the one — a hidden DM of theirs that gets a message
        // is listed, and their other DMs go off the list in its place. A
        // message is never left on a chat that is not listed.
        if self
            .store()
            .chat_get_conversation(group_id)?
            .is_some_and(|row| row.hidden)
        {
            self.store().chat_set_hidden(group_id, false)?;
            if let Err(err) = self.supersede_other_dms(group_id) {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "the contact's other chats stayed on the list"
                );
            }
        }
        // Auto-ack (spec Ruling 5): persisting the message IS the
        // delivery; queue an ack envelope for transport. A group does
        // not ack (V1.2 spec §6.3): 100 members would make 100 envelopes
        // per message, for a bubble that never shows a tick there.
        if self.is_dm(group_id) {
            let ack_payload = ChatPayload::ack(
                envelope_msg_id(envelope)?,
                self.identity.device.public_key(),
            )
            .encode();
            match self.group_route_ticket(group_id) {
                Ok(ticket) => {
                    let signer = OcnSigner::new(&self.identity.device);
                    let ack_env = self
                        .mls
                        .send_envelope(&signer, group_id, &ack_payload, &ticket, None)
                        .map_err(ChatError::Mls)?;
                    self.pending_envelopes.push(ack_env);
                }
                // A member whose ticket ran out cannot ack (V1.1-C spec §7);
                // the row itself landed above. Debug: it repeats for every
                // message while the ticket is expired.
                Err(err) => tracing::debug!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "ack not queued"
                ),
            }
        }
        // First Chat from this peer this run: pull their profile (V1.1-B
        // spec §4.3). Queued after the ack, so the wire order is push (on
        // the pending flip), ack, request.
        self.maybe_queue_profile_request(group_id, peer_user_id)?;
        // A member inside the renewal window asks the issuer now (V1.1-C
        // spec §5.3), at most once every five minutes.
        self.maybe_queue_ticket_renew_request(group_id, peer_user_id)?;
        Ok(inbound_seq)
    }

    /// Receive path: MLS handling, ChatPayload dispatch, auto-ack on chat
    /// messages, ack counting on delivery acks. Garbage application payloads
    /// are dropped silently (Ok with no events) — attacker input must not
    /// error the receive loop.
    pub fn receive_envelope(
        &mut self,
        envelope: &MessageEnvelope,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        Ok(self.receive_envelope_tracked(envelope)?.0)
    }

    /// The receive path with the MLS outcome kept: `Some(err)` is an
    /// envelope MLS dropped — its dedup id is un-burned, so gap recovery
    /// must hold the cursor (see resolve_gap).
    fn receive_envelope_detailed(
        &mut self,
        envelope: &MessageEnvelope,
    ) -> Result<(Vec<ChatEvent>, Option<ServiceError>), ChatError> {
        // Sender device key: the envelope body's sender_device_id, checked
        // by MLS against the group's leaf credentials in handle_envelope.
        // Envelope bytes are attacker-controlled input — any decode or
        // shape failure here drops the envelope instead of erroring the
        // receive loop (same posture as the MLS-layer drops below).
        let Ok(body) = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) else {
            return Ok((Vec::new(), None));
        };
        let Ok(sender_pk) = <[u8; 32]>::try_from(body.sender_device_id.as_slice()) else {
            return Ok((Vec::new(), None));
        };
        // Loopback echo: relays push every envelope to all push subscribers,
        // including our own submits. Our own envelopes carry no new
        // information (we wrote the outbound row at send time) — drop them.
        if sender_pk == self.identity.device.public_key() {
            return Ok((Vec::new(), None));
        }
        // An application to us (spec 2026-11-29 §7.3): rides our permanent
        // invite route under a wildcard ticket, like a Welcome, but there
        // is no group yet — caught before MLS, whatever the invite policy.
        if body.message_type == MessageType::ContactRequest as i32
            && body.route_id == self.identity.invite_route_id
        {
            let events = self
                .land_contact_request(envelope, &body, sender_pk)?
                .into_iter()
                .collect();
            return Ok((events, None));
        }
        // The answer to our application (spec 2026-11-29 §7.6): a Welcome
        // on our invite route from a device we applied to. We already said
        // yes by applying, so it joins whatever the invite policy says —
        // the same MLS dispatch a Welcome always gets, caught before the
        // Manual block. Signature checked first, like every request.
        if body.message_type == MessageType::MlsWelcome as i32
            && body.route_id == self.identity.invite_route_id
            && self.store().chat_get_contact_request(sender_pk)?.is_some()
        {
            if verify_envelope(envelope, &sender_pk).is_err() {
                return Ok((Vec::new(), None));
            }
            let handled = match self.mls.handle_envelope(envelope, &sender_pk) {
                Ok(handled) => handled,
                Err(err) => return Ok((Vec::new(), Some(err))),
            };
            let events = self.apply_handled(handled, envelope, &sender_pk)?;
            if events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })) {
                // Answered. The package is spent inside MLS already; only
                // the row remains to go.
                self.forget_contact_request(sender_pk)?;
                // Their application to us, if one still waits, is answered
                // by this join too (sequential D6, spec §13): left pending,
                // an accept would make a second group and hide this one.
                if let Err(err) = self.mark_application_answered(sender_pk) {
                    tracing::warn!(error = %err, "an application the join answered stayed pending; accepting it would make a second group");
                }
            }
            return Ok((events, None));
        }
        // A Welcome on OUR invite route is somebody asking to add us (spec
        // 2026-11-29 §4): under the product default it waits for a
        // decision instead of joining. Caught before MLS, so its dedup id
        // stays unspent — a resend is recognised by its payload hash, not
        // by a replayed envelope id. The envelope must carry its claimed
        // sender's device signature: MLS only checks it after a join, and
        // a request row must not trust a sender the envelope does not
        // prove (Review Focus #4).
        if self.invite_policy == InvitePolicy::Manual
            && body.message_type == MessageType::MlsWelcome as i32
            && body.route_id == self.identity.invite_route_id
        {
            // Not the claimed sender's signature: pre-MLS garbage, dropped
            // exactly like the undecodable bodies above — silently, the
            // dedup id left alone.
            if verify_envelope(envelope, &sender_pk).is_err() {
                return Ok((Vec::new(), None));
            }
            if let Some((events, mls_failed)) = self.break_cross_invite(envelope, &body, sender_pk)? {
                return Ok((events, mls_failed));
            }
            return Ok((self.land_invite_request(envelope, &body, sender_pk)?, None));
        }
        // MLS-layer failures on inbound envelopes (garbage ciphertext,
        // validation failures) are dropped: the receive loop must survive
        // attacker input (ledgered ruling; store/ChatCore errors still
        // propagate). Only the dispatch's own error maps to that outcome —
        // an error raised after a successful dispatch (store, ChatCore)
        // keeps propagating: the dedup id is spent by then.
        let handled = match self.mls.handle_envelope(envelope, &sender_pk) {
            Ok(handled) => handled,
            Err(err) => return Ok((Vec::new(), Some(err))),
        };
        Ok((self.apply_handled(handled, envelope, &sender_pk)?, None))
    }

    /// Receive path with an MLS-failure signal (spec M5.3 R9): the bool is
    /// true when MLS processing of this envelope FAILED — handle_envelope
    /// returned Err and un-burned the envelope's dedup id, so the envelope
    /// stays replayable. The public path drops such envelopes silently
    /// (receive-loop posture); gap recovery must know, because advancing
    /// the sync cursor past a failed envelope would burn it for good.
    /// Pre-MLS garbage (undecodable body, short device id), loopback
    /// echoes, intercepted invite requests, and dropped or duplicate
    /// applications report false: they will never succeed on retry.
    pub(crate) fn receive_envelope_tracked(
        &mut self,
        envelope: &MessageEnvelope,
    ) -> Result<(Vec<ChatEvent>, bool), ChatError> {
        let (events, mls_failed) = self.receive_envelope_detailed(envelope)?;
        Ok((events, mls_failed.is_some()))
    }

    /// The MLS dispatch after the preamble: every envelope type, and the
    /// Welcome when it is not intercepted. The only code that feeds MLS an
    /// inbound envelope — accept_invite calls it with a stored Welcome,
    /// past the interceptor. The live receive path dispatches directly in
    /// receive_envelope_detailed, so only the dispatch's own error maps to
    /// the MLS-drop outcome.
    pub(super) fn apply_envelope(
        &mut self,
        envelope: &MessageEnvelope,
        sender_pk: &[u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let handled = self
            .mls
            .handle_envelope(envelope, sender_pk)
            .map_err(ChatError::Mls)?;
        self.apply_handled(handled, envelope, sender_pk)
    }

    /// What a handled MLS dispatch turns into: the payload arms. An error
    /// here is raised after a successful dispatch — the envelope's dedup id
    /// is already spent, so it propagates as `Err` and must never be read
    /// as an MLS drop.
    pub(super) fn apply_handled(
        &mut self,
        handled: Handled,
        envelope: &MessageEnvelope,
        sender_pk: &[u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        match handled {
            Handled::Delivered { group_id, message } => {
                self.land_delivered(group_id, envelope, message, sender_pk)
            }
            Handled::JoinCompleted { group_id, .. } => {
                let mut events = vec![self.finish_join(group_id)];
                events.extend(self.drain_after_advance(group_id)?);
                Ok(events)
            }
            // V1.2 spec §5.1: membership moved under us.
            Handled::CommitApplied { group_id, joined, removed, author, left, .. } => {
                let mut events = self.on_commit_applied(group_id, joined, removed, author, &left)?;
                events.extend(self.drain_after_advance(group_id)?);
                Ok(events)
            }
            // V1.2 spec §5.4: our own commit lost the arbitration.
            Handled::RolledBack { group_id, .. } => {
                let mut events = self.on_rolled_back(group_id)?;
                events.extend(self.drain_after_advance(group_id)?);
                Ok(events)
            }
            // V1.2 spec §5.5 / R26: a member queued a Remove proposal on its
            // own leaf — the MLS way of leaving; only the owner covers it.
            Handled::ProposalQueued { group_id, proposer, removes_self: true } => {
                self.on_leave_proposal(group_id, proposer.user_id, proposer.leaf_index)
            }
            Handled::ProposalQueued { removes_self: false, .. } => Ok(Vec::new()),
            // V1.2 spec §5.3: the rotation's control, staged for us.
            Handled::GroupControl { group_id, .. } => self.on_group_control(group_id),
            Handled::Buffered | Handled::Ignored => Ok(Vec::new()),
        }
    }

    /// What a handled MLS dispatch turns into: the payload arms. An error
    /// here is raised after a successful dispatch — the envelope's dedup id
    /// is already spent, so it propagates as `Err` and must never be read
    /// as an MLS drop. Shared by the live receive path and the replay
    /// after an epoch advance (R17).
    pub(super) fn land_delivered(
        &mut self,
        group_id: [u8; 32],
        envelope: &MessageEnvelope,
        message: DeliveredMessage,
        sender_pk: &[u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        // Bind outer envelope sender to the MLS-authenticated leaf credential:
        // prevents a malicious relay from re-wrapping authentic MLS ciphertext
        // under a forged outer sender_device_id to spoof message/ack attribution.
        let auth_sender_pk = message.sender.device_public_key;
        if auth_sender_pk != *sender_pk {
            return Ok(Vec::new());
        }
        // A deleted contact (2026-11-29): what they send on a chat that is
        // theirs alone — the old DMs, a late acceptance of the invite we
        // removed — is dropped here: no row, no event, no ack. A group
        // they share with others is not theirs alone, and lands — even
        // one that is down to the two of them (V1.2 spec §6.5).
        if self.is_dm(group_id)
            && self.store().chat_is_deleted_contact(message.sender.user_id)?
            && self.dm_peer_of(group_id) == Some(message.sender.user_id)
        {
            return Ok(Vec::new());
        }
        // A group this side is out of takes no inbound traffic: no rows, no
        // events, no acks. For `removed`/`dissolved` this is already
        // implied (MLS drops what arrives for an Inactive group); R27 keeps
        // the LEAVING leaver's row Active, so without this gate the group's
        // messages would land on a group that is already gone locally. A
        // group with NO row yet is not gated: the peer's first message is
        // what rebuilds the row. And between a dissolve notice and its
        // commit, application messages are dropped for that member — the
        // group is dead by the owner's decree (N5).
        let has_group_row = matches!(
            self.store().chat_get_conversation(group_id)?,
            Some(row) if row.kind == "group"
        );
        if !self.is_dm(group_id) && has_group_row && !self.group_is_live(group_id)? {
            return Ok(Vec::new());
        }
        let payload = match ChatPayload::decode(&message.payload) {
            Ok(p) => p,
            Err(_) => return Ok(Vec::new()), // garbage: drop silently
        };
        match payload.kind {
            Some(Kind::Chat(chat)) => {
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &chat.body,
                    CHAT_ROW_KIND_CHAT,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Plain,
                )?;
                Ok(vec![ChatEvent::MessageNew {
                    group_id,
                    local_seq: inbound_seq,
                    inbound: true,
                }])
            }
            Some(Kind::InviteAccepted(_)) => {
                // The peer accepted our invite (2026-11-29): the
                // conversation is established, and the line lands as a row
                // the UI words itself. Everything else is the Chat path.
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &[],
                    CHAT_ROW_KIND_INVITE_ACCEPTED,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Plain,
                )?;
                Ok(vec![ChatEvent::InviteAccepted {
                    group_id,
                    local_seq: inbound_seq,
                }])
            }
            Some(Kind::Ack(ack)) => {
                // The ack's member identity is the MLS-authenticated sender
                // (final review): the payload's ack_member is a claim any
                // group member could forge, and the authenticated value is
                // already in hand. Malformed ref ids drop silently.
                let Ok(ref_id) = <[u8; 32]>::try_from(ack.ref_message_id.as_slice()) else {
                    return Ok(Vec::new());
                };
                Ok(self.on_ack(ref_id, auth_sender_pk)?)
            }
            Some(Kind::Profile(profile)) => {
                // Silent by design (V1.1-B spec §3.2): no ack, no event
                // beyond the conversation refresh, nothing in the timeline.
                let sender = message.sender.user_id;
                Ok(self.on_profile(group_id, sender, &profile)?)
            }
            Some(Kind::ProfileRequest(request)) => {
                let sender = message.sender.user_id;
                self.on_profile_request(group_id, sender, &request)?;
                Ok(Vec::new())
            }
            Some(Kind::TicketRenewal(renewal)) => {
                // Silent by design (V1.1-C spec §6): no ack; one event
                // only when the conversation was shown as expired.
                let sender = message.sender.user_id;
                Ok(self.on_ticket_renewal(group_id, sender, &renewal)?)
            }
            Some(Kind::TicketRenewRequest(_)) => {
                // The requester is the MLS-authenticated leaf device.
                self.on_ticket_renew_request(group_id, auth_sender_pk)?;
                Ok(Vec::new())
            }
            Some(Kind::GroupInvite(card)) => {
                let inviter = message.sender.user_id;
                self.on_group_invite_card(group_id, envelope, auth_sender_pk, inviter, &card)
            }
            Some(Kind::GroupJoinRequest(request)) => {
                let requester = message.sender.user_id;
                self.on_group_join_request(group_id, requester, &request)?;
                Ok(Vec::new())
            }
            Some(Kind::GroupWelcome(welcome)) => {
                let inviter = message.sender.user_id;
                self.on_group_welcome(group_id, inviter, &welcome)
            }
            Some(Kind::GroupMeta(meta)) => {
                let sender = message.sender.user_id;
                self.on_group_meta(group_id, sender, &meta)
            }
            Some(Kind::Media(media)) => {
                // Inline media (V1.3 spec §5): what fails the gate is
                // dropped whole — no row, no event, no ack — and said once.
                // An empty row would read as a blank bubble.
                if let Err(err) = media::check_media(&media) {
                    tracing::warn!(
                        group_id = %hex_preview(&group_id),
                        kind = media.kind,
                        mime = %media.mime,
                        bytes = media.data.len(),
                        error = %err,
                        "invalid media dropped"
                    );
                    return Ok(Vec::new());
                }
                let row: ChatMediaRow = (&media).into();
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &[],
                    CHAT_ROW_KIND_CHAT,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Media(&row),
                )?;
                Ok(vec![ChatEvent::MessageNew {
                    group_id,
                    local_seq: inbound_seq,
                    inbound: true,
                }])
            }
            Some(Kind::Attachment(mut meta)) => {
                // A file message (docs/15 §5): what fails the gate is
                // dropped whole — no row, no event, no ack.
                // A direct address that is not the sender's (LAN direct
                // transfer spec §5) names a file nobody here may pull.
                direct_rows::drop_foreign_direct_locations(&mut meta, &auth_sender_pk);
                if let Err(err) = attachment::check_inbound(&meta) {
                    tracing::warn!(
                        group_id = %hex_preview(&group_id),
                        kind = meta.kind,
                        plain_size = meta.plain_size,
                        locations = meta.locations.len(),
                        error = %err,
                        "invalid attachment dropped"
                    );
                    return Ok(Vec::new());
                }
                attachment::clean_inbound(&mut meta);
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &[],
                    CHAT_ROW_KIND_CHAT,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Attachment { file_id: attachment::new_file_id(), meta },
                )?;
                Ok(vec![ChatEvent::MessageNew { group_id, local_seq: inbound_seq, inbound: true }])
            }
            None => Ok(Vec::new()),
        }
    }

    /// What a completed Welcome join does on this side (M5.1, V1.1-B,
    /// 2026-11-29): list the conversation, push the profile, tell the
    /// inviter. Shared by the live receive path and accept_invite.
    fn finish_join(&mut self, group_id: [u8; 32]) -> ChatEvent {
        // The joiner lists the new conversation from the moment it
        // joins (M5.1: both sides list it). A group that already
        // has a row is left alone. A failed write is logged, not
        // returned: the Welcome's dedup id is spent, and the shell
        // follows a group from this event, so the peer's first
        // message is what rebuilds the row (the inbound gate in
        // `land_delivered` lets a row-less group through for it).
        if let Err(err) = self.restore_conversation_row(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "conversation row not written at join; rebuilt on the peer's first message"
            );
        }
        if let Err(err) = self.supersede_other_dms(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "the contact's earlier chats stayed on the list"
            );
        }
        // Accepting their invite makes a deleted contact a contact again
        // (2026-11-29); a failed write only means the next message of
        // theirs is dropped until the next accept or add.
        if let Some(peer) = self.dm_peer_of(group_id) {
            if let Err(err) = self.store().chat_remove_deleted_contact(peer) {
                tracing::warn!(group_id = %hex_preview(&group_id), error = %err, "deleted-contact mark not cleared at join");
            }
        }
        // The joiner's profile reaches the inviter now (V1.1-B
        // spec §4.1). A push that cannot be queued is recovered
        // by the inviter's pull.
        if let Err(err) = self.queue_profile_push(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "profile not pushed at join"
            );
        }
        // Accepting the invite tells the inviter (2026-11-29): the
        // notice is the inviter's cue that the conversation is
        // established, so it goes out before anything the user
        // types. Its own row (kind 1) rides the normal send
        // path: a lost one is retried with the other sends.
        if let Err(err) = self.queue_invite_accepted(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "invite-accepted notice not queued at join"
            );
        }
        ChatEvent::ContactJoined { group_id }
    }

}
