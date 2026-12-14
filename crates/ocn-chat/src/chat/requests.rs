//! Acks, pending rows, invite requests and contact requests.
use super::*;
use super::contacts::{verify_card, fit_greeting};
use super::send::{hex_preview, payload_hash};
use super::service::{invite_resend_interval};

impl ChatCore {
    /// Ack accounting shared by receive_envelope and direct feeders.
    /// Returns AckCount plus MessageStateChanged events when the ack moves
    /// the outbound row to R4.
    pub(crate) fn on_ack(
        &mut self,
        message_id: [u8; 32],
        member_device_pk: [u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let fresh = self.store().chat_add_ack(message_id, member_device_pk)?;
        let count = self.store().chat_count_acks(message_id)?;
        let mut events = Vec::new();
        // Locate the outbound row this ack references (if known yet).
        let row = self.store().chat_get_outbound_by_message(message_id)?;
        if fresh {
            if let Some(row) = row {
                let group_id = row.group_id;
                events.push(ChatEvent::AckCount {
                    group_id,
                    local_seq: row.local_seq,
                    message_id,
                    acks: count,
                });
                if let Some(state) = advance(row.state, SendEvent::DeliveryAcked) {
                    self.store().chat_set_outbound_state(
                        row.local_seq,
                        state,
                        now_ms(),
                    )?;
                    events.push(ChatEvent::MessageStateChanged {
                        group_id,
                        local_seq: row.local_seq,
                        state,
                    });
                }
            }
        }
        Ok(events)
    }

    /// pending_peer clears on the peer's first inbound Chat or Ack in the
    /// conversation (spec §6). A Profile does not count: it is one-way.
    /// The flip on a DM is also the moment the inviter's new chat with a
    /// contact is the one (2026-11-29): the older ones go off the list.
    pub(super) fn clear_pending_peer(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        let mut established_dm = false;
        if let Some(row) = self.store().chat_get_conversation(group_id)? {
            if row.pending_peer {
                let mut updated = row;
                updated.pending_peer = false;
                established_dm = updated.kind == "dm";
                self.store().chat_upsert_conversation(&updated)?;
            }
        }
        if established_dm {
            // The card this invite was built from is spent on the holder's
            // side now: it cannot carry another invite (2026-11-29).
            if let Err(err) = self.store().chat_mark_card_spent(group_id, now_ms()) {
                tracing::warn!(group_id = %hex_preview(&group_id), error = %err, "the used card was not marked");
            }
            if let Err(err) = self.supersede_other_dms(group_id) {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "the contact's earlier chats stayed on the list"
                );
            }
        }
        // The peer answered: stop resending this invite (spec M5.2 §2.5).
        self.store().chat_delete_pending_invite(group_id)?;
        // The peer is here, so the own profile reaches them now
        // (V1.1-B spec §4.1).
        if established_dm {
            self.queue_profile_push(group_id)?;
        }
        Ok(())
    }

    /// Remove a not-yet-accepted invite for good (V1.1-A acceptance
    /// batch 1, spec §4.2): the pending-invite row and the conversation
    /// row, nothing else. The MLS group, its route and its sync cursor
    /// stay, so a peer who joins late still gets a conversation (see
    /// `restore_conversation_row`). Anything that is not a pending
    /// invite is refused before anything is touched.
    pub fn remove_pending_invite(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        match self.store().chat_get_conversation(group_id)? {
            Some(row) if row.pending_peer => {}
            _ => return Err(ChatError::NotPendingInvite),
        }
        Ok(self.store().chat_discard_pending_invite(group_id)?)
    }

    /// Store (or recognise) a Welcome that reached our invite route (spec
    /// 2026-11-29 §4). Same sender and same payload: pending → the newer
    /// envelope replaces the old one, quietly; decided → dropped, quietly.
    /// Anything else is a new request and says so.
    pub(super) fn land_invite_request(
        &mut self,
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let hash = payload_hash(&body.mls_payload);
        let now = self.now();
        if let Some(existing) = self.store().chat_get_invite_request(sender_pk)? {
            if existing.payload_hash == hash {
                if existing.status != CHAT_INVITE_PENDING {
                    return Ok(Vec::new());
                }
                // A resend re-wraps the same payload: only the envelope
                // moves. The inviter identity stays the one first seen,
                // even when the resend's card no longer verifies.
                self.store()
                    .chat_upsert_invite_request(&ChatInviteRequestRow {
                        envelope: envelope.encode_to_vec(),
                        updated_at_ms: now,
                        ..existing
                    })?;
                return Ok(Vec::new());
            }
        }
        let (inviter_user_id, nickname) = self.inviter_from_card(body, sender_pk);
        let row = ChatInviteRequestRow {
            sender_device_pk: sender_pk,
            payload_hash: hash,
            envelope: envelope.encode_to_vec(),
            inviter_user_id,
            nickname,
            created_at_ms: now,
            updated_at_ms: now,
            status: CHAT_INVITE_PENDING,
            kind: CHAT_REQUEST_KIND_WELCOME,
            key_package: Vec::new(),
            decided_at_ms: 0,
            greeting: None,
        };
        self.store().chat_upsert_invite_request(&row)?;
        self.store().chat_trim_invite_requests(MAX_PENDING_INVITE_REQUESTS)?;
        Ok(vec![ChatEvent::InviteReceived { sender_device_pk: sender_pk }])
    }

    /// Who is asking, as far as the card on the Welcome says: trusted only
    /// if it verifies now and names the device that signed the envelope
    /// (spec §3). Otherwise the row carries no inviter — all-zero id, no
    /// nickname — and the UI shows the short id alone.
    fn inviter_from_card(
        &self,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> ([u8; 32], Option<String>) {
        if !body.sender_card.is_empty() {
            if let Ok(card) = crate::card::verify_identity_card(&body.sender_card, self.now()) {
                if card.device_public_key == sender_pk {
                    return (card.user_id, card.nickname.filter(|n| !n.is_empty()));
                }
                tracing::debug!("welcome card names another device; shown by short id only");
            }
        }
        ([0u8; 32], None)
    }

    /// Land a friend application (spec 2026-11-29 §7.3): the checks
    /// run before anything is written, so garbage never takes quota; a
    /// declined applicant stays silent for a week (§7.4). `None` when the
    /// envelope was dropped or is a resend nobody needs to hear about.
    pub(super) fn land_contact_request(
        &mut self,
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> Result<Option<ChatEvent>, ChatError> {
        let now = self.now();
        let Some((card, key_package, greeting)) = Self::parse_contact_request(envelope, body, sender_pk, now) else {
            return Ok(None);
        };
        if let Some(row) = self.store().chat_get_invite_request(sender_pk)? {
            if row.status == CHAT_INVITE_DECLINED
                && now.saturating_sub(row.decided_at_ms) < CONTACT_REQUEST_SILENCE_MS
            {
                return Ok(None);
            }
        }
        let fresh = self.store().chat_set_invite_request_contact(
            sender_pk,
            payload_hash(&body.mls_payload),
            envelope.encode_to_vec(),
            card.user_id,
            card.nickname.clone().filter(|n| !n.is_empty()),
            key_package,
            greeting,
            now,
        )?;
        self.store().chat_trim_invite_requests(MAX_PENDING_INVITE_REQUESTS)?;
        if fresh {
            // The card's signed nickname is a hint, like on a Welcome.
            if let Some(nickname) = card.nickname.filter(|n| !n.is_empty()) {
                self.store()
                    .chat_put_profile_if_absent(&ChatProfileRow {
                        user_id: card.user_id,
                        nickname,
                        avatar: None,
                        avatar_mime: None,
                        updated_at_ms: 0,
                        received_at_ms: now,
                    })?;
            }
        }
        Ok(fresh.then_some(ChatEvent::InviteReceived { sender_device_pk: sender_pk }))
    }

    /// D6 (spec 2026-11-29 §7.6): a Welcome from a device we invited too.
    /// Both sides accepted the other's application and each made a group;
    /// exactly one must survive. Deterministic on the user ids: the lower
    /// joins the other's Welcome and drops its own pending invite; the
    /// higher ignores this one — its own stands, and the lower's accept
    /// notice flips it into the chat. Either way the dropped payload is
    /// remembered as declined, so the sender's resends of it stay silent.
    /// `None` when this Welcome is not part of a cross invite.
    #[allow(clippy::type_complexity)]
    pub(super) fn break_cross_invite(
        &mut self,
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> Result<Option<(Vec<ChatEvent>, Option<ServiceError>)>, ChatError> {
        let Some(card) = crate::card::verify_identity_card(&body.sender_card, self.now()).ok() else {
            return Ok(None);
        };
        if card.device_public_key != sender_pk {
            return Ok(None);
        }
        let own = self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .find(|row| row.kind == "dm" && row.pending_peer && row.peer_user_id == Some(card.user_id))
            .map(|row| row.group_id);
        let Some(own_group) = own else {
            return Ok(None);
        };
        self.remember_dropped_welcome(sender_pk, body, &card)?;
        if self.user_id() > card.user_id {
            return Ok(Some((Vec::new(), None)));
        }
        // The join keeps the live path's MLS-failure signal: a Welcome MLS
        // dropped stays replayable for gap recovery, like any other.
        let handled = match self.mls.handle_envelope(envelope, &sender_pk) {
            Ok(handled) => handled,
            Err(err) => return Ok(Some((Vec::new(), Some(err)))),
        };
        let events = self.apply_handled(handled, envelope, &sender_pk)?;
        if events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })) {
            self.store().chat_discard_pending_invite(own_group)?;
        }
        Ok(Some((events, None)))
    }

    /// Their application to us, when one still waits as a pending
    /// CONTACT-kind row, is answered by our joining their Welcome
    /// (sequential D6, spec §13): marked accepted like a tapped accept,
    /// minus the group. Anything else (no row, a decided row, a
    /// WELCOME-kind request of the old flow) is left alone.
    pub(super) fn mark_application_answered(&mut self, sender_pk: [u8; 32]) -> Result<(), ChatError> {
        let row = self.store().chat_get_invite_request(sender_pk)?;
        if let Some(row) = row {
            if row.kind == CHAT_REQUEST_KIND_CONTACT && row.status == CHAT_INVITE_PENDING {
                self.store()
                    .chat_set_invite_request_status(sender_pk, CHAT_INVITE_ACCEPTED, self.now())?;
            }
        }
        Ok(())
    }

    /// A Welcome we dropped on purpose must not come back as a request on
    /// its next resend (spec §7.6): a declined row with its payload hash
    /// makes `land_invite_request` treat every resend as already answered.
    fn remember_dropped_welcome(
        &mut self,
        sender_pk: [u8; 32],
        body: &MessageEnvelopeBody,
        card: &crate::card::VerifiedIdentityCard,
    ) -> Result<(), ChatError> {
        let now = self.now();
        self.store().chat_upsert_invite_request(&ChatInviteRequestRow {
            sender_device_pk: sender_pk,
            payload_hash: payload_hash(&body.mls_payload),
            envelope: Vec::new(),
            inviter_user_id: card.user_id,
            nickname: card.nickname.clone().filter(|n| !n.is_empty()),
            created_at_ms: now,
            updated_at_ms: now,
            status: CHAT_INVITE_DECLINED,
            kind: CHAT_REQUEST_KIND_WELCOME,
            key_package: Vec::new(),
            decided_at_ms: now,
            greeting: None,
        })?;
        Ok(())
    }

    /// The checks of §7.3, cheapest first. Any failure drops the envelope
    /// before a row exists: size, the signer's own signature, the body
    /// shape, the card chain, the card naming the signer, and a
    /// KeyPackage that parses, validates and belongs to the card's device.
    /// The greeting comes back bounded whatever the peer sent.
    fn parse_contact_request(
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
        now: u64,
    ) -> Option<(crate::card::VerifiedIdentityCard, Vec<u8>, Option<String>)> {
        if body
            .mls_payload
            .len()
            .saturating_add(body.sender_card.len())
            > CONTACT_REQUEST_MAX_BYTES
        {
            return None;
        }
        verify_envelope(envelope, &sender_pk).ok()?;
        let parsed = ContactRequestBody::decode(body.mls_payload.as_slice()).ok()?;
        if parsed.key_package.is_empty() {
            return None;
        }
        let card = crate::card::verify_identity_card(&body.sender_card, now).ok()?;
        if card.device_public_key != sender_pk {
            tracing::debug!("contact request card names another device; dropped");
            return None;
        }
        Self::applicant_key_package(&parsed.key_package, &card)?;
        let greeting = clean_greeting(&parsed.greeting).and_then(fit_greeting);
        Some((card, parsed.key_package, greeting))
    }

    /// The applicant's KeyPackage, if it parses, validates, and its leaf
    /// credential names exactly the card's user and device.
    fn applicant_key_package(
        kp_tls: &[u8],
        card: &crate::card::VerifiedIdentityCard,
    ) -> Option<openmls::prelude::KeyPackage> {
        let kp_in = KeyPackageIn::tls_deserialize(&mut &kp_tls[..]).ok()?;
        let key_package = kp_in
            .validate(ocn_core::mls::MlsProvider::new().crypto(), MlsVersion::default())
            .ok()?;
        let identity = key_package.leaf_node().credential().serialized_content();
        (identity == OcnSigner::credential_identity(&card.user_id, &card.device_public_key))
            .then_some(key_package)
    }

    /// Every invite request the user can see (spec 2026-11-29 §6): pending
    /// ones first, newest first; declined ones after them.
    pub fn list_invite_requests(&self) -> Result<Vec<ChatInviteRequestRow>, ChatError> {
        Ok(self.store().chat_list_invite_requests()?)
    }

    /// Join the group of a pending request (spec 2026-11-29 §5): the
    /// stored Welcome goes through the same MLS dispatch the receive path
    /// uses, so the join does exactly what an automatic one did — row,
    /// profile push, the "invite accepted" notice (ChatPayload tag 7). A
    /// failure leaves the request
    /// pending for another try. For a CONTACT-kind row (an application,
    /// §7.5) the group is created here and the Welcome is queued for the
    /// applicant; a card that ran out while it waited answers
    /// `CardExpired` with the row kept pending.
    pub fn accept_invite(&mut self, sender_device_pk: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        let row = Self::require_pending(self.store().chat_get_invite_request(sender_device_pk)?)?;
        match row.kind {
            CHAT_REQUEST_KIND_WELCOME => {}
            CHAT_REQUEST_KIND_CONTACT => return self.accept_contact_request(row),
            _ => return Err(ChatError::Malformed),
        }
        let envelope = MessageEnvelope::decode(row.envelope.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let events = self.apply_envelope(&envelope, &sender_device_pk)?;
        if !matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]) {
            return Err(ChatError::Malformed);
        }
        self.store().chat_set_invite_request_status(
            sender_device_pk,
            CHAT_INVITE_ACCEPTED,
            self.now(),
        )?;
        Ok(events)
    }

    /// Say yes to an application (spec 2026-11-29 §7.5). Our own
    /// application to them, if any, goes first — both said yes at once
    /// (D6) and one group must survive. The stored card is verified
    /// again: it may have run out while the request waited, and then the
    /// request stays pending with `CardExpired`. The Welcome is sealed to
    /// the KeyPackage the application carried and queued for the service
    /// to send on the applicant's invite route; nothing is recorded as a
    /// used card (the package never was one).
    fn accept_contact_request(&mut self, row: ChatInviteRequestRow) -> Result<Vec<ChatEvent>, ChatError> {
        let now = self.now();
        let envelope = MessageEnvelope::decode(row.envelope.as_slice()).map_err(|_| ChatError::Malformed)?;
        let body = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let card = verify_card(&body.sender_card, now)?;
        if card.device_public_key != row.sender_device_pk {
            return Err(ChatError::Malformed);
        }
        Self::applicant_key_package(&row.key_package, &card).ok_or(ChatError::Malformed)?;
        if self.store().chat_get_contact_request(row.sender_device_pk)?.is_some() {
            // The row goes, the KeyPackage stays: when they accepted our
            // application too, their Welcome is sealed to that very package
            // and the §7.6 tie-break needs it to open. A withdrawal (§7.7)
            // discards; this is not one.
            self.forget_contact_request(row.sender_device_pk)?;
        }
        // Fresh ids from the same RNG the shell uses for a scanned card.
        let mut group_id = [0u8; 32];
        let mut route_key = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut group_id);
        rand::rngs::OsRng.fill_bytes(&mut route_key);
        self.store().chat_remove_deleted_contact(card.user_id)?;
        // Their other chats leave the list once this invite stands; their
        // history stays (the withdrawn ★3 ruling, 2026-11-30). An
        // unanswered invite of ours to them goes with its row instead of
        // being hidden: hidden alone it kept resending for up to 72h.
        let mut replaced = Vec::new();
        for group in self.other_dms_of(card.user_id) {
            if self.store().chat_get_conversation(group)?.is_some_and(|row| row.pending_peer) {
                self.store().chat_discard_pending_invite(group)?;
            } else {
                replaced.push(group);
            }
        }
        let (welcome, _targets) =
            self.invite_card_holder(group_id, route_key, &card, &row.key_package, false, replaced, now)?;
        self.pending_envelopes.push(welcome);
        self.store().chat_set_invite_request_status(row.sender_device_pk, CHAT_INVITE_ACCEPTED, now)?;
        Ok(vec![ChatEvent::ContactInvited { group_id, peer_user_id: card.user_id }])
    }

    /// Withdraw an application (spec 2026-11-29 §7.7): the row goes, and
    /// its KeyPackage can no longer open a Welcome. The discard is
    /// best-effort — a package already consumed elsewhere (their Welcome
    /// opened it) must not keep the row alive. Only a real withdrawal
    /// (the command, the 72h expiry, `delete_contact`) comes here; the
    /// D6 step inside `accept_contact_request` goes through
    /// `forget_contact_request` and keeps the package (plan ruling).
    /// `NotFound` when no application to that device waits.
    pub fn cancel_contact_request(&mut self, target_device_pk: [u8; 32]) -> Result<(), ChatError> {
        let row = self
            .store()
            .chat_get_contact_request(target_device_pk)?
            .ok_or(ChatError::NotFound)?;
        if let Err(err) = self.mls.discard_key_package(row.key_package_hash) {
            tracing::warn!(
                target = %hex_preview(&target_device_pk),
                error = ?err,
                "the withdrawn KeyPackage was already consumed"
            );
        }
        self.forget_contact_request(target_device_pk)
    }

    /// Drop the row and the resend stamp; the KeyPackage is not touched.
    pub(super) fn forget_contact_request(&mut self, target_device_pk: [u8; 32]) -> Result<(), ChatError> {
        self.store().chat_delete_contact_request(target_device_pk)?;
        self.request_last_resend.remove(&target_device_pk);
        Ok(())
    }

    /// Applications past their TTL go, with their KeyPackages (spec
    /// 2026-11-29 §7.7): nobody answered for three days. Counted.
    pub fn expire_contact_requests(&mut self, now_ms: u64) -> Result<u64, ChatError> {
        let expired: Vec<[u8; 32]> = self
            .store()
            .chat_list_contact_requests()?
            .into_iter()
            .filter(|row| now_ms.saturating_sub(row.created_at_ms) >= CONTACT_REQUEST_TTL_MS)
            .map(|row| row.target_device_pk)
            .collect();
        for target in &expired {
            if let Err(err) = self.cancel_contact_request(*target) {
                tracing::warn!(error = %err, "an expired application was not cancelled; retried at the next tick");
            }
        }
        Ok(expired.len() as u64)
    }

    /// The applications the automatic tick resends now: inside the TTL,
    /// on the same tiers as invites — `anchor + interval(age at the
    /// anchor)`, the anchor being the last resend or the creation. Stamped
    /// here, before anything goes out.
    pub fn contact_requests_due_for_resend(
        &mut self,
        now_ms: u64,
    ) -> Result<Vec<ChatContactRequestOutRow>, ChatError> {
        self.expire_contact_requests(now_ms)?;
        let mut due = Vec::new();
        for row in self.store().chat_list_contact_requests()? {
            // A card that no longer verifies carries no resend: the
            // application is cancelled here, with its KeyPackage, so a
            // fresh scan of a new card is not refused on a dead row.
            if let Err(err) = verify_card(&row.card_bytes, now_ms) {
                tracing::warn!(
                    target = %hex_preview(&row.target_device_pk),
                    error = %err,
                    "an application whose card ran out was cancelled; scan their card again"
                );
                if let Err(err) = self.cancel_contact_request(row.target_device_pk) {
                    tracing::warn!(error = %err, "the application stayed; retried at the next tick");
                }
                continue;
            }
            let anchor = self
                .request_last_resend
                .get(&row.target_device_pk)
                .copied()
                .unwrap_or(row.created_at_ms);
            let due_at = anchor.saturating_add(
                invite_resend_interval(anchor.saturating_sub(row.created_at_ms)).as_millis() as u64,
            );
            if now_ms >= due_at {
                self.request_last_resend.insert(row.target_device_pk, now_ms);
                due.push(row);
            }
        }
        Ok(due)
    }

    /// A resend's envelope: the stored KeyPackage under the stored card's
    /// ticket, with a fresh `created_at_ms` (a new message id per relay).
    /// Fails when the card no longer verifies. The card's remaining life
    /// at scan time, not its nominal length, must cover the TTL: a card
    /// scanned from an old QR image can run out first, and then
    /// `contact_requests_due_for_resend` cancels the row — this is not
    /// reached with a dead card from the tick.
    pub fn rebuild_contact_request_envelope(
        &mut self,
        row: &ChatContactRequestOutRow,
        now_ms: u64,
    ) -> Result<MessageEnvelope, ChatError> {
        let card = verify_card(&row.card_bytes, now_ms)?;
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: card.invite_route_id.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: 0,
            message_type: MessageType::ContactRequest as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: ContactRequestBody {
                key_package: row.key_package.clone(),
                greeting: row.greeting.clone().unwrap_or_default(),
            }
            .encode_to_vec(),
            sender_card: self.identity_card(&[], CardValidity::Short)?.encode(),
        };
        Ok(ocn_core::envelope::build_envelope(
            &self.identity.device,
            &body,
            card.invite_ticket,
        ))
    }

    /// Say no, silently (spec 2026-11-29 §0.2): nothing goes out, the
    /// sender is remembered so a resend does not ask again. For a
    /// CONTACT-kind application this also stamps the 7-day silence
    /// window (§7.4) and drops the sealed KeyPackage.
    pub fn decline_invite(&mut self, sender_device_pk: [u8; 32]) -> Result<(), ChatError> {
        let row = Self::require_pending(self.store().chat_get_invite_request(sender_device_pk)?)?;
        match row.kind {
            CHAT_REQUEST_KIND_WELCOME => {
                self.store().chat_set_invite_request_status(
                    sender_device_pk,
                    CHAT_INVITE_DECLINED,
                    self.now(),
                )?;
            }
            // An application's KeyPackage goes with the decision (§7.4).
            CHAT_REQUEST_KIND_CONTACT => {
                self.store().chat_decline_invite_request(sender_device_pk, self.now())?;
            }
            _ => return Err(ChatError::Malformed),
        }
        Ok(())
    }

    /// Remove a declined request from the list for good (★2): the next
    /// Welcome — or application, the rule is kind-agnostic — from that
    /// sender asks again like a first one. Anything that is not declined
    /// is refused before anything is touched.
    pub fn delete_invite_request(&mut self, sender_device_pk: [u8; 32]) -> Result<(), ChatError> {
        match self.store().chat_get_invite_request(sender_device_pk)? {
            Some(row) if row.status == CHAT_INVITE_DECLINED => {}
            _ => return Err(ChatError::NotPendingInvite),
        }
        self.store().chat_delete_invite_request(sender_device_pk)?;
        Ok(())
    }

    fn require_pending(row: Option<ChatInviteRequestRow>) -> Result<ChatInviteRequestRow, ChatError> {
        match row {
            Some(row) if row.status == CHAT_INVITE_PENDING => Ok(row),
            _ => Err(ChatError::NotPendingInvite),
        }
    }

}
