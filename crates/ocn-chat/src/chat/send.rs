//! Sending a row: sealing, submit rounds, and the retry plan.
use super::*;

/// Short hex prefix for log lines (diagnostics only; never full ids).
pub(super) fn hex_preview(bytes: &[u8]) -> String {
    let prefix: String = bytes.iter().take(4).map(|b| format!("{b:02x}")).collect();
    format!("{prefix}..")
}

pub(super) fn envelope_msg_id(envelope: &MessageEnvelope) -> Result<[u8; 32], ChatError> {
    envelope
        .message_id
        .as_slice()
        .try_into()
        .map_err(|_| ChatError::Malformed)
}

/// SHA-256 of a Welcome's `mls_payload`: what tells a resend from a new
/// invite (spec 2026-11-29 §4).
pub(super) fn payload_hash(payload: &[u8]) -> [u8; 32] {
    Sha256::digest(payload).into()
}

/// The wire payload of a kept outbound row, by `kind`: the "invite
/// accepted" notice has an empty body and a type of its own, everything
/// else is a Chat (2026-11-29).
fn payload_of_row(row: &ChatOutboundRow) -> ChatPayload {
    if row.kind == CHAT_ROW_KIND_INVITE_ACCEPTED {
        ChatPayload::invite_accepted()
    } else if row.kind == CHAT_ROW_KIND_GROUP_INVITE {
        // A card is re-sealed from its row (R0-R2 retry); a body that
        // does not decode goes as what it is — the peer drops it.
        GroupInviteRowBody::decode(row.body.as_slice())
            .ok()
            .and_then(|body| {
                <[u8; 32]>::try_from(body.target_group_id.as_slice())
                    .ok()
                    .map(|target| ChatPayload::group_invite(&target, &body.group_name))
            })
            .unwrap_or_else(|| ChatPayload::chat(&row.body))
    } else {
        ChatPayload::chat(&row.body)
    }
}

/// Whether a kept envelope can go out as is: sealed with the ticket in
/// effect, and young enough that a relay still holds it.
fn envelope_is_fresh(envelope: &MessageEnvelope, ticket: &GroupAdmissionTicket, now_ms: u64) -> bool {
    if envelope.admission_ticket.as_ref() != Some(ticket) {
        return false;
    }
    match MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) {
        Ok(body) => now_ms.saturating_sub(body.created_at_ms) < ENVELOPE_FRESH_MS,
        Err(_) => false,
    }
}


impl ChatCore {
    /// Seal `payload` for `group_id` and queue it for transport. True when
    /// an envelope was queued. A failure (an expired ticket, MLS) is logged
    /// and dropped: `what` completes the log line ("a ticket renewal is
    /// lost; the peer's next pull asks again").
    pub(super) fn queue_payload(&mut self, group_id: [u8; 32], payload: &ChatPayload, what: &'static str) -> bool {
        let queued = self.group_route_ticket(group_id).and_then(|ticket| {
            let signer = OcnSigner::new(&self.identity.device);
            self.mls
                .send_envelope(&signer, group_id, &payload.encode(), &ticket, None)
                .map_err(ChatError::Mls)
        });
        match queued {
            Ok(envelope) => {
                self.pending_envelopes.push(envelope);
                true
            }
            Err(err) => {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "envelope not queued; {what}"
                );
                false
            }
        }
    }

    /// R0: encode a chat message, seal it into an MLS application envelope,
    /// and record it in chat_outbound at R0. Transport (submitting the
    /// envelope to relays) is the caller's job; relay receipts drive
    /// on_submit_accepted.
    pub fn send_message(
        &mut self,
        group_id: [u8; 32],
        body: &[u8],
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.send_row(group_id, ChatPayload::chat(body), body, CHAT_ROW_KIND_CHAT)
    }

    /// The "invite accepted" notice (2026-11-29), sent by the side that
    /// processed the Welcome the moment it joins: the inviting side's
    /// conversation is established by it. Like `send_message` otherwise:
    /// an own row at R0, an empty body, `kind` 1.
    pub fn send_invite_accepted(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.send_row(
            group_id,
            ChatPayload::invite_accepted(),
            &[],
            CHAT_ROW_KIND_INVITE_ACCEPTED,
        )
    }

    /// The removed-group guard every send shares: a group this side left
    /// or was removed from answers like a removed one (Review Focus 5).
    pub(super) fn ensure_group_sendable(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        if matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group")
            && !self.group_is_live(group_id)?
        {
            return Err(ChatError::GroupRemoved);
        }
        Ok(())
    }

    /// R0 for one own row: seal `payload`, record the row with `body` and
    /// `kind`, keep the envelope beside it.
    pub(super) fn send_row(
        &mut self,
        group_id: [u8; 32],
        payload: ChatPayload,
        body: &[u8],
        kind: u8,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.send_sealed(group_id, &payload, |store, message_id| {
            store.chat_insert_outbound_of_kind(
                group_id,
                message_id,
                body,
                kind,
                crate::state::STATE_R0,
                now_ms(),
            )
        })
    }

    /// What every send shares (text, media, a notice): the removed-group
    /// guard, the route ticket, the sealed envelope, the stored envelope.
    /// `insert` writes the row and answers its `local_seq` — the only
    /// step where the kinds of send differ.
    pub(super) fn send_sealed(
        &mut self,
        group_id: [u8; 32],
        payload: &ChatPayload,
        insert: impl FnOnce(&ClientStore, [u8; 32]) -> Result<u64, ClientStoreError>,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.ensure_group_sendable(group_id)?;
        let ticket = self.group_route_ticket(group_id)?;
        let signer = OcnSigner::new(&self.identity.device);
        let bytes = payload.encode();
        let envelope = self
            .mls
            .send_envelope(&signer, group_id, &bytes, &ticket, None)
            .map_err(ChatError::Mls)?;
        let message_id: [u8; 32] = envelope
            .message_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)?;
        let seq = insert(self.store(), message_id)?;
        // Kept beside the row so a retry sends the same envelope (same
        // message_id: a relay that took it answers Duplicate) while it is
        // fresh.
        self.store()
            .chat_set_outbound_envelope(seq, &envelope.encode_to_vec())?;
        Ok((seq, envelope, ticket))
    }

    /// R0 for inline media (V1.3 spec §7): the gate first — the bytes a
    /// webpage hands over are no more trusted than the ones a relay
    /// delivers — then the same send, the row written with its bytes.
    pub fn send_media(
        &mut self,
        group_id: [u8; 32],
        media: ChatMedia,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        media::check_media(&media)?;
        let row: ChatMediaRow = (&media).into();
        self.send_sealed(group_id, &ChatPayload::media(media), |store, message_id| {
            store.chat_insert_outbound_media(
                group_id,
                message_id,
                &row,
                crate::state::STATE_R0,
                now_ms(),
            )
        })
    }

    /// Send a collected sticker as a sticker message; `NotFound` when it
    /// is no longer in the library. `send_media` runs the gate on what the
    /// library holds, like on anything else.
    pub fn send_sticker(
        &mut self,
        group_id: [u8; 32],
        sticker_id: i64,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        let sticker = self.store().sticker_get(sticker_id)?.ok_or(ChatError::NotFound)?;
        self.send_media(
            group_id,
            ChatMedia {
                kind: media_kind::STICKER,
                mime: sticker.mime,
                data: sticker.bytes,
                width: Some(sticker.width),
                height: Some(sticker.height),
                duration_ms: None,
            },
        )
    }

    /// A relay accepted one of our submits. `first` distinguishes the first
    /// acceptance (R0->R1) from the second (R1->R2).
    pub fn on_submit_accepted(
        &mut self,
        local_seq: u64,
        first: bool,
    ) -> Result<Option<ChatEvent>, ChatError> {
        // The row can be gone: cleared while the relays had it (spec
        // 2026-11-28 §5.3). Nothing to advance, nothing to report.
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let next = advance(row.state, SendEvent::RelayAccepted { first });
        let Some(state) = next else {
            return Ok(None);
        };
        self.store()
            .chat_set_outbound_state(local_seq, state, now_ms())?;
        Ok(Some(ChatEvent::MessageStateChanged {
            group_id: row.group_id,
            local_seq,
            state,
        }))
    }

    /// The round is in (acceptances already fed to `on_submit_accepted`):
    /// a round every relay refused fails the row, and one where every code
    /// says the ticket is no good latches the expired line on the
    /// conversation until a ticket is installed.
    pub fn on_submit_round(
        &mut self,
        local_seq: u64,
        answers: &[Option<u32>],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        if classify_round(answers) == SubmitVerdict::Refused {
            let Some(row) = self.store().chat_get_outbound(local_seq)? else {
                // Cleared while the relays had it (spec 2026-11-28 §5.3).
                return Ok(events);
            };
            // Only a row still waiting for its first receipt. One already
            // delivered (the peer's ack won the race) stays as it is.
            if row.state == crate::state::STATE_R0 {
                self.store()
                    .chat_set_outbound_state(local_seq, crate::state::STATE_R3, self.now())?;
                events.push(ChatEvent::MessageStateChanged {
                    group_id: row.group_id,
                    local_seq,
                    state: crate::state::STATE_R3,
                });
                if ticket_answers_only(answers)
                    && self.store().chat_ticket_refuse(row.group_id)?
                {
                    events.push(ChatEvent::ConversationUpdated { group_id: row.group_id });
                }
            }
        }
        Ok(events)
    }

    /// The tick's sweep: own rows nobody took for [`SEND_RETRY_WINDOW_MS`]
    /// read as failed from now on. Each row is reported once.
    pub fn expire_stale_sends(&mut self, now_ms: u64) -> Result<Vec<ChatEvent>, ChatError> {
        let cutoff = now_ms.saturating_sub(SEND_RETRY_WINDOW_MS);
        Ok(self
            .store()
            .chat_fail_stale_sending(cutoff, now_ms)?
            .into_iter()
            .map(|(group_id, local_seq)| ChatEvent::MessageStateChanged {
                group_id,
                local_seq,
                state: crate::state::STATE_R3,
            })
            .collect())
    }

    /// Own rows still waiting for a relay (the tick sends them again).
    pub fn sending_rows(&self) -> Result<Vec<ChatOutboundRow>, ChatError> {
        Ok(self.store().chat_list_sending()?)
    }

    /// The payload an own row carries, for sealing it again: an
    /// attachment row's meta from `chat_attachments`, a media row's bytes
    /// from `chat_media` (a retry must not send a picture as empty text,
    /// V1.3 spec §7, nor a file as empty text), anything else from the row
    /// itself. A row without either falls back; a store error is an error.
    fn payload_for_row(&self, row: &ChatOutboundRow) -> Result<ChatPayload, ChatError> {
        if let Some(att) = self.store().chat_get_attachment(row.local_seq)? {
            let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
            return Ok(ChatPayload::attachment(meta));
        }
        match self.store().chat_get_media(row.local_seq)? {
            Some(media) => Ok(ChatPayload::media(media.into())),
            None => Ok(payload_of_row(row)),
        }
    }

    /// The envelope a resend of `local_seq` carries: the one kept beside
    /// the row while it is fresh and sealed with the ticket in effect, else
    /// the message sealed afresh (a new message_id, recorded on the row).
    /// The row's state is not touched.
    pub fn resend_envelope(
        &mut self,
        row: &ChatOutboundRow,
        now_ms: u64,
    ) -> Result<MessageEnvelope, ChatError> {
        let ticket = self.group_route_ticket(row.group_id)?;
        if let Some(bytes) = row.envelope.as_deref() {
            let fresh = MessageEnvelope::decode(bytes)
                .ok()
                .filter(|env| envelope_is_fresh(env, &ticket, now_ms));
            if let Some(envelope) = fresh {
                return Ok(envelope);
            }
        }
        let signer = OcnSigner::new(&self.identity.device);
        let payload = self.payload_for_row(row)?.encode();
        let envelope = self
            .mls
            .send_envelope(&signer, row.group_id, &payload, &ticket, None)
            .map_err(ChatError::Mls)?;
        let message_id = envelope_msg_id(&envelope)?;
        self.store().chat_set_outbound_message(
            row.local_seq,
            message_id,
            &envelope.encode_to_vec(),
            now_ms,
        )?;
        Ok(envelope)
    }

    /// Whether `local_seq` can go again (docs/15 §6.3, §6.4): what
    /// `plan_retry` says.
    pub fn retryable(&self, local_seq: u64) -> Result<bool, ChatError> {
        Ok(self.plan_retry(local_seq)?.is_some())
    }

    /// What "send it again" means for `local_seq`; None when it cannot.
    /// A plain or media row goes again only as a failed own send. An
    /// attachment goes by where its file is: kept and never fully
    /// uploaded → upload; on the relays and the message alone failed →
    /// resend; gone here but on the relays → download; gone here and
    /// never uploaded → `FileGone` (the card says so; no plan). An
    /// expired attachment is never tried again, and one with no address
    /// this build can fetch (9001) neither.
    pub fn plan_retry(&self, local_seq: u64) -> Result<Option<RetryPlan>, ChatError> {
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let own = row.sender_device_pk.is_none();
        let failed_send = own && row.state == crate::state::STATE_R3;
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(failed_send.then_some(RetryPlan::Send));
        };
        let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        // A file with a direct address has no expiry to run out of.
        let live = self.now() < meta.expires_at_ms
            || crate::attachment_direct::has_direct_location(&meta);
        if !own {
            let again = att.transfer_state == ATTACHMENT_FAILED
                && att.fail_code != ATTACHMENT_FAIL_NO_LOCATION
                && live;
            return Ok(again.then_some(RetryPlan::Download));
        }
        if att.transfer_state != ATTACHMENT_FAILED {
            if failed_send {
                return Ok(Some(RetryPlan::Send));
            }
            // The message went out; only this device's copy is missing.
            let lost = matches!(att.transfer_state, ATTACHMENT_READY | ATTACHMENT_REMOTE)
                && self.kept_file(&att.file_id).is_none()
                && !meta.locations.is_empty()
                && live;
            return Ok(lost.then_some(RetryPlan::Download));
        }
        Ok(Some(match self.kept_file(&att.file_id) {
            Some(_) => RetryPlan::Upload,
            None if meta.locations.is_empty() => RetryPlan::FileGone,
            None => RetryPlan::Download,
        }))
    }

    /// The user's retry of a failed send (acceptance 2026-11-28): the row
    /// goes back to R0 and the caller submits the returned envelope. Only
    /// a failed own row can go again: one in flight, delivered, or unknown
    /// is `Malformed`.
    pub fn retry_row(
        &mut self,
        local_seq: u64,
        now_ms: u64,
    ) -> Result<([u8; 32], MessageEnvelope, ChatEvent), ChatError> {
        let row = self
            .store()
            .chat_get_outbound(local_seq)?
            .ok_or(ChatError::Malformed)?;
        if !self.retryable(local_seq)? {
            return Err(ChatError::Malformed);
        }
        let envelope = self.resend_envelope(&row, now_ms)?;
        let state = advance(row.state, SendEvent::Retried).ok_or(ChatError::Malformed)?;
        self.store().chat_set_outbound_state(local_seq, state, now_ms)?;
        Ok((
            row.group_id,
            envelope,
            ChatEvent::MessageStateChanged {
                group_id: row.group_id,
                local_seq,
                state,
            },
        ))
    }

    /// Drain auto-ack envelopes queued during receive; the caller submits
    /// them like any other envelope.
    pub fn take_pending_envelopes(&mut self) -> Vec<MessageEnvelope> {
        std::mem::take(&mut self.pending_envelopes)
    }

    /// Put an envelope back at the end of the send queue (a caller that
    /// took the queue to route it by destination puts back what it kept).
    pub fn stash_envelope(&mut self, envelope: MessageEnvelope) {
        self.pending_envelopes.push(envelope);
    }

}
