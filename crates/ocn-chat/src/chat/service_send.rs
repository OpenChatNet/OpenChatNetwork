//! The service layer: sending, retrying, and polling transfers.
use super::*;
use super::send::{hex_preview};

/// What one submit round says about the message (acceptance 2026-11-28).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitVerdict {
    /// At least one relay took it, gave no usable receipt, or stayed
    /// silent: the send stands on its own feet.
    Open,
    /// Every relay answered with a definitive refusal, none took it.
    Refused,
}

/// Whether a submit answer is the relay's "not now" (`3006`): the peer
/// bucket is the one a burst of sends — or a finished upload — has just
/// spent. Not a verdict: rows stay R0 for the sweep, queued envelopes stay.
pub(super) fn rate_limited(response: &MessageSubmitResponse) -> bool {
    response.error.as_ref().is_some_and(|err| err.code == ocn_core::OcnError::RateLimited.code())
}

/// Classify one submit round. `Some(code)` is a relay that answered with
/// that error, `None` a relay that accepted, gave no usable receipt, or
/// did not answer.
pub fn classify_round(answers: &[Option<u32>]) -> SubmitVerdict {
    if !answers.is_empty() && answers.iter().all(Option::is_some) {
        SubmitVerdict::Refused
    } else {
        SubmitVerdict::Open
    }
}

/// A refused round where every code says the ticket is no good
/// (INVALID_TICKET or TICKET_EXPIRED, V1.1-C spec §7): the relay set
/// agrees that this side cannot send, whatever the clock says.
pub fn ticket_answers_only(answers: &[Option<u32>]) -> bool {
    let invalid = ocn_core::OcnError::InvalidTicket.code();
    let expired = ocn_core::OcnError::TicketExpired.code();
    classify_round(answers) == SubmitVerdict::Refused
        && answers
            .iter()
            .all(|code| matches!(code, Some(code) if *code == invalid || *code == expired))
}

/// Await one submit round and read it: every verified receipt advances
/// the row (`on_submit_accepted`), and the answer of each relay is
/// returned in relay order — `Some(code)` for a refusal, `None` for an
/// acceptance, a receipt that did not verify, or no answer.
async fn collect_round_answers(
    core: &mut ChatCore,
    local_seq: u64,
    relays: &[RelayInfo],
    envelope: &MessageEnvelope,
    submits: Vec<impl std::future::Future<Output = Result<MessageSubmitResponse, ClientError>>>,
) -> Result<Vec<Option<u32>>, ChatError> {
    let mut verified_relays = std::collections::HashSet::new();
    let mut first = true;
    let mut answers = Vec::with_capacity(relays.len());
    for (info, result) in relays.iter().zip(futures::future::join_all(submits).await) {
        let Ok(response) = result else {
            answers.push(None);
            continue;
        };
        let accepted = response.status == SubmitStatus::Accepted as i32
            || response.status == SubmitStatus::Duplicate as i32;
        if !accepted {
            // A `3006` is "not now", not a refusal: the round stays open
            // and the sweep asks again.
            answers.push(if rate_limited(&response) { None } else { response.error.as_ref().map(|e| e.code) });
            continue;
        }
        answers.push(None);
        let Some(receipt) = response.receipt.as_ref() else {
            continue;
        };
        let Ok(receipt_body) = ocn_core::relay::verify_receipt(receipt, &info.public_key) else {
            continue;
        };
        let expected_peer_bytes = info.peer_id.to_bytes();
        if receipt_body.message_id != envelope.message_id
            || (receipt_body.relay_id.as_slice() != expected_peer_bytes.as_slice()
                && receipt_body.relay_id.as_slice() != info.public_key.as_slice())
        {
            continue;
        }
        if verified_relays.insert(info.public_key) {
            let _ = core.on_submit_accepted(local_seq, first)?;
            first = false;
        }
    }
    Ok(answers)
}

/// What one submit of the envelope at the head of the queue did (stability
/// batch spec §5.2, ruling P1).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SubmitOutcome {
    /// Whether the envelope LEFT the queue: when a relay took it (Accepted
    /// or Duplicate), or when the list is non-empty, at least one relay
    /// answered and none took it. It stays for a round with a relay when
    /// no relay is listed, or when no relay took it and at least one submit
    /// errored — including the mixed case of one relay refusing and another
    /// not answering.
    pub left: bool,
    /// The relays whose submit errored, in the order asked. A submit that
    /// errors names its relay: the caller skips each for the rest of its
    /// round (R3), so one unreachable relay stalls one envelope, not every
    /// one behind it. A relay that answers — Accepted, Duplicate or a
    /// refusal — is not in it, except for a `3006`: the relay asks to be
    /// asked later, so the envelope stays queued and the relay is skipped
    /// for the rest of the round like an unreachable one.
    pub errored: Vec<libp2p::PeerId>,
}

/// Submit the envelope at the head of the queue to every relay. See
/// `SubmitOutcome` for when it leaves the queue. A relay that took it is
/// fed back (R5): a pending commit's resend loop ends there.
pub(super) async fn submit_one_envelope(
    core: &mut ChatCore,
    handle: &ClientHandle,
    relays: &[RelayInfo],
) -> SubmitOutcome {
    let Some(envelope) = core.pending_envelopes.first().cloned() else {
        return SubmitOutcome::default();
    };
    let mut taken = false;
    let mut errored = Vec::new();
    for info in relays {
        match handle.submit(info.peer_id, &envelope).await {
            Ok(response) if rate_limited(&response) => errored.push(info.peer_id),
            Ok(response) => {
                taken |= response.status == SubmitStatus::Accepted as i32
                    || response.status == SubmitStatus::Duplicate as i32;
            }
            Err(_) => errored.push(info.peer_id),
        }
    }
    if (relays.is_empty() || !errored.is_empty()) && !taken {
        return SubmitOutcome {
            left: false,
            errored,
        };
    }
    core.pending_envelopes.remove(0);
    if taken {
        if let Err(err) = core.on_envelope_accepted(&envelope) {
            tracing::warn!(error = ?err, "a taken commit stayed marked pending; the tick resends it harmlessly");
        }
    }
    SubmitOutcome {
        left: true,
        errored,
    }
}

/// Submit every queued envelope to every relay, one at a time, until the
/// queue is empty or an envelope finds no relay (then it waits for a
/// round that has one). Errors are swallowed as before — the pull
/// recovers — so the relays a submit errored on are not named upward.
pub(super) async fn submit_pending_envelopes(core: &mut ChatCore, handle: &ClientHandle, relays: &[RelayInfo]) {
    while submit_one_envelope(core, handle, relays).await.left {}
}


impl ChatService {
    /// Send a chat message and drive it to R2: submit to every relay in
    /// parallel, feed each accepted receipt into the state machine (first
    /// acceptance -> R1, second -> R2), then flush any pending auto-acks
    /// along the same relays. A relay that did not answer, or whose
    /// receipt did not verify, changes nothing. A round every relay
    /// refused fails the row (R3, with retry on it) and, when every code
    /// says the ticket is no good, latches the expired line on the
    /// conversation (V1.1-C spec §7, acceptance 2026-11-28). Returns the
    /// row's local_seq with the events of the round.
    pub async fn send_message_r2(
        &mut self,
        group_id: [u8; 32],
        body: &[u8],
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let (seq, envelope, _ticket) = self.core.send_message(group_id, body)?;
        self.submit_round(seq, envelope, relays).await
    }

    /// The half of every send after its row is at R0: submit the sealed
    /// envelope to every relay in parallel, feed each accepted receipt
    /// into the state machine, flush any pending auto-acks along the same
    /// relays, and answer the row's seq with the events of the round.
    /// What the round decides is documented on `send_message_r2`.
    pub(super) async fn submit_round(
        &mut self,
        seq: u64,
        envelope: MessageEnvelope,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        self.relays = relays.to_vec();
        let ChatService { core, handle, .. } = self;
        let mut submits = Vec::new();
        for info in relays {
            submits.push(handle.submit(info.peer_id, &envelope));
        }
        let answers = collect_round_answers(core, seq, relays, &envelope, submits).await?;
        submit_pending_envelopes(core, handle, relays).await;
        let events = core.on_submit_round(seq, &answers)?;
        Ok((seq, events))
    }

    /// `send_message_r2` for inline media (V1.3 spec §7).
    pub async fn send_media_r2(
        &mut self,
        group_id: [u8; 32],
        media: ChatMedia,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let (seq, envelope, _ticket) = self.core.send_media(group_id, media)?;
        self.submit_round(seq, envelope, relays).await
    }

    /// `send_message_r2` for a collected sticker.
    pub async fn send_sticker_r2(
        &mut self,
        group_id: [u8; 32],
        sticker_id: i64,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let (seq, envelope, _ticket) = self.core.send_sticker(group_id, sticker_id)?;
        self.submit_round(seq, envelope, relays).await
    }

    /// Send a file (docs/15 §6.3): the file is taken into the attachments
    /// directory and the row lands at once as UPLOADING; the upload runs
    /// outside this call and `poll_transfers` reports it. The relays are
    /// the ones the upload goes to, at most two. An empty or oversized
    /// file, or one that cannot be read, is refused before any row lands.
    pub async fn send_attachment(
        &mut self,
        group_id: [u8; 32],
        file: NewAttachment,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let dir = self.attachments_dir.clone();
        let source = file.source.clone();
        // The size limit of the path the file may take (LAN direct
        // transfer spec §5): 4 GiB with the direct transfer on, what the
        // relays take without it.
        let max_plain_bytes = if self.core.lan_direct_on() {
            crate::attachment_direct::ATTACHMENT_DIRECT_MAX_PLAIN_BYTES
        } else {
            attachment::ATTACHMENT_MAX_PLAIN_BYTES
        };
        let ingested =
            tokio::task::spawn_blocking(move || crate::ingest::ingest_file(&source, &dir, max_plain_bytes))
                .await
                .map_err(|_| ChatError::Attachment(crate::attachment::AttachmentError::Io))??;
        let mut meta = AttachmentMeta {
            version: attachment::ATTACHMENT_VERSION,
            name: file.name,
            mime: file.mime,
            plain_size: ingested.plain_size,
            cipher_size: attachment::cipher_size_of(ingested.plain_size),
            cipher_hash: ingested.cipher_hash.to_vec(),
            decrypt_key: ingested.key.key.to_vec(),
            nonce_salt: ingested.key.salt.to_vec(),
            chunk_size: attachment::ATTACHMENT_CHUNK_BYTES as u32,
            chunk_count: attachment::chunk_count_of(ingested.plain_size),
            kind: file.kind,
            thumb: file.thumb,
            thumb_mime: file.thumb_mime.unwrap_or_default(),
            locations: Vec::new(),
            expires_at_ms: 0,
        };
        // Held to what the receive gate accepts from anyone.
        attachment::clean_outbound(&mut meta);
        let local_seq = match self.core.stage_attachment(group_id, meta, ingested.file_id.clone()) {
            Ok(local_seq) => local_seq,
            Err(err) => {
                self.core.discard_attachment_files(&ingested.file_id);
                return Err(err);
            }
        };
        self.relays = relays.to_vec();
        self.transfers.mark_dirty();
        self.direct.mark_dirty();
        Ok((
            local_seq,
            vec![
                ChatEvent::MessageNew { group_id, local_seq, inbound: false },
                ChatEvent::AttachmentState {
                    group_id,
                    local_seq,
                    state: ATTACHMENT_UPLOADING,
                    transferred_bytes: 0,
                    fail_code: 0,
                },
            ],
        ))
    }

    /// The user's retry of a failed row (acceptance 2026-11-28; docs/15
    /// §6.3, §6.4): a plain or media row goes back to R0 and the envelope
    /// goes to every relay like a first send. An attachment goes again by
    /// where its file is: its upload or download only starts here and
    /// reports like a first one. Returns the events.
    pub async fn retry_message(
        &mut self,
        local_seq: u64,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.relays = relays.to_vec();
        // A direct row retries by the direct transfer's rules first: what
        // it answers None for goes on to the ordinary plans.
        if let Some(event) = self.core.direct_retry(local_seq, self.core.now())? {
            self.direct.mark_dirty();
            self.direct.notify();
            self.transfers.mark_dirty();
            return Ok(vec![event]);
        }
        match self.core.plan_retry(local_seq)? {
            Some(RetryPlan::Send) => self.retry_send(local_seq, relays, now_ms).await,
            Some(RetryPlan::Upload) => {
                let target = self.core.retry_attachment_upload(local_seq)?;
                let mut events = Vec::new();
                if let Some(target) = target {
                    events.push(ChatEvent::AttachmentState {
                        group_id: target.group_id,
                        local_seq,
                        state: ATTACHMENT_UPLOADING,
                        transferred_bytes: 0,
                        fail_code: 0,
                    });
                    self.start_upload(target);
                }
                Ok(events)
            }
            Some(RetryPlan::Download) => {
                let group_id = self.core.row_group(local_seq)?;
                let target = self.core.retry_attachment_download(local_seq)?;
                let mut events = Vec::new();
                if let (Some(group_id), Some(target)) = (group_id, target) {
                    events.push(ChatEvent::AttachmentState {
                        group_id,
                        local_seq,
                        state: ATTACHMENT_DOWNLOADING,
                        transferred_bytes: 0,
                        fail_code: 0,
                    });
                    self.transfers.start_download(self.handle.sender(), target);
                }
                Ok(events)
            }
            Some(RetryPlan::FileGone) => Err(ChatError::AttachmentFileGone),
            None => Err(ChatError::Malformed),
        }
    }

    /// A plain or media row's retry: the row goes back to R0 and the
    /// envelope goes to every relay like a first send. Returns the events:
    /// R0, then whatever the round decided.
    async fn retry_send(
        &mut self,
        local_seq: u64,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let (_group_id, envelope, event) = self.core.retry_row(local_seq, now_ms)?;
        let ChatService { core, handle, .. } = self;
        let mut submits = Vec::new();
        for info in relays {
            submits.push(handle.submit(info.peer_id, &envelope));
        }
        let answers = collect_round_answers(core, local_seq, relays, &envelope, submits).await?;
        submit_pending_envelopes(core, handle, relays).await;
        let mut events = vec![event];
        events.extend(core.on_submit_round(local_seq, &answers)?);
        Ok(events)
    }

    /// The tick's sweep for sends (acceptance 2026-11-28): own rows nobody
    /// took for the retry window read as failed; the rest go to every
    /// relay again — the same envelope while it is fresh, so a relay that
    /// took it answers Duplicate. Returns the events.
    pub async fn retry_sending(
        &mut self,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = self.expire_sends(relays, now_ms)?;
        let rows = self.core.sending_rows()?;
        for row in rows {
            events.extend(self.retry_sending_row(row, relays, now_ms).await?);
        }
        submit_pending_envelopes(&mut self.core, &self.handle, relays).await;
        Ok(events)
    }

    /// The sweep's local part: own rows nobody took for the retry window
    /// read as failed. One job unit; the rows themselves are
    /// `retry_sending_row`. It also replaces the service's relay cache
    /// (`self.relays`), which `maintain_invite_route` and `invite_route_due`
    /// read.
    pub fn expire_sends(
        &mut self,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.relays = relays.to_vec();
        self.core.expire_stale_sends(now_ms)
    }

    /// One own row at R0 goes to every relay in parallel again — one job
    /// unit. The queued envelopes are NOT sent here: they leave with
    /// their own units (`submit_envelope`).
    pub async fn retry_sending_row(
        &mut self,
        row: ChatOutboundRow,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let ChatService { core, handle, .. } = self;
        // One row that cannot be sealed (an expired ticket, a group
        // gone) holds at R0 for its own window; the others still go.
        let envelope = match core.resend_envelope(&row, now_ms) {
            Ok(envelope) => envelope,
            Err(err) => {
                tracing::debug!(
                    group_id = %hex_preview(&row.group_id),
                    local_seq = row.local_seq,
                    error = %err,
                    "send retry tick skipped a row"
                );
                return Ok(Vec::new());
            }
        };
        let mut submits = Vec::new();
        for info in relays {
            submits.push(handle.submit(info.peer_id, &envelope));
        }
        let answers =
            collect_round_answers(core, row.local_seq, relays, &envelope, submits).await?;
        core.on_submit_round(row.local_seq, &answers)
    }

    /// One report's landing on its row. A store failure here is logged
    /// and skipped: the row stays as it was — the restart recovery and
    /// `settle`'s dirty mark come back to it — and the reports queued
    /// behind it in this poll still land.
    pub(super) fn landed<I: IntoIterator<Item = ChatEvent>>(
        &self,
        events: Result<I, ChatError>,
        local_seq: u64,
        what: &'static str,
    ) -> Vec<ChatEvent> {
        match events {
            Ok(events) => events.into_iter().collect(),
            Err(err) => {
                tracing::warn!(
                    local_seq,
                    error = %err,
                    what,
                    "an attachment transfer report could not land"
                );
                Vec::new()
            }
        }
    }

    /// The transfers' report round (docs/15 §6.5), run at the top of every
    /// pump iteration: what the jobs said lands on the rows, a finished
    /// upload's message goes to the relays, and whatever waits starts.
    /// Returns the events. A report the store refuses is logged where it
    /// happens; the others are not held back by it.
    pub async fn poll_transfers(&mut self) -> Vec<ChatEvent> {
        let mut events = Vec::new();
        self.transfers.settle();
        while let Some(report) = self.transfers.take_report() {
            match report {
                TransferReport::Progress { local_seq, transferred_bytes } => {
                    let landed = self.core.set_attachment_progress(local_seq, transferred_bytes);
                    events.extend(self.landed(landed, local_seq, "progress"));
                }
                TransferReport::Uploaded { local_seq, locations, expires_at_ms } => {
                    self.transfers.mark_dirty();
                    self.transfers.upload_done();
                    let locations = self.with_direct_locations(local_seq, locations);
                    match self.core.finish_attachment(local_seq, locations, expires_at_ms) {
                        Ok(Some((envelope, _ticket, ready))) => {
                            events.extend(ready);
                            let relays = self.relays.clone();
                            // The file is on the relays and the row is READY
                            // whatever the round does. A round that errors
                            // (a store failure on the way to R1, most often)
                            // is logged, not propagated: the events of this
                            // poll — the READY one included — still reach the
                            // caller, and the row stays an ordinary R0 for the
                            // send sweep.
                            match self.submit_round(local_seq, envelope, &relays).await {
                                Ok((_seq, round_events)) => events.extend(round_events),
                                Err(err) => tracing::warn!(
                                    local_seq,
                                    error = %err,
                                    "an uploaded attachment's message could not be submitted"
                                ),
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            // The file is on the relays; only the message
                            // could not be sealed (a ticket that ran out,
                            // most often).
                            tracing::warn!(
                                local_seq,
                                error = %err,
                                "an uploaded attachment could not be sealed"
                            );
                            let landed = self.core.attachment_send_failed(local_seq);
                            events.extend(self.landed(landed, local_seq, "send failure"));
                        }
                    }
                }
                TransferReport::UploadFailed { local_seq, code } => {
                    self.transfers.mark_dirty();
                    self.transfers.upload_done();
                    let landed = self.core.fail_attachment(local_seq, code);
                    events.extend(self.landed(landed, local_seq, "upload failure"));
                }
                TransferReport::Downloaded { local_seq, file_id } => {
                    self.transfers.mark_dirty();
                    self.transfers.download_done();
                    let landed = self.core.attachment_downloaded(local_seq, &file_id);
                    events.extend(self.landed(landed, local_seq, "download finish"));
                }
                TransferReport::DownloadFailed { local_seq, file_id, code } => {
                    self.transfers.mark_dirty();
                    self.transfers.download_done();
                    let landed = self.core.attachment_download_failed(local_seq, &file_id, code);
                    events.extend(self.landed(landed, local_seq, "download failure"));
                }
            }
        }
        match self.start_waiting_transfers() {
            Ok(found) => events.extend(found),
            Err(err) => {
                // `take_dirty` already took the mark: put it back, or the
                // waiting rows are not thought of until the next report.
                self.transfers.mark_dirty();
                tracing::warn!(error = %err, "waiting attachment transfers could not be started");
            }
        }
        events.extend(self.poll_direct().await);
        match self.start_waiting_direct().await {
            Ok(found) => events.extend(found),
            Err(err) => {
                self.direct.mark_dirty();
                tracing::warn!(error = %err, "waiting direct transfers could not be started");
            }
        }
        events
    }

    /// The relays an upload goes to (docs/15 §6.3): the first
    /// [`MAX_UPLOAD_RELAYS`] different ones this device knows.
    fn upload_relays(&self) -> Vec<libp2p::PeerId> {
        let mut relays: Vec<libp2p::PeerId> = Vec::with_capacity(MAX_UPLOAD_RELAYS);
        for info in &self.relays {
            if !relays.contains(&info.peer_id) {
                relays.push(info.peer_id);
                if relays.len() == MAX_UPLOAD_RELAYS {
                    break;
                }
            }
        }
        relays
    }

    /// Start the upload of a staged row, or leave it waiting while no
    /// relay is known: the dirty mark stays, so every poll looks again.
    fn start_upload(&mut self, target: UploadTarget) {
        let relays = self.upload_relays();
        if relays.is_empty() {
            self.transfers.mark_dirty();
            return;
        }
        self.transfers.start_upload(self.handle.sender(), target, relays);
    }

    /// Take what waits, one upload and one download (docs/15 §6.5). The
    /// store is read only when something may have arrived.
    fn start_waiting_transfers(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        if !self.transfers.take_dirty() {
            return Ok(Vec::new());
        }
        let mut events = Vec::new();
        if !self.transfers.upload_running() {
            let (target, found) = self.core.next_attachment_upload()?;
            events.extend(found);
            if let Some(target) = target {
                self.start_upload(target);
            }
        }
        if !self.transfers.download_running() {
            let (target, found) = self.core.next_attachment_download()?;
            events.extend(found);
            if let Some(target) = target {
                self.transfers.start_download(self.handle.sender(), target);
            }
        }
        Ok(events)
    }

    /// What wakes the pump when a transfer job has something to say
    /// (docs/15 §6.5): one more `select!` branch beside the push.
    pub fn transfer_notify(&self) -> std::sync::Arc<tokio::sync::Notify> {
        self.transfers.notify()
    }

    /// Something changed for the transfers — the lock screen opened, the
    /// user asked for a retry: look once more on the next poll.
    pub fn wake_transfers(&mut self) {
        self.transfers.mark_dirty();
        // The direct hub shares the transfers' bell: one ring wakes both,
        // so only its dirty mark is needed here.
        self.direct.mark_dirty();
        self.transfers.notify().notify_one();
    }

}
