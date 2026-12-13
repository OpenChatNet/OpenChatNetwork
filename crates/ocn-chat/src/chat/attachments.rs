//! Sending, receiving and recovering attachments.
use super::*;
use super::direct_rows::{over_relay_limit, relay_verdict, RelayVerdict};
use super::tickets::{ticket_route_id};
use crate::attachment_direct::{
    has_direct_location, ATTACHMENT_FAIL_NO_SPACE, ATTACHMENT_WAIT_NOT_ON_LAN,
};

/// The attachments directory of a store opened without one (docs/15
/// §6.2): beside it, `<store path>.attachments`.
pub(super) fn default_attachments_dir(store_path: &Path) -> PathBuf {
    let mut name = store_path.as_os_str().to_os_string();
    name.push(".attachments");
    PathBuf::from(name)
}


impl ChatCore {
    /// R0 for a file message (docs/15 §6.3, step 3): an empty kind 0 row
    /// with a placeholder `message_id`, and its attachment row at
    /// UPLOADING — nothing to send yet, the upload is still to run. The
    /// route ticket is read first, so an expired one refuses the send
    /// before any row lands.
    pub fn stage_attachment(
        &mut self,
        group_id: [u8; 32],
        meta: AttachmentMeta,
        file_id: String,
    ) -> Result<u64, ChatError> {
        self.ensure_group_sendable(group_id)?;
        self.group_route_ticket(group_id)?;
        let mut placeholder = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut placeholder);
        Ok(self.store().chat_insert_outbound_attachment(
            group_id,
            placeholder,
            &file_id,
            &meta.encode_to_vec(),
            meta.plain_size,
            self.now(),
        )?)
    }

    /// Everything the upload of a staged row needs. None when the row is
    /// gone or no longer uploading; `AttachmentFileGone` when the kept
    /// file is not on disk.
    pub fn attachment_upload_target(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<UploadTarget>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if att.transfer_state != ATTACHMENT_UPLOADING {
            return Ok(None);
        }
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let Some(kept_path) = self.kept_file(&att.file_id) else {
            return Err(ChatError::AttachmentFileGone);
        };
        let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        let ticket = self.group_route_ticket(row.group_id)?;
        Ok(Some(UploadTarget {
            local_seq,
            group_id: row.group_id,
            route_id: ticket_route_id(&ticket)?,
            ticket,
            epoch: self.mls.epoch(row.group_id).map_err(ChatError::Mls)?,
            kept_path,
            meta,
            file_id: att.file_id,
        }))
    }

    /// At least one relay holds the whole file (docs/15 §6.3, the finish
    /// rule): the locations and the expiry go into the row's meta, the
    /// attachment is READY, and the message is sealed onto its row like
    /// any send — from here the row rides the ordinary R0–R4. The READY
    /// state event comes back with the envelope so the open conversation
    /// hears it without a re-read (the download path reports the same
    /// way). None when the row was cleared while the upload ran.
    pub fn finish_attachment(
        &mut self,
        local_seq: u64,
        locations: Vec<String>,
        expires_at_ms: u64,
    ) -> Result<Option<(MessageEnvelope, GroupAdmissionTicket, Option<ChatEvent>)>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let mut meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        meta.locations = locations;
        meta.expires_at_ms = expires_at_ms;
        let now = self.now();
        self.store().chat_set_attachment_meta(local_seq, &meta.encode_to_vec(), now)?;
        // Progress is plain bytes, on both ends: READY is the whole plain
        // size. No relay holds a file too big for them: its row counts
        // what LAN peers pull, and starts at nothing.
        let ready_bytes = if over_relay_limit(att.meta.as_slice()) { 0 } else { meta.plain_size };
        self.store().chat_set_attachment_state(local_seq, ATTACHMENT_READY, ready_bytes, 0, now)?;
        // `att` was read before the state write, but `attachment_event`
        // only takes the row's local_seq — the READY state goes out
        // verbatim, mirroring the download path.
        let ready = self.attachment_event(&att, ATTACHMENT_READY, ready_bytes, 0)?;
        let (_seq, envelope, ticket) =
            self.send_sealed(row.group_id, &ChatPayload::attachment(meta), |store, message_id| {
                // The row exists since the staging: this send only puts
                // the envelope's message id and bytes on it, and a row a
                // failed upload left at R3 goes back to R0 — from here it
                // rides the ordinary R0–R4 again.
                store.chat_set_outbound_message(local_seq, message_id, &[], now)?;
                store.chat_set_outbound_state(local_seq, crate::state::STATE_R0, now)?;
                Ok(local_seq)
            })?;
        Ok(Some((envelope, ticket, ready)))
    }

    /// No relay ended up holding the whole file (docs/15 §6.3): the row
    /// reads as a failed send and the attachment as FAILED with the code.
    /// No events when the row was cleared while the upload ran.
    pub fn fail_attachment(
        &mut self,
        local_seq: u64,
        fail_code: i32,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let (Some(att), Some(row)) = (
            self.store().chat_get_attachment(local_seq)?,
            self.store().chat_get_outbound(local_seq)?,
        ) else {
            return Ok(Vec::new());
        };
        let now = self.now();
        self.store()
            .chat_set_outbound_state(local_seq, crate::state::STATE_R3, now)?;
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_FAILED, att.transferred_bytes, fail_code, now)?;
        Ok(vec![
            ChatEvent::MessageStateChanged {
                group_id: row.group_id,
                local_seq,
                state: crate::state::STATE_R3,
            },
            ChatEvent::AttachmentState {
                group_id: row.group_id,
                local_seq,
                state: ATTACHMENT_FAILED,
                transferred_bytes: att.transferred_bytes,
                fail_code,
            },
        ])
    }

    /// The upload finished — the file is on the relays — but the message
    /// could not be sealed (docs/15 §6.3): the attachment stays READY and
    /// only the row reads as a failed send, so "send it again" is the
    /// ordinary resend. None when the row was cleared meanwhile.
    pub fn attachment_send_failed(&mut self, local_seq: u64) -> Result<Option<ChatEvent>, ChatError> {
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        self.store()
            .chat_set_outbound_state(local_seq, crate::state::STATE_R3, self.now())?;
        Ok(Some(ChatEvent::MessageStateChanged {
            group_id: row.group_id,
            local_seq,
            state: crate::state::STATE_R3,
        }))
    }

    /// The finished file of a READY attachment, when it is on disk: what
    /// "save as" and the picture preview read.
    pub fn attachment_kept_path(&self, local_seq: u64) -> Result<Option<PathBuf>, ChatError> {
        let att = self.store().chat_get_attachment(local_seq)?;
        Ok(att
            .filter(|att| att.transfer_state == ATTACHMENT_READY)
            .and_then(|att| self.kept_file(&att.file_id)))
    }

    /// The kept or finished file of `file_id`, when it is on disk.
    pub(super) fn kept_file(&self, file_id: &str) -> Option<PathBuf> {
        let path = self.attachment_dir.as_ref()?.join(file_id);
        path.is_file().then_some(path)
    }

    /// Delete the files of the groups' attachments, finished and half
    /// downloaded. Called right before each `chat_clear_history` takes
    /// their rows (docs/15 §6.2). Nothing to do without a directory.
    pub(super) fn forget_attachment_files(&self, group_ids: &[[u8; 32]]) -> Result<(), ChatError> {
        if self.attachment_dir.is_none() {
            return Ok(());
        }
        for file_id in self.store().chat_attachment_files(group_ids)? {
            self.discard_attachment_files(&file_id);
        }
        Ok(())
    }

    /// Delete whatever a download may have left of `file_id`: the finished
    /// file and the half file. A file that will not go is said once and
    /// left alone.
    pub(super) fn discard_attachment_files(&self, file_id: &str) {
        let Some(dir) = self.attachment_dir.as_deref() else {
            return;
        };
        for suffix in ["", ".part", ".bitmap", ".bitmap.tmp"] {
            let path = dir.join(format!("{file_id}{suffix}"));
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => tracing::warn!(
                    file_id,
                    error = %err,
                    "an attachment file stayed behind its cleared row"
                ),
            }
        }
    }

    /// The group of the row `local_seq` names; None when there is no row.
    pub(super) fn row_group(&self, local_seq: u64) -> Result<Option<[u8; 32]>, ChatError> {
        Ok(self.store().chat_get_outbound(local_seq)?.map(|row| row.group_id))
    }

    /// Whether `local_seq` is a row this device sent.
    fn own_row(&self, local_seq: u64) -> Result<bool, ChatError> {
        Ok(self
            .store()
            .chat_get_outbound(local_seq)?
            .is_some_and(|row| row.sender_device_pk.is_none()))
    }

    /// The event for an attachment row's new state; None when the row
    /// is gone.
    pub(super) fn attachment_event(
        &self,
        att: &ChatAttachmentRow,
        state: i32,
        transferred_bytes: u64,
        fail_code: i32,
    ) -> Result<Option<ChatEvent>, ChatError> {
        let Some(group_id) = self.row_group(att.local_seq)? else {
            return Ok(None);
        };
        Ok(Some(ChatEvent::AttachmentState {
            group_id,
            local_seq: att.local_seq,
            state,
            transferred_bytes,
            fail_code,
        }))
    }

    /// A transfer job's byte count (docs/15 §6.5) on a row that is still
    /// transferring; the event, or None when the row is gone or done.
    pub fn set_attachment_progress(
        &mut self,
        local_seq: u64,
        transferred_bytes: u64,
    ) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if !matches!(att.transfer_state, ATTACHMENT_UPLOADING | ATTACHMENT_DOWNLOADING) {
            return Ok(None);
        }
        self.store()
            .chat_set_attachment_state(local_seq, att.transfer_state, transferred_bytes, 0, self.now())?;
        self.attachment_event(&att, att.transfer_state, transferred_bytes, 0)
    }

    /// The oldest own row still UPLOADING, as a target for the upload job
    /// (docs/15 §6.3), and the events so far. One whose kept file is gone
    /// or whose route ticket cannot be read is FAILED with `9002` on the
    /// way and never taken. None when nothing is left; one job at a time
    /// is the caller's business.
    pub fn next_attachment_upload(
        &mut self,
    ) -> Result<(Option<UploadTarget>, Vec<ChatEvent>), ChatError> {
        let waiting = self.store().chat_list_attachments_in_state(ATTACHMENT_UPLOADING)?;
        let mut events = Vec::new();
        for att in waiting {
            if !self.own_row(att.local_seq)? {
                continue;
            }
            // Too big for the relays: it only goes over the LAN, and its
            // message is offered by the direct transfer.
            if over_relay_limit(&att.meta) {
                continue;
            }
            match self.attachment_upload_target(att.local_seq) {
                Ok(Some(target)) => {
                    events.extend(self.attachment_event(&att, ATTACHMENT_UPLOADING, 0, 0)?);
                    return Ok((Some(target), events));
                }
                Ok(None) => {}
                // The original is gone: the row reads as a failed send.
                Err(ChatError::AttachmentFileGone) => {
                    events.extend(self.fail_attachment(att.local_seq, ATTACHMENT_FAIL_ALL_RELAYS)?);
                }
                // No ticket for its group any more: it cannot be uploaded,
                // and must not hold back the rows behind it.
                Err(err) => {
                    tracing::warn!(
                        local_seq = att.local_seq,
                        error = %err,
                        "an attachment could not be queued for upload"
                    );
                    events.extend(self.fail_attachment(att.local_seq, ATTACHMENT_FAIL_ALL_RELAYS)?);
                }
            }
        }
        Ok((None, events))
    }

    /// Everything the download of a waiting row needs, and the row set to
    /// DOWNLOADING from zero. None when the row is gone or no longer
    /// waits: not REMOTE, and not DOWNLOADING behind a job that died —
    /// `ChatService::poll_transfers` asks only while no download is
    /// running, so a row a live job holds never comes here.
    fn attachment_download_target(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<DownloadTarget>, ChatError> {
        let Some(dir) = self.attachment_dir.clone() else {
            return Ok(None);
        };
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if !matches!(att.transfer_state, ATTACHMENT_REMOTE | ATTACHMENT_DOWNLOADING) {
            return Ok(None);
        }
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        let ticket = self.group_route_ticket(row.group_id)?;
        let target = DownloadTarget {
            local_seq,
            file_id: att.file_id.clone(),
            route_id: ticket_route_id(&ticket)?,
            epoch: self.mls.epoch(row.group_id).map_err(ChatError::Mls)?,
            ticket,
            meta,
            part_path: dir.join(format!("{}.part", att.file_id)),
        };
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_DOWNLOADING, 0, 0, self.now())?;
        Ok(Some(target))
    }

    /// The next row to download (docs/15 §6.4, ★15): the oldest REMOTE row
    /// — or DOWNLOADING row a dead job left behind — that is not past its
    /// expiry, and the events so far. A row with no
    /// address this build can fetch — and one whose meta never got its
    /// expiry (a finished upload always writes one), which no clock could
    /// fetch under — is FAILED with `9001` on the way and never taken; one
    /// whose route ticket cannot be read is FAILED with `9002`; one past
    /// its expiry is left alone. None when nothing is left — also on a
    /// core without an attachments directory.
    pub fn next_attachment_download(
        &mut self,
    ) -> Result<(Option<DownloadTarget>, Vec<ChatEvent>), ChatError> {
        if self.attachment_dir.is_none() {
            return Ok((None, Vec::new()));
        }
        let now = self.now();
        // REMOTE rows and the DOWNLOADING ones a dead job left behind,
        // oldest first across both. A row a live job holds is never
        // looked at: the caller asks only while no download is running.
        let mut waiting = self.store().chat_list_attachments_in_state(ATTACHMENT_REMOTE)?;
        waiting.extend(self.store().chat_list_attachments_in_state(ATTACHMENT_DOWNLOADING)?);
        waiting.sort_by_key(|att| att.local_seq);
        let mut events = Vec::new();
        for att in waiting {
            let meta = AttachmentMeta::decode(att.meta.as_slice()).ok();
            match relay_verdict(meta.as_ref(), self.lan_direct) {
                RelayVerdict::Take => {}
                // A direct address with the switch on: the pull's row alone.
                RelayVerdict::Leave => continue,
                // Only a direct copy exists and the switch is off: the card
                // says so until the user turns it on.
                RelayVerdict::ParkNotOnLan => {
                    events.extend(self.direct_wait(att.local_seq, ATTACHMENT_WAIT_NOT_ON_LAN, now)?.into_iter());
                    continue;
                }
            }
            // 0 means no expiry was ever written: a finished upload
            // always seals one, so the row is hostile or half-written
            // and no clock would fetch it — it fails below with the
            // addressless rows instead of sitting REMOTE forever or
            // being handed to the download job.
            let dated = meta.as_ref().is_some_and(|meta| meta.expires_at_ms > 0);
            let expired = meta.as_ref().is_some_and(|meta| meta.expires_at_ms > 0 && now >= meta.expires_at_ms);
            let fetchable = dated
                && meta
                    .as_ref()
                    .is_some_and(|meta| meta.locations.iter().any(|l| parse_blob_location(l).is_some()));
            if expired {
                continue;
            }
            if !fetchable {
                events.extend(self.attachment_download_failed(
                    att.local_seq,
                    &att.file_id,
                    ATTACHMENT_FAIL_NO_LOCATION,
                )?);
                continue;
            }
            match self.attachment_download_target(att.local_seq) {
                Ok(Some(target)) => {
                    events.extend(self.attachment_event(&att, ATTACHMENT_DOWNLOADING, 0, 0)?);
                    return Ok((Some(target), events));
                }
                Ok(None) => {}
                // No ticket for its group any more: not fetchable, and it
                // must not hold back the rows behind it.
                Err(err) => {
                    tracing::warn!(
                        local_seq = att.local_seq,
                        error = %err,
                        "an attachment could not be queued for download"
                    );
                    events.extend(self.attachment_download_failed(
                        att.local_seq,
                        &att.file_id,
                        ATTACHMENT_FAIL_ALL_RELAYS,
                    )?);
                }
            }
        }
        Ok((None, events))
    }

    /// The download of `local_seq` wrote the whole file (docs/15 §6.4,
    /// step 6): the half file becomes `<file_id>` and the row is READY,
    /// its count the whole plain size. The row gone meanwhile — cleared
    /// while the last chunks landed — the file goes with it.
    pub fn attachment_downloaded(
        &mut self,
        local_seq: u64,
        file_id: &str,
    ) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            self.discard_attachment_files(file_id);
            return Ok(None);
        };
        if att.file_id != file_id || att.transfer_state != ATTACHMENT_DOWNLOADING {
            self.discard_attachment_files(file_id);
            return Ok(None);
        }
        let Some(dir) = self.attachment_dir.as_deref() else {
            return Ok(None);
        };
        let part = dir.join(format!("{file_id}.part"));
        if let Err(err) = std::fs::rename(&part, dir.join(file_id)) {
            // The download is over as far as the job knows, and the file
            // is not where the row can show it from.
            tracing::warn!(local_seq, error = %err, "a finished download could not be moved into place");
            let _ = std::fs::remove_file(&part);
            return Ok(self
                .attachment_download_failed(local_seq, file_id, ATTACHMENT_FAIL_ALL_RELAYS)?
                .into_iter()
                .next());
        }
        let now = self.now();
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_READY, att.plain_size, 0, now)?;
        self.attachment_event(&att, ATTACHMENT_READY, att.plain_size, 0)
    }

    /// The download of `local_seq` failed (docs/15 §6.4): the row is FAILED
    /// with the code and nothing of the file stays behind — save the half
    /// file of a LAN pull that failed for want of room (9005), which its
    /// retry goes on from. The row gone meanwhile: whatever the job wrote
    /// goes too, and there is no event.
    pub fn attachment_download_failed(
        &mut self,
        local_seq: u64,
        file_id: &str,
        fail_code: i32,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let att = self.store().chat_get_attachment(local_seq)?;
        // A LAN pull that failed for want of room goes on from its half
        // file once room was made: what landed stays.
        if fail_code != ATTACHMENT_FAIL_NO_SPACE {
            self.discard_attachment_files(file_id);
        }
        let Some(att) = att.filter(|att| att.file_id == file_id) else {
            return Ok(Vec::new());
        };
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_FAILED, 0, fail_code, self.now())?;
        Ok(self.attachment_event(&att, ATTACHMENT_FAILED, 0, fail_code)?.into_iter().collect())
    }

    /// The user's retry of a failed download (docs/15 §6.4): back to
    /// DOWNLOADING from zero. `Malformed` when `plan_retry` does not say
    /// `Download`.
    pub fn retry_attachment_download(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<DownloadTarget>, ChatError> {
        if self.plan_retry(local_seq)? != Some(RetryPlan::Download) {
            return Err(ChatError::Malformed);
        }
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_REMOTE, 0, 0, self.now())?;
        self.attachment_download_target(local_seq)
    }

    /// Startup recovery (docs/15 §6.6) for rows whose job did not survive
    /// the last run: an upload left UPLOADING is a failed send, a download
    /// left DOWNLOADING is back to REMOTE, a finished file that is not on
    /// disk is fetched again, and files no row names are deleted. Returns
    /// the events. Nothing to do without an attachments directory.
    pub fn recover_attachments(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        if self.attachment_dir.is_none() {
            return Ok(Vec::new());
        }
        let now = self.now();
        let mut events = Vec::new();
        for att in self.store().chat_list_attachments_in_state(ATTACHMENT_UPLOADING)? {
            // Too big for the relays: no upload ever started, and the direct
            // transfer offers its message once the poll runs.
            if over_relay_limit(&att.meta) {
                continue;
            }
            events.extend(self.fail_attachment(att.local_seq, ATTACHMENT_FAIL_ALL_RELAYS)?);
        }
        for att in self.store().chat_list_attachments_in_state(ATTACHMENT_DOWNLOADING)? {
            self.store()
                .chat_set_attachment_state(att.local_seq, ATTACHMENT_REMOTE, 0, 0, now)?;
            events.extend(self.attachment_event(&att, ATTACHMENT_REMOTE, 0, 0)?);
        }
        for att in self.store().chat_list_attachments_in_state(ATTACHMENT_READY)? {
            if self.kept_file(&att.file_id).is_some() {
                continue;
            }
            // Gone and past its expiry: the relays are done with it, and
            // the card says so already.
            let live = AttachmentMeta::decode(att.meta.as_slice())
                .map(|meta| now < meta.expires_at_ms)
                .unwrap_or(false);
            // A file with a direct address has no expiry: it is served from
            // here while the row is, never fetched again.
            let live = live || AttachmentMeta::decode(att.meta.as_slice()).is_ok_and(|meta| has_direct_location(&meta));
            if !live {
                continue;
            }
            self.store()
                .chat_set_attachment_state(att.local_seq, ATTACHMENT_REMOTE, 0, 0, now)?;
            events.extend(self.attachment_event(&att, ATTACHMENT_REMOTE, 0, 0)?);
        }
        let dir = self.attachment_dir.as_deref().expect("checked above");
        self.sweep_attachment_files(dir);
        Ok(events)
    }

    /// Delete what no row names (docs/15 §6.6): a finished file without a
    /// row, a dead job's half file, and whatever a dead bitmap write left.
    /// The half file and the bitmap of a row that still waits for its
    /// sender over the LAN stay (LAN direct transfer spec §8), as do those
    /// of a row that failed for want of room: its retry goes on from what
    /// landed.
    pub(super) fn sweep_attachment_files(&self, dir: &std::path::Path) {
        let kept: HashSet<String> = match self.store().chat_attachment_file_ids() {
            Ok(kept) => kept.into_iter().collect(),
            Err(err) => {
                tracing::warn!(error = %err, "the attachments on disk were not swept");
                return;
            }
        };
        let resumable: HashSet<String> = match (
            self.store().chat_inbound_attachments_in_state(ATTACHMENT_REMOTE),
            self.store().chat_inbound_attachments_in_state(ATTACHMENT_FAILED),
        ) {
            (Ok(waiting), Ok(failed)) => waiting
                .into_iter()
                .chain(failed.into_iter().filter(|att| att.fail_code == ATTACHMENT_FAIL_NO_SPACE))
                .filter(|att| AttachmentMeta::decode(att.meta.as_slice()).is_ok_and(|meta| has_direct_location(&meta)))
                .map(|att| att.file_id)
                .collect(),
            _ => HashSet::new(),
        };
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) => {
                tracing::warn!(error = %err, "the attachments directory could not be read");
                return;
            }
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if let Some(id) = stale_leftover(name, &kept, &resumable) {
                remove_leftover(&dir, name, &id);
            }
        }
    }

    /// The user's retry of a failed upload (docs/15 §6.3): back to
    /// UPLOADING and R0; the caller starts the upload from the target.
    /// `Malformed` when `plan_retry` does not say `Upload`.
    pub fn retry_attachment_upload(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<UploadTarget>, ChatError> {
        if self.plan_retry(local_seq)? != Some(RetryPlan::Upload) {
            return Err(ChatError::Malformed);
        }
        let now = self.now();
        self.store()
            .chat_set_outbound_state(local_seq, crate::state::STATE_R0, now)?;
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_UPLOADING, 0, 0, now)?;
        self.attachment_upload_target(local_seq)
    }
}

/// The id behind a file in the attachments directory when nothing keeps
/// it. A whole file goes when no row names it; a half file or its bitmap
/// goes when no row can still resume it — no job is running at a sweep,
/// so it is a dead one's. A bitmap's write-ahead copy always goes.
/// `kept` are every row's file ids, `resumable` those of the half files a
/// LAN pull may resume.
fn stale_leftover<'a>(name: &'a str, kept: &HashSet<String>, resumable: &HashSet<String>) -> Option<&'a str> {
    let (id, kind) = match (name.strip_suffix(".bitmap.tmp"), name.strip_suffix(".bitmap"), name.strip_suffix(".part")) {
        (Some(id), _, _) => (id, Leftover::Always),
        (None, Some(id), _) => (id, Leftover::Resumable),
        (None, None, Some(id)) => (id, Leftover::Resumable),
        (None, None, None) => (name, Leftover::Whole),
    };
    let shaped = id.len() == 2 * crate::attachment::ATTACHMENT_HASH_BYTES
        && id.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase());
    let stale = match kind {
        Leftover::Whole => !kept.contains(id),
        Leftover::Resumable => !resumable.contains(id),
        Leftover::Always => true,
    };
    (shaped && stale).then_some(id)
}

/// What a file in the attachments directory is, by its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leftover {
    Whole,
    Resumable,
    /// A bitmap's write-ahead copy: never anything's to keep.
    Always,
}

/// Delete one leftover file; a file that will not go is said once.
fn remove_leftover(dir: &std::path::Path, name: &str, id: &str) {
    if let Err(err) = std::fs::remove_file(dir.join(name)) {
        tracing::warn!(file = %name, id, error = %err, "an attachment file no row names stayed on disk");
    }
}
