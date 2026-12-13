//! The LAN direct transfer as the service runs it (spec §4–§8): what this
//! device answers LAN peers, what it pulls from them, how a pull's reports
//! land, the messages of files too big for the relays, and the switch. The
//! rules are on `ChatCore` (`direct_rows.rs`) and the one pull on
//! `DirectHub`; this file only sequences them.
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};
use ocn_client::direct::{DirectInbound, PeerBlobInbound};
use ocn_proto::v1::peer_blob_request::Request;
use ocn_proto::v1::peer_blob_response::Response;
use ocn_proto::v1::{
    PeerBlobDoneRequest, PeerBlobDoneResponse, PeerBlobGetRequest, PeerBlobGetResponse,
    PeerBlobHeadRequest, PeerBlobHeadResponse, PeerBlobProbeRequest, PeerBlobProbeResponse,
    PeerBlobRequest, PeerBlobResponse,
};

use super::direct_rows::{device_key_of, DirectHead};
use super::*;
use crate::attachment::{AttachmentError, AttachmentKey, ATTACHMENT_HASH_BYTES};
use crate::attachment_direct::{
    p2p_location, ATTACHMENT_FAIL_NO_SPACE, ATTACHMENT_WAIT_SENDER, DIRECT_REFUSAL_BUSY,
    DIRECT_REFUSAL_NOT_ALLOWED, DIRECT_REFUSAL_NOT_OFFERED, DIRECT_REFUSAL_NO_SPACE,
};
use crate::direct::{room_for, DirectReport, DirectStop};
use crate::disk::has_direct_room;
use crate::ingest::{wire_chunk, wire_chunk_count, wire_plain_bytes};

/// Peers this device answers `get` for at the same time (spec §7.4).
const SERVING_MAX: usize = 2;
/// Files a peer may have asked for (`head`) in one session.
const FILES_PER_SESSION: usize = 4;
/// Probes a peer may send a minute before it is told to wait.
const PROBES_PER_MINUTE: usize = 6;
const PROBE_WINDOW: Duration = Duration::from_secs(60);
/// A session nobody asked anything for this long is dropped.
const SESSION_IDLE: Duration = Duration::from_secs(120);
/// How long the one probe before a direct-only DM message may take.
const PROBE_WAIT: Duration = Duration::from_secs(3);
/// Rows looked at per round when a pull slot is free: a row the disk has
/// no room for fails where it stands, so the round stays bounded.
const PULLS_PER_POLL: usize = 8;

/// What is known about the receiver of a direct-only message before its
/// message goes out.
enum Probed {
    /// Nobody is asked: the card does not wait.
    Reached,
    /// Not asked either, and the card waits until a receiver pulls.
    Waiting,
    /// The one member of the conversation, to be asked from a task.
    Peer(PeerId),
}

/// Ask `peer` whether it is on this LAN and willing to take a file of
/// `plain_size` bytes (spec §5). Whatever goes wrong reads as "not on
/// this LAN": the receiver's own probe, when it pulls, asks again.
async fn probe_peer(rpc: ocn_client::node::ClientSender, peer: PeerId, plain_size: u64) -> bool {
    let ask = PeerBlobRequest { request: Some(Request::Probe(PeerBlobProbeRequest { plain_size })) };
    let answer = tokio::time::timeout(PROBE_WAIT, async {
        rpc.direct_connect(peer).await?;
        rpc.peer_blob_rpc(peer, ask.encode_to_vec()).await
    })
    .await;
    let Ok(Ok(bytes)) = answer else {
        return false;
    };
    let probe = PeerBlobResponse::decode(bytes.as_slice()).ok().and_then(|response| response.response);
    matches!(probe, Some(Response::Probe(PeerBlobProbeResponse { ok: true, .. })))
}

/// One file this device answers a LAN peer's `get` for.
#[derive(Clone)]
struct ServedFile {
    local_seq: u64,
    cipher_hash: [u8; ATTACHMENT_HASH_BYTES],
    kept_path: PathBuf,
    key: AttachmentKey,
    meta: AttachmentMeta,
}

/// What a peer asked for with `head`: all its later `get` may read.
struct ServeSession {
    files: Vec<ServedFile>,
    last_activity: Instant,
}

impl Default for ServeSession {
    fn default() -> Self {
        Self { files: Vec::new(), last_activity: Instant::now() }
    }
}

/// The peers this device answers right now, and how often each asked.
#[derive(Default)]
pub(super) struct Serving {
    sessions: HashMap<PeerId, ServeSession>,
    probes: HashMap<PeerId, Vec<Instant>>,
}

impl Serving {
    /// Whether a peer not at the table would be a third one.
    fn is_full(&self, peer: &PeerId) -> bool {
        !self.sessions.contains_key(peer) && self.sessions.len() >= SERVING_MAX
    }

    /// Count a probe from `peer`; whether it went past its minute's share.
    fn probe_exhausted(&mut self, peer: &PeerId) -> bool {
        let now = Instant::now();
        let probes = self.probes.entry(*peer).or_default();
        probes.retain(|at| now.duration_since(*at) < PROBE_WINDOW);
        probes.push(now);
        probes.len() > PROBES_PER_MINUTE
    }

    /// Admit a file for `peer`; false when this device already answers
    /// two others.
    fn admit(&mut self, peer: PeerId, file: ServedFile) -> bool {
        if self.is_full(&peer) {
            return false;
        }
        let session = self.sessions.entry(peer).or_default();
        session.files.retain(|kept| kept.cipher_hash != file.cipher_hash);
        if session.files.len() >= FILES_PER_SESSION {
            session.files.remove(0);
        }
        session.files.push(file);
        session.last_activity = Instant::now();
        true
    }

    /// The file `peer` asked for with this cipher hash, if it did. Every
    /// later ask (`get`, `done`) touches the session, so a pull longer
    /// than the idle limit keeps it — and its receipt.
    fn file_of(&mut self, peer: &PeerId, cipher_hash: &[u8]) -> Option<ServedFile> {
        let session = self.sessions.get_mut(peer)?;
        session.last_activity = Instant::now();
        session.files.iter().find(|file| file.cipher_hash.as_slice() == cipher_hash).cloned()
    }

    /// End what `peer` may read of one file.
    fn forget(&mut self, peer: &PeerId, cipher_hash: &[u8]) {
        if let Some(session) = self.sessions.get_mut(peer) {
            session.files.retain(|file| file.cipher_hash.as_slice() != cipher_hash);
        }
    }

    /// Drop the sessions that went quiet and the probe counts that ran out.
    fn expire(&mut self) {
        self.sessions.retain(|_, session| session.last_activity.elapsed() < SESSION_IDLE);
        self.probes.retain(|_, probes| probes.iter().any(|at| at.elapsed() < PROBE_WINDOW));
    }
}

impl ChatService {
    /// The direct transfer's report round of a pump iteration (spec §7):
    /// the LAN peers' requests are answered, what the pull and the served
    /// reads said lands on the rows. Starting what waits is the caller's
    /// (`start_waiting_direct`). Returns the events.
    pub(super) async fn poll_direct(&mut self) -> Vec<ChatEvent> {
        let mut events = Vec::new();
        loop {
            let inbound = match self.direct.next_inbound() {
                Some(inbound) => inbound,
                None => break,
            };
            events.extend(self.answer_direct(inbound).await);
        }
        self.serving.expire();
        let now = self.core.now();
        // Each probe of a direct-only message's receiver answers here, on
        // the round after it ended.
        for (local_seq, reached) in self.direct.take_probed() {
            let landed = self.core.direct_offered(local_seq, !reached, now);
            events.extend(self.landed(landed, local_seq, "direct-only offer"));
        }
        for (local_seq, served_bytes) in self.direct.take_served() {
            let landed = self.core.direct_served(local_seq, served_bytes, now);
            events.extend(self.landed(landed, local_seq, "LAN serving"));
        }
        while let Some(report) = self.direct.take_report() {
            events.extend(self.on_direct_report(report));
        }
        self.direct.settle();
        // A pull whose job died without a word: the row waits for its sender.
        if let Some(row) = self.direct.dangling_row() {
            let landed = self.core.direct_wait(row.local_seq, ATTACHMENT_WAIT_SENDER, now);
            events.extend(self.landed(landed, row.local_seq, "a direct pull went silent"));
        }
        events
    }

    /// Start what waits (spec §6): the messages of direct-only files, then
    /// a pull for the oldest waiting row. The store is read only when
    /// something may have arrived.
    pub(super) async fn start_waiting_direct(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        // `take_dirty` already took the mark: put it back on a failure.
        if !self.direct.take_dirty() && self.offers.is_empty() {
            return Ok(Vec::new());
        }
        let mut events = Vec::new();
        // Off: a direct-only message waits for the switch, since its file
        // has no other way to go; the mark stays for the switch-on.
        if !self.core.lan_direct_on() {
            self.direct.mark_dirty();
            return Ok(events);
        }
        for local_seq in self.core.direct_offers_pending()? {
            if !self.offers.contains(&local_seq) {
                self.offers.push_back(local_seq);
            }
        }
        while let Some(local_seq) = self.offers.pop_front() {
            self.offer_direct_only(local_seq, &mut events).await;
        }
        self.start_waiting_pulls(&mut events);
        Ok(events)
    }

    /// Pulls, while the one slot is free and rows wait. A row that cannot
    /// fit on disk fails with `9005`; one that had a wait code loses it.
    fn start_waiting_pulls(&mut self, events: &mut Vec<ChatEvent>) {
        for _ in 0..PULLS_PER_POLL {
            if self.direct.pull_running() {
                return;
            }
            let now = self.core.now();
            let target = match self.core.next_direct_download(now) {
                Ok(Some(target)) => target,
                Ok(None) => return,
                Err(err) => {
                    self.direct.mark_dirty();
                    tracing::warn!(error = %err, "waiting direct transfers could not be started");
                    return;
                }
            };
            let local_seq = target.local_seq;
            if !room_for(&target, &self.attachments_dir) {
                let landed =
                    self.core.attachment_download_failed(local_seq, &target.file_id, ATTACHMENT_FAIL_NO_SPACE);
                events.extend(self.landed(landed, local_seq, "no room for a direct file"));
                continue;
            }
            let landed = self.core.direct_wait(local_seq, 0, now);
            events.extend(self.landed(landed, local_seq, "a direct pull starts"));
            let dir = self.attachments_dir.clone();
            self.direct.start_pull(self.handle.sender(), target, dir);
        }
    }

    /// A pull's report on its row.
    fn on_direct_report(&mut self, report: DirectReport) -> Vec<ChatEvent> {
        self.direct.mark_dirty();
        match report {
            DirectReport::Progress { local_seq, transferred_bytes } => {
                let landed =
                    self.core.set_direct_progress(local_seq, transferred_bytes).map(|event| vec![event]);
                self.landed(landed, local_seq, "direct pull progress")
            }
            DirectReport::Done { local_seq, file_id } => {
                let landed = self.core.direct_pulled(local_seq, &file_id, self.core.now());
                let events = self.landed(landed, local_seq, "direct pull finish");
                self.acknowledge_pull(local_seq);
                events
            }
            DirectReport::Stopped { local_seq, file_id, stop } => {
                let landed = self.core.direct_stopped(local_seq, &file_id, stop, self.core.now());
                match landed {
                    // The relays fetch it from here on.
                    Ok((true, _)) => {
                        self.transfers.mark_dirty();
                        Vec::new()
                    }
                    Ok((false, events)) => events,
                    Err(err) => {
                        tracing::warn!(local_seq, error = %err, "a stopped direct pull could not land");
                        Vec::new()
                    }
                }
            }
        }
    }

    /// Tell the sender the file arrived (spec §6), so its card counts this
    /// device. Sent off this round: a sender that cannot be reached now is
    /// told by nothing — its card catches up when this device answers.
    fn acknowledge_pull(&self, local_seq: u64) {
        let Some((sender, cipher_hash)) = self.core.direct_sender_of(local_seq) else {
            return;
        };
        let ask = PeerBlobDoneRequest { cipher_hash: cipher_hash.to_vec() };
        let rpc = self.handle.sender();
        tokio::spawn(async move {
            let sent = async {
                rpc.direct_connect(sender).await?;
                rpc.peer_blob_rpc(sender, PeerBlobRequest { request: Some(Request::Done(ask)) }.encode_to_vec())
                    .await
            }
            .await;
            if let Err(err) = sent {
                tracing::debug!(local_seq, error = %err, "the sender was not told its file arrived");
            }
        });
    }

    /// A small file's addresses with this device's direct one after the
    /// relays', while the direct transfer is on: the receiver pulls what
    /// it can and falls back to the relays (spec §5).
    pub(super) fn with_direct_locations(&self, local_seq: u64, mut locations: Vec<String>) -> Vec<String> {
        if !self.core.lan_direct_on() {
            return locations;
        }
        if let Ok(Some((_group_id, cipher_hash))) = self.core.direct_own_shape(local_seq) {
            locations.push(p2p_location(&self.handle.peer_id(), &cipher_hash));
        }
        locations
    }

    /// Send the message of a file too big for the relays (spec §5): its
    /// only address is this device's, and it has no expiry. In a DM the
    /// receiver is asked first whether it is on this LAN; in a group
    /// nobody is, and the card waits for the first of them to pull.
    async fn offer_direct_only(&mut self, local_seq: u64, events: &mut Vec<ChatEvent>) {
        let shape = match self.core.direct_own_shape(local_seq) {
            Ok(shape) => shape,
            Err(err) => {
                tracing::warn!(local_seq, error = %err, "a direct-only attachment's row could not be read");
                return;
            }
        };
        let Some((group_id, cipher_hash)) = shape else {
            return;
        };
        let location = p2p_location(&self.handle.peer_id(), &cipher_hash);
        let envelope = match self.core.finish_attachment(local_seq, vec![location], 0) {
            Ok(Some((envelope, _ticket, ready))) => {
                events.extend(ready);
                envelope
            }
            Ok(None) => return,
            Err(err) => {
                tracing::warn!(local_seq, error = %err, "a direct-only attachment could not be sealed");
                let landed = self.core.attachment_send_failed(local_seq);
                events.extend(self.landed(landed, local_seq, "send failure"));
                return;
            }
        };
        // The receiver is asked from a task of its own: one that does not
        // answer costs the probe's whole wait, and that must not hold the
        // pump round. Until the answer lands the card reads as sent.
        let plain_size = self.row_plain_size(local_seq);
        let waiting = match self.probed(group_id) {
            Probed::Reached => Some(false),
            Probed::Waiting => Some(true),
            Probed::Peer(peer) => {
                self.ask_receiver(peer, plain_size, local_seq);
                None
            }
        };
        if let Some(waiting) = waiting {
            let landed = self.core.direct_offered(local_seq, waiting, self.core.now());
            events.extend(self.landed(landed, local_seq, "direct-only offer"));
        }
        let relays = self.relays.clone();
        match self.submit_round(local_seq, envelope, &relays).await {
            Ok((_seq, round_events)) => events.extend(round_events),
            Err(err) => {
                tracing::warn!(local_seq, error = %err, "a direct-only attachment's message could not be submitted")
            }
        }
    }

    /// Whether the receiver of a direct-only message was found on this LAN
    /// without asking (spec §5): nobody is asked in a group, and a
    /// conversation this device no longer holds, or one without exactly
    /// one other member, reads as not reached.
    fn probed(&self, group_id: [u8; 32]) -> Probed {
        let Ok(Some(record)) = self.core.store().chat_get_conversation(group_id) else {
            return Probed::Waiting;
        };
        if record.kind != "dm" {
            return Probed::Reached;
        }
        match self.core.direct_member_peers(group_id).as_slice() {
            [peer] => Probed::Peer(*peer),
            _ => Probed::Waiting,
        }
    }

    /// Ask `peer` whether it is on this LAN and willing to take a file of
    /// `plain_size` bytes, for the own row `local_seq`: the answer is
    /// queued for the next round, which it wakes.
    fn ask_receiver(&self, peer: PeerId, plain_size: u64, local_seq: u64) {
        let rpc = self.handle.sender();
        let answers = self.direct.probe_sender();
        let notify = self.direct.notify_arc();
        tokio::spawn(async move {
            let _ = answers.send((local_seq, probe_peer(rpc, peer, plain_size).await));
            notify.notify_one();
        });
    }

    /// A row's file size, for the probe before a direct-only DM message.
    fn row_plain_size(&self, local_seq: u64) -> u64 {
        self.core
            .store()
            .chat_get_attachment(local_seq)
            .ok()
            .flatten()
            .map(|att| att.plain_size)
            .unwrap_or(0)
    }


    /// Answer one inbound request; a disconnected peer loses its session.
    async fn answer_direct(&mut self, inbound: DirectInbound) -> Vec<ChatEvent> {
        match inbound {
            DirectInbound::Disconnected(peer) => {
                self.serving.sessions.remove(&peer);
                Vec::new()
            }
            DirectInbound::Request(PeerBlobInbound { id, peer, request }) => {
                self.answer_peer_blob(id, peer, request).await
            }
        }
    }

    /// Answer by kind. A `get` answers itself from the task that reads
    /// the chunk, and a `done` lands on a row.
    async fn answer_peer_blob(&mut self, id: u64, peer: PeerId, request: PeerBlobRequest) -> Vec<ChatEvent> {
        let answer = match request.request {
            Some(Request::Probe(ask)) => self.answer_probe(&peer, ask.plain_size),
            Some(Request::Head(ask)) => self.answer_head(&peer, ask),
            Some(Request::Get(ask)) => {
                self.answer_get(id, &peer, ask);
                return Vec::new();
            }
            Some(Request::Done(ask)) => return self.answer_done(id, &peer, ask),
            None => return Vec::new(),
        };
        self.answer_now(id, answer);
        Vec::new()
    }

    /// Is this device willing and free to serve (spec §5). A device this
    /// one shares no conversation with, a pull of its own running, two
    /// peers already answered, a prober past its share, and no room on
    /// disk each read as "not now" or "not you": nothing here tells a
    /// stranger that anybody sent a file.
    fn answer_probe(&mut self, peer: &PeerId, plain_size: u64) -> Response {
        let refusal = if !self.core.lan_direct_on() || !self.core.direct_knows_device(peer) {
            DIRECT_REFUSAL_NOT_ALLOWED
        } else if self.direct.pull_running() || self.serving.is_full(peer) || self.serving.probe_exhausted(peer) {
            DIRECT_REFUSAL_BUSY
        } else if !has_direct_room(&self.attachments_dir, plain_size) {
            DIRECT_REFUSAL_NO_SPACE
        } else {
            0
        };
        Response::Probe(PeerBlobProbeResponse { ok: refusal == 0, refusal })
    }

    /// What a peer may pull: the file's shape, or the same refusal for
    /// "not sent here", "not for you" and "gone".
    fn answer_head(&mut self, peer: &PeerId, ask: PeerBlobHeadRequest) -> Response {
        let mut head = PeerBlobHeadResponse::default();
        let admitted = self.admit_head(peer, &ask.cipher_hash, &mut head);
        head.offered = admitted == Some(true);
        head.refusal = match admitted {
            Some(true) => 0,
            Some(false) => DIRECT_REFUSAL_BUSY,
            None => DIRECT_REFUSAL_NOT_ALLOWED,
        };
        Response::Head(head)
    }

    /// Admit what `peer` asked for and fill the file's shape into `head`:
    /// None when this device offers it nothing for that hash, false when
    /// it already answers two others.
    fn admit_head(&mut self, peer: &PeerId, cipher_hash: &[u8], head: &mut PeerBlobHeadResponse) -> Option<bool> {
        let (local_seq, meta, key, kept_path) = match self.core.direct_head(peer, cipher_hash) {
            Ok(DirectHead::Offered { local_seq, meta, key, kept_path }) => (local_seq, meta, key, kept_path),
            Ok(DirectHead::Missing) => return None,
            Err(err) => {
                tracing::warn!(error = %err, "a LAN peer's file lookup failed");
                return None;
            }
        };
        let Ok(cipher_hash) = <[u8; ATTACHMENT_HASH_BYTES]>::try_from(cipher_hash) else {
            return None;
        };
        let admitted = self.serving.admit(*peer, ServedFile { local_seq, cipher_hash, kept_path, key, meta: meta.clone() });
        if admitted {
            head.chunk_count = wire_chunk_count(&meta);
            head.cipher_size = meta.cipher_size;
            head.chunk_size = meta.chunk_size;
        }
        Some(admitted)
    }

    /// One wire chunk, read off this thread and answered from the task
    /// that read it: a pump iteration never waits on a disk.
    fn answer_get(&mut self, id: u64, peer: &PeerId, ask: PeerBlobGetRequest) {
        let Some(ServedFile { local_seq, kept_path, key, meta, .. }) = self.serving.file_of(peer, &ask.cipher_hash)
        else {
            let got = PeerBlobGetResponse { refusal: DIRECT_REFUSAL_NOT_OFFERED, ..Default::default() };
            self.answer_now(id, Response::Get(got));
            return;
        };
        let chunk_index = ask.chunk_index;
        let plain_bytes = wire_plain_bytes(&meta, chunk_index);
        let rpc = self.handle.sender();
        let served = self.direct.served_sender();
        let notify = self.direct.notify_arc();
        tokio::spawn(async move {
            let read = tokio::task::spawn_blocking(move || wire_chunk(&kept_path, &key, &meta, chunk_index))
                .await
                .unwrap_or_else(|join_err| {
                    tracing::warn!(local_seq, error = %join_err, "a wire chunk could not be read");
                    Err(AttachmentError::Io)
                });
            let got = match read {
                Ok(chunk) => {
                    let _ = served.send((local_seq, plain_bytes));
                    PeerBlobGetResponse { chunk, ..Default::default() }
                }
                Err(err) => {
                    tracing::warn!(local_seq, error = %err, "a wire chunk could not be read");
                    PeerBlobGetResponse { refusal: DIRECT_REFUSAL_NOT_OFFERED, ..Default::default() }
                }
            };
            let payload = PeerBlobResponse { response: Some(Response::Get(got)) }.encode_to_vec();
            if let Err(err) = rpc.peer_blob_respond(id, payload).await {
                tracing::debug!(error = %err, "a LAN peer's chunk could not be sent");
            }
            notify.notify_one();
        });
    }

    /// The receiver has the whole file (spec §6): its device is counted on
    /// the row, and what it was allowed for this file ends.
    fn answer_done(&mut self, id: u64, peer: &PeerId, ask: PeerBlobDoneRequest) -> Vec<ChatEvent> {
        let Some(file) = self.serving.file_of(peer, &ask.cipher_hash) else {
            return Vec::new();
        };
        self.serving.forget(peer, &ask.cipher_hash);
        let mut events = Vec::new();
        if let Some(device) = device_key_of(peer) {
            let landed = self.core.direct_note_received(file.local_seq, &device, self.core.now());
            events.extend(self.landed(landed, file.local_seq, "a LAN receiver's receipt"));
        }
        self.answer_now(id, Response::Done(PeerBlobDoneResponse {}));
        events
    }

    /// Answer an inbound request from a task of its own.
    fn answer_now(&self, id: u64, answer: Response) {
        let rpc = self.handle.sender();
        tokio::spawn(async move {
            let payload = PeerBlobResponse { response: Some(answer) }.encode_to_vec();
            if let Err(err) = rpc.peer_blob_respond(id, payload).await {
                tracing::debug!(error = %err, "a LAN peer's request could not be answered");
            }
        });
    }

    /// Turn LAN direct file transfer on or off for this run, listening on
    /// the given addresses. Off stops a running pull — its row goes back
    /// to the relays or waits — and leaves the rest where it waits.
    /// Nothing is persisted here: the caller owns the setting. LAN
    /// discovery follows the switch, since a pull dials the addresses
    /// mDNS brings. Returns the events.
    pub async fn set_lan_direct_listening(
        &mut self,
        enabled: bool,
        listen: &[Multiaddr],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.handle.set_direct_listening(enabled, listen).await?;
        self.core.set_lan_direct(enabled);
        self.handle.set_mdns(self.lan_discovery || enabled).await?;
        let mut events = Vec::new();
        if !enabled {
            // The switch-off closes the direct connections at the client
            // layer, so no `Disconnected` notice comes for them: what was
            // being served and admitted in memory is forgotten here.
            self.serving = Serving::default();
            if let Some(row) = self.direct.abort_pull() {
                let stopped = DirectReport::Stopped {
                    local_seq: row.local_seq,
                    file_id: row.file_id,
                    stop: DirectStop::SwitchedOff,
                };
                events.extend(self.on_direct_report(stopped));
            }
        }
        self.direct.mark_dirty();
        self.direct.notify();
        Ok(events)
    }

    /// [`Self::set_lan_direct_listening`] on the production addresses.
    pub async fn set_lan_direct(&mut self, enabled: bool) -> Result<Vec<ChatEvent>, ChatError> {
        let listen: Vec<Multiaddr> = ocn_net::direct::DIRECT_LISTEN_ADDRS
            .iter()
            .map(|addr| addr.parse().expect("a constant multiaddr"))
            .collect();
        self.set_lan_direct_listening(enabled, &listen).await
    }

    /// Whether LAN direct file transfer is on for this run.
    pub fn lan_direct_on(&self) -> bool {
        self.core.lan_direct_on()
    }

    /// How many devices the direct transfer found on this LAN: what the
    /// settings page shows beside the switch.
    pub async fn direct_peer_count(&self) -> Result<usize, ChatError> {
        Ok(self.handle.direct_view().await?.peers.len())
    }

    /// For the end-to-end tests: where the direct transfer listens.
    pub async fn direct_listen_addrs(&self) -> Result<Vec<Multiaddr>, ChatError> {
        Ok(self.handle.direct_view().await?.listen_addrs)
    }

    /// For the end-to-end tests: put a client and its address into the
    /// direct peer table, where mDNS puts them in production.
    pub async fn add_direct_peer(&self, peer: PeerId, addr: Multiaddr) -> Result<(), ChatError> {
        Ok(self.handle.add_direct_peer(peer, addr).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(hash: u8) -> ServedFile {
        ServedFile {
            local_seq: u64::from(hash),
            cipher_hash: [hash; 32],
            kept_path: PathBuf::from("kept"),
            key: AttachmentKey { key: [0u8; 32], salt: [0u8; 8] },
            meta: AttachmentMeta::default(),
        }
    }

    #[test]
    fn a_third_puller_is_refused_until_one_of_the_two_is_done() {
        let (a, b, c) = (PeerId::random(), PeerId::random(), PeerId::random());
        let mut serving = Serving::default();
        assert!(serving.admit(a, file(1)));
        assert!(serving.admit(b, file(2)));
        assert!(!serving.admit(c, file(3)), "two peers at a time");
        assert!(serving.admit(a, file(4)), "a peer already answered may ask for another file");
        assert_eq!(serving.file_of(&a, &[1; 32]).map(|file| file.local_seq), Some(1));
        assert!(serving.file_of(&c, &[3; 32]).is_none(), "what was never asked for is not here");
        serving.forget(&a, &[1; 32]);
        assert!(serving.file_of(&a, &[1; 32]).is_none());
    }

    #[test]
    fn a_silent_peer_loses_its_session() {
        let a = PeerId::random();
        let mut serving = Serving::default();
        assert!(serving.admit(a, file(1)));
        serving.sessions.get_mut(&a).unwrap().last_activity = Instant::now() - SESSION_IDLE;
        serving.expire();
        assert!(serving.sessions.is_empty());
    }

    #[test]
    fn a_peer_probing_past_its_share_is_told_to_wait() {
        let a = PeerId::random();
        let mut serving = Serving::default();
        for _ in 0..PROBES_PER_MINUTE {
            assert!(!serving.probe_exhausted(&a));
        }
        assert!(serving.probe_exhausted(&a));
    }

    #[test]
    fn a_session_outlives_the_idle_limit_while_chunks_keep_coming() {
        let a = PeerId::random();
        let mut serving = Serving::default();
        assert!(serving.admit(a, file(1)));
        // A pull longer than the idle limit: the `head` is long past, but
        // the chunks (and at the end the receipt) keep being answered.
        serving.sessions.get_mut(&a).unwrap().last_activity = Instant::now() - SESSION_IDLE;
        assert!(serving.file_of(&a, &[1; 32]).is_some(), "the chunks still answer");
        serving.expire();
        assert!(
            serving.sessions.contains_key(&a),
            "answering a chunk keeps the session, so its receipt is not lost"
        );
    }
}
