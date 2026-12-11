//! Attachment transfer jobs (docs/15 §6.3, §6.4) and the hub that runs
//! one upload and one download at a time (§6.5). A job holds no core
//! state: it takes a `ClientSender`, its target and a channel it reports
//! on, so every network wait happens off the session's own thread.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt as _;
use libp2p::PeerId;
use ocn_client::node::ClientSender;
use ocn_client::ClientError;
use ocn_proto::v1::{
    blob_request, blob_response, BlobGetRequest, BlobHeadRequest, BlobHeadResponse, BlobPutRequest,
    BlobPutResponse, BlobRequest, BlobResponse, GroupAdmissionTicket,
};
use prost::Message as _;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncSeekExt as _, AsyncWriteExt as _};
use tokio::sync::{mpsc, Notify};

use crate::attachment::{
    blob_location, check_plain_size, new_file_id, open_chunk, parse_blob_location, plain_len_of,
    seal_chunk, AttachmentError, AttachmentKey, AttachmentMeta, CipherDigest,
    ATTACHMENT_CHUNK_BYTES, ATTACHMENT_FAIL_ALL_RELAYS, ATTACHMENT_FAIL_HASH,
    ATTACHMENT_FAIL_NO_LOCATION, ATTACHMENT_FAIL_UNSUPPORTED, ATTACHMENT_HASH_BYTES,
    ATTACHMENT_TAG_BYTES,
};
use crate::chat::UploadTarget;

/// Docs/15 §6.3: two chunks in flight per relay.
const PUTS_IN_FLIGHT: usize = 2;
/// Docs/15 §6.4: four chunks in flight per download.
const GETS_IN_FLIGHT: usize = 4;
/// Relays one file is uploaded to (docs/15 §6.3: `min(2, active relays)`).
pub const MAX_UPLOAD_RELAYS: usize = 2;
/// A `3006` answer backs off this long before the request goes again.
const RATE_LIMIT_BACKOFF: Duration = Duration::from_millis(200);
/// The ceiling on those, so a relay that only ever says `3006` ends the
/// attempt with its code instead of looping.
const RATE_LIMIT_RETRIES: usize = 50;
/// A failed RPC goes again this often, at most `RPC_RETRIES` times.
const RPC_RETRY_DELAY: Duration = Duration::from_secs(1);
const RPC_RETRIES: usize = 3;
/// Progress is reported at most this often (docs/15 §6.5); every state
/// change is reported whatever the clock says.
pub const PROGRESS_EVERY: Duration = Duration::from_millis(400);
/// ★17: once the first relay has the whole file, the others have this
/// long. A test injects a shorter one.
pub const SECOND_RELAY_GRACE: Duration = Duration::from_secs(30);
/// `ocn_core::OcnError::RelayUnavailable`'s code: a relay that never
/// answered, after its retries. A number, because the chat crate names
/// no relay codes of its own.
const RELAY_UNREACHABLE: i32 = 3001;
/// Docs/15 §3.9 `BLOB_NOT_FOUND` (5002): what a relay holding nothing at
/// this address answers a Head with — and what a record that disagrees
/// with the meta reads as here.
const RELAY_BLOB_NOT_FOUND: i32 = 5002;
/// Docs/15 §3.9 `BLOB_BUSY` (5007): the relay is mid-write on another
/// upload of the same blob, and its answer says how long to wait.
const RELAY_BLOB_BUSY: u32 = 5007;
/// No relay answer holds a transfer back longer than this, whatever its
/// `retry_after_ms` says: a hostile relay would otherwise park a job for
/// days without a single failure to show.
const RETRY_AFTER_CAP: Duration = Duration::from_secs(30);

/// One relay error answer, the fields the backoff rule reads (docs/15
/// §3.9's wire `Error`). `put` and `get` see every refusal as one of
/// these, whichever branch carried it.
struct RelayError {
    code: u32,
    retryable: bool,
    retry_after_ms: u32,
}

impl RelayError {
    fn wire(err: &ocn_proto::v1::Error) -> Self {
        Self {
            code: err.code,
            retryable: err.retryable,
            retry_after_ms: err.retry_after_ms,
        }
    }

    /// The wrong branch came back — no error answer at all, just an
    /// attempt that ends now.
    fn unreachable() -> Self {
        Self {
            code: u32::try_from(RELAY_UNREACHABLE).unwrap_or(u32::MAX),
            retryable: false,
            retry_after_ms: 0,
        }
    }

    /// How long this answer asks the request to wait before it goes
    /// again, or None when it ends the attempt: the ceiling is spent,
    /// or nothing about the answer is retryable. A `3006` keeps its
    /// fixed beat; a `5007` — or anything the relay marks retryable
    /// (docs/15 §3.9: that is `5004` and `5007`) — waits at least its
    /// own `retry_after_ms`, with the `3006` beat as the floor and
    /// `RETRY_AFTER_CAP` as the ceiling. `attempts` counts the back-offs
    /// already taken.
    fn retry_wait(&self, attempts: usize) -> Option<Duration> {
        if attempts >= RATE_LIMIT_RETRIES {
            return None;
        }
        if self.code == ocn_core::OcnError::RateLimited.code() {
            return Some(RATE_LIMIT_BACKOFF);
        }
        if self.retryable || self.code == RELAY_BLOB_BUSY {
            let asked = Duration::from_millis(u64::from(self.retry_after_ms));
            return Some(RATE_LIMIT_BACKOFF.max(asked).min(RETRY_AFTER_CAP));
        }
        None
    }
}

/// What a transfer job reports on its channel. `Progress` is the
/// throttled byte count; each of the others ends the job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferReport {
    Progress {
        local_seq: u64,
        transferred_bytes: u64,
    },
    /// At least one relay holds the whole file.
    Uploaded {
        local_seq: u64,
        locations: Vec<String>,
        expires_at_ms: u64,
    },
    UploadFailed {
        local_seq: u64,
        code: i32,
    },
    Downloaded {
        local_seq: u64,
        file_id: String,
    },
    DownloadFailed {
        local_seq: u64,
        file_id: String,
        code: i32,
    },
}

/// One download (docs/15 §6.4): the row's key material and the half file
/// the chunks are written into. The job never renames it — the core does
/// that, or deletes it.
pub struct DownloadTarget {
    pub local_seq: u64,
    pub file_id: String,
    pub route_id: [u8; 32],
    pub ticket: GroupAdmissionTicket,
    /// The group's epoch the ticket is shown with on every blob request.
    pub epoch: u64,
    pub meta: AttachmentMeta,
    /// `<attachments dir>/<file_id>.part`, truncated at the start of
    /// every attempt: a retry starts from chunk 0.
    pub part_path: PathBuf,
}

/// A file taken into the attachments directory (docs/15 §6.3, step 1).
#[derive(Debug)]
pub struct Ingested {
    pub file_id: String,
    pub key: AttachmentKey,
    pub plain_size: u64,
    pub cipher_hash: [u8; ATTACHMENT_HASH_BYTES],
}

/// Copy `source` into `dir` as this device's kept copy, under a fresh
/// file id: the plain bytes are what stays on disk, the cipher is hashed
/// on the way. The size is checked before a byte is read; anything
/// refused leaves nothing behind. Blocking: the caller runs it on
/// `spawn_blocking`.
pub fn ingest_file(source: &Path, dir: &Path) -> Result<Ingested, AttachmentError> {
    let metadata = std::fs::metadata(source).map_err(|_| AttachmentError::Io)?;
    if !metadata.is_file() {
        return Err(AttachmentError::Io);
    }
    let size = metadata.len();
    let chunk_count = check_plain_size(size)?;
    let plain = std::fs::read(source).map_err(|_| AttachmentError::Io)?;
    // It moved between the look and the read: not the file the chunk
    // count was taken for.
    if plain.len() as u64 != size {
        return Err(AttachmentError::WrongLength);
    }
    std::fs::create_dir_all(dir).map_err(|_| AttachmentError::Io)?;
    let file_id = new_file_id();
    let part = dir.join(format!("{file_id}.part"));
    let key = AttachmentKey::generate();
    let written = (|| -> Result<[u8; ATTACHMENT_HASH_BYTES], AttachmentError> {
        let file = std::fs::File::create(&part).map_err(|_| AttachmentError::Io)?;
        let mut out = std::io::BufWriter::new(file);
        let mut digest = CipherDigest::new();
        for index in 0..chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let chunk = &plain[from..from + plain_len_of(size, index, chunk_count)];
            digest.push(&key, size, index, chunk_count, chunk)?;
            out.write_all(chunk).map_err(|_| AttachmentError::Io)?;
        }
        out.flush().map_err(|_| AttachmentError::Io)?;
        std::fs::rename(&part, dir.join(&file_id)).map_err(|_| AttachmentError::Io)?;
        Ok(digest.finish())
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&part);
    }
    written.map(|cipher_hash| Ingested {
        file_id,
        key,
        plain_size: size,
        cipher_hash,
    })
}

/// The kept file as its cipher chunks, in order. The digest of the cipher
/// is checked against the meta's, so a kept file that moved since staging
/// stops here instead of at a relay. Blocking.
fn seal_file(
    kept_path: &Path,
    key: &AttachmentKey,
    meta: &AttachmentMeta,
) -> Result<Vec<Vec<u8>>, AttachmentError> {
    let plain = std::fs::read(kept_path).map_err(|_| AttachmentError::Io)?;
    if plain.len() as u64 != meta.plain_size {
        return Err(AttachmentError::WrongLength);
    }
    let mut digest = CipherDigest::new();
    let mut chunks = Vec::with_capacity(meta.chunk_count as usize);
    for index in 0..meta.chunk_count {
        let from = index as usize * ATTACHMENT_CHUNK_BYTES;
        let chunk = &plain[from..from + plain_len_of(meta.plain_size, index, meta.chunk_count)];
        digest.push(key, meta.plain_size, index, meta.chunk_count, chunk)?;
        chunks.push(seal_chunk(
            key,
            meta.plain_size,
            index,
            meta.chunk_count,
            chunk,
        )?);
    }
    if digest.finish().as_slice() != meta.cipher_hash.as_slice() {
        return Err(AttachmentError::NotOpened);
    }
    Ok(chunks)
}

/// The key material and the cipher hash a meta names; None when the meta
/// was not written the way this build writes one.
fn material_of(meta: &AttachmentMeta) -> Option<(AttachmentKey, [u8; ATTACHMENT_HASH_BYTES])> {
    let key = AttachmentKey {
        key: meta.decrypt_key.as_slice().try_into().ok()?,
        salt: meta.nonce_salt.as_slice().try_into().ok()?,
    };
    Some((key, meta.cipher_hash.as_slice().try_into().ok()?))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|passed| passed.as_millis() as u64)
        .unwrap_or(0)
}

/// The relay's wire chunk count (docs/15 §3.2): the cipher stream cut at
/// `chunk_size` boundaries, whatever the AEAD boundaries are — each AEAD
/// chunk carries a 16-byte tag, so the two do not coincide.
fn wire_chunk_count(meta: &AttachmentMeta) -> u32 {
    ((meta.cipher_size + u64::from(meta.chunk_size) - 1) / u64::from(meta.chunk_size)) as u32
}

/// The plain bytes wire chunk `index` carries (docs/15 §6.5's count):
/// its window of the cipher stream holds the plain of the AEAD chunks it
/// overlaps, tags excepted. The AEAD chunk `i` starts at cipher offset
/// `i * (chunk_size + tag)` and holds `plain_len_of` plain bytes first.
fn wire_plain_bytes(meta: &AttachmentMeta, index: u32) -> u64 {
    let k = u64::from(meta.chunk_size);
    let tag = ATTACHMENT_TAG_BYTES as u64;
    let start = index as u64 * k;
    let end = (start + k).min(meta.cipher_size);
    let mut plain = 0u64;
    let mut i = u32::try_from(start / (k + tag)).unwrap_or(meta.chunk_count);
    while i < meta.chunk_count {
        let at = i as u64 * (k + tag);
        if at >= end {
            break;
        }
        let len = plain_len_of(meta.plain_size, i, meta.chunk_count) as u64;
        let lo = at.max(start);
        let hi = (at + len).min(end);
        if hi > lo {
            plain += hi - lo;
        }
        i += 1;
    }
    plain
}

/// One blob request answered, with the retry rule of spec §6.3: a failed
/// RPC goes again up to three times a second apart; a relay with no blob
/// protocol is `9004`; one that stays silent is `3001`.
async fn call(
    sender: &ClientSender,
    peer: PeerId,
    request: &BlobRequest,
) -> Result<BlobResponse, i32> {
    let mut failures = 0;
    loop {
        match sender.blob_rpc(peer, request.encode_to_vec()).await {
            // An answer that does not decode is no answer.
            Ok(bytes) => {
                if let Ok(response) = BlobResponse::decode(bytes.as_slice()) {
                    return Ok(response);
                }
            }
            Err(ClientError::BlobUnsupported) => return Err(ATTACHMENT_FAIL_UNSUPPORTED),
            Err(_) => {}
        }
        if failures == RPC_RETRIES {
            return Err(RELAY_UNREACHABLE);
        }
        failures += 1;
        tokio::time::sleep(RPC_RETRY_DELAY).await;
    }
}

fn head_request(
    route_id: &[u8; 32],
    ticket: &GroupAdmissionTicket,
    epoch: u64,
    cipher_hash: &[u8; ATTACHMENT_HASH_BYTES],
) -> BlobRequest {
    BlobRequest {
        request: Some(blob_request::Request::Head(BlobHeadRequest {
            route_id: route_id.to_vec(),
            ticket: Some(ticket.clone()),
            epoch,
            cipher_hash: cipher_hash.to_vec(),
        })),
    }
}

/// The relay's index entry for a blob: found or not, complete or not,
/// which chunks it still lacks. Asked again under the same backoff `put`
/// and `get` use (docs/15 §6.3, ★18): a `3006` right after a burst is
/// waited out, not a failed send.
async fn head_of(
    sender: &ClientSender,
    peer: PeerId,
    route_id: &[u8; 32],
    ticket: &GroupAdmissionTicket,
    epoch: u64,
    cipher_hash: &[u8; ATTACHMENT_HASH_BYTES],
) -> Result<BlobHeadResponse, i32> {
    let request = head_request(route_id, ticket, epoch, cipher_hash);
    retried(|| call(sender, peer, &request), head_branch).await
}

/// `head_of`'s own branch, as `retried` reads it.
fn head_branch(response: BlobResponse) -> Result<BlobHeadResponse, RelayError> {
    match response.response {
        Some(blob_response::Response::Head(head)) => match head.error {
            Some(err) => Err(RelayError::wire(&err)),
            None => Ok(head),
        },
        _ => Err(RelayError::unreachable()),
    }
}

/// One blob RPC under the backoff `put` and `get` share (docs/15 §6.3,
/// ★18): the attempt is made, `branch` reads the request's own branch out
/// of the answer, and an answer whose `RelayError::retry_wait` says so
/// sends the same request again after its wait, up to `RATE_LIMIT_RETRIES`
/// times. Anything else ends the call with its code.
async fn retried<T, F, Fut>(
    mut attempt: F,
    mut branch: impl FnMut(BlobResponse) -> Result<T, RelayError>,
) -> Result<T, i32>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<BlobResponse, i32>>,
{
    let mut attempts = 0;
    loop {
        let err = match branch(attempt().await?) {
            Ok(value) => return Ok(value),
            Err(err) => err,
        };
        match err.retry_wait(attempts) {
            Some(wait) => {
                attempts += 1;
                tokio::time::sleep(wait).await;
            }
            None => return Err(err.code as i32),
        }
    }
}

/// Lets a byte count through at most once per interval (docs/15 §6.5).
struct ProgressGate {
    every: Duration,
    last: tokio::time::Instant,
}

impl ProgressGate {
    fn new(every: Duration) -> Self {
        Self {
            every,
            last: tokio::time::Instant::now(),
        }
    }

    fn due(&mut self) -> bool {
        let now = tokio::time::Instant::now();
        if now.duration_since(self.last) < self.every {
            return false;
        }
        self.last = now;
        true
    }
}

/// SHA-256 of the cipher chunks as they arrive, fed in chunk order
/// whatever order the requests answer in. Holds at most the chunks still
/// in flight.
struct OrderedDigest {
    next: u32,
    hasher: Sha256,
    held: BTreeMap<u32, Vec<u8>>,
}

impl OrderedDigest {
    fn new() -> Self {
        Self {
            next: 0,
            hasher: Sha256::new(),
            held: BTreeMap::new(),
        }
    }

    fn push(&mut self, index: u32, cipher: &[u8]) {
        self.held.insert(index, cipher.to_vec());
        while let Some(chunk) = self.held.remove(&self.next) {
            self.hasher.update(&chunk);
            self.next += 1;
        }
    }

    fn finish(self) -> [u8; ATTACHMENT_HASH_BYTES] {
        self.hasher.finalize().into()
    }
}

/// The byte count of an upload, per relay (docs/15 §6.5): progress is
/// the relay that is furthest along, in plain bytes.
struct UploadProgress {
    acked: Vec<u64>,
    gate: ProgressGate,
}

impl UploadProgress {
    fn new(relays: usize) -> Self {
        Self {
            acked: vec![0; relays],
            gate: ProgressGate::new(PROGRESS_EVERY),
        }
    }

    /// Count `plain_len` more bytes on `relay`; the count to report,
    /// when the interval says so.
    fn add(&mut self, relay: usize, plain_len: u64) -> Option<u64> {
        self.acked[relay] += plain_len;
        self.gate
            .due()
            .then(|| self.acked.iter().copied().max().unwrap_or(0))
    }
}

/// Everything one upload reads: its target, the relay's wire chunks, and
/// where it reports.
struct UploadRun<'a> {
    sender: &'a ClientSender,
    target: &'a UploadTarget,
    cipher_hash: &'a [u8; ATTACHMENT_HASH_BYTES],
    /// The cipher stream cut at `chunk_size` boundaries (docs/15 §3.2):
    /// what a `BlobPut` carries, one wire chunk per index.
    chunks: &'a [Vec<u8>],
    progress: Mutex<UploadProgress>,
    report: &'a (dyn Fn(TransferReport) + Sync),
}

/// One relay's upload while `everywhere` races them: answers with its
/// own index, so the outcome lands in the right slot.
type RelayUpload<'a> = Pin<Box<dyn Future<Output = (usize, Result<u64, i32>)> + Send + 'a>>;

impl UploadRun<'_> {
    /// One relay's end of the upload (docs/15 §6.3): how long the file
    /// stays there once the relay holds all of it, or the code it failed
    /// with. A relay already holding part of it is only sent what it
    /// lacks.
    async fn to(&self, peer: PeerId, relay: usize) -> Result<u64, i32> {
        let meta = &self.target.meta;
        let wire = wire_chunk_count(meta);
        let head = head_of(
            self.sender,
            peer,
            &self.target.route_id,
            &self.target.ticket,
            self.target.epoch,
            self.cipher_hash,
        )
        .await?;
        if head.complete {
            return Ok(head.expires_at_ms);
        }
        let mut missing: Vec<u32> = (0..wire).collect();
        if head.found
            && head.cipher_size == meta.cipher_size
            && head.chunk_size == meta.chunk_size
            && head.chunk_count == wire
        {
            // An earlier attempt got that far: only what is absent goes.
            missing.retain(|index| head.missing.contains(index));
        }
        let plain_len = |index: u32| wire_plain_bytes(meta, index);
        let already_there =
            meta.plain_size - missing.iter().map(|index| plain_len(*index)).sum::<u64>();
        let _ = self.progress.lock().unwrap().add(relay, already_there);
        let mut puts = futures::stream::iter(missing)
            .map(|index| async move { (index, self.put(peer, index).await) })
            .buffer_unordered(PUTS_IN_FLIGHT);
        let mut complete = false;
        let mut expires_at_ms = 0;
        while let Some((index, put)) = puts.next().await {
            let put = put?;
            complete |= put.complete;
            if put.complete {
                expires_at_ms = put.expires_at_ms;
            }
            if let Some(transferred_bytes) =
                self.progress.lock().unwrap().add(relay, plain_len(index))
            {
                (self.report)(TransferReport::Progress {
                    local_seq: self.target.local_seq,
                    transferred_bytes,
                });
            }
        }
        if complete {
            return Ok(expires_at_ms);
        }
        // Every Put was answered and none said "complete": ask what the
        // relay holds rather than guess.
        let head = head_of(
            self.sender,
            peer,
            &self.target.route_id,
            &self.target.ticket,
            self.target.epoch,
            self.cipher_hash,
        )
        .await?;
        if head.complete {
            Ok(head.expires_at_ms)
        } else {
            Err(RELAY_BLOB_NOT_FOUND)
        }
    }

    /// Put chunk `index` (docs/15 §6.3, ★18): a `3006` answer means the
    /// relay's per-peer bucket is empty and a `5007` that it is mid-write
    /// on the same blob — both wait what `retried` reads off the answer
    /// and go again, up to `RATE_LIMIT_RETRIES` times, then the code is
    /// the answer.
    async fn put(&self, peer: PeerId, index: u32) -> Result<BlobPutResponse, i32> {
        let meta = &self.target.meta;
        let request = BlobRequest {
            request: Some(blob_request::Request::Put(BlobPutRequest {
                route_id: self.target.route_id.to_vec(),
                ticket: Some(self.target.ticket.clone()),
                epoch: self.target.epoch,
                cipher_hash: self.cipher_hash.to_vec(),
                chunk_index: index,
                chunk_count: wire_chunk_count(meta),
                chunk_size: meta.chunk_size,
                cipher_size: meta.cipher_size,
                chunk: self.chunks[index as usize].clone(),
            })),
        };
        let sender = self.sender;
        retried(
            || call(sender, peer, &request),
            |response| match response.response {
                Some(blob_response::Response::Put(put)) => match put.error {
                    Some(err) => Err(RelayError::wire(&err)),
                    None => Ok(put),
                },
                _ => Err(RelayError::unreachable()),
            },
        )
        .await
    }

    /// ★17: every relay at once. Once the first has the whole file the
    /// others have `grace` left; what is still out then is dropped, its
    /// in-flight requests with it, and its slot stays `None`.
    async fn everywhere(
        &self,
        relays: &[PeerId],
        grace: Duration,
    ) -> Vec<Option<Result<u64, i32>>> {
        let mut pending: Vec<RelayUpload<'_>> = relays
            .iter()
            .enumerate()
            .map(|(relay, peer)| -> RelayUpload<'_> {
                let upload = self.to(*peer, relay);
                Box::pin(async move { (relay, upload.await) })
            })
            .collect();
        let mut outcomes: Vec<Option<Result<u64, i32>>> = vec![None; relays.len()];
        let mut abandon_at: Option<tokio::time::Instant> = None;
        while !pending.is_empty() {
            let ((relay, outcome), _, rest) = match abandon_at {
                Some(at) => {
                    match tokio::time::timeout_at(at, futures::future::select_all(pending)).await {
                        Ok(joined) => joined,
                        // Their time is up: what is still out is not waited for.
                        Err(_elapsed) => break,
                    }
                }
                None => futures::future::select_all(pending).await,
            };
            pending = rest;
            if outcome.is_ok() && abandon_at.is_none() {
                abandon_at = Some(tokio::time::Instant::now() + grace);
            }
            outcomes[relay] = Some(outcome);
        }
        outcomes
    }
}

/// The network side of an upload, read off the thread: the meta's key
/// material and the kept file as the relay's wire chunks. The sealed
/// AEAD chunks are joined and re-cut at `chunk_size` boundaries: the
/// relay's chunking (docs/15 §3.2) is over the cipher stream, and an
/// AEAD chunk carries a 16-byte tag the wire chunking must not see.
fn prepare_upload(
    target: &UploadTarget,
) -> Result<([u8; ATTACHMENT_HASH_BYTES], Vec<Vec<u8>>), AttachmentError> {
    let (key, cipher_hash) = material_of(&target.meta).ok_or(AttachmentError::WrongLength)?;
    let sealed = seal_file(&target.kept_path, &key, &target.meta)?;
    let mut stream = Vec::with_capacity(target.meta.cipher_size as usize);
    for chunk in &sealed {
        stream.extend_from_slice(chunk);
    }
    let wire_chunk_bytes = target.meta.chunk_size as usize;
    let chunks = stream
        .chunks(wire_chunk_bytes.max(1))
        .map(<[u8]>::to_vec)
        .collect();
    Ok((cipher_hash, chunks))
}

/// Run the upload of `target` (docs/15 §6.3): `Progress` on `reports`
/// while it goes, then exactly one of `Uploaded` / `UploadFailed`. Every
/// report wakes `notify`.
pub async fn run_upload(
    sender: ClientSender,
    target: UploadTarget,
    relays: Vec<PeerId>,
    reports: mpsc::UnboundedSender<TransferReport>,
    notify: Arc<Notify>,
    second_relay_grace: Duration,
) {
    let local_seq = target.local_seq;
    let report = |report: TransferReport| {
        let _ = reports.send(report);
        notify.notify_one();
    };
    // The sealing reads the file off the thread; the target stays here
    // for the run.
    let sealing = target.clone();
    let prepared = tokio::task::spawn_blocking(move || prepare_upload(&sealing)).await;
    let (cipher_hash, sealed) = match prepared {
        Ok(Ok(prepared)) => prepared,
        Ok(Err(err)) => {
            tracing::warn!(local_seq, error = %err, "the kept file could not be read for the upload");
            report(TransferReport::UploadFailed {
                local_seq,
                code: ATTACHMENT_FAIL_ALL_RELAYS,
            });
            return;
        }
        Err(err) => {
            tracing::warn!(local_seq, error = %err, "the sealing task did not finish");
            report(TransferReport::UploadFailed {
                local_seq,
                code: ATTACHMENT_FAIL_ALL_RELAYS,
            });
            return;
        }
    };
    let run = UploadRun {
        sender: &sender,
        target: &target,
        cipher_hash: &cipher_hash,
        chunks: &sealed,
        progress: Mutex::new(UploadProgress::new(relays.len())),
        report: &report,
    };
    let outcomes = run.everywhere(&relays, second_relay_grace).await;
    let mut locations = Vec::new();
    let mut expires_at_ms = 0;
    let mut first_error: Option<i32> = None;
    for (peer, outcome) in relays.into_iter().zip(outcomes) {
        match outcome {
            Some(Ok(expires)) => {
                // The row shows when the first copy goes: a copy that is
                // still there does not make an expired one readable.
                expires_at_ms = if locations.is_empty() {
                    expires
                } else {
                    expires_at_ms.min(expires)
                };
                locations.push(blob_location(&peer, &cipher_hash));
            }
            Some(Err(code)) => first_error = first_error.or(Some(code)),
            None => {}
        }
    }
    if locations.is_empty() {
        // No relay has the whole file: the first code any of them gave.
        let code = first_error.unwrap_or(RELAY_UNREACHABLE);
        tracing::warn!(local_seq, code, "no relay took the whole file");
        report(TransferReport::UploadFailed { local_seq, code });
        return;
    }
    report(TransferReport::Uploaded {
        local_seq,
        locations,
        expires_at_ms,
    });
}

/// The byte count of a download and its throttle.
struct DownloadProgress {
    bytes: u64,
    gate: ProgressGate,
}

impl DownloadProgress {
    fn new() -> Self {
        Self {
            bytes: 0,
            gate: ProgressGate::new(PROGRESS_EVERY),
        }
    }

    /// `plain_len` more bytes are on disk; the count to report, when the
    /// interval says so.
    fn add(&mut self, plain_len: u64) -> Option<u64> {
        self.bytes += plain_len;
        self.gate.due().then_some(self.bytes)
    }
}

/// Everything one download reads: its target, the key, and where it reports.
struct DownloadRun<'a> {
    sender: &'a ClientSender,
    target: &'a DownloadTarget,
    key: &'a AttachmentKey,
    progress: Mutex<DownloadProgress>,
    report: &'a (dyn Fn(TransferReport) + Sync),
}

/// Why a location did not deliver the file.
#[derive(Debug)]
enum Spot {
    /// It answered, and what it answered is not the file: a copy that
    /// cannot be trusted anywhere, in any chunk (docs/15 §6.4, step 5).
    Content,
    /// It could not be asked end to end: `code` is why.
    Failed(i32),
}

/// The assembled cipher stream cut back at the AEAD boundaries: every
/// chunk must open, and the plain lays out contiguously — AEAD chunk
/// `index` belongs at `index * chunk_size`, exactly where the chunks
/// before it end. A stream that is not the record's size, or an AEAD
/// that does not open, is `Spot::Content`.
fn plain_from_stream(
    key: &AttachmentKey,
    meta: &AttachmentMeta,
    stream: &[u8],
) -> Result<Vec<u8>, Spot> {
    if stream.len() as u64 != meta.cipher_size {
        return Err(Spot::Content);
    }
    let mut plain = Vec::with_capacity(meta.plain_size as usize);
    let mut at = 0usize;
    for index in 0..meta.chunk_count {
        let plain_len = plain_len_of(meta.plain_size, index, meta.chunk_count);
        let end = at + plain_len + ATTACHMENT_TAG_BYTES;
        let Some(cipher) = stream.get(at..end) else {
            return Err(Spot::Content);
        };
        match open_chunk(key, meta.plain_size, index, meta.chunk_count, cipher) {
            Ok(mut chunk) => plain.append(&mut chunk),
            Err(_) => return Err(Spot::Content),
        }
        at = end;
    }
    Ok(plain)
}

impl DownloadRun<'_> {
    /// Every `ocn-blob://` location in order until one delivers (docs/15
    /// §6.4); the code says why none did.
    async fn all(&self) -> Result<(), i32> {
        let mut last_code = ATTACHMENT_FAIL_ALL_RELAYS;
        let mut tried = 0usize;
        let mut content_failures = 0usize;
        for location in &self.target.meta.locations {
            // Another scheme is a later backend's: left alone (docs/15 §5).
            let Some((peer, cipher_hash)) = parse_blob_location(location) else {
                continue;
            };
            tried += 1;
            match self.from(peer, &cipher_hash).await {
                Ok(()) => return Ok(()),
                Err(Spot::Content) => {
                    // Not this copy: nothing of it stays for the next one.
                    content_failures += 1;
                    remove_quietly(&self.target.part_path);
                }
                Err(Spot::Failed(code)) => last_code = code,
            }
        }
        if tried == 0 {
            return Err(ATTACHMENT_FAIL_NO_LOCATION);
        }
        // Every copy disagreed with the hash: nothing anywhere is the file.
        if content_failures == tried {
            return Err(ATTACHMENT_FAIL_HASH);
        }
        Err(last_code)
    }

    /// One location's copy, into the half file. The wire chunks are
    /// checked against the record's shape, the whole cipher is hashed on
    /// the way in, and the AEAD is checked before a plain byte is written
    /// (docs/15 §6.4, step 2).
    async fn from(
        &self,
        peer: PeerId,
        cipher_hash: &[u8; ATTACHMENT_HASH_BYTES],
    ) -> Result<(), Spot> {
        let meta = &self.target.meta;
        let head = head_of(
            self.sender,
            peer,
            &self.target.route_id,
            &self.target.ticket,
            self.target.epoch,
            cipher_hash,
        )
        .await
        .map_err(Spot::Failed)?;
        let wire = wire_chunk_count(meta);
        let usable = head.found
            && head.complete
            && head.expires_at_ms > now_ms()
            && head.cipher_size == meta.cipher_size
            && head.chunk_size == meta.chunk_size
            && head.chunk_count == wire;
        if !usable {
            tracing::debug!(
                found = head.found,
                complete = head.complete,
                "a blob location does not hold the file"
            );
            return Err(Spot::Failed(RELAY_BLOB_NOT_FOUND));
        }
        // A retry starts from chunk 0: whatever an earlier attempt left
        // in the half file is cut off here.
        let mut file = match tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&self.target.part_path)
            .await
        {
            Ok(file) => file,
            Err(err) => {
                tracing::warn!(error = %err, "the half download could not be created");
                return Err(Spot::Failed(ATTACHMENT_FAIL_ALL_RELAYS));
            }
        };
        // The relay's chunks are `chunk_size` pieces of the cipher stream,
        // not AEAD ones (docs/15 §3.2): they are reassembled in order, and
        // the stream is cut at the AEAD boundaries once every piece is in.
        let mut stream = vec![0u8; meta.cipher_size as usize];
        let digest = Arc::new(Mutex::new(OrderedDigest::new()));
        let mut gets = futures::stream::iter(0..wire)
            .map(|index| async move { (index, self.get(peer, cipher_hash, index).await) })
            .buffer_unordered(GETS_IN_FLIGHT);
        while let Some((index, cipher)) = gets.next().await {
            let cipher = cipher.map_err(Spot::Failed)?;
            let want = (meta.cipher_size - index as u64 * u64::from(meta.chunk_size))
                .min(u64::from(meta.chunk_size));
            if cipher.len() as u64 != want {
                return Err(Spot::Content);
            }
            let at = (index as u64 * u64::from(meta.chunk_size)) as usize;
            stream[at..at + cipher.len()].copy_from_slice(&cipher);
            let counted = {
                let mut digest = digest.lock().unwrap();
                digest.push(index, &cipher);
                self.progress
                    .lock()
                    .unwrap()
                    .add(wire_plain_bytes(meta, index))
            };
            if let Some(transferred_bytes) = counted {
                (self.report)(TransferReport::Progress {
                    local_seq: self.target.local_seq,
                    transferred_bytes,
                });
            }
        }
        // Every chunk is in: the digest is ours alone now.
        let ordered = std::mem::replace(&mut *digest.lock().unwrap(), OrderedDigest::new());
        if ordered.finish().as_slice() != meta.cipher_hash.as_slice() {
            tracing::warn!(
                local_seq = self.target.local_seq,
                "a downloaded file does not hash to its cipher hash"
            );
            return Err(Spot::Content);
        }
        // The stream cut at the AEAD boundaries: every chunk opens, or
        // the copy is not the file. Nothing is written until it all does.
        let plain = plain_from_stream(self.key, meta, &stream)?;
        let written = async {
            file.seek(std::io::SeekFrom::Start(0)).await?;
            file.write_all(&plain).await
        }
        .await;
        if let Err(err) = written {
            tracing::warn!(error = %err, "the half download could not be written");
            return Err(Spot::Failed(ATTACHMENT_FAIL_ALL_RELAYS));
        }
        Ok(())
    }

    /// Get chunk `index` (docs/15 §6.4, ★18), with the backoff rule of
    /// `UploadRun::put`.
    async fn get(
        &self,
        peer: PeerId,
        cipher_hash: &[u8; ATTACHMENT_HASH_BYTES],
        index: u32,
    ) -> Result<Vec<u8>, i32> {
        let request = BlobRequest {
            request: Some(blob_request::Request::Get(BlobGetRequest {
                route_id: self.target.route_id.to_vec(),
                ticket: Some(self.target.ticket.clone()),
                epoch: self.target.epoch,
                cipher_hash: cipher_hash.to_vec(),
                chunk_index: index,
            })),
        };
        let sender = self.sender;
        retried(
            || call(sender, peer, &request),
            |response| match response.response {
                Some(blob_response::Response::Get(get)) => match get.error {
                    Some(err) => Err(RelayError::wire(&err)),
                    None => Ok(get.chunk),
                },
                _ => Err(RelayError::unreachable()),
            },
        )
        .await
    }
}

/// Run the download of `target` (docs/15 §6.4): `Progress` on `reports`
/// while it goes, then exactly one of `Downloaded` / `DownloadFailed`. A
/// failed attempt leaves no half file behind. Every report wakes `notify`.
pub async fn run_download(
    sender: ClientSender,
    target: DownloadTarget,
    reports: mpsc::UnboundedSender<TransferReport>,
    notify: Arc<Notify>,
) {
    let local_seq = target.local_seq;
    let file_id = target.file_id.clone();
    let report = |report: TransferReport| {
        let _ = reports.send(report);
        notify.notify_one();
    };
    let Some((key, _)) = material_of(&target.meta) else {
        tracing::warn!(local_seq, "a download target without usable key material");
        remove_quietly(&target.part_path);
        report(TransferReport::DownloadFailed {
            local_seq,
            file_id,
            code: ATTACHMENT_FAIL_HASH,
        });
        return;
    };
    let run = DownloadRun {
        sender: &sender,
        target: &target,
        key: &key,
        progress: Mutex::new(DownloadProgress::new()),
        report: &report,
    };
    if let Err(code) = run.all().await {
        remove_quietly(&target.part_path);
        tracing::warn!(local_seq, code, "no location delivered the file");
        report(TransferReport::DownloadFailed {
            local_seq,
            file_id,
            code,
        });
        return;
    }
    report(TransferReport::Downloaded { local_seq, file_id });
}

/// Delete a half file; one that will not go is said once.
fn remove_quietly(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => tracing::warn!(error = %err, "a half download stayed on disk"),
    }
}

/// Runs one upload and one download at a time (docs/15 §6.5), first come
/// first served. A job reports on the channel and wakes the notify; the
/// owner polls at the top of its loop, so no timer is involved. The
/// dirty mark says rows are waiting for a slot: look again after this poll.
pub struct TransferHub {
    reports: mpsc::UnboundedSender<TransferReport>,
    received: mpsc::UnboundedReceiver<TransferReport>,
    notify: Arc<Notify>,
    upload: Option<tokio::task::JoinHandle<()>>,
    download: Option<tokio::task::JoinHandle<()>>,
    dirty: bool,
    second_relay_grace: Duration,
}

impl TransferHub {
    pub fn new(second_relay_grace: Duration) -> Self {
        let (reports, received) = mpsc::unbounded_channel();
        Self {
            reports,
            received,
            notify: Arc::new(Notify::new()),
            upload: None,
            download: None,
            dirty: false,
            second_relay_grace,
        }
    }

    /// What a pump waits on between its polls.
    pub fn notify(&self) -> Arc<Notify> {
        self.notify.clone()
    }

    /// A row wants a slot.
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    /// Whether to look for waiting rows in this poll.
    pub fn take_dirty(&mut self) -> bool {
        std::mem::take(&mut self.dirty)
    }

    /// Forget a job that has ended without its report being taken yet —
    /// or a job that died without one: its slot is free again either way.
    /// Call before draining the reports. A taken job marks the rows
    /// dirty, so a row a dead job left behind goes again.
    pub fn settle(&mut self) {
        if self.upload.as_ref().is_some_and(|job| job.is_finished()) {
            self.upload.take();
            self.dirty = true;
        }
        if self.download.as_ref().is_some_and(|job| job.is_finished()) {
            self.download.take();
            self.dirty = true;
        }
    }

    pub fn upload_running(&self) -> bool {
        self.upload.is_some()
    }

    pub fn download_running(&self) -> bool {
        self.download.is_some()
    }

    /// One report, oldest first.
    pub fn take_report(&mut self) -> Option<TransferReport> {
        self.received.try_recv().ok()
    }

    /// Test seam: a job's report, queued the way a job would queue it.
    #[cfg(test)]
    pub(crate) fn report_for_test(&mut self, report: TransferReport) {
        let _ = self.reports.send(report);
    }

    /// Start the upload of `target` on `relays`; the slot stays taken
    /// until `upload_done` (or `settle`). A busy slot refuses the job and
    /// keeps the dirty mark: the row goes again on a later poll (docs/15
    /// §6.5, one upload at a time — a retry must not take the slot of a
    /// transfer that is still running).
    pub fn start_upload(
        &mut self,
        sender: ClientSender,
        target: UploadTarget,
        relays: Vec<PeerId>,
    ) {
        if self.upload.is_some() {
            self.dirty = true;
            return;
        }
        self.upload = Some(tokio::spawn(run_upload(
            sender,
            target,
            relays,
            self.reports.clone(),
            self.notify.clone(),
            self.second_relay_grace,
        )));
    }

    /// The upload's last report was handled: its slot is free.
    pub fn upload_done(&mut self) {
        self.upload.take();
    }

    /// Start the download of `target`; the slot stays taken until
    /// `download_done` (or `settle`). A busy slot refuses the job and
    /// keeps the dirty mark, like `start_upload`.
    pub fn start_download(&mut self, sender: ClientSender, target: DownloadTarget) {
        if self.download.is_some() {
            self.dirty = true;
            return;
        }
        self.download = Some(tokio::spawn(run_download(
            sender,
            target,
            self.reports.clone(),
            self.notify.clone(),
        )));
    }

    /// The download's last report was handled: its slot is free.
    pub fn download_done(&mut self) {
        self.download.take();
    }

    /// How long the second relay has once the first is done (★17).
    pub fn set_second_relay_grace(&mut self, grace: Duration) {
        self.second_relay_grace = grace;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachment::{
        attachment_kind, chunk_count_of, cipher_size_of, seal_chunk, ATTACHMENT_CHUNK_BYTES,
        ATTACHMENT_MAX_PLAIN_BYTES, ATTACHMENT_VERSION,
    };

    /// A file of `len` bytes, its key, and a meta that describes it.
    fn described(len: usize) -> (AttachmentKey, AttachmentMeta, Vec<u8>) {
        let plain: Vec<u8> = (0..len).map(|n| (n % 251) as u8).collect();
        let key = AttachmentKey {
            key: [7; 32],
            salt: [8; 8],
        };
        let chunk_count = chunk_count_of(len as u64);
        let mut digest = CipherDigest::new();
        for index in 0..chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let end = (from + ATTACHMENT_CHUNK_BYTES).min(len);
            digest
                .push(&key, len as u64, index, chunk_count, &plain[from..end])
                .unwrap();
        }
        let meta = AttachmentMeta {
            version: ATTACHMENT_VERSION,
            name: "a.bin".into(),
            mime: "application/octet-stream".into(),
            plain_size: len as u64,
            cipher_size: cipher_size_of(len as u64),
            cipher_hash: digest.finish().to_vec(),
            decrypt_key: key.key.to_vec(),
            nonce_salt: key.salt.to_vec(),
            chunk_size: ATTACHMENT_CHUNK_BYTES as u32,
            chunk_count,
            kind: attachment_kind::FILE,
            thumb: None,
            thumb_mime: String::new(),
            locations: Vec::new(),
            expires_at_ms: 0,
        };
        (key, meta, plain)
    }

    #[test]
    fn an_ordered_digest_hashes_the_chunks_in_order() {
        let mut digest = OrderedDigest::new();
        digest.push(1, b"second chunk");
        digest.push(0, b"first chunk ");
        assert_eq!(
            digest.finish().as_slice(),
            Sha256::digest(b"first chunk second chunk").as_slice()
        );
    }

    #[tokio::test]
    async fn a_progress_gate_lets_one_count_through_per_interval() {
        let mut gate = ProgressGate::new(Duration::from_millis(30));
        assert!(!gate.due(), "nothing right after the last report");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(gate.due(), "the interval is over");
        assert!(!gate.due(), "and only one");
    }

    #[test]
    fn sealing_the_kept_file_stops_one_that_changed_since_staging() {
        let dir = tempfile::tempdir().unwrap();
        let (key, meta, plain) = described(600_000);
        let kept = dir.path().join("kept");
        std::fs::write(&kept, &plain).unwrap();
        let chunks = seal_file(&kept, &key, &meta).unwrap();
        assert_eq!(chunks.len(), 3, "one cipher chunk per plain chunk");
        assert_eq!(
            chunks.iter().map(Vec::len).sum::<usize>() as u64,
            meta.cipher_size
        );

        // The kept file is what the row's hash was taken from: one that
        // moved under the upload must not reach a relay under that hash.
        let mut changed = plain.clone();
        changed[0] ^= 0xff;
        std::fs::write(&kept, &changed).unwrap();
        assert_eq!(
            seal_file(&kept, &key, &meta),
            Err(AttachmentError::NotOpened)
        );
        std::fs::write(&kept, &plain[..100_000]).unwrap();
        assert_eq!(
            seal_file(&kept, &key, &meta),
            Err(AttachmentError::WrongLength)
        );
        assert_eq!(
            seal_file(&dir.path().join("gone"), &key, &meta),
            Err(AttachmentError::Io)
        );
    }

    #[test]
    fn an_ingested_file_is_kept_under_its_id_and_hashed() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.bin");
        let (_, _, plain) = described(700_000);
        std::fs::write(&source, &plain).unwrap();

        let ingested = ingest_file(&source, &dir.path().join("attachments")).unwrap();
        assert_eq!(ingested.plain_size, 700_000);
        assert!(ingested
            .file_id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
        let kept = dir.path().join("attachments").join(&ingested.file_id);
        assert_eq!(
            std::fs::read(&kept).unwrap(),
            plain,
            "the plain file is what stays on this device"
        );
        let entries: Vec<_> = std::fs::read_dir(dir.path().join("attachments"))
            .unwrap()
            .collect();
        assert_eq!(entries.len(), 1, "nothing half written beside it");

        // What the meta carries is the digest of the whole cipher.
        let chunk_count = chunk_count_of(ingested.plain_size);
        let mut digest = CipherDigest::new();
        for index in 0..chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let end = (from + ATTACHMENT_CHUNK_BYTES).min(700_000);
            digest
                .push(
                    &ingested.key,
                    ingested.plain_size,
                    index,
                    chunk_count,
                    &plain[from..end],
                )
                .unwrap();
        }
        assert_eq!(digest.finish(), ingested.cipher_hash);
    }

    #[test]
    fn an_empty_or_oversized_file_is_refused_and_leaves_nothing_behind() {
        let dir = tempfile::tempdir().unwrap();
        let attachments = dir.path().join("attachments");
        std::fs::create_dir_all(&attachments).unwrap();
        let empty = dir.path().join("empty.bin");
        std::fs::write(&empty, b"").unwrap();
        assert!(matches!(
            ingest_file(&empty, &attachments),
            Err(AttachmentError::Empty)
        ));

        let big = dir.path().join("big.bin");
        std::fs::write(&big, vec![0u8; ATTACHMENT_MAX_PLAIN_BYTES as usize + 1]).unwrap();
        assert!(matches!(
            ingest_file(&big, &attachments),
            Err(AttachmentError::TooLarge)
        ));

        assert!(
            matches!(
                ingest_file(dir.path(), &attachments),
                Err(AttachmentError::Io)
            ),
            "a directory is not a file"
        );
        assert!(matches!(
            ingest_file(&dir.path().join("missing.bin"), &attachments),
            Err(AttachmentError::Io)
        ));
        assert_eq!(
            std::fs::read_dir(&attachments).unwrap().count(),
            0,
            "no kept file, no half file"
        );
    }

    #[test]
    fn a_dirty_mark_is_seen_once_and_an_idle_hub_has_no_report() {
        let mut hub = TransferHub::new(SECOND_RELAY_GRACE);
        assert!(!hub.take_dirty(), "nothing is waiting yet");
        hub.mark_dirty();
        assert!(hub.take_dirty());
        assert!(!hub.take_dirty(), "one look per mark");
        assert!(!hub.upload_running() && !hub.download_running());
        assert_eq!(hub.take_report(), None, "no job, no report");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn settle_hands_the_slot_of_a_dead_job_back_with_the_dirty_mark() {
        let mut hub = TransferHub::new(SECOND_RELAY_GRACE);
        assert!(!hub.take_dirty(), "a fresh hub has nothing waiting");
        hub.download = Some(tokio::spawn(async { panic!("a job that dies without a report") }));
        tokio::task::yield_now().await;
        assert!(hub.download_running(), "the handle is held until the poll settles it");
        hub.settle();
        assert!(!hub.download_running(), "the dead job's slot is free");
        assert!(hub.take_dirty(), "and the rows are looked at again");
        assert!(!hub.take_dirty(), "one look per settle");
        assert_eq!(hub.take_report(), None, "a dead job reports nothing");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn settle_leaves_a_live_job_and_an_idle_hub_alone() {
        let mut hub = TransferHub::new(SECOND_RELAY_GRACE);
        hub.settle();
        assert!(!hub.take_dirty(), "nothing ran, nothing to look at again");
        hub.upload = Some(tokio::spawn(std::future::pending::<()>()));
        tokio::task::yield_now().await;
        hub.settle();
        assert!(hub.upload_running(), "a job that is still going keeps its slot");
        assert!(!hub.take_dirty(), "nothing ended, nothing to look at again");
    }

    #[test]
    fn wire_chunks_tile_the_cipher_and_progress_the_plain() {
        // Every boundary that matters between the AEAD model (docs/15
        // §4) and the wire model (§3.2): the wire chunks tile the cipher
        // stream exactly, and the plain they carry adds up to the file.
        let sizes = [
            1usize,
            ATTACHMENT_CHUNK_BYTES - 16,
            ATTACHMENT_CHUNK_BYTES - 1,
            ATTACHMENT_CHUNK_BYTES,
            ATTACHMENT_CHUNK_BYTES + 1,
            ATTACHMENT_CHUNK_BYTES + 16,
            262_303,
            2 * ATTACHMENT_CHUNK_BYTES,
            2 * ATTACHMENT_CHUNK_BYTES + 17,
            600_000,
            700_000,
            15 * 1024 * 1024,
            20 * 1024 * 1024 - 1,
            20 * 1024 * 1024,
        ];
        for len in sizes {
            let (_key, meta, _plain) = described(len);
            let wire = wire_chunk_count(&meta);
            assert_eq!(
                u64::from(wire),
                meta.cipher_size.div_ceil(u64::from(meta.chunk_size)),
                "the wire count of {len} follows the relay's record"
            );
            let mut covered = 0u64;
            let mut progress = 0u64;
            for index in 0..wire {
                let start = index as u64 * u64::from(meta.chunk_size);
                covered += (meta.cipher_size - start).min(u64::from(meta.chunk_size));
                progress += wire_plain_bytes(&meta, index);
            }
            assert_eq!(
                covered, meta.cipher_size,
                "the wire chunks of {len} tile the cipher"
            );
            assert_eq!(
                progress, meta.plain_size,
                "the progress of {len} is the whole plain"
            );
        }
    }

    #[test]
    fn a_tag_only_wire_tail_carries_no_plain() {
        // 262144 plain is one AEAD chunk of 262160: the last wire chunk
        // is nothing but the tag, so the progress does not move on it.
        let (_key, meta, _plain) = described(ATTACHMENT_CHUNK_BYTES);
        assert_eq!(wire_chunk_count(&meta), 2);
        assert_eq!(wire_plain_bytes(&meta, 0), ATTACHMENT_CHUNK_BYTES as u64);
        assert_eq!(wire_plain_bytes(&meta, 1), 0);
    }

    /// A wire error answer with just the fields the backoff rule reads.
    fn wire_error(code: u32, retryable: bool, retry_after_ms: u32) -> Option<ocn_proto::v1::Error> {
        Some(ocn_proto::v1::Error {
            code,
            message: String::new(),
            retryable,
            retry_after_ms,
            request_id: 0,
        })
    }

    /// A Put branch answer: an error, or the relay's clean receipt.
    fn put_response(error: Option<ocn_proto::v1::Error>) -> BlobResponse {
        BlobResponse {
            response: Some(blob_response::Response::Put(BlobPutResponse {
                received: 1,
                complete: error.is_none(),
                expires_at_ms: if error.is_none() { 1_800_000_000_000 } else { 0 },
                error,
            })),
        }
    }

    /// `put`'s own branch, as `UploadRun::put` reads it.
    fn put_branch(response: BlobResponse) -> Result<BlobPutResponse, RelayError> {
        match response.response {
            Some(blob_response::Response::Put(put)) => match put.error {
                Some(err) => Err(RelayError::wire(&err)),
                None => Ok(put),
            },
            _ => Err(RelayError::unreachable()),
        }
    }

    /// A Head branch answer: an error, or the relay's index entry.
    fn head_response(error: Option<ocn_proto::v1::Error>) -> BlobResponse {
        BlobResponse {
            response: Some(blob_response::Response::Head(BlobHeadResponse {
                found: true,
                complete: true,
                cipher_size: 0,
                chunk_size: 0,
                chunk_count: 0,
                missing: Vec::new(),
                expires_at_ms: if error.is_none() { 1_800_000_000_000 } else { 0 },
                error,
            })),
        }
    }

    #[tokio::test]
    async fn a_head_the_relay_rate_limits_is_asked_again_after_the_beat() {
        // Two refusals in a row — a job starting right after a burst of
        // messages used the bucket up — then the index entry: the same
        // `retried` rule `put` runs, over a stub `attempt`.
        let answers = std::cell::RefCell::new(vec![
            head_response(None),
            head_response(wire_error(3006, false, 0)),
            head_response(wire_error(3006, false, 0)),
        ]);
        let head = retried(
            || {
                let answer = answers.borrow_mut().pop().expect("the stub has an answer");
                std::future::ready(Ok(answer))
            },
            head_branch,
        )
        .await
        .expect("the third answer is the entry");
        assert!(head.found);
        assert!(answers.borrow().is_empty(), "nothing was left unasked");

        // A relay that never lets up ends the Head with its code, after
        // every attempt of the ceiling was made.
        let answers = std::cell::RefCell::new(vec![
            head_response(wire_error(3006, false, 0));
            RATE_LIMIT_RETRIES + 1
        ]);
        let code = retried(
            || {
                let answer = answers.borrow_mut().pop().expect("the stub has an answer");
                std::future::ready(Ok(answer))
            },
            head_branch,
        )
        .await
        .expect_err("the relay never let up");
        assert_eq!(code, 3006);
        assert!(answers.borrow().is_empty(), "the ceiling, not a short count, ended it");

        // A refusal nothing about is retryable — a blob past its TTL is
        // `5003` — ends the call at once: the clean answer behind it is
        // never asked for.
        let answers = std::cell::RefCell::new(vec![
            head_response(None),
            head_response(wire_error(5003, false, 0)),
        ]);
        let code = retried(
            || {
                let answer = answers.borrow_mut().pop().expect("the stub has an answer");
                std::future::ready(Ok(answer))
            },
            head_branch,
        )
        .await
        .expect_err("the blob is simply not there");
        assert_eq!(code, 5003);
        assert_eq!(answers.borrow().len(), 1, "no retry on a refusal that is not retryable");

        // The wrong branch came back: no error answer at all, an attempt
        // that ends now.
        let answers = std::cell::RefCell::new(vec![put_response(None)]);
        let code = retried(
            || {
                let answer = answers.borrow_mut().pop().expect("the stub has an answer");
                std::future::ready(Ok(answer))
            },
            head_branch,
        )
        .await
        .expect_err("a Put receipt is no Head answer");
        assert_eq!(code, RELAY_UNREACHABLE);

        // An answer the relay marks retryable waits at least what it asks.
        let busy = head_branch(head_response(wire_error(5007, true, 500))).expect_err("busy");
        assert_eq!(busy.retry_wait(0), Some(Duration::from_millis(500)));
    }

    #[test]
    fn the_backoff_takes_the_3006_beat_and_the_answer_s_own_retry_after() {
        let limited = RelayError { code: 3006, retryable: false, retry_after_ms: 0 };
        assert_eq!(limited.retry_wait(0), Some(RATE_LIMIT_BACKOFF), "the 3006 keeps its fixed beat");
        let busy = RelayError { code: 5007, retryable: true, retry_after_ms: 500 };
        assert_eq!(
            busy.retry_wait(0),
            Some(Duration::from_millis(500)),
            "at least the answer's own retry_after_ms"
        );
        let full = RelayError { code: 5004, retryable: true, retry_after_ms: 0 };
        assert_eq!(
            full.retry_wait(0),
            Some(RATE_LIMIT_BACKOFF),
            "retryable with no asked wait still takes the beat as the floor"
        );
        let gone = RelayError { code: 5002, retryable: false, retry_after_ms: 7_000 };
        assert_eq!(gone.retry_wait(0), None, "nothing retryable: the attempt ends at once");
        assert_eq!(busy.retry_wait(RATE_LIMIT_RETRIES), None, "the ceiling ends the attempt with the code");
        assert_eq!(RelayError::unreachable().retry_wait(0), None, "the wrong branch never waits");
    }

    #[test]
    fn a_retry_after_the_relay_overstates_is_capped_at_thirty_seconds() {
        let hostile = RelayError { code: 5007, retryable: true, retry_after_ms: u32::MAX };
        assert_eq!(hostile.retry_wait(0), Some(RETRY_AFTER_CAP), "no relay answer parks a job for days");
        let days = RelayError { code: 5004, retryable: true, retry_after_ms: 86_400_000 };
        assert_eq!(days.retry_wait(0), Some(RETRY_AFTER_CAP), "the cap is the same for every retryable code");
        let at_the_cap = RelayError { code: 5007, retryable: true, retry_after_ms: 30_000 };
        assert_eq!(
            at_the_cap.retry_wait(0),
            Some(Duration::from_secs(30)),
            "a wait of exactly the cap is kept"
        );
        let honest = RelayError { code: 5007, retryable: true, retry_after_ms: 500 };
        assert_eq!(
            honest.retry_wait(0),
            Some(Duration::from_millis(500)),
            "under the cap nothing changes"
        );
        assert_eq!(
            hostile.retry_wait(RATE_LIMIT_RETRIES),
            None,
            "the attempt still ends at the ceiling"
        );
    }

    #[tokio::test]
    async fn a_busy_relay_is_asked_again_and_a_clean_answer_ends_the_put() {
        // The real transport has no stub here, so the loop runs over a
        // stub `attempt` — the same `retried` rule `put` runs: one `5007`
        // answer, then the relay's receipt.
        let answers = std::cell::RefCell::new(vec![
            put_response(wire_error(5007, true, 500)),
            put_response(None),
        ]);
        let put = retried(
            || {
                let answer = answers.borrow_mut().pop().expect("the stub has an answer");
                std::future::ready(Ok(answer))
            },
            put_branch,
        )
        .await
        .expect("the second answer is the blob");
        assert_eq!((put.received, put.complete), (1, true));

        // A refusal nothing about is retryable ends the call at once,
        // with its code — the clean answer behind it is never asked for.
        let answers = std::cell::RefCell::new(vec![put_response(None), put_response(wire_error(5002, false, 0))]);
        let code = retried(
            || {
                let answer = answers.borrow_mut().pop().expect("the stub has an answer");
                std::future::ready(Ok(answer))
            },
            put_branch,
        )
        .await
        .expect_err("the blob is simply not there");
        assert_eq!(code, 5002);
        assert_eq!(answers.borrow().len(), 1, "no retry on a refusal that is not retryable");
    }

    #[test]
    fn the_download_recut_opens_the_stream_at_the_aead_boundaries() {
        // 700000 plain: neither an AEAD multiple nor a wire one. The
        // stream the wire chunks reassemble cuts back into exactly
        // `chunk_count` AEAD pieces, and what comes out is the file.
        let len = 700_000;
        let (key, meta, plain) = described(len);
        let mut stream = Vec::with_capacity(meta.cipher_size as usize);
        for index in 0..meta.chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let end = (from + ATTACHMENT_CHUNK_BYTES).min(len);
            let sealed = seal_chunk(
                &key,
                meta.plain_size,
                index,
                meta.chunk_count,
                &plain[from..end],
            )
            .expect("seal");
            stream.extend_from_slice(&sealed);
        }
        assert_eq!(
            stream.len() as u64,
            meta.cipher_size,
            "the relay holds the whole cipher"
        );

        let cut = plain_from_stream(&key, &meta, &stream).expect("the record's own stream opens");
        assert_eq!(cut.len() as u64, meta.plain_size);
        assert_eq!(cut, plain, "the recut plain is the file");

        // A stream that is not the record's size is refused outright.
        assert!(matches!(
            plain_from_stream(&key, &meta, &stream[..stream.len() - 1]),
            Err(Spot::Content)
        ));
        // A flipped byte is not the file: refused, or gibberish.
        let mut tampered = stream.clone();
        tampered[0] ^= 0xff;
        if let Ok(cut) = plain_from_stream(&key, &meta, &tampered) {
            assert_ne!(cut, plain, "a tampered stream is not the file");
        }
    }
}
