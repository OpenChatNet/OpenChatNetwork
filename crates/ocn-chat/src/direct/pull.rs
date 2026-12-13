//! One LAN direct pull (spec 2026-12-12 §7): fetch the wire chunks a half
//! file still lacks over `PeerBlobGet`, store each before it counts, and
//! check and decrypt the file once everything is in. Memory stays flat:
//! chunks travel one at a time between the network and the disk thread.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ocn_client::node::ClientSender;
use ocn_proto::v1::{
    peer_blob_request, peer_blob_response, PeerBlobGetRequest, PeerBlobGetResponse, PeerBlobHeadRequest,
    PeerBlobRequest, PeerBlobResponse,
};
use prost::Message as _;
use tokio::sync::{mpsc, Notify};

use futures::StreamExt as _;

use super::half::DirectHalf;
use super::{DirectReport, DirectStop, DirectTarget};
use crate::attachment::{AttachmentError, AttachmentKey, AttachmentMeta};
use crate::attachment_direct::DIRECT_REFUSAL_NOT_OFFERED;
use crate::disk::has_direct_room;
use crate::ingest::{wire_chunk_count, wire_plain_bytes};
use crate::transfer::ProgressGate;

/// Wire chunks asked for at once (spec §7.4).
const GETS_IN_FLIGHT: usize = 8;
/// Rounds one chunk is asked for before the pull is given up.
const CHUNK_TRIES: usize = 3;
const PROGRESS_EVERY: Duration = Duration::from_millis(400);

/// What the pull loop hands the disk thread.
enum Disk {
    Chunk { index: u32, cipher: Vec<u8> },
    Finish,
}

/// Run one pull to its end and report it. An aborted run reports nothing:
/// the owner knows it aborted.
pub(crate) async fn run_direct_pull(
    rpc: ClientSender,
    target: DirectTarget,
    reports: mpsc::UnboundedSender<DirectReport>,
    notify: Arc<Notify>,
    dir: PathBuf,
) {
    let local_seq = target.local_seq;
    let report = match pull(&rpc, &target, &reports, &notify, &dir).await {
        Ok(()) => DirectReport::Done { local_seq, file_id: target.file_id.clone() },
        Err(stop) => {
            if matches!(stop, DirectStop::NoSpace | DirectStop::Corrupt) {
                // Nothing here is worth a retry: a disk that is full, or a file that does not check.
                let _ = std::fs::remove_file(&target.part_path);
                let _ = std::fs::remove_file(&target.bitmap_path);
            }
            DirectReport::Stopped { local_seq, file_id: target.file_id.clone(), stop }
        }
    };
    let _ = reports.send(report);
    notify.notify_one();
}

async fn pull(
    rpc: &ClientSender,
    target: &DirectTarget,
    reports: &mpsc::UnboundedSender<DirectReport>,
    notify: &Notify,
    dir: &Path,
) -> Result<(), DirectStop> {
    let room_dir = dir.to_path_buf();
    let plain_size = target.meta.plain_size;
    let has_room = tokio::task::spawn_blocking(move || has_direct_room(&room_dir, plain_size)).await;
    if !matches!(has_room, Ok(true)) {
        return Err(DirectStop::NoSpace);
    }
    head(rpc, target).await?;
    let (half, on_disk) = open_half(target, dir).await?;
    let missing = half.missing();
    let (disk_tx, disk_rx) = mpsc::channel::<Disk>(2);
    let key = target.key;
    let disk = tokio::task::spawn_blocking(move || disk_loop(half, disk_rx, &key));
    let _ = reports.send(DirectReport::Progress { local_seq: target.local_seq, transferred_bytes: on_disk });
    let fetched = fetch_all(rpc, target, missing, on_disk, &disk_tx, reports, notify).await;
    // `Finish` runs the whole-file check: only once every chunk is in.
    let finished = fetched.is_ok() && disk_tx.send(Disk::Finish).await.is_ok();
    drop(disk_tx);
    let verified = disk.await.unwrap_or(Err(AttachmentError::Io));
    fetched?;
    if !finished || verified.is_err() {
        return Err(DirectStop::Corrupt);
    }
    Ok(())
}

/// Open the half file off the async thread.
async fn open_half(target: &DirectTarget, dir: &Path) -> Result<(DirectHalf, u64), DirectStop> {
    let open_dir = dir.to_path_buf();
    let file_id = target.file_id.clone();
    let meta = target.meta.clone();
    let opened = tokio::task::spawn_blocking(move || DirectHalf::open(&open_dir, &file_id, &meta)).await;
    match opened {
        Ok(Ok(opened)) => Ok(opened),
        _ => Err(DirectStop::Corrupt),
    }
}

/// The disk side of a pull, on the blocking pool: the only place the half
/// file is written.
fn disk_loop(mut half: DirectHalf, mut disk: mpsc::Receiver<Disk>, key: &AttachmentKey) -> Result<(), AttachmentError> {
    while let Some(disk) = disk.blocking_recv() {
        match disk {
            Disk::Chunk { index, cipher } => half.store(index, &cipher)?,
            Disk::Finish => return half.finish(key),
        }
    }
    // The pull went away without `Finish`: nothing is left to check.
    Ok(())
}

async fn fetch_all(
    rpc: &ClientSender,
    target: &DirectTarget,
    missing: Vec<u32>,
    mut done_bytes: u64,
    disk: &mpsc::Sender<Disk>,
    reports: &mpsc::UnboundedSender<DirectReport>,
    notify: &Notify,
) -> Result<(), DirectStop> {
    let asks = futures::stream::iter(missing)
        .map(|index| fetch_chunk(rpc, target, index))
        .buffer_unordered(GETS_IN_FLIGHT);
    futures::pin_mut!(asks);
    let mut gate = ProgressGate::new(PROGRESS_EVERY);
    while let Some(got) = asks.next().await {
        let (index, cipher) = got?;
        // Held until the chunk is on disk, so progress never runs ahead of the file.
        disk.send(Disk::Chunk { index, cipher }).await.map_err(|_| DirectStop::Corrupt)?;
        done_bytes += wire_plain_bytes(&target.meta, index);
        if gate.due() {
            let _ = reports.send(DirectReport::Progress { local_seq: target.local_seq, transferred_bytes: done_bytes });
            notify.notify_one();
        }
    }
    Ok(())
}

async fn fetch_chunk(rpc: &ClientSender, target: &DirectTarget, index: u32) -> Result<(u32, Vec<u8>), DirectStop> {
    for attempt in 0..CHUNK_TRIES {
        // The sender may have restarted since the head: ask again, so it lets this device in.
        if attempt > 0 {
            head(rpc, target).await?;
        }
        match ask_get(rpc, target, index).await {
            Ok(chunk) => return Ok((index, chunk)),
            Err(Fetch::Refused) => return Err(DirectStop::NotOffered),
            Err(Fetch::Corrupt) => return Err(DirectStop::Corrupt),
            Err(Fetch::Retry) => continue,
        }
    }
    Err(DirectStop::NotOnLan)
}

enum Fetch {
    Retry,
    Refused,
    Corrupt,
}

/// Dial the sender and ask one peer-blob request on it.
async fn ask_sender(rpc: &ClientSender, target: &DirectTarget, ask: PeerBlobRequest) -> Result<Vec<u8>, ocn_client::ClientError> {
    rpc.direct_connect(target.sender).await?;
    rpc.peer_blob_rpc(target.sender, ask.encode_to_vec()).await
}

async fn ask_get(rpc: &ClientSender, target: &DirectTarget, index: u32) -> Result<Vec<u8>, Fetch> {
    let ask = PeerBlobRequest {
        request: Some(peer_blob_request::Request::Get(PeerBlobGetRequest {
            cipher_hash: target.cipher_hash.to_vec(),
            chunk_index: index,
        })),
    };
    let back = ask_sender(rpc, target, ask).await.map_err(|err| {
        tracing::debug!(error = %err, chunk = index, "LAN direct get failed");
        Fetch::Retry
    })?;
    let response = PeerBlobResponse::decode(back.as_slice()).map_err(|_| Fetch::Corrupt)?;
    match response.response {
        Some(peer_blob_response::Response::Get(PeerBlobGetResponse { chunk, refusal })) if refusal == 0 => {
            if chunk.len() == chunk_len(&target.meta, index) {
                Ok(chunk)
            } else {
                Err(Fetch::Corrupt)
            }
        }
        Some(peer_blob_response::Response::Get(PeerBlobGetResponse { refusal: DIRECT_REFUSAL_NOT_OFFERED, .. })) => {
            Err(Fetch::Refused)
        }
        Some(_) => Err(Fetch::Retry),
        None => Err(Fetch::Corrupt),
    }
}

/// The bytes wire chunk `index` of this file has on the wire.
fn chunk_len(meta: &AttachmentMeta, index: u32) -> usize {
    let size = u64::from(meta.chunk_size);
    size.min(meta.cipher_size - u64::from(index) * size) as usize
}

/// Ask whether the sender still offers the file, and whether it still has
/// the shape the message describes.
async fn head(rpc: &ClientSender, target: &DirectTarget) -> Result<(), DirectStop> {
    let ask = PeerBlobRequest {
        request: Some(peer_blob_request::Request::Head(PeerBlobHeadRequest {
            cipher_hash: target.cipher_hash.to_vec(),
        })),
    };
    let back = ask_sender(rpc, target, ask).await.map_err(|err| {
        tracing::debug!(error = %err, "LAN direct head failed");
        DirectStop::NotOnLan
    })?;
    let response = PeerBlobResponse::decode(back.as_slice()).map_err(|_| DirectStop::Corrupt)?;
    match response.response {
        Some(peer_blob_response::Response::Head(head)) if head.offered => head_shape(&head, target),
        Some(peer_blob_response::Response::Head(_)) => Err(DirectStop::NotOffered),
        _ => Err(DirectStop::Corrupt),
    }
}

/// The head must describe the file the message described.
fn head_shape(head: &ocn_proto::v1::PeerBlobHeadResponse, target: &DirectTarget) -> Result<(), DirectStop> {
    let same = head.chunk_count == wire_chunk_count(&target.meta)
        && head.cipher_size == target.meta.cipher_size
        && head.chunk_size == target.meta.chunk_size;
    if same {
        Ok(())
    } else {
        Err(DirectStop::Corrupt)
    }
}
