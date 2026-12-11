//! Attachment transfer end to end over ChatService (docs/15 §6.3–§6.6):
//! real spawned relays with their blob store, real clients, a file sent
//! from one and downloaded by the other.

use std::path::{Path, PathBuf};
use std::time::Duration;

use libp2p::{Multiaddr, PeerId};
use ocn_chat::attachment::{attachment_kind, parse_blob_location, AttachmentMeta};
use ocn_chat::chat::{ChatEvent, ChatService};
use ocn_chat::transfer::{run_upload, TransferReport};
use ocn_chat::{AttachmentView, InvitePolicy, NewAttachment};
use ocn_client::store::{
    ATTACHMENT_DOWNLOADING, ATTACHMENT_FAILED, ATTACHMENT_READY, ATTACHMENT_REMOTE,
    ATTACHMENT_UPLOADING,
};
use ocn_client::{ClientConfig, ClientHandle, RelayInfo};
use ocn_proto::v1::{blob_request, blob_response, BlobHeadRequest, BlobRequest, BlobResponse};
use ocn_relay::{
    spawn as spawn_relay, BlobConfig, DeadPeerConfig, RelayConfig, ResourceLimits, SchedulerConfig,
};
use prost::Message as _;
use tokio::sync::{mpsc, Notify};

const GROUP: [u8; 32] = [0x42; 32];
const ROUTE_KEY: [u8; 32] = [0x44; 32];

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

fn relay_config(secret: [u8; 32], bootstrap: Vec<Multiaddr>, path: &Path) -> RelayConfig {
    RelayConfig {
        secret,
        listen: vec![loopback()],
        bootstrap,
        limits: ResourceLimits::default(),
        store_path: path.to_path_buf(),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: Duration::from_secs(300),
        maintenance_tick: Duration::from_secs(30),
        discovery: ocn_relay::DiscoverySettings::default(),
        dead_peer: DeadPeerConfig::default(),
        blob: BlobConfig::default(),
    }
}

async fn discover_until(client: &ClientHandle, expected: &[PeerId]) -> Vec<RelayInfo> {
    for _ in 0..60 {
        let found = client.discover_relays().await.unwrap();
        if expected
            .iter()
            .all(|p| found.iter().any(|r| &r.peer_id == p))
        {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("discovery did not find all expected relays");
}

async fn pump_until(svc: &mut ChatService, mut pred: impl FnMut(&ChatEvent) -> bool) {
    for _ in 0..40 {
        let events = svc.pump_once().await.unwrap();
        if events.iter().any(&mut pred) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("event not observed in time");
}

/// Two relays (the second bootstrapped from the first), two chat services
/// with attachments directories, and a DM between them. `tune` sees each
/// relay's config before it starts (0 is the one both clients bootstrap
/// from). With `a_only` the handshake and the subscriptions go through the
/// first relay alone. The relay handles travel back to the caller —
/// dropping them shuts the relays down.
struct World {
    _relay_a: ocn_relay::RelayHandle,
    _relay_b: ocn_relay::RelayHandle,
    relay_a_id: PeerId,
    /// The first relay's address: what a reopened client bootstraps from.
    a_addr: Multiaddr,
    /// The two stores' phrases: a reopen opens the same identities.
    a_phrase: bip39::Mnemonic,
    b_phrase: bip39::Mnemonic,
    a: ChatService,
    b: ChatService,
    relays: Vec<RelayInfo>,
}

async fn world(dir: &Path, tune: impl Fn(usize, &mut RelayConfig), a_only: bool) -> World {
    let mut config_a = relay_config([31; 32], vec![], &dir.join("relay-a.db"));
    tune(0, &mut config_a);
    let relay_a = spawn_relay(config_a).await.unwrap();
    let a_addr = relay_a.addresses()[0].clone();
    let mut config_b = relay_config([32; 32], vec![a_addr.clone()], &dir.join("relay-b.db"));
    tune(1, &mut config_b);
    let relay_b = spawn_relay(config_b).await.unwrap();
    let (relay_a_id, relay_b_id) = (relay_a.peer_id(), relay_b.peer_id());

    let (mut a, a_phrase) = ChatService::open_with_attachments(
        None,
        ClientConfig {
            secret: [0; 32],
            bootstrap: vec![a_addr.clone()],
            mdns: false,
        },
        &dir.join("client-a.db"),
        Some(dir.join("attachments-a")),
    )
    .await
    .unwrap();
    let a_phrase = a_phrase.expect("a fresh store hands its phrase");
    let (mut b, b_phrase) = ChatService::open_with_attachments(
        None,
        ClientConfig {
            secret: [0; 32],
            bootstrap: vec![a_addr.clone()],
            mdns: false,
        },
        &dir.join("client-b.db"),
        Some(dir.join("attachments-b")),
    )
    .await
    .unwrap();
    let b_phrase = b_phrase.expect("a fresh store hands its phrase");
    let relays = discover_until(a.handle(), &[relay_a_id, relay_b_id]).await;
    let _ = discover_until(b.handle(), &[relay_a_id, relay_b_id]).await;
    a.core_mut().set_invite_policy(InvitePolicy::Auto);
    b.core_mut().set_invite_policy(InvitePolicy::Auto);

    let card = a
        .core_mut()
        .legacy_identity_card(&["relay-a".into()])
        .unwrap();
    let via: Vec<RelayInfo> = if a_only {
        relays
            .iter()
            .filter(|info| info.peer_id == relay_a_id)
            .cloned()
            .collect()
    } else {
        relays.clone()
    };
    a.subscribe_invite_route(&via).await.unwrap();
    let (_applied, welcome, _targets) = b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP, ROUTE_KEY)
        .unwrap();
    b.subscribe_push(GROUP, &via).await.unwrap();
    for info in &via {
        let response = b.handle().submit(info.peer_id, &welcome).await.unwrap();
        assert_ne!(
            response.status,
            ocn_proto::v1::SubmitStatus::Rejected as i32,
            "welcome submit refused on {}: {response:?}",
            info.peer_id
        );
    }
    pump_until(&mut a, |e| matches!(e, ChatEvent::ContactJoined { .. })).await;
    a.subscribe_push(GROUP, &via).await.unwrap();

    World {
        _relay_a: relay_a,
        _relay_b: relay_b,
        relay_a_id,
        a_addr,
        a_phrase,
        b_phrase,
        a,
        b,
        relays,
    }
}

/// Pump `svc` until `done` holds: what the transfer jobs reported, a
/// pushed envelope, or a job's wake-up — the pump loop the desktop shell
/// runs, in test form. Answers every event the loop produced.
async fn drive(svc: &mut ChatService, mut done: impl FnMut(&ChatService) -> bool) -> Vec<ChatEvent> {
    let notify = svc.transfer_notify();
    let mut seen = Vec::new();
    for _ in 0..600 {
        seen.extend(svc.poll_transfers().await);
        if done(svc) {
            return seen;
        }
        tokio::select! {
            pushed = svc.recv_push() => {
                if let Some(envelope) = pushed {
                    seen.extend(svc.process_pushed_envelope(envelope).await.unwrap());
                }
            }
            _ = notify.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
    }
    panic!("not reached in time");
}

/// What the user picks: the file at `source`, as a file card.
fn picked(name: &str, source: &Path) -> NewAttachment {
    NewAttachment {
        name: name.to_string(),
        mime: "application/octet-stream".to_string(),
        kind: attachment_kind::FILE,
        thumb: None,
        thumb_mime: None,
        source: source.to_path_buf(),
    }
}

/// The attachment on `svc`'s timeline at `local_seq`, as it reads now.
fn attachment_of(svc: &ChatService, local_seq: u64) -> AttachmentView {
    svc.core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| item.local_seq == local_seq)
        .and_then(|item| item.attachment)
        .expect("the row carries an attachment")
}

/// The meta a service's attachment row stores.
fn stored_meta(svc: &ChatService, local_seq: u64) -> AttachmentMeta {
    let att = svc
        .core()
        .store()
        .chat_get_attachment(local_seq)
        .unwrap()
        .expect("the row");
    AttachmentMeta::decode(att.meta.as_slice()).unwrap()
}

/// A file of `len` bytes whose content depends on `seed`, written under
/// `dir`. Answers its path and its bytes.
fn write_file(dir: &Path, name: &str, len: usize, seed: u8) -> (PathBuf, Vec<u8>) {
    let plain: Vec<u8> = (0..len).map(|n| ((n % 251) as u8) ^ seed).collect();
    let source = dir.join(name);
    std::fs::write(&source, &plain).unwrap();
    (source, plain)
}

/// Both sides have sent and received one same-sized file each. Answers
/// B's two rows in the order A sent them, each with its bytes.
async fn two_files_swapped(world: &mut World, dir: &Path) -> ((u64, Vec<u8>), (u64, Vec<u8>)) {
    let (source, plain) = write_file(dir, "first.bin", 600_000, 4);
    let _ = world
        .a
        .send_attachment(GROUP, picked("first.bin", &source), &world.relays)
        .await
        .unwrap();
    let (source, other) = write_file(dir, "second.bin", 600_000, 5);
    let _ = world
        .a
        .send_attachment(GROUP, picked("second.bin", &source), &world.relays)
        .await
        .unwrap();
    let everyone_ready = |svc: &ChatService| {
        let timeline = svc.core().timeline(GROUP).unwrap();
        let files: Vec<&AttachmentView> = timeline
            .iter()
            .filter_map(|item| item.attachment.as_ref())
            .collect();
        files.len() == 2 && files.iter().all(|view| view.state == ATTACHMENT_READY)
    };
    drive(&mut world.a, everyone_ready).await;
    drive(&mut world.b, everyone_ready).await;
    let mut rows = world
        .b
        .core()
        .store()
        .chat_list_attachments_in_state(ATTACHMENT_READY)
        .unwrap();
    rows.sort_by_key(|row| row.local_seq);
    assert_eq!(rows.len(), 2, "B's two rows");
    ((rows[0].local_seq, plain), (rows[1].local_seq, other))
}

/// Put B's row `local_seq` back to REMOTE without its file, pointed at
/// `locations` — the state a restart leaves when the file is gone.
fn point_b_at(world: &World, local_seq: u64, locations: Vec<String>) {
    let mut meta = stored_meta(&world.b, local_seq);
    meta.locations = locations;
    let b = &world.b;
    let kept = b
        .core()
        .attachment_kept_path(local_seq)
        .unwrap()
        .expect("it was READY");
    std::fs::remove_file(&kept).unwrap();
    let now = now_ms();
    b.core()
        .store()
        .chat_set_attachment_meta(local_seq, &meta.encode_to_vec(), now)
        .unwrap();
    b.core()
        .store()
        .chat_set_attachment_state(local_seq, ATTACHMENT_REMOTE, 0, 0, now)
        .unwrap();
}

/// Pump B until its file message is READY. Answers the file's bytes and
/// the card as it reads then.
async fn file_b_got(world: &mut World) -> (Vec<u8>, AttachmentView) {
    drive(&mut world.b, |svc| {
        svc.core().timeline(GROUP).unwrap().iter().any(|item| {
            item.attachment
                .as_ref()
                .is_some_and(|view| view.state == ATTACHMENT_READY)
        })
    })
    .await;
    let b = &world.b;
    let item = b
        .core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| item.attachment.is_some())
        .expect("the file message");
    let bytes = std::fs::read(
        b.core()
            .attachment_kept_path(item.local_seq)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    (bytes, item.attachment.expect("carried"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_is_uploaded_to_both_relays_and_downloads_by_the_receiver() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, false).await;
    // Three chunks: no single Put answers "complete" before the last.
    let (source, plain) = write_file(dir.path(), "report.bin", 600_000, 0);

    let (seq, events) = world
        .a
        .send_attachment(GROUP, picked("report.bin", &source), &world.relays)
        .await
        .unwrap();
    assert!(
        matches!(
            &events[..],
            [
                ChatEvent::MessageNew { local_seq, inbound: false, .. },
                ChatEvent::AttachmentState { local_seq: second, state, transferred_bytes: 0, fail_code: 0, .. }
            ] if *local_seq == seq && *second == seq && *state == ATTACHMENT_UPLOADING
        ),
        "{events:?}"
    );
    assert_eq!(
        attachment_of(&world.a, seq).state,
        ATTACHMENT_UPLOADING,
        "nothing is sent yet"
    );

    drive(&mut world.a, |svc| {
        svc.core().attachment_kept_path(seq).unwrap().is_some()
    })
    .await;
    let sent = attachment_of(&world.a, seq);
    assert_eq!(
        (sent.state, sent.transferred_bytes, sent.fail_code),
        (ATTACHMENT_READY, 600_000, 0)
    );
    assert_eq!(sent.name, "report.bin");
    let meta = stored_meta(&world.a, seq);
    assert_eq!(meta.locations.len(), 2, "both relays took it");
    assert!(meta.expires_at_ms > now_ms());
    assert_eq!(
        std::fs::read(world.a.core().attachment_kept_path(seq).unwrap().unwrap()).unwrap(),
        plain,
        "the sender keeps its own copy"
    );

    let (bytes, got) = file_b_got(&mut world).await;
    assert_eq!(bytes, plain, "downloaded, checked and decrypted");
    assert_eq!(
        (
            got.name.as_str(),
            got.mime.as_str(),
            got.plain_size,
            got.fail_code
        ),
        ("report.bin", "application/octet-stream", 600_000, 0)
    );
    let mut left: Vec<String> = std::fs::read_dir(dir.path().join("attachments-b"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    left.sort();
    assert_eq!(left.len(), 1, "the file, and no half file: {left:?}");
    assert!(!left[0].ends_with(".part"), "{left:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_without_the_blob_protocol_does_not_hold_the_file_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(
        dir.path(),
        |n, config| {
            if n == 1 {
                config.blob.enabled = false;
            }
        },
        false,
    )
    .await;
    let (source, plain) = write_file(dir.path(), "one.bin", 600_000, 1);

    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("one.bin", &source), &world.relays)
        .await
        .unwrap();
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;
    let sent = attachment_of(&world.a, seq);
    assert_eq!(
        (sent.state, sent.fail_code),
        (ATTACHMENT_READY, 0),
        "one relay with the whole file is enough"
    );
    assert_eq!(stored_meta(&world.a, seq).locations.len(), 1);

    let (bytes, _got) = file_b_got(&mut world).await;
    assert_eq!(bytes, plain);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_no_relay_takes_reads_as_a_failed_send_and_uploads_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(
        dir.path(),
        |n, config| {
            if n == 0 {
                config.blob.enabled = false;
            }
        },
        false,
    )
    .await;
    let (source, plain) = write_file(dir.path(), "two.bin", 600_000, 2);
    let refused: Vec<RelayInfo> = vec![world
        .relays
        .iter()
        .find(|info| info.peer_id == world.relay_a_id)
        .expect("the relay with blob off")
        .clone()];

    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("two.bin", &source), &refused)
        .await
        .unwrap();
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;
    let failed = attachment_of(&world.a, seq);
    assert_eq!(
        (failed.state, failed.fail_code),
        (ATTACHMENT_FAILED, 5001),
        "the relay's own code: it has no blob protocol"
    );
    assert_eq!(
        world
            .a
            .core()
            .store()
            .chat_get_outbound(seq)
            .unwrap()
            .unwrap()
            .state,
        ocn_chat::state::STATE_R3,
        "a failed send"
    );
    assert!(
        world
            .b
            .core()
            .timeline(GROUP)
            .unwrap()
            .iter()
            .all(|item| item.attachment.is_none()),
        "nothing went out"
    );

    // "Send it again", now with a relay that takes files (docs/15 §6.3).
    assert!(world.a.core().retryable(seq).unwrap());
    let events = world
        .a
        .retry_message(seq, &world.relays, now_ms())
        .await
        .unwrap();
    assert!(
        events.iter().any(|event| matches!(event,
            ChatEvent::AttachmentState { local_seq, state: ATTACHMENT_UPLOADING, .. } if *local_seq == seq)),
        "{events:?}"
    );
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;
    assert_eq!(attachment_of(&world.a, seq).state, ATTACHMENT_READY);
    assert_eq!(stored_meta(&world.a, seq).locations.len(), 1);

    let (bytes, _got) = file_b_got(&mut world).await;
    assert_eq!(bytes, plain);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_upload_resumes_from_the_chunks_the_relay_keeps() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, false).await;
    // 60 chunks. A relay takes 20 chunks a second from one peer (docs/15
    // ★18), so the first progress report — 400 ms in — cannot be the last.
    let (source, plain) = write_file(dir.path(), "big.bin", 15 * 1024 * 1024, 3);
    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("big.bin", &source), &world.relays)
        .await
        .unwrap();
    let (target, _events) = world.a.core_mut().next_attachment_upload().unwrap();
    let target = target.expect("waiting for its turn");

    // The job runs on its own here, cut off the way a quit cuts one off.
    let (reports, mut heard) = mpsc::unbounded_channel();
    let job = tokio::spawn(run_upload(
        world.a.handle().sender(),
        target.clone(),
        vec![world.relay_a_id],
        reports,
        std::sync::Arc::new(Notify::new()),
        Duration::from_secs(30),
    ));
    // The job seals the file before its first byte goes out, and a debug
    // build reads 15 MiB in 12-37 s under load. The 30 s below is the
    // job's `second_relay_grace`, not this wait.
    let first = tokio::time::timeout(Duration::from_secs(120), heard.recv())
        .await
        .expect("a report")
        .expect("open");
    assert!(
        matches!(first, TransferReport::Progress { transferred_bytes, .. } if transferred_bytes > 0 && transferred_bytes < plain.len() as u64),
        "{first:?}"
    );
    job.abort();

    let head = BlobHeadRequest {
        route_id: target.route_id.to_vec(),
        ticket: Some(target.ticket.clone()),
        epoch: target.epoch,
        cipher_hash: target.meta.cipher_hash.clone(),
    };
    let answer = world
        .a
        .handle()
        .blob_rpc(
            world.relay_a_id,
            BlobRequest {
                request: Some(blob_request::Request::Head(head)),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    let Some(blob_response::Response::Head(head)) =
        BlobResponse::decode(answer.as_slice()).unwrap().response
    else {
        panic!("not a Head answer");
    };
    assert!(head.error.is_none(), "{head:?}");
    assert!(
        head.found && !head.complete,
        "the relay keeps what landed: {head:?}"
    );
    // The relay counts wire chunks — the cipher stream cut at chunk_size,
    // which the 16-byte AEAD tags make one longer here.
    let wire_chunks = target
        .meta
        .cipher_size
        .div_ceil(target.meta.chunk_size as u64) as u32;
    let kept_chunks = wire_chunks - head.missing.len() as u32;
    assert!(
        kept_chunks > 0 && kept_chunks < wire_chunks,
        "{kept_chunks} of {wire_chunks}"
    );

    // The row is still UPLOADING: the pump starts it again, and the relay
    // is only sent what it lacks.
    world.a.wake_transfers();
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;
    let sent = attachment_of(&world.a, seq);
    assert_eq!((sent.state, sent.fail_code), (ATTACHMENT_READY, 0));
    assert_eq!(stored_meta(&world.a, seq).locations.len(), 2);

    let (bytes, _got) = file_b_got(&mut world).await;
    assert_eq!(bytes, plain, "the whole file came through");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_the_relay_rate_limits_does_not_fail_the_upload() {
    let dir = tempfile::tempdir().unwrap();
    // The second relay's per-peer bucket holds one request (docs/15
    // ★18). It is outside the handshake and the subscriptions (`a_only`),
    // so nothing has touched its bucket for this client: the raw Head
    // below empties it, and the Head the job sends next is refused with
    // 3006 — the case an upload resuming right after a burst of messages
    // runs into.
    let mut world = world(
        dir.path(),
        |relay, config| {
            if relay == 1 {
                config.limits.peer_rate_limit_msg_per_sec = 1;
            }
        },
        true,
    )
    .await;
    let limited: Vec<RelayInfo> = vec![world
        .relays
        .iter()
        .find(|info| info.peer_id != world.relay_a_id)
        .expect("the second relay")
        .clone()];
    let limited_id = limited[0].peer_id;
    let (source, plain) = write_file(dir.path(), "small.bin", 600_000, 4);
    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("small.bin", &source), &limited)
        .await
        .unwrap();
    let (target, _events) = world.a.core_mut().next_attachment_upload().unwrap();
    let target = target.expect("waiting for its turn");

    // Empty the bucket with a raw Head for a file that was never put:
    // the relay answers "not found", and charges the request all the same.
    let head = BlobHeadRequest {
        route_id: target.route_id.to_vec(),
        ticket: Some(target.ticket.clone()),
        epoch: target.epoch,
        cipher_hash: vec![0xaa; 32],
    };
    let answer = world
        .a
        .handle()
        .blob_rpc(
            limited_id,
            BlobRequest {
                request: Some(blob_request::Request::Head(head)),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    let Some(blob_response::Response::Head(head)) =
        BlobResponse::decode(answer.as_slice()).unwrap().response
    else {
        panic!("not a Head answer");
    };
    assert!(head.error.is_none(), "the bucket held one request: {head:?}");
    assert!(!head.found, "nothing is stored under that hash");

    // The job runs on its own; nothing polls its reports.
    let (reports, mut heard) = mpsc::unbounded_channel();
    let job = tokio::spawn(run_upload(
        world.a.handle().sender(),
        target,
        vec![limited_id],
        reports,
        std::sync::Arc::new(Notify::new()),
        Duration::from_secs(30),
    ));
    let mut first = None;
    let mut last = None;
    while last.is_none() {
        let report = tokio::time::timeout(Duration::from_secs(60), heard.recv())
            .await
            .expect("a report within a minute: the bucket refills one request a second")
            .expect("open");
        if first.is_none() {
            first = Some(report.clone());
        }
        if matches!(
            report,
            TransferReport::Uploaded { .. } | TransferReport::UploadFailed { .. }
        ) {
            last = Some(report);
        }
    }
    job.abort();
    let first = first.expect("a first report");
    assert!(
        !matches!(first, TransferReport::UploadFailed { .. }),
        "a refused Head is asked again, not a failed send: {first:?}"
    );
    assert!(
        matches!(last, Some(TransferReport::Uploaded { .. })),
        "{last:?}"
    );

    // The pump lands the report: the row is READY, with the file's size.
    world.a.wake_transfers();
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;
    let sent = attachment_of(&world.a, seq);
    assert_eq!((sent.state, sent.fail_code), (ATTACHMENT_READY, 0));
    assert_eq!(stored_meta(&world.a, seq).locations.len(), 1);

    // The upload's relay list is the rate-limited relay, so the READY
    // message's own submit waits for the app's send sweep.
    sweep_until_leaves_r0(&mut world.a, seq, &limited).await;

    let (bytes, _got) = file_b_got(&mut world).await;
    assert_eq!(bytes, plain, "the whole file came through");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_whose_hash_does_not_match_falls_through_to_the_next_location() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, false).await;
    let ((first, plain), (second, _other)) = two_files_swapped(&mut world, dir.path()).await;
    // B's row for the first file is pointed at the second file's copy
    // first: same size, another key.
    let other_location = stored_meta(&world.b, second).locations[0].clone();
    let own_location = stored_meta(&world.b, first).locations[0].clone();
    let file_id = world
        .b
        .core()
        .store()
        .chat_get_attachment(first)
        .unwrap()
        .unwrap()
        .file_id
        .clone();
    let files = dir.path().join("attachments-b");
    let (part, kept) = (files.join(format!("{file_id}.part")), files.join(&file_id));
    let settled = |svc: &ChatService| {
        !matches!(
            attachment_of(svc, first).state,
            ATTACHMENT_REMOTE | ATTACHMENT_DOWNLOADING
        )
    };

    point_b_at(
        &world,
        first,
        vec![other_location.clone(), own_location.clone()],
    );
    world.b.wake_transfers();
    drive(&mut world.b, settled).await;
    assert_eq!(
        attachment_of(&world.b, first).state,
        ATTACHMENT_READY,
        "the copy that is the file is taken"
    );
    assert_eq!(std::fs::read(&kept).unwrap(), plain);
    assert!(!part.exists());

    // Only the other copy left: nothing anywhere is the file (docs/15 §6.4).
    point_b_at(&world, first, vec![other_location]);
    world.b.wake_transfers();
    drive(&mut world.b, settled).await;
    let failed = attachment_of(&world.b, first);
    assert_eq!((failed.state, failed.fail_code), (ATTACHMENT_FAILED, 9003));
    assert!(!part.exists(), "no half file stays behind");
    assert!(!kept.exists());
    assert!(
        world.b.core().retryable(first).unwrap(),
        "a failed download goes again while the file is out there"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_with_no_fetchable_address_fails_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, false).await;
    let ((first, _plain), _second) = two_files_swapped(&mut world, dir.path()).await;
    point_b_at(&world, first, vec!["https://example.com/f".to_string()]);

    world.b.wake_transfers();
    drive(&mut world.b, |svc| {
        attachment_of(svc, first).state != ATTACHMENT_REMOTE
    })
    .await;
    let failed = attachment_of(&world.b, first);
    assert_eq!((failed.state, failed.fail_code), (ATTACHMENT_FAILED, 9001));
    assert!(
        !world.b.core().retryable(first).unwrap(),
        "no address this build can fetch: no retry"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_second_relay_is_abandoned_once_the_first_is_done() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(
        dir.path(),
        |n, config| {
            if n == 1 {
                // Two messages a second from a peer: five chunks and two
                // Heads cannot land inside half a second.
                config.limits.peer_rate_limit_msg_per_sec = 2;
            }
        },
        true,
    )
    .await;
    let (source, plain) = write_file(dir.path(), "three.bin", 1_200_000, 6);
    world.a.set_second_relay_grace(Duration::from_millis(500));

    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("three.bin", &source), &world.relays)
        .await
        .unwrap();
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;
    assert_eq!(
        attachment_of(&world.a, seq).state,
        ATTACHMENT_READY,
        "the slow relay is not waited for"
    );
    let meta = stored_meta(&world.a, seq);
    assert_eq!(meta.locations.len(), 1);
    assert_eq!(
        parse_blob_location(&meta.locations[0])
            .expect("a blob address")
            .0,
        world.relay_a_id
    );

    let (bytes, _got) = file_b_got(&mut world).await;
    assert_eq!(bytes, plain);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_submit_after_the_upload_still_reports_the_file_ready() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, false).await;
    let (source, plain) = write_file(dir.path(), "kept.bin", 600_000, 6);

    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("kept.bin", &source), &world.relays)
        .await
        .unwrap();
    // The relay round goes well; only the store write that would move the
    // row to R1 fails — as after a disk that went read-only.
    world
        .a
        .core()
        .store()
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "CREATE TRIGGER refuse_the_receipt BEFORE UPDATE OF state ON chat_outbound
                 WHEN NEW.state = 1 AND NEW.local_seq = {seq}
                 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;"
            ))
            .map_err(Into::into)
        })
        .unwrap();

    let events = drive(&mut world.a, |svc| attachment_of(svc, seq).state == ATTACHMENT_READY).await;

    assert!(
        events.iter().any(|event| matches!(
            event,
            ChatEvent::AttachmentState { local_seq, state: ATTACHMENT_READY, .. } if *local_seq == seq
        )),
        "the READY event reaches the pump: {events:?}"
    );
    assert_eq!(stored_meta(&world.a, seq).locations.len(), 2, "the file is on both relays");
    assert_eq!(
        world.a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        ocn_chat::state::STATE_R0,
        "an ordinary row the send sweep asks again"
    );
    assert!(
        world.a.core().sending_rows().unwrap().iter().any(|row| row.local_seq == seq),
        "so the sweep sees it"
    );

    // Nothing is uploaded twice: the next poll has nothing more to say
    // about the row, and the file stays where it is.
    let again = world.a.poll_transfers().await;
    assert!(
        again.iter().all(|event| !matches!(event, ChatEvent::AttachmentState { local_seq, .. } if *local_seq == seq)),
        "{again:?}"
    );
    assert_eq!(stored_meta(&world.a, seq).locations.len(), 2);

    world
        .a
        .core()
        .store()
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER refuse_the_receipt;").map_err(Into::into))
        .unwrap();
    world.a.retry_sending(&world.relays, now_ms()).await.unwrap();
    // One retry round goes to both relays, so the acceptances land R0 ->
    // R1 -> R2 in a single sweep: the receipt the failed round could not
    // write is written, and further.
    assert_eq!(
        world.a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        ocn_chat::state::STATE_R2,
        "the sweep's resend lands the receipt the failed round could not"
    );
    assert_eq!(file_b_got(&mut world).await.0, plain, "and the other side gets the file");
}

/// The row of the first file message `svc` received, if it has landed.
fn inbound_file_row(svc: &ChatService) -> Option<u64> {
    svc.core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| item.inbound && item.attachment.is_some())
        .map(|item| item.local_seq)
}

/// Land on B what the other side pushed, until the file message has its
/// row — without a poll, so no transfer job is started for it.
async fn land_inbound_file(world: &mut World) -> u64 {
    loop {
        let envelope = world.b.recv_push().await.expect("a pushed envelope");
        world.b.process_pushed_envelope(envelope).await.unwrap();
        if let Some(row) = inbound_file_row(&world.b) {
            return row;
        }
    }
}

/// The bytes of the first file message `svc` received, once it is READY;
/// None before that.
fn received_bytes(svc: &ChatService) -> Option<Vec<u8>> {
    let item = svc
        .core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| item.inbound && item.attachment.is_some())?;
    let view = item.attachment?;
    if view.state != ATTACHMENT_READY {
        return None;
    }
    std::fs::read(svc.core().attachment_kept_path(item.local_seq).unwrap()?).ok()
}

/// Close `svc` and open the same identity on the same store again — what
/// quitting and starting the app does. `side` names the store and the
/// attachments directory ("a" or "b").
async fn reopen(
    svc: ChatService,
    phrase: &bip39::Mnemonic,
    side: &str,
    dir: &Path,
    bootstrap: Vec<Multiaddr>,
) -> ChatService {
    drop(svc);
    let (again, fresh) = ChatService::open_with_attachments(
        Some(phrase.to_string()),
        ClientConfig {
            secret: [0; 32],
            bootstrap,
            mdns: false,
        },
        &dir.join(format!("client-{side}.db")),
        Some(dir.join(format!("attachments-{side}"))),
    )
    .await
    .unwrap();
    assert!(fresh.is_none(), "the store keeps its identity");
    again
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_whose_job_died_is_taken_up_by_the_next_poll() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, false).await;
    let (source, plain) = write_file(dir.path(), "dead.bin", 600_000, 7);
    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("dead.bin", &source), &world.relays)
        .await
        .unwrap();
    drive(&mut world.a, |svc| attachment_of(svc, seq).state == ATTACHMENT_READY).await;
    let row = land_inbound_file(&mut world).await;

    // The row is handed to a job, and the job dies without a report. No
    // hub holds that job here, so the next poll's settle finds a free
    // slot; the dirty mark it would set for a dead job is made by hand.
    let (target, _events) = world.b.core_mut().next_attachment_download().unwrap();
    let target = target.expect("the row waits");
    assert_eq!(target.local_seq, row);
    assert_eq!(attachment_of(&world.b, row).state, ATTACHMENT_DOWNLOADING);
    let part = target.part_path.clone();
    std::fs::write(&part, b"what the dead job left").unwrap();

    world.b.wake_transfers();
    drive(&mut world.b, |svc| attachment_of(svc, row).state == ATTACHMENT_READY).await;

    assert_eq!(
        std::fs::read(world.b.core().attachment_kept_path(row).unwrap().unwrap()).unwrap(),
        plain,
        "fetched whole, from the first chunk"
    );
    assert!(!part.exists(), "the dead job's half file does not stay");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_upload_stays_failed_over_a_restart_and_then_goes_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(
        dir.path(),
        |n, config| {
            if n == 0 {
                config.blob.enabled = false;
            }
        },
        false,
    )
    .await;
    let (source, plain) = write_file(dir.path(), "two.bin", 600_000, 2);
    let refused: Vec<RelayInfo> = vec![world
        .relays
        .iter()
        .find(|info| info.peer_id == world.relay_a_id)
        .expect("the relay with blob off")
        .clone()];
    let relay_b_id = world
        .relays
        .iter()
        .find(|info| info.peer_id != world.relay_a_id)
        .expect("the relay with blob on")
        .peer_id;

    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("two.bin", &source), &refused)
        .await
        .unwrap();
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;

    // Quit and start again: the whole table is read afresh.
    let World {
        _relay_a,
        _relay_b,
        relay_a_id,
        a_addr,
        a_phrase,
        b_phrase: _,
        a,
        mut b,
        relays: _,
    } = world;
    let mut a = reopen(a, &a_phrase, "a", dir.path(), vec![a_addr]).await;

    let failed = attachment_of(&a, seq);
    assert_eq!(
        (failed.state, failed.fail_code),
        (ATTACHMENT_FAILED, 5001),
        "still the relay's own code"
    );
    assert_eq!(
        failed.expires_at_ms, 0,
        "an own file that never left carries no expiry"
    );
    assert!(!failed.expired, "so the card does not read it as expired");
    assert_eq!(
        a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        ocn_chat::state::STATE_R3,
        "a failed send"
    );
    assert_eq!(
        a.core().plan_retry(seq).unwrap(),
        Some(ocn_chat::chat::RetryPlan::Upload),
        "\"send it again\" knows to upload the file first"
    );
    assert!(a.core().retryable(seq).unwrap());

    let relays = discover_until(a.handle(), &[relay_a_id, relay_b_id]).await;
    let events = a.retry_message(seq, &relays, now_ms()).await.unwrap();
    assert!(
        events.iter().any(|event| matches!(
            event,
            ChatEvent::AttachmentState { local_seq, state: ATTACHMENT_UPLOADING, .. } if *local_seq == seq
        )),
        "{events:?}"
    );
    drive(&mut a, |svc| {
        attachment_of(svc, seq).state != ATTACHMENT_UPLOADING
    })
    .await;
    let sent = attachment_of(&a, seq);
    assert_eq!((sent.state, sent.fail_code), (ATTACHMENT_READY, 0));
    assert_eq!(
        stored_meta(&a, seq).locations.len(),
        1,
        "the relay with the blob protocol"
    );

    drive(&mut b, |svc| received_bytes(svc).is_some()).await;
    assert_eq!(
        received_bytes(&b),
        Some(plain),
        "the other side gets the file at last"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_cut_off_by_a_restart_is_fetched_again_from_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, false).await;
    let (source, plain) = write_file(dir.path(), "cut.bin", 600_000, 11);
    let (seq, _events) = world
        .a
        .send_attachment(GROUP, picked("cut.bin", &source), &world.relays)
        .await
        .unwrap();
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).state == ATTACHMENT_READY
    })
    .await;
    let row = land_inbound_file(&mut world).await;

    // What a download in flight leaves on disk when the app quits: the
    // row DOWNLOADING (as the picker hands it out) and a half file beside
    // it, with no report consumed. Built by hand rather than raced — a
    // loopback download can outrun the 400 ms progress beat.
    let (target, _events) = world.b.core_mut().next_attachment_download().unwrap();
    let target = target.expect("the row waits");
    let part = target.part_path;
    std::fs::write(&part, b"what a download in flight leaves").unwrap();
    assert_eq!(attachment_of(&world.b, row).state, ATTACHMENT_DOWNLOADING);

    // Quit and start again.
    let World {
        _relay_a,
        _relay_b,
        relay_a_id: _,
        a_addr,
        a_phrase: _,
        b_phrase,
        a: _,
        b,
        relays: _,
    } = world;
    let b = reopen(b, &b_phrase, "b", dir.path(), vec![a_addr]).await;
    let mut b = b;

    assert_eq!(
        attachment_of(&b, row).state,
        ATTACHMENT_REMOTE,
        "startup recovery: no job survived the last run"
    );
    assert!(!part.exists(), "and the half file went with it");

    drive(&mut b, |svc| attachment_of(svc, row).state == ATTACHMENT_READY).await;

    assert_eq!(received_bytes(&b), Some(plain), "fetched again, whole");
    let left: Vec<String> = std::fs::read_dir(dir.path().join("attachments-b"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".part"))
        .collect();
    assert!(left.is_empty(), "no half file stays: {left:?}");
}

/// One sweep can legitimately miss: the trailing submit of an upload (or
/// of the message behind it) can draw the relay's 3006 and the row stays
/// R0. So the sweep runs until the row has left R0 — the same bounded
/// loop the burst test uses — and only then is the terminal state read.
async fn sweep_until_leaves_r0(svc: &mut ChatService, seq: u64, relays: &[RelayInfo]) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        svc.retry_sending(relays, now_ms()).await.unwrap();
        let state = svc.core().store().chat_get_outbound(seq).unwrap().unwrap().state;
        if state != ocn_chat::state::STATE_R0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "seq {seq} still waits for the relay's bucket"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_relay_carries_an_upload_and_a_download_at_the_same_time() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = world(dir.path(), |_, _| {}, true).await;
    let one: Vec<RelayInfo> = vec![world
        .relays
        .iter()
        .find(|info| info.peer_id == world.relay_a_id)
        .expect("the relay")
        .clone()];
    let (source, to_b) = write_file(dir.path(), "to-b.bin", 3 * 1024 * 1024, 8);
    let (seq_a, _events) = world
        .a
        .send_attachment(GROUP, picked("to-b.bin", &source), &one)
        .await
        .unwrap();
    drive(&mut world.a, |svc| attachment_of(svc, seq_a).state == ATTACHMENT_READY).await;
    // The message behind an upload shares the relay's rate bucket with
    // the file operations; sweeps settle whatever a round missed.
    sweep_until_leaves_r0(&mut world.a, seq_a, &one).await;
    assert_eq!(
        world.a.core().store().chat_get_outbound(seq_a).unwrap().unwrap().state,
        ocn_chat::state::STATE_R1
    );
    let row_a = land_inbound_file(&mut world).await;

    // The upload is the slow side (every Put waits for the relay's fsync),
    // so the download ends first and the upload's trailing submit does
    // not compete with it for the rate bucket.
    let (source, to_a) = write_file(dir.path(), "to-a.bin", 10 * 1024 * 1024, 9);
    let (seq_b, _events) = world
        .b
        .send_attachment(GROUP, picked("to-a.bin", &source), &one)
        .await
        .unwrap();
    let both_at_once = |svc: &ChatService| {
        attachment_of(svc, seq_b).state == ATTACHMENT_UPLOADING
            && attachment_of(svc, row_a).state == ATTACHMENT_DOWNLOADING
    };
    drive(&mut world.b, both_at_once).await;
    drive(&mut world.b, |svc| {
        attachment_of(svc, seq_b).state == ATTACHMENT_READY
            && attachment_of(svc, row_a).state == ATTACHMENT_READY
    })
    .await;

    assert_eq!(received_bytes(&world.b), Some(to_b), "the download ran whole beside the upload");
    let sent = stored_meta(&world.b, seq_b);
    assert_eq!(sent.locations.len(), 1);
    assert_eq!(
        parse_blob_location(&sent.locations[0]).expect("a blob address").0,
        world.relay_a_id,
        "uploaded through the one relay"
    );
    sweep_until_leaves_r0(&mut world.b, seq_b, &one).await;
    assert_eq!(
        world.b.core().store().chat_get_outbound(seq_b).unwrap().unwrap().state,
        ocn_chat::state::STATE_R1,
        "the message behind the upload is sent, not failed"
    );

    drive(&mut world.a, |svc| received_bytes(svc).is_some()).await;
    assert_eq!(received_bytes(&world.a), Some(to_a));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_faster_than_the_relay_s_rate_limit_is_asked_again_not_failed() {
    let dir = tempfile::tempdir().unwrap();
    // The relay's per-peer bucket is lowered to ten so the burst cannot
    // fail to outrun it: at the default twenty the refill (twenty per
    // second) can keep pace with sixty awaited sends when the whole
    // binary runs in parallel, every send is accepted, and the test
    // proves nothing. Ten still refills fast enough for the sweep below
    // to drain the leftovers well inside its deadline.
    let mut world = world(
        dir.path(),
        |relay, config| {
            if relay == 0 {
                config.limits.peer_rate_limit_msg_per_sec = 10;
            }
        },
        true,
    )
    .await;
    let one: Vec<RelayInfo> = vec![world
        .relays
        .iter()
        .find(|info| info.peer_id == world.relay_a_id)
        .expect("the relay")
        .clone()];
    // Sixty sends back to back: the relay's per-peer bucket holds ten.
    let mut sent = Vec::new();
    for n in 0..60 {
        let (seq, _events) = world.a.send_message_r2(GROUP, format!("m{n}").as_bytes(), &one).await.unwrap();
        sent.push(seq);
    }
    let states = |svc: &ChatService| -> Vec<(u64, u8)> {
        sent.iter()
            .map(|seq| (*seq, svc.core().store().chat_get_outbound(*seq).unwrap().unwrap().state))
            .collect()
    };

    let failed = states(&world.a).iter().filter(|(_, state)| *state == ocn_chat::state::STATE_R3).count();
    assert_eq!(failed, 0, "the relay's \"not now\" is not a failed send");

    // Proof the limiter actually fired: a row the relay told to wait (its
    // 3006) is still at R0 here, because a rate-limited round never
    // advances it. Without this the sweep below could pass vacuously —
    // sixty sends the relay accepted on the spot would leave nothing to
    // prove the "asked again, not failed" contract at all.
    assert!(
        states(&world.a).iter().any(|(_, state)| *state == ocn_chat::state::STATE_R0),
        "at least one send must still wait for the relay's bucket: {:?}",
        states(&world.a)
    );

    // The sweep asks again; the bucket refills between sweeps.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        world.a.retry_sending(&one, now_ms()).await.unwrap();
        let waiting = world.a.core().sending_rows().unwrap();
        if waiting.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{} rows still wait for the relay",
            waiting.len()
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(
        states(&world.a).iter().all(|(_, state)| *state == ocn_chat::state::STATE_R1),
        "every message reached the relay: {:?}",
        states(&world.a)
    );
}
