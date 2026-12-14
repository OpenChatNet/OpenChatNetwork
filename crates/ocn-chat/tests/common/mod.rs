//! What the attachment transfer end-to-end tests share: two real relays,
//! two chat services with a DM between them, and the pump loop the
//! desktop shell runs, in test form.
// Each test binary that includes this module uses a part of it.
#![allow(dead_code)]

use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use libp2p::{Multiaddr, PeerId};
use ocn_chat::attachment::AttachmentMeta;
use ocn_chat::chat::{ChatEvent, ChatService};
use ocn_chat::{AttachmentView, InvitePolicy, NewAttachment};
use ocn_client::store::ATTACHMENT_READY;
use ocn_client::{ClientConfig, ClientHandle, RelayInfo};
use ocn_relay::{
    spawn as spawn_relay, BlobConfig, DeadPeerConfig, RelayConfig, ResourceLimits, SchedulerConfig,
};
use prost::Message as _;

pub(crate) const GROUP: [u8; 32] = [0x42; 32];
pub(crate) const ROUTE_KEY: [u8; 32] = [0x44; 32];

/// A file too big for the relays (their limit is 20 MiB): it only travels
/// by LAN direct transfer. Its 84 chunks are all full ones, so a bitmap's
/// set bits times [`ocn_chat::attachment::ATTACHMENT_CHUNK_BYTES`] is the
/// plain bytes on disk.
pub(crate) const BIG: usize = 21 * 1024 * 1024;

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

pub(crate) fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

pub(crate) fn relay_config(secret: [u8; 32], bootstrap: Vec<Multiaddr>, path: &Path) -> RelayConfig {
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

pub(crate) async fn discover_until(client: &ClientHandle, expected: &[PeerId]) -> Vec<RelayInfo> {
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

pub(crate) async fn pump_until(svc: &mut ChatService, mut pred: impl FnMut(&ChatEvent) -> bool) {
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
pub(crate) struct World {
    pub(crate) _relay_a: ocn_relay::RelayHandle,
    pub(crate) _relay_b: ocn_relay::RelayHandle,
    pub(crate) relay_a_id: PeerId,
    /// The first relay's address: what a reopened client bootstraps from.
    pub(crate) a_addr: Multiaddr,
    /// The two stores' phrases: a reopen opens the same identities.
    pub(crate) a_phrase: bip39::Mnemonic,
    pub(crate) b_phrase: bip39::Mnemonic,
    pub(crate) a: ChatService,
    pub(crate) b: ChatService,
    pub(crate) relays: Vec<RelayInfo>,
}

pub(crate) async fn world(dir: &Path, tune: impl Fn(usize, &mut RelayConfig), a_only: bool) -> World {
    world_with(dir, tune, a_only, [0; 32], [0; 32]).await
}

/// [`world`] with the two clients' node keys given. The LAN direct
/// transfer tells peers apart by peer id, so its tests need two keys.
pub(crate) async fn world_with(
    dir: &Path,
    tune: impl Fn(usize, &mut RelayConfig),
    a_only: bool,
    node_a: [u8; 32],
    node_b: [u8; 32],
) -> World {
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
            secret: node_a,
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
            secret: node_b,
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
pub(crate) async fn drive(svc: &mut ChatService, mut done: impl FnMut(&ChatService) -> bool) -> Vec<ChatEvent> {
    let notify = svc.transfer_notify();
    let mut seen = Vec::new();
    // 1800 rounds of at least 100 ms: six big-file tests run in parallel
    // here, and a 21 MiB pull under that load can take over a minute.
    for _ in 0..1800 {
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

/// Pump both sides, stopping as soon as `done` holds (it watches whatever
/// it likes, disk included): the shape of cutting a transfer in the
/// middle, with both pumps still running up to the cut. Answers the
/// events of A and of B.
pub(crate) async fn drive_either(
    a: &mut ChatService,
    b: &mut ChatService,
    mut done: impl FnMut() -> bool,
) -> (Vec<ChatEvent>, Vec<ChatEvent>) {
    let notify_a = a.transfer_notify();
    let notify_b = b.transfer_notify();
    let mut seen_a = Vec::new();
    let mut seen_b = Vec::new();
    // As [`drive`]: the whole binary runs its tests in parallel.
    for _ in 0..1800 {
        seen_a.extend(a.poll_transfers().await);
        seen_b.extend(b.poll_transfers().await);
        if done() {
            return (seen_a, seen_b);
        }
        tokio::select! {
            pushed = a.recv_push() => {
                if let Some(envelope) = pushed {
                    seen_a.extend(a.process_pushed_envelope(envelope).await.unwrap());
                }
            }
            pushed = b.recv_push() => {
                if let Some(envelope) = pushed {
                    seen_b.extend(b.process_pushed_envelope(envelope).await.unwrap());
                }
            }
            _ = notify_a.notified() => {}
            _ = notify_b.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
    panic!("not reached in time");
}

/// Pump `svc` while `fut` runs: its LAN peers' requests are answered on
/// the way (what `poll_transfers` does each round), so a task of another
/// service gets its answers while it works. Answers what `fut` did.
pub(crate) async fn pump_while<R>(svc: &mut ChatService, fut: impl Future<Output = R>) -> R {
    tokio::pin!(fut);
    let notify = svc.transfer_notify();
    loop {
        tokio::select! {
            answer = &mut fut => return answer,
            pushed = svc.recv_push() => {
                if let Some(envelope) = pushed {
                    let _ = svc.process_pushed_envelope(envelope).await;
                }
            }
            _ = notify.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
        let _ = svc.poll_transfers().await;
    }
}

/// What the user picks: the file at `source`, as a file card.
pub(crate) fn picked(name: &str, source: &Path) -> NewAttachment {
    NewAttachment {
        name: name.to_string(),
        mime: "application/octet-stream".to_string(),
        kind: ocn_chat::attachment::attachment_kind::FILE,
        thumb: None,
        thumb_mime: None,
        source: source.to_path_buf(),
    }
}

/// The attachment on `svc`'s timeline at `local_seq`, as it reads now.
pub(crate) fn attachment_of(svc: &ChatService, local_seq: u64) -> AttachmentView {
    svc.core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| item.local_seq == local_seq)
        .and_then(|item| item.attachment)
        .expect("the row carries an attachment")
}

/// The meta a service's attachment row stores.
pub(crate) fn stored_meta(svc: &ChatService, local_seq: u64) -> AttachmentMeta {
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
pub(crate) fn write_file(dir: &Path, name: &str, len: usize, seed: u8) -> (PathBuf, Vec<u8>) {
    let plain: Vec<u8> = (0..len).map(|n| ((n % 251) as u8) ^ seed).collect();
    let source = dir.join(name);
    std::fs::write(&source, &plain).unwrap();
    (source, plain)
}

/// A half-file bitmap naming the first `present` wire chunks of a file of
/// `chunk_count` chunks: the 8 magic bytes, then one bit per chunk.
pub(crate) fn bitmap_with_first(present: u32, chunk_count: u32) -> Vec<u8> {
    let mut bytes = b"OCNPBM01".to_vec();
    bytes.resize(8 + chunk_count.div_ceil(8) as usize, 0);
    for index in 0..present {
        bytes[8 + (index / 8) as usize] |= 1 << (index % 8);
    }
    bytes
}

/// The wire chunks the bitmap at `path` names, in order; empty when it is
/// missing or of another shape.
pub(crate) fn bitmap_chunks(path: &Path) -> Vec<u32> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) if bytes.len() >= 8 && &bytes[..8] == b"OCNPBM01" => bytes,
        _ => return Vec::new(),
    };
    let mut present = Vec::new();
    for (byte, bits) in bytes[8..].iter().enumerate() {
        for bit in 0..8 {
            if bits & (1 << bit) != 0 {
                present.push((byte * 8 + bit) as u32);
            }
        }
    }
    present
}

/// The row of the first file message `svc` received, if it has landed.
pub(crate) fn inbound_file_row(svc: &ChatService) -> Option<u64> {
    svc.core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| item.inbound && item.attachment.is_some())
        .map(|item| item.local_seq)
}

/// Land on B what the other side pushed, until the file message has its
/// row — without a poll, so no transfer job is started for it.
pub(crate) async fn land_inbound_file(world: &mut World) -> u64 {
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
pub(crate) fn received_bytes(svc: &ChatService) -> Option<Vec<u8>> {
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

/// Two nodes of their own for the LAN direct transfer tests: the direct
/// transfer tells peers apart by peer id, and one key gives one peer id.
pub(crate) const NODE_A: [u8; 32] = [81; 32];
pub(crate) const NODE_B: [u8; 32] = [82; 32];

/// Where the direct transfer listens in these tests: loopback, a fresh port.
pub(crate) fn direct_listen() -> Multiaddr {
    "/ip4/127.0.0.1/tcp/0".parse().unwrap()
}

/// Where `svc`'s direct transfer listens, once the port is bound.
pub(crate) async fn direct_addr(svc: &ChatService) -> Multiaddr {
    svc.direct_listen_addrs()
        .await
        .unwrap()
        .into_iter()
        .find(|addr| !addr.to_string().ends_with("/tcp/0"))
        .expect("a bound LAN address")
}

/// Both sides with the direct transfer on over loopback. A is always told
/// where B listens; with `meet` B is told where A listens too (what mDNS
/// does on a LAN), without it the sender is not on B's LAN as far as B knows.
pub(crate) async fn direct_world(dir: &Path, meet: bool) -> World {
    let mut world = world_with(dir, |_, _| {}, false, NODE_A, NODE_B).await;
    for svc in [&mut world.a, &mut world.b] {
        svc.set_lan_direct_listening(true, &[direct_listen()]).await.unwrap();
    }
    let a_addr = direct_addr(&world.a).await;
    let a_peer = world.a.handle().peer_id();
    let b_addr = direct_addr(&world.b).await;
    let b_peer = world.b.handle().peer_id();
    world.a.add_direct_peer(b_peer, b_addr).await.unwrap();
    if meet {
        world.b.add_direct_peer(a_peer, a_addr).await.unwrap();
    }
    world
}

/// Drive both sides at once until each is where its `done` says. Answers
/// the events of A and of B.
pub(crate) async fn drive_both<F, G>(
    a: &mut ChatService,
    b: &mut ChatService,
    done_a: F,
    done_b: G,
) -> (Vec<ChatEvent>, Vec<ChatEvent>)
where
    F: FnMut(&ChatService) -> bool,
    G: FnMut(&ChatService) -> bool,
{
    tokio::join!(drive(a, done_a), drive(b, done_b))
}
