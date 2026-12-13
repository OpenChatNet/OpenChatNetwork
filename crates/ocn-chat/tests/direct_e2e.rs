//! LAN direct file transfer end to end over ChatService (LAN direct
//! transfer spec §5–§8): real clients listening on loopback in place of
//! what mDNS brings, real relays for the messages and the fallback.
mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use ocn_chat::attachment::AttachmentKey;
use ocn_chat::attachment_direct::{
    parse_p2p_location, DIRECT_REFUSAL_NOT_ALLOWED, DIRECT_REFUSAL_NOT_OFFERED,
    ATTACHMENT_WAIT_NOT_ON_LAN, ATTACHMENT_WAIT_SENDER,
};
use ocn_chat::chat::{ChatEvent, ChatService};
use ocn_client::store::{ATTACHMENT_READY, ATTACHMENT_REMOTE};
use ocn_client::ClientConfig;
use ocn_proto::v1::peer_blob_request::Request;
use ocn_proto::v1::peer_blob_response::Response;
use ocn_proto::v1::{
    PeerBlobGetRequest, PeerBlobHeadRequest, PeerBlobProbeRequest, PeerBlobRequest,
    PeerBlobResponse,
};
use prost::Message as _;

use common::{
    attachment_of, bitmap_chunks, bitmap_with_first, direct_addr, direct_listen, direct_world,
    drive, drive_both, drive_either, land_inbound_file, picked, received_bytes, stored_meta,
    write_file, World, BIG, GROUP,
};

/// A sends one file over what the relays take and offers it without B
/// being pumped: B's row lands, and no pull has started. Answers A's row
/// and B's.
async fn big_file_landing(world: &mut World, dir: &Path, seed: u8) -> (u64, u64, Vec<u8>) {
    let (source, plain) = write_file(dir, "big.bin", BIG, seed);
    let (seq, _) = world
        .a
        .send_attachment(GROUP, picked("big.bin", &source), &world.relays)
        .await
        .unwrap();
    // B's pump is not running here, so A's probe of it gets no answer and
    // the card settles into waiting for it: drive until that, not just
    // until READY, or the read below could beat the probe's timeout.
    drive(&mut world.a, |svc| {
        attachment_of(svc, seq).fail_code == ATTACHMENT_WAIT_SENDER
    })
    .await;
    let row = land_inbound_file(world).await;
    assert_eq!(
        attachment_of(&world.a, seq).fail_code,
        ATTACHMENT_WAIT_SENDER,
        "B answered no probe: the card waits for it"
    );
    (seq, row, plain)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_big_file_goes_over_the_lan_and_the_sender_sees_it_arrive() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), true).await;
    let (source, plain) = write_file(dir.path(), "big.bin", BIG, 7);
    let (seq, _) = world
        .a
        .send_attachment(GROUP, picked("big.bin", &source), &world.relays)
        .await
        .unwrap();
    let counted = |svc: &ChatService| {
        svc.core().timeline(GROUP).unwrap().iter().any(|item| {
            item.attachment
                .as_ref()
                .is_some_and(|view| view.state == ATTACHMENT_READY && view.received_by == 1)
        })
    };
    let (_a_events, _b_events) =
        drive_both(&mut world.a, &mut world.b, counted, |svc| received_bytes(svc).is_some()).await;

    assert_eq!(
        received_bytes(&world.b).unwrap(),
        plain,
        "the whole file, byte for byte"
    );
    let card = attachment_of(&world.a, seq);
    assert!(card.direct_only);
    assert_eq!(
        (card.received_by, card.member_count),
        (1, 1),
        "the sender's card counts B"
    );
    assert_eq!(card.fail_code, 0, "and no longer waits");
    let locations = stored_meta(&world.a, seq).locations;
    assert_eq!(locations.len(), 1, "the relays never hold this file");
    assert!(parse_p2p_location(&locations[0]).is_some());
}

/// How long the one probe before a direct-only DM message may take.
const PROBE_WAIT: Duration = Duration::from_secs(3);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offering_big_files_to_a_silent_chat_partner_does_not_hold_the_pump() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), true).await;
    let mut sent = Vec::new();
    for (name, seed) in [("one.bin", 17), ("two.bin", 18)] {
        let (source, _) = write_file(dir.path(), name, BIG, seed);
        let (seq, _) = world
            .a
            .send_attachment(GROUP, picked(name, &source), &world.relays)
            .await
            .unwrap();
        sent.push(seq);
    }
    // One round offers both messages. B's pump is not running, so a probe
    // of it gets no answer and runs out its whole wait.
    let started = Instant::now();
    world.a.poll_transfers().await;
    let held = started.elapsed();
    assert!(
        held < PROBE_WAIT,
        "one pump round held {held:?} by probes of a peer that does not answer"
    );
    // The answer of each probe lands on its row on a later round.
    let waiting = |svc: &ChatService| sent.iter().all(|seq| attachment_of(svc, *seq).fail_code == ATTACHMENT_WAIT_SENDER);
    drive(&mut world.a, waiting).await;
    for seq in sent {
        let card = attachment_of(&world.a, seq);
        assert_eq!(
            (card.state, card.fail_code),
            (ATTACHMENT_READY, ATTACHMENT_WAIT_SENDER),
            "the message went out, and the card waits for B"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_file_is_pulled_over_the_lan_and_falls_back_to_the_relays_when_the_sender_is_away() {
    // On the same LAN: both addresses travel, and B pulls.
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), true).await;
    let (source, plain) = write_file(dir.path(), "small.bin", 600_000, 9);
    let (seq, _) = world
        .a
        .send_attachment(GROUP, picked("small.bin", &source), &world.relays)
        .await
        .unwrap();
    let counted = |svc: &ChatService| attachment_of(svc, seq).received_by == 1;
    drive_both(&mut world.a, &mut world.b, counted, |svc| received_bytes(svc).is_some()).await;
    assert_eq!(received_bytes(&world.b).unwrap(), plain);
    let locations = stored_meta(&world.a, seq).locations;
    assert_eq!(locations.len(), 3, "the relays' copies and the direct address");
    assert!(
        parse_p2p_location(&locations[2]).is_some(),
        "the direct one after the relays'"
    );

    // The sender is not on B's LAN: the pull cannot reach it, and the
    // relays' copy arrives with the direct address dropped from the row.
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), false).await;
    let (source, plain) = write_file(dir.path(), "small.bin", 600_000, 10);
    let (seq, _) = world
        .a
        .send_attachment(GROUP, picked("small.bin", &source), &world.relays)
        .await
        .unwrap();
    let offered = |svc: &ChatService| attachment_of(svc, seq).state == ATTACHMENT_READY;
    drive_both(&mut world.a, &mut world.b, offered, |svc| received_bytes(svc).is_some()).await;
    assert_eq!(received_bytes(&world.b).unwrap(), plain, "by the relays");
    assert_eq!(attachment_of(&world.a, seq).received_by, 0, "nobody pulled it");
    let row = common::inbound_file_row(&world.b).unwrap();
    let locations = &stored_meta(&world.b, row).locations;
    assert_eq!(locations.len(), 2, "only the relays' addresses are left");
    assert!(
        locations.iter().all(|location| parse_p2p_location(location).is_none()),
        "{locations:?}"
    );
    assert_eq!(stored_meta(&world.a, seq).locations.len(), 3, "the sender's own row is as it was");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_half_file_left_by_an_earlier_pull_is_finished_not_started_over() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), true).await;
    let (seq, row, plain) = big_file_landing(&mut world, dir.path(), 3).await;

    // What an earlier pull left on B: the first twenty chunks, and a
    // bitmap that says so (`OCNPBM01`, one bit per chunk).
    let sent = stored_meta(&world.a, seq);
    let key = AttachmentKey {
        key: <[u8; 32]>::try_from(sent.decrypt_key.as_slice()).unwrap(),
        salt: <[u8; 8]>::try_from(sent.nonce_salt.as_slice()).unwrap(),
    };
    let kept = world.a.core().attachment_kept_path(seq).unwrap().unwrap();
    let meta = stored_meta(&world.b, row);
    let file_id = world
        .b
        .core()
        .store()
        .chat_get_attachment(row)
        .unwrap()
        .unwrap()
        .file_id;
    let mut part = Vec::new();
    for index in 0..20u32 {
        part.extend(ocn_chat::ingest::wire_chunk(&kept, &key, &sent, index).unwrap());
    }
    part.resize(meta.cipher_size as usize, 0);
    let at = dir.path().join("attachments-b");
    std::fs::write(at.join(format!("{file_id}.part")), &part).unwrap();
    std::fs::write(at.join(format!("{file_id}.bitmap")), bitmap_with_first(20, meta.chunk_count))
        .unwrap();

    let counted = |svc: &ChatService| attachment_of(svc, seq).received_by == 1;
    let (_a_events, b_events) =
        drive_both(&mut world.a, &mut world.b, counted, |svc| received_bytes(svc).is_some()).await;
    assert_eq!(received_bytes(&world.b).unwrap(), plain);

    // The pull's first word is what the half file already had: it fetched
    // the rest only. A wire chunk's plain share is `wire_plain_bytes` —
    // the AEAD chunks overlap the wire chunks' windows, so twenty wire
    // chunks carry a little less than twenty chunks of plain.
    let first = b_events
        .iter()
        .find_map(|event| match event {
            ChatEvent::DirectState { local_seq, transferred_bytes, .. } if *local_seq == row => {
                Some(*transferred_bytes)
            }
            _ => None,
        })
        .expect("the pull reported its progress");
    let placed: u64 = (0..20u32)
        .map(|index| ocn_chat::ingest::wire_plain_bytes(&sent, index) as u64)
        .sum();
    assert_eq!(first, placed);
    assert!(
        !at.join(format!("{file_id}.part")).exists(),
        "and the half file became the file"
    );
    assert!(at.join(&file_id).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stranger_on_the_lan_is_refused_and_learns_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), false).await;
    let (seq, _row, plain) = big_file_landing(&mut world, dir.path(), 5).await;
    let cipher_hash = stored_meta(&world.a, seq).cipher_hash;

    // A third client on the same LAN that shares no conversation with A.
    let stranger =
        ocn_client::spawn(ClientConfig { secret: [83; 32], bootstrap: vec![], mdns: false })
            .await
            .unwrap();
    stranger.set_direct_listening(true, &[direct_listen()]).await.unwrap();
    let a_peer = world.a.handle().peer_id();
    stranger.add_direct_peer(a_peer, direct_addr(&world.a).await).await.unwrap();
    let rpc = stranger.sender();
    let ask = |request: Request| PeerBlobRequest { request: Some(request) }.encode_to_vec();
    let (probe, head, get) = {
        let cipher_hash = cipher_hash.clone();
        common::pump_while(&mut world.a, async {
            rpc.direct_connect(a_peer).await.unwrap();
            let probe = rpc
                .peer_blob_rpc(a_peer, ask(Request::Probe(PeerBlobProbeRequest { plain_size: 1024 })))
                .await
                .unwrap();
            let head = rpc
                .peer_blob_rpc(
                    a_peer,
                    ask(Request::Head(PeerBlobHeadRequest { cipher_hash: cipher_hash.clone() })),
                )
                .await
                .unwrap();
            let get = rpc
                .peer_blob_rpc(
                    a_peer,
                    ask(Request::Get(PeerBlobGetRequest {
                        cipher_hash: cipher_hash.clone(),
                        chunk_index: 0,
                    })),
                )
                .await
                .unwrap();
            let answer = |bytes: Vec<u8>| {
                PeerBlobResponse::decode(bytes.as_slice()).unwrap().response.unwrap()
            };
            (answer(probe), answer(head), answer(get))
        })
        .await
    };
    assert!(
        matches!(probe, Response::Probe(ref answer) if !answer.ok && answer.refusal == DIRECT_REFUSAL_NOT_ALLOWED),
        "{probe:?}"
    );
    assert!(
        matches!(head, Response::Head(ref answer) if !answer.offered && answer.chunk_count == 0 && answer.refusal == DIRECT_REFUSAL_NOT_ALLOWED),
        "{head:?}"
    );
    assert!(
        matches!(get, Response::Get(ref answer) if answer.chunk.is_empty() && answer.refusal == DIRECT_REFUSAL_NOT_OFFERED),
        "{get:?}"
    );
    drop(stranger);

    // The member is served where the stranger was not: the refusals were
    // about who asks, not about a file that cannot be pulled.
    world.b.add_direct_peer(a_peer, direct_addr(&world.a).await).await.unwrap();
    let counted = |svc: &ChatService| attachment_of(svc, seq).received_by == 1;
    drive_both(&mut world.a, &mut world.b, counted, |svc| received_bytes(svc).is_some()).await;
    assert_eq!(received_bytes(&world.b).unwrap(), plain);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turning_direct_off_mid_transfer_leaves_the_row_waiting_and_it_resumes_when_on() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), true).await;
    let (seq, row, plain) = big_file_landing(&mut world, dir.path(), 11).await;

    // What B starts from: the first twenty chunks of an earlier pull.
    let sent = stored_meta(&world.a, seq);
    let key = AttachmentKey {
        key: <[u8; 32]>::try_from(sent.decrypt_key.as_slice()).unwrap(),
        salt: <[u8; 8]>::try_from(sent.nonce_salt.as_slice()).unwrap(),
    };
    let kept = world.a.core().attachment_kept_path(seq).unwrap().unwrap();
    let meta = stored_meta(&world.b, row);
    let file_id = world
        .b
        .core()
        .store()
        .chat_get_attachment(row)
        .unwrap()
        .unwrap()
        .file_id;
    let mut part = Vec::new();
    for index in 0..20u32 {
        part.extend(ocn_chat::ingest::wire_chunk(&kept, &key, &sent, index).unwrap());
    }
    part.resize(meta.cipher_size as usize, 0);
    let at = dir.path().join("attachments-b");
    let part_path = at.join(format!("{file_id}.part"));
    let bitmap_path = at.join(format!("{file_id}.bitmap"));
    std::fs::write(&part_path, &part).unwrap();
    std::fs::write(&bitmap_path, bitmap_with_first(20, meta.chunk_count)).unwrap();

    // B pulls; A keeps answering while it does, and the cut comes as soon
    // as the pull has put more chunks on disk than the twenty it started
    // with: it is mid-flight then, with most of the file still to fetch.
    let started = bitmap_chunks(&bitmap_path).len();
    assert_eq!(started, 20, "the hand-placed half");
    let (_a_events, _b_events) = drive_either(&mut world.a, &mut world.b, || {
        bitmap_chunks(&bitmap_path).len() > 20
    })
    .await;
    let grown = bitmap_chunks(&bitmap_path);
    assert!(grown.len() > 20, "the pull was under way: {} chunks on disk", grown.len());
    assert!(
        grown.len() < meta.chunk_count as usize,
        "and the file was not whole yet: {}",
        grown.len()
    );

    // The user turns the switch off while the pull runs. The switch-off
    // aborts the pull itself; no `Disconnected` notice follows it.
    let events = world.b.set_lan_direct(false).await.unwrap();
    let waiting = |event: &ChatEvent| {
        matches!(event, ChatEvent::AttachmentState { local_seq, fail_code, .. }
            if *local_seq == row && *fail_code == ATTACHMENT_WAIT_NOT_ON_LAN)
    };
    assert!(events.iter().any(waiting), "{events:?}");
    let card = attachment_of(&world.b, row);
    assert_eq!(
        (card.state, card.fail_code),
        (ATTACHMENT_REMOTE, ATTACHMENT_WAIT_NOT_ON_LAN)
    );
    assert!(received_bytes(&world.b).is_none(), "nothing half-finished reads as a file");

    // Off, the row is not handed to the relays: the file was never there.
    // Pump a while and read the row again.
    for _ in 0..20 {
        world.b.poll_transfers().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let card = attachment_of(&world.b, row);
    assert_eq!(
        (card.state, card.fail_code),
        (ATTACHMENT_REMOTE, ATTACHMENT_WAIT_NOT_ON_LAN)
    );
    let locations = &stored_meta(&world.b, row).locations;
    assert_eq!(locations.len(), 1, "the direct address stays on the row");
    assert!(parse_p2p_location(&locations[0]).is_some());

    // What the cut left on disk, by the bitmap — counted the way the pull
    // counts it (`wire_plain_bytes` per wire chunk): the resumed pull
    // starts from exactly these bytes and asks for the rest only.
    let on_disk: u64 = bitmap_chunks(&bitmap_path)
        .iter()
        .map(|index| ocn_chat::ingest::wire_plain_bytes(&sent, *index) as u64)
        .sum();
    let placed: u64 = (0..20u32)
        .map(|index| ocn_chat::ingest::wire_plain_bytes(&sent, index) as u64)
        .sum();
    assert!(
        on_disk > placed,
        "the cut caught chunks in flight: {on_disk} bytes on disk"
    );
    assert!(on_disk < plain.len() as u64, "and something was still to fetch");

    // On again. Off forgot where A listens, as it forgets what mDNS
    // brought: on a LAN it is found again, here it is told again.
    world.b.set_lan_direct(true).await.unwrap();
    let a_peer = world.a.handle().peer_id();
    let a_addr = direct_addr(&world.a).await;
    world.b.add_direct_peer(a_peer, a_addr).await.unwrap();
    world
        .a
        .add_direct_peer(world.b.handle().peer_id(), direct_addr(&world.b).await)
        .await
        .unwrap();
    let counted = |svc: &ChatService| attachment_of(svc, seq).received_by == 1;
    let (_a_events, b_events) =
        drive_both(&mut world.a, &mut world.b, counted, |svc| received_bytes(svc).is_some()).await;
    let resumed = b_events
        .iter()
        .find_map(|event| match event {
            ChatEvent::DirectState { local_seq, transferred_bytes, .. } if *local_seq == row => {
                Some(*transferred_bytes)
            }
            _ => None,
        })
        .expect("the resumed pull reported where it stood");
    assert_eq!(
        resumed, on_disk,
        "the pull resumed from the disk: what was there was not pulled again"
    );
    assert_eq!(received_bytes(&world.b).unwrap(), plain, "the whole file, byte for byte");
    assert!(!part_path.exists(), "the half file became the file");
    assert!(at.join(&file_id).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunk_is_served_only_for_a_file_the_peer_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = direct_world(dir.path(), true).await;
    let (seq, _row, plain) = big_file_landing(&mut world, dir.path(), 13).await;
    let cipher_hash = stored_meta(&world.a, seq).cipher_hash;
    let a_peer = world.a.handle().peer_id();

    // B may pull this file, but it never said which: a `get` on its own
    // is refused, and gives no byte away.
    let rpc = world.b.handle().sender();
    let get = {
        common::pump_while(&mut world.a, async {
            rpc.direct_connect(a_peer).await.unwrap();
            let get = PeerBlobRequest {
                request: Some(Request::Get(PeerBlobGetRequest {
                    cipher_hash: cipher_hash.clone(),
                    chunk_index: 0,
                })),
            };
            PeerBlobResponse::decode(rpc.peer_blob_rpc(a_peer, get.encode_to_vec()).await.unwrap().as_slice())
                .unwrap()
                .response
                .unwrap()
        })
        .await
    };
    assert!(
        matches!(get, Response::Get(ref answer) if answer.chunk.is_empty() && answer.refusal == DIRECT_REFUSAL_NOT_OFFERED),
        "{get:?}"
    );

    // After the ask (`head`, the pull's first word) the same peer is served.
    let counted = |svc: &ChatService| attachment_of(svc, seq).received_by == 1;
    drive_both(&mut world.a, &mut world.b, counted, |svc| received_bytes(svc).is_some()).await;
    assert_eq!(received_bytes(&world.b).unwrap(), plain);
}
