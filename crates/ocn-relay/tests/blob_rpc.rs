//! docs/15 §3: `/ocn/blob/1.0.0` on a live relay — the gate's order, the
//! staging/promotion answers, the limits and what the admin API shows.
//! Spawn-style test — run with --test-threads=1.

#[path = "common/mod.rs"]
mod common;

use std::path::PathBuf;
use std::time::Duration;

use common::{
    fast_scheduler, relay_config_with, spawn_client_at, spawn_relay_retry, ticket,
    wait_for_client_peer, ADMIN_SEED,
};
use libp2p::PeerId;
use ocn_client::{spawn as spawn_client, ClientHandle};
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::OcnError;
use ocn_proto::v1::{
    blob_request, blob_response, BlobGetRequest, BlobHeadRequest, BlobPutRequest, BlobPutResponse,
    BlobRequest, BlobResponse, GroupAdmissionTicket,
};
use ocn_relay::{RelayConfig, RelayHandle};
use prost::Message;
use sha2::{Digest, Sha256};

const CHUNK: usize = 262_144;
const BLOB_DISABLED: u32 = 5001;
const BLOB_NOT_FOUND: u32 = 5002;
const BLOB_INVALID: u32 = 5006;

struct World {
    /// Keeps every directory alive for as long as the test runs.
    _dir: tempfile::TempDir,
    blob_dir: PathBuf,
    relay: RelayHandle,
    relay_peer: PeerId,
    client: ClientHandle,
    route: [u8; 32],
    ticket: GroupAdmissionTicket,
}

/// A relay whose blob store sits on a temporary directory, and one client
/// connected to it, holding a valid ticket for `test_route()`.
async fn world(tune: impl Fn(&mut RelayConfig)) -> World {
    let dir = tempfile::tempdir().expect("tempdir");
    let blob_dir = dir.path().join("blobs");
    let relay = spawn_relay_retry(|| {
        let mut config = relay_config_with(
            [7; 32],
            vec![],
            &dir.path().join("relay.db"),
            fast_scheduler(),
            |_| {},
        );
        config.blob.dir = dir.path().join("blobs");
        tune(&mut config);
        config
    })
    .await;
    let client = spawn_client(spawn_client_at([9; 32], vec![relay.addresses()[0].clone()]))
        .await
        .expect("client");
    let relay_peer = relay.peer_id();
    wait_for_client_peer(&client, relay_peer).await;
    let route = common::test_route();
    let ticket = ticket(
        &RootIdentity::from_secret(ADMIN_SEED),
        &route,
        &DeviceIdentity::from_secret([9; 32]),
    );
    World {
        _dir: dir,
        blob_dir,
        relay,
        relay_peer,
        client,
        route,
        ticket,
    }
}

/// A ciphertext of `len` bytes and its hash.
fn cipher(len: usize, seed: u8) -> (Vec<u8>, [u8; 32]) {
    let bytes: Vec<u8> = (0..len)
        .map(|n| (n as u8).wrapping_add(seed).wrapping_mul(37))
        .collect();
    (bytes.clone(), Sha256::digest(&bytes).into())
}

fn count_of(cipher: &[u8]) -> u32 {
    // Same count the relay's store derives: ceil(size / chunk). Adding and
    // re-rounding would count one chunk too many and the relay's parameter
    // check would rightly refuse every put.
    (cipher.len() as u64).div_ceil(CHUNK as u64) as u32
}

async fn call(world: &World, request: blob_request::Request) -> blob_response::Response {
    let bytes = world
        .client
        .blob_rpc(
            world.relay_peer,
            BlobRequest {
                request: Some(request),
            }
            .encode_to_vec(),
        )
        .await
        .expect("the relay answers every blob request");
    BlobResponse::decode(bytes.as_slice())
        .expect("an outer BlobResponse")
        .response
        .expect("a response branch")
}

fn chunk_of(cipher: &[u8], index: u32) -> Vec<u8> {
    let start = index as usize * CHUNK;
    cipher[start..(start + CHUNK).min(cipher.len())].to_vec()
}

async fn put(world: &World, cipher: &[u8], hash: &[u8; 32], index: u32) -> BlobPutResponse {
    let request = BlobPutRequest {
        route_id: world.route.to_vec(),
        ticket: Some(world.ticket.clone()),
        epoch: 1,
        cipher_hash: hash.to_vec(),
        chunk_index: index,
        chunk_count: count_of(cipher),
        chunk_size: CHUNK as u32,
        cipher_size: cipher.len() as u64,
        chunk: chunk_of(cipher, index),
    };
    match call(world, blob_request::Request::Put(request)).await {
        blob_response::Response::Put(put) => put,
        other => panic!("a put answer, got {other:?}"),
    }
}

fn head_request(world: &World, hash: &[u8; 32]) -> blob_request::Request {
    blob_request::Request::Head(BlobHeadRequest {
        route_id: world.route.to_vec(),
        ticket: Some(world.ticket.clone()),
        epoch: 1,
        cipher_hash: hash.to_vec(),
    })
}

fn get_request(world: &World, hash: &[u8; 32], index: u32) -> blob_request::Request {
    blob_request::Request::Get(BlobGetRequest {
        route_id: world.route.to_vec(),
        ticket: Some(world.ticket.clone()),
        epoch: 1,
        cipher_hash: hash.to_vec(),
        chunk_index: index,
    })
}

async fn head(world: &World, hash: &[u8; 32]) -> (bool, bool, Vec<u32>) {
    match call(world, head_request(world, hash)).await {
        blob_response::Response::Head(head) => {
            assert!(head.error.is_none(), "{:?}", head.error);
            (head.found, head.complete, head.missing)
        }
        other => panic!("a head answer, got {other:?}"),
    }
}

async fn get(world: &World, hash: &[u8; 32], index: u32) -> Result<Vec<u8>, u32> {
    match call(world, get_request(world, hash, index)).await {
        blob_response::Response::Get(get) => match get.error {
            None => Ok(get.chunk),
            Some(err) => Err(err.code),
        },
        other => panic!("a get answer, got {other:?}"),
    }
}

fn error_code(answer: &blob_response::Response) -> u32 {
    let error = match answer {
        blob_response::Response::Put(put) => put.error.as_ref(),
        blob_response::Response::Head(head) => head.error.as_ref(),
        blob_response::Response::Get(get) => get.error.as_ref(),
    };
    error.expect("a refusal carries an error").code
}

#[tokio::test]
async fn chunks_upload_out_of_order_and_only_a_complete_blob_downloads() {
    let world = world(|_| {}).await;
    let (cipher, hash) = cipher(2 * CHUNK + 1000, 1);

    assert_eq!(
        head(&world, &hash).await,
        (false, false, Vec::new()),
        "nothing here yet"
    );
    assert_eq!(
        get(&world, &hash, 0).await,
        Err(BLOB_NOT_FOUND),
        "a blob nobody uploaded is not found"
    );

    let last_first = put(&world, &cipher, &hash, 2).await;
    assert_eq!(
        (
            last_first.received,
            last_first.complete,
            last_first.expires_at_ms
        ),
        (1, false, 0),
        "any order"
    );
    assert_eq!(
        head(&world, &hash).await,
        (true, false, vec![0, 1]),
        "the head names the missing chunks"
    );
    assert_eq!(
        get(&world, &hash, 2).await,
        Err(BLOB_NOT_FOUND),
        "a staging blob cannot be read yet"
    );

    put(&world, &cipher, &hash, 0).await;
    let done = put(&world, &cipher, &hash, 1).await;
    assert!(
        done.complete,
        "the request that lands the last chunk promotes the blob"
    );
    assert_eq!((done.received, done.expires_at_ms > 0), (3, true));
    assert_eq!(head(&world, &hash).await, (true, true, Vec::new()));
    for index in 0..3 {
        assert_eq!(
            get(&world, &hash, index).await.expect("chunk"),
            chunk_of(&cipher, index),
            "chunk {index}"
        );
    }

    let replay = put(&world, &cipher, &hash, 0).await;
    assert_eq!(
        (replay.received, replay.complete),
        (3, true),
        "a replayed chunk on a promoted blob changes nothing"
    );
    common::shutdown_all(vec![world.relay]).await;
}

#[tokio::test]
async fn the_gate_refuses_a_missing_or_foreign_ticket_and_a_chunk_index_past_the_end() {
    let world = world(|_| {}).await;
    let (cipher, hash) = cipher(1000, 2);
    let foreign = ticket(
        &RootIdentity::from_secret(ADMIN_SEED),
        &world.route,
        &DeviceIdentity::from_secret([8; 32]),
    );

    let mut request = head_request(&world, &hash);
    if let blob_request::Request::Head(head) = &mut request {
        head.ticket = None;
    }
    assert_eq!(
        error_code(&call(&world, request).await),
        OcnError::InvalidTicket.code(),
        "no ticket"
    );

    let mut request = head_request(&world, &hash);
    if let blob_request::Request::Head(head) = &mut request {
        head.ticket = Some(foreign);
    }
    assert_eq!(
        error_code(&call(&world, request).await),
        OcnError::InvalidPeerId.code(),
        "the ticket names another member"
    );

    let mut request = head_request(&world, &hash);
    if let blob_request::Request::Head(head) = &mut request {
        head.epoch = 101;
    }
    assert_eq!(
        error_code(&call(&world, request).await),
        OcnError::InvalidEpoch.code(),
        "outside the ticket's epochs"
    );

    assert!(put(&world, &cipher, &hash, 0).await.complete);
    assert_eq!(
        get(&world, &hash, 1).await,
        Err(BLOB_INVALID),
        "the chunk index is checked"
    );
    common::shutdown_all(vec![world.relay]).await;
}

#[tokio::test]
async fn an_empty_or_undecodable_request_is_answered_in_the_put_branch() {
    let world = world(|_| {}).await;
    for bytes in [Vec::new(), vec![0x0f], vec![0x6a, 0x00]] {
        let answer = world
            .client
            .blob_rpc(world.relay_peer, bytes)
            .await
            .expect("answered, not dropped");
        let response = BlobResponse::decode(answer.as_slice()).expect("an outer BlobResponse");
        assert!(
            matches!(response.response, Some(blob_response::Response::Put(_))),
            "the put branch: {:?}",
            response.response
        );
        assert_eq!(
            error_code(&response.response.expect("a branch")),
            OcnError::InvalidFormat.code()
        );
    }
    common::shutdown_all(vec![world.relay]).await;
}

/// Review Focus 2.
#[tokio::test]
async fn a_store_failure_is_answered_not_dropped() {
    let world = world(|_| {}).await;
    let (cipher, hash) = cipher(2 * CHUNK, 3);
    assert_eq!(put(&world, &cipher, &hash, 0).await.received, 1);
    assert!(put(&world, &cipher, &hash, 1).await.complete);
    assert_eq!(
        get(&world, &hash, 1).await.expect("chunk"),
        chunk_of(&cipher, 1)
    );
    // A chunk file that vanishes under the relay: a failure on its own disk.
    let route = hex::encode(world.route);
    let gone = world
        .blob_dir
        .join("ready")
        .join(&route[..2])
        .join(route)
        .join(hex::encode(hash))
        .join("00000001");
    std::fs::remove_file(&gone).expect("the promoted chunk file");

    let answer = match call(&world, get_request(&world, &hash, 1)).await {
        blob_response::Response::Get(get) => get,
        other => panic!("a get answer, got {other:?}"),
    };
    let error = answer.error.expect("answered with a refusal, not dropped");
    assert_eq!(error.code, 3001);
    assert!(
        !error.retryable && error.retry_after_ms == 0,
        "the client does not retry a disk failure: {error:?}"
    );
    assert_eq!(
        error.message, "OCN_3001 RelayUnavailable",
        "no path on the wire"
    );
    common::shutdown_all(vec![world.relay]).await;
}

#[tokio::test]
async fn blob_requests_share_the_peer_rate_limit_with_submits() {
    // A bucket of one token: the second request inside the same second is the one refused.
    let world = world(|config| config.limits.peer_rate_limit_msg_per_sec = 1).await;
    let (cipher, hash) = cipher(1000, 4);
    assert!(put(&world, &cipher, &hash, 0).await.complete);
    let answer = call(&world, head_request(&world, &hash)).await;
    assert_eq!(
        error_code(&answer),
        OcnError::RateLimited.code(),
        "the same bucket the submit gate uses"
    );
    common::shutdown_all(vec![world.relay]).await;
}

#[tokio::test]
async fn a_relay_with_blob_off_answers_5001_and_never_creates_the_directory() {
    let world = world(|config| config.blob.enabled = false).await;
    assert!(!world.blob_dir.exists(), "no directory while blob is off");
    let (cipher, hash) = cipher(1000, 5);
    let answer = call(&world, head_request(&world, &hash)).await;
    assert_eq!(error_code(&answer), BLOB_DISABLED);
    assert_eq!(
        put(&world, &cipher, &hash, 0)
            .await
            .error
            .expect("refused")
            .code,
        BLOB_DISABLED
    );
    assert!(!world.blob_dir.exists());
    common::shutdown_all(vec![world.relay]).await;
}

#[tokio::test]
async fn a_blob_directory_that_cannot_be_opened_fails_the_relay_start() {
    let dir = tempfile::tempdir().expect("tempdir");
    let in_the_way = dir.path().join("not-a-directory");
    std::fs::write(&in_the_way, b"a file where the directory should be").expect("write");
    let mut config = relay_config_with(
        [7; 32],
        vec![],
        &dir.path().join("relay.db"),
        fast_scheduler(),
        |_| {},
    );
    config.blob.dir = in_the_way.clone();
    let err = ocn_relay::spawn(config)
        .await
        .err()
        .expect("no relay without its blob directory");
    assert!(
        err.to_string().contains("not-a-directory"),
        "the error names the path: {err}"
    );
}

#[tokio::test]
async fn the_admin_snapshot_carries_the_blob_counters() {
    let world = world(|_| {}).await;
    let (cipher, hash) = cipher(300 * 1024, 6);
    put(&world, &cipher, &hash, 0).await;
    let snapshot = world
        .relay
        .admin_handle()
        .snapshot()
        .await
        .expect("snapshot");
    assert!(snapshot.blob.enabled);
    assert_eq!(
        (
            snapshot.blob.bytes,
            snapshot.blob.ready_count,
            snapshot.blob.staging_count
        ),
        (300 * 1024, 0, 1)
    );
    assert_eq!(snapshot.blob.limit_bytes, 2048 * 1024 * 1024);
    assert!(put(&world, &cipher, &hash, 1).await.complete);
    let snapshot = world
        .relay
        .admin_handle()
        .snapshot()
        .await
        .expect("snapshot");
    assert_eq!(
        (
            snapshot.blob.ready_count,
            snapshot.blob.staging_count,
            snapshot.blob.puts_total
        ),
        (1, 0, 2)
    );
    common::shutdown_all(vec![world.relay]).await;
}

#[tokio::test]
async fn a_blob_never_reaches_a_second_relay() {
    let first = world(|_| {}).await;
    let second_dir = tempfile::tempdir().expect("tempdir");
    let second = spawn_relay_retry(|| {
        let mut config = relay_config_with(
            [8; 32],
            vec![],
            &second_dir.path().join("relay.db"),
            fast_scheduler(),
            |_| {},
        );
        config.blob.dir = second_dir.path().join("blobs");
        config
    })
    .await;
    let other_client = spawn_client(spawn_client_at(
        [10; 32],
        vec![second.addresses()[0].clone()],
    ))
    .await
    .expect("client");
    wait_for_client_peer(&other_client, second.peer_id()).await;
    let (cipher, hash) = cipher(700 * 1024, 7);
    assert_eq!(put(&first, &cipher, &hash, 0).await.received, 1);
    // 700 KiB is three chunks: the second one is still mid-upload.
    assert_eq!(put(&first, &cipher, &hash, 1).await.received, 2);
    assert!(put(&first, &cipher, &hash, 2).await.complete);

    // Nothing is published: a relay only ever learns of a blob by being asked.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let request = blob_request::Request::Head(BlobHeadRequest {
        route_id: first.route.to_vec(),
        ticket: Some(ticket(
            &RootIdentity::from_secret(ADMIN_SEED),
            &first.route,
            &DeviceIdentity::from_secret([10; 32]),
        )),
        epoch: 1,
        cipher_hash: hash.to_vec(),
    });
    let bytes = other_client
        .blob_rpc(
            second.peer_id(),
            BlobRequest {
                request: Some(request),
            }
            .encode_to_vec(),
        )
        .await
        .expect("the second relay answers");
    let response = BlobResponse::decode(bytes.as_slice()).expect("an outer BlobResponse");
    match response.response.expect("a branch") {
        blob_response::Response::Head(head) => {
            assert!(!head.found, "the blob stayed on the relay it was sent to")
        }
        other => panic!("a head answer, got {other:?}"),
    }
    let index = rusqlite::Connection::open(second_dir.path().join("blobs").join("index.db"))
        .expect("the second relay's index");
    let rows: i64 = index
        .query_row("SELECT COUNT(*) FROM blobs", [], |row| row.get(0))
        .expect("count");
    assert_eq!(rows, 0);
    let ready = std::fs::read_dir(second_dir.path().join("blobs").join("ready"))
        .expect("the store created the directory")
        .count();
    assert_eq!(ready, 0, "nothing was written on the second relay");
    common::shutdown_all(vec![first.relay, second]).await;
}
