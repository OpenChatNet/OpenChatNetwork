//! worker: runs a real ocn_client node inside a standalone process (docs/12 §1.2 — all
//! load goes through the real client). The plan is written as JSON by the orchestrator;
//! events are emitted as JSONL on stdout and collected by the orchestrator. All ts fields
//! come from mono_ns() (CLOCK_MONOTONIC_RAW) — not the wall clock (docs/12 §1.4
//! monotonic-clock discipline).

use std::time::Duration;

use ocn_client::{ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::error::OcnError;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::{derive_route, RouteIds};
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest, SubmitStatus,
};

#[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
pub struct WorkerPlan {
    pub data_dir: String,
    pub bootstrap: Vec<String>, // seed relay multiaddrs
    pub routes: Vec<String>,    // route seed hex (32 bytes); route_id = derive_route(seed, KEY)
    pub admin_seed: String,     // hex 32B: RootIdentity::from_secret
    pub device_seed: String,    // hex 32B: DeviceIdentity::from_secret
    pub role: WorkerRole,
    pub send_count: usize,   // sender: how many messages to send
    pub interval_ms: u64,    // sender: send interval
    pub payload_bytes: usize,
    /// Target relay PeerId (known to the orchestrator): matched by id from the discovered
    /// list. Falls back to discovered[0] when absent (discovery order is not guaranteed to
    /// equal spawn order).
    pub relay_peer_id: Option<String>,
    pub duration_cap_ms: u64, // receiver: maximum lifetime (being killed is also fine)
    /// Discover+handshake loop deadline (H3 probe: 60s default = M3.6.1 behavior; d1
    /// lengthens it to test the "slow convergence truncated by deadline" hypothesis,
    /// spec §2.2).
    #[serde(default = "default_discover_deadline_ms")]
    pub discover_deadline_ms: u64,
}

fn default_discover_deadline_ms() -> u64 {
    60_000
}

#[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum WorkerRole {
    Send,
    Receive,
}

pub async fn run_worker(plan_path: &str) -> Result<(), String> {
    let raw = std::fs::read_to_string(plan_path)
        .map_err(|e| format!("read plan {plan_path}: {e}"))?;
    let plan: WorkerPlan =
        serde_json::from_str(&raw).map_err(|e| format!("parse plan {plan_path}: {e}"))?;
    run_worker_from(plan).await
}

pub async fn run_worker_from(plan: WorkerPlan) -> Result<(), String> {
    // The node key must equal the device key: the relay checks that
    // ticket.member_peer_id matches the connection PeerId (same pairing as
    // relay_network.rs: spawn secret == device secret).
    let secret = hex_to_32(&plan.device_seed)?;
    let bootstrap: Vec<libp2p::Multiaddr> = plan
        .bootstrap
        .iter()
        .map(|s| s.parse::<libp2p::Multiaddr>())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("bad bootstrap addr: {e}"))?;
    let mut client = ocn_client::spawn(ClientConfig { secret, bootstrap, mdns: false })
        .await
        .map_err(|e| format!("client spawn: {e}"))?;

    let admin = RootIdentity::from_secret(hex_to_32(&plan.admin_seed)?);
    let device = DeviceIdentity::from_secret(hex_to_32(&plan.device_seed)?);
    let routes: Vec<RouteIds> = plan
        .routes
        .iter()
        .map(|r| derive_route_ids(r, &admin.public_key()))
        .collect::<Result<_, _>>()?;

    let relay = discover_and_handshake(&client, plan.relay_peer_id.as_deref(), plan.discover_deadline_ms).await?;
    let relay_peer: libp2p::PeerId = relay
        .parse()
        .map_err(|_| format!("bad relay peer id: {relay}"))?;

    // Subscribe to all routes; the receive role enables realtime push (latency measurement surface).
    for route in &routes {
        let request = RouteSubscribeRequest {
            route_id: route.route_id.to_vec(),
            ticket: Some(ticket(&admin, route, &device)),
            enable_realtime_push: plan.role == WorkerRole::Receive,
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match client.subscribe(relay_peer, request.clone()).await {
                Ok(response) => {
                    if !response.accepted {
                        return Err(format!("subscription rejected for route {:02x?}", route.route_id));
                    }
                    break;
                }
                Err(_) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(e) => return Err(format!("subscribe never succeeded: {e}")),
            }
        }
        emit(
            "subscribed",
            None,
            Some(relay.clone()),
            Some(hex_encode(&route.route_id)),
        );
    }

    match plan.role {
        WorkerRole::Send => {
            let payload = vec![0u8; plan.payload_bytes];
            let mut sent = 0;
            let mut last_resub = std::time::Instant::now();
            while sent < plan.send_count {
                let route = &routes[sent % routes.len()];
                let env = envelope(&admin, &device, route, &payload);
                let message_id = hex_encode(
                    env.message_id.as_slice(),
                );
                // Transport-layer errors retry with a deadline (the churn scenario's relay
                // restarts must be survivable).
                // Rejected splits into two kinds: RelayUnavailable(3001) is a temporary
                // storage-layer unavailability (S5 exclusive lock injection → SQLITE_BUSY),
                // semantically "retry later", retried the same as transport errors; other
                // Rejected outcomes are policy rejections (ticket/format) and fail
                // immediately — replicating the harness submit discipline.
                let deadline = std::time::Instant::now() + Duration::from_secs(30);
                loop {
                    match client.submit(relay_peer, &env).await {
                        Ok(outcome) => {
                            if outcome.status == SubmitStatus::Rejected as i32 {
                                let unavailable = outcome
                                    .error
                                    .as_ref()
                                    .is_some_and(|e| e.code == OcnError::RelayUnavailable.code());
                                assert!(
                                    unavailable,
                                    "submit must not be policy-rejected: {:?}",
                                    outcome.error
                                );
                                if std::time::Instant::now() < deadline {
                                    tokio::time::sleep(Duration::from_millis(200)).await;
                                    continue;
                                }
                                return Err("submit rejected (relay unavailable) past deadline".into());
                            }
                            break;
                        }
                        Err(_) if std::time::Instant::now() < deadline => {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                        Err(e) => return Err(format!("submit never succeeded: {e}")),
                    }
                }
                // Sent event timestamp: taken after submit returns (application-layer accounting, Review Focus #3).
                emit("sent", Some(message_id), Some(relay.clone()), Some(hex_encode(&route.route_id)));
                sent += 1;
                if sent < plan.send_count {
                    // churn patch: a relay restart loses its in-memory route subscriptions
                    // (including gossipsub topic membership); if nobody re-subscribes, that
                    // relay drops out of the sync mesh forever. The worker re-subscribes
                    // best-effort every 5s (real client API; the re-subscribe semantics
                    // themselves are an open M3.6.1 client churn question).
                    if last_resub.elapsed() >= Duration::from_secs(5) {
                        last_resub = std::time::Instant::now();
                        resubscribe_all(&client, relay_peer, &routes, &admin, &device, false).await;
                    }
                    tokio::time::sleep(Duration::from_millis(plan.interval_ms)).await;
                }
            }
        }
        WorkerRole::Receive => {
            let cap = Duration::from_millis(plan.duration_cap_ms);
            let deadline = std::time::Instant::now() + cap;
            let mut last_resub = std::time::Instant::now();
            while std::time::Instant::now() < deadline {
                if let Ok(Some(env)) =
                    tokio::time::timeout(Duration::from_secs(1), client.recv_push()).await
                {
                    let message_id = hex_encode(env.message_id.as_slice());
                    // Received event timestamp: taken after recv_push returns (application-layer accounting).
                    emit("received", Some(message_id), None, None);
                }
                if last_resub.elapsed() >= Duration::from_secs(5) {
                    last_resub = std::time::Instant::now();
                    resubscribe_all(&client, relay_peer, &routes, &admin, &device, true).await;
                }
            }
        }
    }
    emit("done", None, None, None);
    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// churn patch: best-effort re-subscription of all routes (restores topic membership
/// after a relay restart). Each call carries a 2s timeout — an RPC against a dead relay
/// may never return, and without a timeout the worker's entire loop freezes and all
/// subsequent retries stall.
async fn resubscribe_all(
    client: &ClientHandle,
    relay_peer: libp2p::PeerId,
    routes: &[RouteIds],
    admin: &RootIdentity,
    device: &DeviceIdentity,
    enable_realtime_push: bool,
) {
    for route in routes {
        let request = RouteSubscribeRequest {
            route_id: route.route_id.to_vec(),
            ticket: Some(ticket(admin, route, device)),
            enable_realtime_push,
        };
        let _ = tokio::time::timeout(Duration::from_secs(2), client.subscribe(relay_peer, request)).await;
    }
}

/// Cross-process monotonic clock (docs/12 §1.4 monotonic-clock discipline): the machine's
/// CLOCK_MONOTONIC_RAW — unaffected by NTP/manual clock adjustments, a machine-level
/// unified basis whose values can be subtracted directly across processes. Unit: nanoseconds
/// (since system boot).
/// Never use in-process `Instant` deltas or the SystemTime wall clock for cross-process
/// timestamps.
pub fn mono_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut ts) }, 0);
    (ts.tv_sec as u64) * 1_000_000_000 + ts.tv_nsec as u64
}

#[derive(Debug, serde::Serialize)]
struct Event<'a> {
    kind: &'a str,
    ts_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    relay: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route: Option<String>,
}

fn emit(kind: &str, message_id: Option<String>, relay: Option<String>, route: Option<String>) {
    let event = Event {
        kind,
        ts_ns: mono_ns(),
        message_id,
        relay,
        route,
    };
    println!("{}", serde_json::to_string(&event).unwrap());
    use std::io::Write;
    let _ = std::io::stdout().flush();
}

fn hex_to_32(s: &str) -> Result<[u8; 32], String> {
    let bytes = hex_decode(s)?;
    bytes.try_into().map_err(|_| format!("seed must be 32 bytes: {s}"))
}

fn hex_decode(s: &str) -> Result<Vec<u8>, String> {
    if s.len() % 2 != 0 {
        return Err(format!("odd-length hex: {s}"));
    }
    (0..s.len() / 2)
        .map(|i| {
            u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|e| format!("bad hex: {e}"))
        })
        .collect()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

const HOUR_MS: u64 = 3_600_000;

/// Fixed route key, same as the M3.5.6 harness (tests/common ROUTE_KEY).
/// route_id is a derived value — a bare 32 bytes would be rejected at subscribe.
const ROUTE_KEY: [u8; 32] = [0x24; 32];

fn derive_route_ids(seed_hex: &str, issuer_pk: &[u8; 32]) -> Result<RouteIds, String> {
    let seed = hex_to_32(seed_hex)?;
    Ok(derive_route(&seed, &ROUTE_KEY, issuer_pk))
}

fn ticket(admin: &RootIdentity, route: &RouteIds, device: &DeviceIdentity) -> GroupAdmissionTicket {
    issue_ticket(
        admin,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.route_id.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: vec![4; 32],
            member_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
            member_device_public_key: device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: now_ms() - 60_000,
            expires_at_ms: now_ms() + HOUR_MS,
            epoch_min: 0,
            epoch_max: 100,
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            issuer_user_id: Vec::new(),
            issuer_public_key: Vec::new(),
            route_salt: route.route_salt.to_vec(),
        },
    )
}

fn envelope(
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &RouteIds,
    payload: &[u8],
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.route_id.to_vec(),
        sender_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
        sender_device_id: vec![4; 32],
        epoch: 1,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds: 600,
        mls_payload: payload.to_vec(),
        sender_card: Vec::new(),
    };
    build_envelope(device, &body, ticket(admin, route, device))
}

/// Injectable interface for the discover+handshake loop (§A2 fix: unit tests for the
/// deadline-bypass defect need a stub source; the ClientHandle impl is a type adapter only,
/// behavior unchanged).
trait RelayDiscovery {
    async fn discover_relays(&self) -> Result<Vec<libp2p::PeerId>, String>;
    /// Returns whether the handshake was accepted.
    async fn handshake(&self, relay: libp2p::PeerId) -> Result<bool, String>;
}

impl RelayDiscovery for ClientHandle {
    async fn discover_relays(&self) -> Result<Vec<libp2p::PeerId>, String> {
        self.discover_relays()
            .await
            .map(|v| v.into_iter().map(|info| info.peer_id).collect())
            .map_err(|e| e.to_string())
    }

    async fn handshake(&self, relay: libp2p::PeerId) -> Result<bool, String> {
        self.handshake(relay)
            .await
            .map(|r| r.accepted)
            .map_err(|e| e.to_string())
    }
}

async fn discover_and_handshake<D: RelayDiscovery>(
    client: &D,
    relay_peer_id: Option<&str>,
    deadline_ms: u64,
) -> Result<String, String> {
    // Discovery loop (follows the harness wait_for_client_peer pattern).
    // Target matching: exact PeerId match first (discovered order ≠ spawn order).
    let deadline = std::time::Instant::now() + Duration::from_millis(deadline_ms);
    loop {
        // §A2 fix: the deadline check must be at the top of the loop (reachable on every
        // iteration). The original bottom check was bypassed by the target-not-found
        // `sleep+continue` — when the target relay keeps failing to appear in discovered
        // (GetAdvertisement failing repeatedly), the loop spins forever and the 60s deadline
        // never fires (retest-a2 relay-47 S/R pair: a storm of 2531/2536 queries over 706s
        // with no fatal; only SIGKILL ended it).
        if std::time::Instant::now() > deadline {
            return Err("client could not discover+handshake any relay within deadline".into());
        }
        let discovered = client.discover_relays().await.unwrap_or_default();
        if !discovered.is_empty() {
            emit("discovered", None, Some(discovered.len().to_string()), None);
            // When a target relay is specified, it must be matched exactly — record
            // propagation takes time, and falling back to discovered[0] when the first
            // discovery round lacks the target would quietly attach the worker to the wrong
            // relay (in S4, relay-2 consequently stayed at zero subscriptions for the whole
            // run). Keep looping until the target appears (60s deadline).
            let info = match relay_peer_id
                .and_then(|id| discovered.iter().find(|info| info.to_string() == id))
            {
                Some(info) => info,
                None if relay_peer_id.is_some() => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                None => &discovered[0],
            };
            if let Ok(true) = client.handshake(*info).await {
                let relay = info.to_string();
                emit("handshaked", None, Some(relay.clone()), None);
                return Ok(relay);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[cfg(test)]
mod clock_tests {
    #[test]
    fn monotonic_clock_is_non_decreasing() {
        let a = super::mono_ns();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let b = super::mono_ns();
        assert!(b > a, "monotonic clock must advance: {a} -> {b}");
    }

    #[test]
    fn worker_plan_discover_deadline_defaults_to_60s() {
        // Older plan JSONs lack this field — the serde default keeps M3.6.1 plans parseable,
        // and the default of 60s = existing behavior (probe.sh R1 baseline comparability).
        let raw = r#"{"data_dir":"/tmp","bootstrap":[],"routes":[],"admin_seed":"00",
            "device_seed":"00","role":"send","send_count":0,"interval_ms":0,
            "payload_bytes":8,"relay_peer_id":null,"duration_cap_ms":1}"#;
        let plan: super::WorkerPlan = serde_json::from_str(raw).unwrap();
        assert_eq!(plan.discover_deadline_ms, 60_000);
    }

    /// §A2 fix RED (flagged by M3.6.2 retest-a2): when the target relay keeps failing to
    /// appear in discovered (GetAdvertisement failing repeatedly), the `sleep+continue`
    /// branch bypasses the loop-bottom deadline check — the loop spins forever
    /// (retest-a2 relay-47 S/R pair: a storm of 2531/2536 queries over 706s with no fatal;
    /// only SIGKILL ended it).
    /// Deadline semantics: the loop must exit with Err after the deadline.
    #[tokio::test]
    async fn discover_loop_deadline_fires_when_target_never_discovered() {
        struct StubTargetNeverAppears;
        impl super::RelayDiscovery for StubTargetNeverAppears {
            async fn discover_relays(&self) -> Result<Vec<libp2p::PeerId>, String> {
                Ok(vec![libp2p::PeerId::random()]) // non-empty but never contains the target
            }
            async fn handshake(&self, _relay: libp2p::PeerId) -> Result<bool, String> {
                Ok(false)
            }
        }
        let started = std::time::Instant::now();
        let r = super::discover_and_handshake(&StubTargetNeverAppears, Some("not-a-peer-id"), 100).await;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "loop must exit at deadline (100ms), not spin forever: took {:?}",
            started.elapsed()
        );
        match r {
            Err(e) => assert!(e.contains("deadline"), "expected deadline Err, got Err({e})"),
            Ok(relay) => panic!("expected deadline Err, got Ok({relay})"),
        }
    }
}

#[cfg(test)]
// Tests are forced serial via the SERIAL lock (port range mutual exclusion; lock lifetime
// = the whole test, a single lock with no reentrancy and no deadlock surface) — targeted
// exemption for the await_holding_lock warning.
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn worker_sends_against_one_relay_and_relay_persists() {
        let _guard = crate::test_lock::SERIAL.lock().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let bin = crate::topology::ensure_relay_bin(&None);
        let mut relay =
            crate::topology::RelayProcess::spawn(&bin, tmp.path(), crate::topology::PORT_BASE, &[])
                .unwrap();
        let plan = WorkerPlan {
            data_dir: tmp.path().join("w0").to_str().unwrap().into(),
            bootstrap: vec![relay.listen_addr.to_string()],
            routes: vec![hex32(0x42)],
            admin_seed: hex32(1),
            device_seed: hex32(5),
            role: WorkerRole::Send,
            send_count: 3,
            interval_ms: 50,
            payload_bytes: 64,
            relay_peer_id: Some(relay.peer_id.to_string()),
            duration_cap_ms: 30_000,
            discover_deadline_ms: 60_000,
        };
        // The plan JSON must deserialize back into WorkerPlan (the serde round trip is the surface under test).
        let round: WorkerPlan =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(round, plan);

        run_worker_from(plan).await.expect("worker run");
        let db = tmp.path().join("database/relay.db");
        assert_eq!(crate::consistency::count_messages(&db), 3);
        relay.stop();
    }

    fn hex32(b: u8) -> String {
        [b; 32].iter().map(|x| format!("{x:02x}")).collect()
    }
}
