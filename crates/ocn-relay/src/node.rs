use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use either::Either;
use libp2p::autonat::v2::client as autonat_client;
use libp2p::gossipsub::{self, IdentTopic, MessageAcceptance, PublishError};
use libp2p::kad::store::RecordStore;
use libp2p::kad::{self, RecordKey};
use libp2p::multiaddr::Protocol;
use libp2p::request_response::{self, ResponseChannel};
use libp2p::swarm::SwarmEvent;
use libp2p::{identify, Multiaddr, PeerId, Swarm};
use ocn_core::identity::DeviceIdentity;
use ocn_core::relay::{sign_advertisement, sign_receipt, AdvertisementSpec};
use ocn_core::redact::fingerprint;
use ocn_core::relay::UNKNOWN_SEQUENCE;
use ocn_core::route::topic_id_from_route;
use ocn_core::OcnError;
use ocn_net::behaviour::{AutonatOptions, OcnBehaviourEvent};
use ocn_net::protocol::{RANGE_SYNC_FEATURE, RELAY_PROVIDER_KEY, SYNC_WATERMARK_FEATURE};
use ocn_net::swarm::{build_swarm_with, keypair_from_secret, multiaddr_without_peer, peer_id_from_multiaddr};
use ocn_net::{OcnBehaviour, Redialer, SwarmOptions};
use ocn_proto::v1::{
    blob_request, blob_response, BlobGetRequest, BlobGetResponse, BlobHeadRequest, BlobHeadResponse, BlobPutRequest,
    BlobPutResponse, BlobRequest, BlobResponse, CacheSyncRequest, CacheSyncResponse, GetAdvertisementResponse,
    GroupAdmissionTicket, HandshakeRequest, HandshakeResponse, MessageEnvelope, MessagePushNotify,
    MessageSubmitRequest, MessageSubmitResponse, NodeRole, ProtocolVersion, RelayAdvertisement, RelayAdvertisementBody,
    RelayLimits, RelayRangeSyncRequest, RelayRangeSyncResponse, RelayReceipt, RelayReceiptBody,
    RouteSubscribeRequest, RouteSubscribeResponse, SubmitStatus,
};
use ocn_proto::v1::Error as ProtoError;
use ocn_store::{
    BreakpointOp, DedupCache, EvictionCounters, InsertOutcome, NewMessage, QuotaCaps,
    RangeSyncBreakpoint, RelayStore, StoreError, StoreWriter,
};
use prost::Message;
use tokio::sync::{mpsc, oneshot};

use crate::blob::{check_put_params, BlobError, BlobFailure, BlobStore, HeadOutcome, PutOutcome};
use crate::dead_peer::{Action, DeadPeerConfig, DeadPeerReaper};
use crate::pipeline::{
    authorize_range_sync_peer, map_store_error, validate_envelope, validate_range_sync_request,
    validate_range_sync_request_shape, validate_subscription, validate_sync_request, Ingress,
    ValidatedEnvelope, ValidatedRangeSyncRequest, MAX_SYNC_BYTES, MAX_SYNC_MESSAGES,
};
use crate::reachability::{
    advertisement_addresses, advertisement_reachability, announcement_decision,
    contains_wildcard_ipv4, default_route_ipv4, kad_mode_after, kad_mode_label,
    rewrite_wildcard_ipv4, upnp_silence_warning_due, Announcement, DiscoverySettings, MappingEvent,
    Probe, ReachabilityGate, UpnpTracker, UPNP_SILENCE_WARN_AFTER,
};
use crate::replay::{
    range_fingerprint, RangeReplayDecision, RangeSyncSessions, ReplayDecision, SyncReplayCache,
};
use crate::scheduler::{SchedulerConfig, SchedulerInput, SchedulerMetrics};
use crate::scheduler_driver::{
    spawn_driver, SchedulerDriverHandle, STATS_CHANNEL_CAP, TRIGGER_CHANNEL_CAP,
};
use crate::ticket_cache::verify_with_cache;

const ADVERTISEMENT_TTL_MS: u64 = 30 * 60 * 1000;

/// Serve-time refresh margin: re-sign before the TTL actually lapses so a
/// client with modest clock skew still sees a valid advertisement.
const ADVERTISEMENT_REFRESH_MARGIN_MS: u64 = 60 * 1000;

/// True when the advertisement must be re-signed before it is served.
/// Acceptance 2026-11-23: relays run far longer than the 30-minute TTL,
/// and the advertisement used to be signed only at startup (`NewListenAddr`)
/// — an expired signature made every client's discovery silently drop the
/// relay while its transport connections stayed perfectly healthy.
fn advertisement_stale(advertisement: &RelayAdvertisement, now_ms: u64) -> bool {
    match RelayAdvertisementBody::decode(advertisement.body_bytes.as_slice()) {
        Ok(body) => now_ms.saturating_add(ADVERTISEMENT_REFRESH_MARGIN_MS) > body.expires_at_ms,
        Err(_) => true,
    }
}
const DEDUP_TTL: Duration = Duration::from_secs(120);
const DEDUP_CAPACITY: u64 = 100_000;
const PUBLISH_RETRY_LIMIT: u32 = 10;
const PUBLISH_RETRY_DELAY: Duration = Duration::from_millis(500);
const MAX_CACHE_BYTES: u64 = 512 * 1024 * 1024;
const MAX_ENVELOPE_BYTES: u32 = 1_048_576;
/// Admission caps for Range Sync (docs/07 §8.2, §11 M3.5.3). The full scheduler
/// in M3.5.4 owns backoff/cooldown; M3.5.3 only prevents unbounded concurrency.
const MAX_RANGE_SYNC_IN_FLIGHT: usize = 16;
const MAX_RANGE_SYNC_PER_PEER: usize = 2;
const MAX_SYNC_IN_FLIGHT: usize = 32;

/// M3.6.4 overload-protection limits (docs/03 §3.1, §7). Rates are
/// messages/second; byte quotas are plain bytes (`limits_config` maps the
/// config file's MB fields). Defaults match docs/03:402-415.
#[derive(Debug, Clone, Copy)]
pub struct ResourceLimits {
    pub peer_rate_limit_msg_per_sec: u32,
    pub route_rate_limit_msg_per_sec: u32,
    pub max_route_bytes: u64,
    pub max_total_bytes: u64,
    pub max_active_routes: usize,
    pub max_connections: u32,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        ResourceLimits {
            peer_rate_limit_msg_per_sec: 20,
            route_rate_limit_msg_per_sec: 100,
            max_route_bytes: 32 * 1024 * 1024,
            max_total_bytes: 512 * 1024 * 1024,
            max_active_routes: 2000,
            max_connections: 500,
        }
    }
}

pub struct RelayConfig {
    /// M3.6.4: connection/route rate limits, cache quota caps and admission
    /// ceilings. Applied by the submit gate, `enforce_quotas` and
    /// `build_swarm_with`.
    pub limits: ResourceLimits,
    pub secret: [u8; 32],
    pub listen: Vec<Multiaddr>,
    pub bootstrap: Vec<Multiaddr>,
    pub store_path: PathBuf,
    pub scheduler: SchedulerConfig,
    /// M3.6.3 spec §3.4: how long an Idle route retains its topic before
    /// the maintenance tick unsubscribes and drops it (docs/03: 300s).
    pub route_idle_timeout: std::time::Duration,
    /// M3.6.3 spec §4: maintenance tick period (docs/03: 30s).
    pub maintenance_tick: std::time::Duration,
    /// docs/13 Phase 1: role, external addresses and AutoNAT. Default = the
    /// pre-Phase-1 shape (public, always announced, no probing).
    pub discovery: crate::reachability::DiscoverySettings,
    /// Stability batch spec §4: when a routing-table peer that is gone
    /// is probed and removed. The product keeps the defaults.
    pub dead_peer: DeadPeerConfig,
    /// docs/15 §3.7: the temporary blob store. Default = on, in the
    /// directory next to the message database.
    pub blob: crate::blob::BlobConfig,
}

/// Clone-able command surface shared by `RelayHandle` and the scheduler
/// driver (M3.5.4): both only issue relay commands over the unbounded
/// channel, so the non-Clone parts of `RelayHandle` (oneshot shutdown,
/// JoinHandle) stay out of the driver's reach.
#[derive(Clone)]
pub struct RelayChannels {
    commands: mpsc::UnboundedSender<RelayCommand>,
}

impl RelayChannels {
    /// Perform an outbound `/ocn/handshake/1.0.0` declaring the Relay role.
    /// Both peers record the negotiated role/capabilities for Range Sync authorization.
    pub(crate) async fn handshake_peer(&self, peer: PeerId) -> Result<HandshakeResponse, OcnError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(RelayCommand::Handshake { peer, reply })
            .map_err(|_| OcnError::RelayUnavailable)?;
        rx.await.map_err(|_| OcnError::RelayUnavailable)?
    }

    /// Issue one `/ocn/range-sync/1.0.0` page request to another Relay.
    /// Returns only after every returned Envelope has been validated and its
    /// StoreWriter insert has completed, so a successful call is a durable
    /// backfill checkpoint (docs/07 §9). Protocol rejections (1002/2002/3002/
    /// 4004/4006) are reported in `response.error`. `Err` covers transport and
    /// decoding failures plus `ReplicationFailed` (3004) when any insert in the
    /// page failed: the caller must keep its breakpoint and retry (docs/07 §10).
    pub(crate) async fn range_sync(
        &self,
        peer: PeerId,
        request: RelayRangeSyncRequest,
    ) -> Result<RelayRangeSyncResponse, OcnError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(RelayCommand::RangeSync { peer, request, reply })
            .map_err(|_| OcnError::RelayUnavailable)?;
        rx.await.map_err(|_| OcnError::RelayUnavailable)?
    }

    /// Load all unexpired breakpoints at startup (M3.5.5, docs/09 §2.4).
    /// Read-only: opens the RelayStore on a read-only connection inside
    /// `spawn_blocking` (WAL-safe for concurrent reads).
    pub(crate) async fn load_range_sync_breakpoints(
        &self,
    ) -> Result<Vec<RangeSyncBreakpoint>, OcnError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(RelayCommand::LoadBreakpoints { reply })
            .map_err(|_| OcnError::RelayUnavailable)?;
        rx.await.map_err(|_| OcnError::RelayUnavailable)?
    }

    /// Breakpoint expiry purge (docs/09 §7.5): runs through the StoreWriter
    /// single writer; returns the number of deleted rows.
    pub(crate) async fn expire_range_sync_breakpoints(&self) -> Result<u64, OcnError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(RelayCommand::ExpireBreakpoints { reply })
            .map_err(|_| OcnError::RelayUnavailable)?;
        rx.await.map_err(|_| OcnError::RelayUnavailable)?
    }

    /// Delete all breakpoints of a Peer after an Unauthorized expulsion
    /// (docs/09 §2.3): runs through the StoreWriter single writer, carries
    /// persistence semantics, and returns the number of deleted rows.
    pub(crate) async fn delete_peer_range_sync_breakpoints(&self, peer: PeerId) -> Result<u64, OcnError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(RelayCommand::DeletePeerBreakpoints { peer, reply })
            .map_err(|_| OcnError::RelayUnavailable)?;
        rx.await.map_err(|_| OcnError::RelayUnavailable)?
    }

    /// Read-only admin snapshot (docs/03 §11.2, task 3.3).
    pub(crate) async fn admin_snapshot(&self) -> Result<crate::admin::AdminSnapshot, OcnError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(RelayCommand::Snapshot { reply })
            .map_err(|_| OcnError::RelayUnavailable)?;
        rx.await.map_err(|_| OcnError::RelayUnavailable)
    }

    /// Trigger graceful shutdown from the admin API. Errors (relay already
    /// stopped) are swallowed by the caller — shutdown is idempotent.
    pub(crate) async fn request_shutdown(&self) -> Result<(), OcnError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(RelayCommand::Shutdown { reply })
            .map_err(|_| OcnError::RelayUnavailable)?;
        rx.await.map_err(|_| OcnError::RelayUnavailable)
    }
}

pub struct RelayHandle {
    peer_id: PeerId,
    addresses: Vec<Multiaddr>,
    connected: Arc<AtomicUsize>,
    /// Trigger channel queue-full drop counter (M3.5.4, docs/08 §2): drops
    /// happen in the Swarm loop where the driver's metrics channel cannot see
    /// them, so the Relay side counts them atomically and adds them on query.
    dropped_triggers: Arc<AtomicU64>,
    channels: RelayChannels,
    /// Anti-entropy scheduler stats handle (M3.5.4). The driver task itself
    /// exits when the relay task ends and the trigger channel closes.
    pub scheduler: SchedulerDriverHandle,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

/// Commands issued from outside the Relay event loop. M3.5.4's scheduler will
/// use the same channel; M3.5.3 exposes it for Relay-to-Relay handshakes and
/// Range Sync requests.
enum RelayCommand {
    Handshake {
        peer: PeerId,
        reply: oneshot::Sender<Result<HandshakeResponse, OcnError>>,
    },
    RangeSync {
        peer: PeerId,
        request: RelayRangeSyncRequest,
        reply: oneshot::Sender<Result<RelayRangeSyncResponse, OcnError>>,
    },
    LoadBreakpoints {
        reply: oneshot::Sender<Result<Vec<RangeSyncBreakpoint>, OcnError>>,
    },
    ExpireBreakpoints {
        reply: oneshot::Sender<Result<u64, OcnError>>,
    },
    DeletePeerBreakpoints {
        peer: PeerId,
        reply: oneshot::Sender<Result<u64, OcnError>>,
    },
    Snapshot {
        reply: oneshot::Sender<crate::admin::AdminSnapshot>,
    },
    /// Test hook (docs/13 §9.6): feed a UPnP report into the same path the
    /// behaviour events take, so the gate phases can be driven without a
    /// gateway.
    MappingEvent { event: MappingEvent },
    /// Admin-triggered graceful shutdown (POST /admin/v1/shutdown). Uses the
    /// same stop path as the ctrl_c oneshot: loop breaks, WAL flush and peer
    /// notification happen exactly as in `RelayHandle::shutdown`.
    Shutdown { reply: oneshot::Sender<()> },
}

impl RelayHandle {
    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    pub fn connected_peers(&self) -> usize {
        self.connected.load(Ordering::SeqCst)
    }

    pub fn addresses(&self) -> &[Multiaddr] {
        &self.addresses
    }

    /// Perform an outbound `/ocn/handshake/1.0.0` declaring the Relay role.
    /// Both peers record the negotiated role/capabilities for Range Sync authorization.
    pub async fn handshake_peer(&self, peer: PeerId) -> Result<HandshakeResponse, OcnError> {
        self.channels.handshake_peer(peer).await
    }

    /// Issue one `/ocn/range-sync/1.0.0` page request to another Relay.
    /// Durability semantics live on `RelayChannels::range_sync` (docs/07 §9, §10).
    pub async fn range_sync(
        &self,
        peer: PeerId,
        request: RelayRangeSyncRequest,
    ) -> Result<RelayRangeSyncResponse, OcnError> {
        self.channels.range_sync(peer, request).await
    }

    /// Snapshot of the anti-entropy scheduler counters (M3.5.4). Fails with
    /// `RelayUnavailable` once the driver task is gone (relay shut down).
    /// `dropped_triggers` is overlaid from the Relay-side atomic: the drops
    /// happen in the Swarm loop, invisible to the driver's metrics channel.
    pub async fn anti_entropy_stats(&self) -> Result<SchedulerMetrics, OcnError> {
        let metrics = self
            .scheduler
            .metrics()
            .await
            .ok_or(OcnError::RelayUnavailable)?;
        Ok(overlay_dropped_triggers(metrics, &self.dropped_triggers))
    }

    /// Test hook (docs/13 §9.6): deliver a UPnP report as if libp2p-upnp
    /// had emitted it. No-op once the relay stopped.
    #[doc(hidden)]
    pub fn inject_mapping_event(&self, event: MappingEvent) {
        let _ = self
            .channels
            .commands
            .send(RelayCommand::MappingEvent { event });
    }

    /// Read-only admin snapshot for the local admin API (docs/03 §11.2).
    pub async fn admin_snapshot(&self) -> Result<crate::admin::AdminSnapshot, OcnError> {
        self.channels.admin_snapshot().await
    }

    /// M3.6.5: health payload with the relay-evaluated state (test and CLI
    /// convenience; the admin HTTP path builds it from the snapshot).
    pub async fn admin_health(&self) -> serde_json::Value {
        let snap = self
            .channels
            .admin_snapshot()
            .await
            .expect("relay available for admin_health");
        crate::admin::health_json(&snap, env!("CARGO_PKG_VERSION"))
    }

    /// Idempotent graceful shutdown used by the admin API. Safe to call
    /// multiple times and after the relay has already stopped.
    pub async fn request_shutdown(&self) {
        let _ = self.channels.request_shutdown().await;
    }

    /// Clone-able admin view (snapshot / scheduler metrics / shutdown) that
    /// does not share ownership of the JoinHandle.
    pub fn admin_handle(&self) -> crate::admin::AdminHandle {
        crate::admin::AdminHandle {
            channels: self.channels.clone(),
            scheduler: self.scheduler.clone(),
            dropped_triggers: self.dropped_triggers.clone(),
        }
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

pub async fn spawn(config: RelayConfig) -> Result<RelayHandle, Box<dyn Error + Send + Sync>> {
    let keypair = keypair_from_secret(config.secret);
    let peer_id = PeerId::from(keypair.public());
    let settings = config.discovery;
    let mut swarm = build_swarm_with(
        keypair,
        SwarmOptions {
            max_connections: Some(config.limits.max_connections),
            external_addresses: settings.swarm_external_addresses().to_vec(),
            autonat: settings.autonat_client().then_some(AutonatOptions {
                probe_interval: settings.autonat_probe_interval,
                server: settings.autonat_server(),
            }),
            upnp: settings.upnp_enabled(),
        },
    )?;
    // docs/13 §3 / §9.4: public/private are DHT servers by declaration, the
    // LAN role stays a client; `auto` starts as a client and follows the
    // announcement (`sync_kad_mode`).
    swarm.behaviour_mut().kad.set_mode(settings.kad_mode());
    let kad_mode = kad_mode_label(settings.kad_mode());
    let upnp = UpnpTracker::new(settings.upnp_enabled());

    // docs/13 §9.2: LAN clients find this relay by mDNS when the role (or
    // the operator) asks for it. The behaviour only answers queries and asks
    // its own; what it learns is logged, never dialled.
    if settings.mdns_enabled() {
        let local_peer_id = *swarm.local_peer_id();
        if let Err(err) = swarm
            .behaviour_mut()
            .set_mdns(Some(ocn_net::lan_mdns_config()), &local_peer_id)
        {
            tracing::warn!(error = %err, "mDNS could not be started; LAN clients need this relay's address");
        } else {
            tracing::info!("mDNS discovery on: LAN clients can find this relay without its address");
        }
    }

    // docs/13 §9.4: libp2p-upnp maps only listeners bound to a concrete
    // private IPv4 and silently ignores `0.0.0.0`, which is the default.
    // With UPnP on, the wildcard listeners are bound to the default-route
    // interface instead; `::` stays — IPv6 needs no mapping.
    let listen = if settings.upnp_enabled() {
        let default_route = default_route_ipv4();
        if default_route.is_none() && contains_wildcard_ipv4(&config.listen) {
            tracing::warn!(
                "UPnP is on but there is no default route: the 0.0.0.0 listeners stay and get no port mapping"
            );
        }
        let rewritten = rewrite_wildcard_ipv4(&config.listen, default_route);
        if let (Some(ip), true) = (default_route, rewritten != config.listen) {
            tracing::info!(interface = %ip, "UPnP listen rewrite: 0.0.0.0 bound to the default-route interface");
        }
        rewritten
    } else {
        config.listen.clone()
    };
    // docs/13 §9.5 item 1: listeners start one by one. One that cannot
    // bind (a host without IPv6, a port already taken) is logged, named in
    // the status output and skipped; the relay still aborts when nothing
    // at all is listening.
    let mut listen_failures: Vec<String> = Vec::new();
    for addr in &listen {
        if let Err(err) = swarm.listen_on(addr.clone()) {
            tracing::error!(address = %addr, error = %err, "could not listen on the address");
            listen_failures.push(format!("{addr}: {err}"));
        }
    }
    if !listen.is_empty() && listen_failures.len() == listen.len() {
        return Err(format!(
            "could not listen on any of the configured addresses: {}",
            listen_failures.join("; ")
        )
        .into());
    }
    let mut redialer = Redialer::new();
    for addr in &config.bootstrap {
        redialer.track(addr);
        if let Some(peer) = peer_id_from_multiaddr(addr) {
            swarm
                .behaviour_mut()
                .kad
                .add_address(&peer, multiaddr_without_peer(addr));
        }
        swarm.dial(addr.clone())?;
    }
    let _ = swarm.behaviour_mut().kad.bootstrap();

    // M3.6.5 spec §3.3: bootstrap reachability inputs. Multiaddrs with a
    // /p2p segment yield their PeerId; bare addresses (no /p2p segment,
    // common in tests and ocn-bench) only set the bare flag.
    let mut bootstrap_peers = std::collections::HashSet::new();
    let mut bootstrap_has_bare_addr = false;
    for addr in &config.bootstrap {
        match peer_id_from_multiaddr(addr) {
            Some(peer) => {
                bootstrap_peers.insert(peer);
            }
            None => bootstrap_has_bare_addr = true,
        }
    }

    let mut store = RelayStore::open(&config.store_path)?;
    let initial_watermark = store.current_high_watermark()?;
    // M3.6.4: install cache quota caps before the writer thread takes the
    // store; the Relay keeps a counter clone for the admin snapshot (Task 6).
    let caps = QuotaCaps {
        max_route_bytes: config.limits.max_route_bytes,
        max_total_bytes: config.limits.max_total_bytes,
    };
    let eviction_counters = EvictionCounters::new();
    store.set_quota_caps(caps, eviction_counters.clone())?;
    // M3.6.5 spec §4.2: the relay keeps a timing clone so snapshots read
    // the writer-thread accumulators.
    let write_timing = ocn_store::WriteTiming::new();
    let writer = StoreWriter::spawn_with_timing(store, write_timing.clone());
    // docs/15 §3.7: `None` when blob is off. A directory or index that
    // cannot be opened fails the start instead of leaving a relay up that
    // answers 3001 to every request (ruling P4). The path is named in the
    // error — the store's own io errors carry none.
    let blob = crate::blob::BlobStore::open(&config.blob, &config.store_path)
        .map_err(|err| -> Box<dyn Error + Send + Sync> {
            format!("blob store at {}: {err}", config.blob.resolve_dir(&config.store_path).display()).into()
        })?;
    if let Some(store) = &blob {
        tracing::info!(
            dir = %config.blob.resolve_dir(&config.store_path).display(),
            max_file_size_mb = config.blob.max_file_size_mb,
            max_total_size_mb = config.blob.max_total_size_mb,
            ttl_seconds = config.blob.ttl_seconds,
            bytes = store.snapshot().bytes,
            "blob store open"
        );
    }
    let (blob_tx, blob_rx) = mpsc::unbounded_channel();
    let connected = Arc::new(AtomicUsize::new(0));
    let (ready_tx, ready_rx) = oneshot::channel();
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let (completion_tx, completion_rx) = mpsc::unbounded_channel();
    let (sync_tx, sync_rx) = mpsc::unbounded_channel();
    let (retry_tx, retry_rx) = mpsc::unbounded_channel();
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let (range_sync_tx, range_sync_rx) = mpsc::unbounded_channel();
    // M3.5.5: applied range-sync pages report back on this channel; the page
    // transaction itself runs solo on the StoreWriter thread (docs/09 §2.2).
    let (range_apply_tx, range_apply_rx) = mpsc::unbounded_channel();
    // Anti-entropy scheduler channels (M3.5.4). Created before the Relay so
    // the Relay can hold a trigger sender; the driver owns the receivers.
    let (trigger_tx, trigger_rx) = mpsc::channel::<SchedulerInput>(TRIGGER_CHANNEL_CAP);
    let (stats_tx, stats_rx) = mpsc::channel::<oneshot::Sender<SchedulerMetrics>>(STATS_CHANNEL_CAP);
    // Queue-full trigger drops happen in the Swarm loop, invisible to the
    // driver's metrics channel, so the counter lives Relay-side (docs/08 §2).
    let dropped_triggers = Arc::new(AtomicU64::new(0));

    let relay = Relay {
        swarm,
        peer_id,
        identity: DeviceIdentity::from_secret(config.secret),
        writer,
        dedup: DedupCache::new(DEDUP_TTL, DEDUP_CAPACITY),
        routes: HashMap::new(),
        listen_addrs: Vec::new(),
        expect_listen: !config.listen.is_empty(),
        advertisement: None,
        pending: HashMap::new(),
        next_token: 0,
        completion_tx,
        completion_rx,
        sync_tx,
        sync_rx,
        replay: SyncReplayCache::new(),
        store_path: config.store_path.clone(),
        current_watermark: initial_watermark,
        retry_tx,
        retry_rx,
        ready: Some(ready_tx),
        connected: Arc::clone(&connected),
        connected_peers: std::collections::HashSet::new(),
        redialer,
        command_rx,
        range_sync_tx,
        range_sync_rx,
        peers: HashMap::new(),
        range_sessions: RangeSyncSessions::new(),
        pending_handshakes: HashMap::new(),
        pending_range_syncs: HashMap::new(),
        range_apply_tx,
        range_apply_rx,
        range_sync_in_flight: 0,
        sync_in_flight: 0,
        allowed_range_sync_peers: config.scheduler.allowed_range_sync_peers.clone(),
        scheduler_tx: trigger_tx.clone(),
        topic_routes: HashMap::new(),
        intake: IntakeCounters::default(),
        started: std::time::Instant::now(),
        peer_addrs: HashMap::new(),
        shutdown_ack: None,
        dropped_triggers: Arc::clone(&dropped_triggers),
        route_idle_timeout: config.route_idle_timeout,
        maintenance_tick_period: config.maintenance_tick,
        purge_in_flight: Arc::new(AtomicBool::new(false)),
        ticket_cache: crate::ticket_cache::TicketCache::new(),
        peer_buckets: HashMap::new(),
        limits: config.limits,
        quota_counters: eviction_counters,
        peer_rate_limited_total: Arc::new(AtomicU64::new(0)),
        route_rate_limited_total: Arc::new(AtomicU64::new(0)),
        routes_admission_rejected_total: Arc::new(AtomicU64::new(0)),
        health_state: crate::health::HealthState::Online,
        bootstrap_configured: !config.bootstrap.is_empty(),
        bootstrap_peers,
        bootstrap_has_bare_addr,
        write_timing,
        discovery: settings,
        gate: ReachabilityGate::default(),
        announcing: false,
        upnp,
        upnp_warned: false,
        kad_mode,
        listen_failures,
        blob,
        blob_tx,
        blob_rx,
        blob_slots: BlobSlots::default(),
        blob_route_buckets: HashMap::new(),
        dead_peers: DeadPeerReaper::new(config.dead_peer),
    };
    let task = tokio::spawn(relay.run(shutdown_rx));
    let addresses = ready_rx.await?;

    let handle = RelayHandle {
        peer_id,
        addresses,
        connected,
        dropped_triggers,
        channels: RelayChannels { commands: command_tx },
        scheduler: SchedulerDriverHandle::new(stats_tx),
        shutdown: Some(shutdown_tx),
        task,
    };
    // spawn_driver consumes our trigger_tx: afterwards only the Relay's
    // scheduler_tx and the driver's internal clones keep the channel open,
    // so relay-task end closes the channel and the driver exits.
    spawn_driver(
        handle.channels.clone(),
        config.scheduler.clone(),
        trigger_rx,
        trigger_tx,
        stats_rx,
    );

    Ok(handle)
}

struct RouteState {
    push_peers: HashSet<PeerId>,
    /// All live subscriber connections, push AND pull-only: these keep the
    /// route Active (M3.6.3 spec §3.2 invariant).
    live_subscribers: HashSet<PeerId>,
    /// Cached form of `!live_subscribers.is_empty()` — maintained only at
    /// the two transition points (subscribe/disconnect).
    status: crate::admin::RouteStatus,
    last_activity: std::time::Instant,
    /// M3.6.4 spec §2.3 step 3: route-level submit token bucket. `None`
    /// until the first submit passes the gate — M3.6.3's subscribe-only
    /// routes keep zero bucket cost.
    route_bucket: Option<crate::rate_limit::TokenBucket>,
}

/// Authenticated-peer state learned from `/ocn/handshake/1.0.0`.
#[derive(Debug, Clone, Copy)]
struct PeerSession {
    role: i32,
    range_sync: bool,
}

/// Map a handshake-recorded proto role number to a stable label for the
/// admin snapshot. Unknown values stay explicit instead of guessing.
fn role_label(session: &PeerSession) -> String {
    match NodeRole::try_from(session.role) {
        Ok(role) => format!("{role:?}").to_lowercase(),
        Err(_) => "unknown".to_string(),
    }
}

enum Origin {
    Client(ResponseChannel<Vec<u8>>),
    Gossip,
}

struct Persist {
    origin: Origin,
    validated: ValidatedEnvelope,
}

/// One outbound Range Sync page whose response is still expected.
struct PendingRangeSync {
    reply: oneshot::Sender<Result<RelayRangeSyncResponse, OcnError>>,
    peer: PeerId,
    route_id: [u8; 32],
    sync_id: Vec<u8>,
    /// M3.6.0 read-only instrumentation: the moment a request is issued;
    /// the per-page round trip is computed when the response/failure arrives.
    sent_at: std::time::Instant,
}

/// M3.6.4 route admission (spec §2.3 step 1, docs/03 §7): an already-known
/// route always admits (its ceiling was spent at creation); an unknown route
/// only admits while below `max_active_routes`. Single source of truth used
/// by both `on_submit` and `on_group`.
fn admits_route(routes_len: usize, max_active_routes: usize, known: bool) -> bool {
    known || routes_len < max_active_routes
}

/// M3.6.0 read-only instrumentation (docs/12 §2): range-sync per-page round
/// trip time -> a single JSON line. Pure function, hand-serialized; emitted
/// with target "ocn_metrics"; ocn-bench collect.rs pins its parsing on the
/// "t":"rs_page" tag.
fn rs_page_line(ms: u64) -> String {
    format!("{{\"t\":\"rs_page\",\"ms\":{ms}}}")
}

/// The persisted breakpoint stores a fixed 16-byte sync_id (docs/09 §2.3):
/// the requester-side driver derives exactly 16 bytes (counter ‖ sha256
/// prefix). The wire shape check only bounds sync_id at 64 bytes, so shorter
/// caller-provided ids are zero-padded and longer ones truncated instead of
/// panicking the relay task.
fn breakpoint_sync_id(sync_id: &[u8]) -> [u8; 16] {
    let mut out = [0u8; 16];
    let len = sync_id.len().min(16);
    out[..len].copy_from_slice(&sync_id[..len]);
    out
}

/// `(publish_to_gossipsub, push_to_subscribers)` after a successful insert.
/// Range Sync backfill is local-only: it is applied via
/// `StoreWriter::apply_page` on a separate completion channel, never
/// re-published to GossipSub and never pushed to clients
/// (docs/07 §5.4, §6.3, §8.3, §9 — `(false, false)` semantics preserved).
fn propagation_flags(origin: &Origin) -> (bool, bool) {
    match origin {
        Origin::Client(_) => (true, true),
        Origin::Gossip => (false, true),
    }
}

/// Bounds in-flight Range Sync RPCs so a slow responder cannot cause an
/// unbounded number of `spawn_blocking` SQLite reads (docs/07 §8.2, §11).
fn range_sync_admission<I>(in_flight_peers: I, peer: PeerId) -> Result<(), OcnError>
where
    I: IntoIterator<Item = PeerId>,
{
    let mut total = 0usize;
    let mut per_peer = 0usize;
    for in_flight in in_flight_peers {
        total += 1;
        if in_flight == peer {
            per_peer += 1;
        }
    }
    if total >= MAX_RANGE_SYNC_IN_FLIGHT || per_peer >= MAX_RANGE_SYNC_PER_PEER {
        return Err(OcnError::RelayOverloaded);
    }
    Ok(())
}

type Completion = (u64, Result<InsertOutcome, StoreError>);
type Retry = (String, Vec<u8>, u32);
type SyncCompletion = (ResponseChannel<Vec<u8>>, PeerId, Vec<u8>, Vec<u8>, crate::replay::SyncRequestFingerprint, crate::replay::SyncRequestFingerprint, Result<CacheSyncResponse, OcnError>);
type RangeSyncCompletion =
    (ResponseChannel<Vec<u8>>, PeerId, Vec<u8>, [u8; 32], Result<RelayRangeSyncResponse, OcnError>);
type HandshakeReply = oneshot::Sender<Result<HandshakeResponse, OcnError>>;

/// docs/15 §3.2 step 6: blob file operations in flight. A peer holds at
/// most four, the relay thirty-two; a slot goes back when the answer is sent.
#[derive(Default)]
struct BlobSlots {
    per_peer: HashMap<PeerId, usize>,
    relay_wide: usize,
}

const BLOB_SLOTS_PER_PEER: usize = 4;
const BLOB_SLOTS_RELAY_WIDE: usize = 32;

impl BlobSlots {
    /// Take a slot for one file operation; `false` answers 5007 right away.
    fn admit(&mut self, peer: &PeerId) -> bool {
        let held = self.per_peer.get(peer).copied().unwrap_or(0);
        if held >= BLOB_SLOTS_PER_PEER || self.relay_wide >= BLOB_SLOTS_RELAY_WIDE {
            return false;
        }
        self.per_peer.insert(*peer, held + 1);
        self.relay_wide += 1;
        true
    }

    /// One operation finished. Idempotent: an operation that never got a
    /// slot, or one whose peer was already forgotten, releases nothing.
    fn release(&mut self, peer: &PeerId) {
        let held = match self.per_peer.get(peer) {
            Some(held) => *held,
            None => return,
        };
        self.relay_wide = self.relay_wide.saturating_sub(1);
        if held == 1 {
            self.per_peer.remove(peer);
        } else {
            self.per_peer.insert(*peer, held - 1);
        }
    }

    /// The peer's connection is gone. Its operations still running will
    /// answer into a closed channel and release nothing (their slot is
    /// already back); one that lands after the peer reconnected and took a
    /// new slot frees that one — the count self-corrects on the next release.
    fn forget(&mut self, peer: &PeerId) {
        if let Some(held) = self.per_peer.remove(peer) {
            self.relay_wide = self.relay_wide.saturating_sub(held);
        }
    }

    /// Free slots relay-wide (the unit tests' view of the two caps).
    #[cfg(test)]
    fn free(&self) -> usize {
        BLOB_SLOTS_RELAY_WIDE - self.relay_wide
    }
}

/// docs/15 §3.3: a blob step finished on `spawn_blocking` — the channel to
/// answer on, the peer whose slot goes back, the encoded `BlobResponse`.
type BlobCompletion = (ResponseChannel<Vec<u8>>, PeerId, Vec<u8>);

/// One decoded blob request (spec §3.1).
enum BlobKind {
    Put(BlobPutRequest),
    Head(BlobHeadRequest),
    Get(BlobGetRequest),
}

/// The outer answer; the branch matches the request's (spec §3.1).
fn blob_answer(response: blob_response::Response) -> Vec<u8> {
    BlobResponse { response: Some(response) }.encode_to_vec()
}

fn put_refusal(err: ProtoError) -> Vec<u8> {
    blob_answer(blob_response::Response::Put(BlobPutResponse { error: Some(err), ..Default::default() }))
}

fn head_refusal(err: ProtoError) -> Vec<u8> {
    blob_answer(blob_response::Response::Head(BlobHeadResponse { error: Some(err), ..Default::default() }))
}

fn get_refusal(err: ProtoError) -> Vec<u8> {
    blob_answer(blob_response::Response::Get(BlobGetResponse { error: Some(err), ..Default::default() }))
}

/// A refusal in the branch the request came in.
fn blob_refusal(kind: &BlobKind, err: ProtoError) -> Vec<u8> {
    match kind {
        BlobKind::Put(_) => put_refusal(err),
        BlobKind::Head(_) => head_refusal(err),
        BlobKind::Get(_) => get_refusal(err),
    }
}

fn put_ok(outcome: PutOutcome) -> Vec<u8> {
    blob_answer(blob_response::Response::Put(BlobPutResponse {
        received: outcome.received,
        complete: outcome.complete,
        expires_at_ms: outcome.expires_at_ms,
        error: None,
    }))
}

fn head_ok(outcome: HeadOutcome) -> Vec<u8> {
    blob_answer(blob_response::Response::Head(BlobHeadResponse {
        found: outcome.found,
        complete: outcome.complete,
        cipher_size: outcome.cipher_size,
        chunk_size: outcome.chunk_size,
        chunk_count: outcome.chunk_count,
        missing: outcome.missing,
        expires_at_ms: outcome.expires_at_ms,
        error: None,
    }))
}

fn get_ok(chunk: Vec<u8>) -> Vec<u8> {
    blob_answer(blob_response::Response::Get(BlobGetResponse { chunk, error: None }))
}

struct Relay {
    swarm: Swarm<OcnBehaviour>,
    peer_id: PeerId,
    identity: DeviceIdentity,
    writer: StoreWriter,
    dedup: DedupCache,
    routes: HashMap<[u8; 32], RouteState>,
    listen_addrs: Vec<Multiaddr>,
    expect_listen: bool,
    advertisement: Option<RelayAdvertisement>,
    pending: HashMap<u64, Persist>,
    next_token: u64,
    completion_tx: mpsc::UnboundedSender<Completion>,
    completion_rx: mpsc::UnboundedReceiver<Completion>,
    sync_tx: mpsc::UnboundedSender<SyncCompletion>,
    sync_rx: mpsc::UnboundedReceiver<SyncCompletion>,
    store_path: PathBuf,
    current_watermark: u64,
    replay: SyncReplayCache,
    retry_tx: mpsc::UnboundedSender<Retry>,
    retry_rx: mpsc::UnboundedReceiver<Retry>,
    ready: Option<oneshot::Sender<Vec<Multiaddr>>>,
    connected: Arc<AtomicUsize>,
    /// W5 observational state: the set of currently connected peers
    /// (num_established==1 enters / ==0 leaves); used only for the conn_peers
    /// periodic line, never enters any control flow.
    connected_peers: std::collections::HashSet<PeerId>,
    redialer: Redialer,
    command_rx: mpsc::UnboundedReceiver<RelayCommand>,
    range_sync_tx: mpsc::UnboundedSender<RangeSyncCompletion>,
    range_sync_rx: mpsc::UnboundedReceiver<RangeSyncCompletion>,
    peers: HashMap<PeerId, PeerSession>,
    range_sessions: RangeSyncSessions,
    pending_handshakes: HashMap<request_response::OutboundRequestId, HandshakeReply>,
    pending_range_syncs: HashMap<request_response::OutboundRequestId, PendingRangeSync>,
    range_apply_tx: mpsc::UnboundedSender<([u8; 32], Vec<InsertOutcome>)>,
    range_apply_rx: mpsc::UnboundedReceiver<([u8; 32], Vec<InsertOutcome>)>,
    range_sync_in_flight: usize,
    sync_in_flight: usize,
    allowed_range_sync_peers: std::collections::HashSet<PeerId>,
    /// Anti-entropy trigger sender (M3.5.4). All forwards are try_send: the
    /// Swarm loop must never block on the scheduler.
    scheduler_tx: mpsc::Sender<SchedulerInput>,
    /// topic_hash string -> route_id, so gossipsub Subscribed events can be
    /// mapped back to the Route they belong to.
    topic_routes: HashMap<String, [u8; 32]>,
    /// Queue-full trigger drop counter shared with `RelayHandle`
    /// (`anti_entropy_stats` overlays it onto the driver's snapshot).
    dropped_triggers: Arc<AtomicU64>,
    /// W7b (M3.6.2): cumulative counters for the four intake sources
    /// (periodic-line snapshot, read-only instrumentation).
    intake: IntakeCounters,
    /// Task 3.3: uptime anchor for the admin snapshot.
    started: std::time::Instant,
    /// Task 3.3: last-seen remote address per connected peer (admin
    /// snapshot only; multiple connections per peer -> last one wins).
    peer_addrs: HashMap<PeerId, Multiaddr>,
    /// Task 3.3: ack sender for an admin-triggered shutdown, honored when
    /// the run loop breaks.
    shutdown_ack: Option<oneshot::Sender<()>>,
    /// M3.6.3 spec §3.4: Idle retention window before route expiry.
    route_idle_timeout: std::time::Duration,
    /// M3.6.3 spec §4: maintenance tick period.
    maintenance_tick_period: std::time::Duration,
    /// M3.6.3 spec §4: single-flight guard for the maintenance purge —
    /// swap-to-win; the spawned task clears it when the solo write finishes.
    purge_in_flight: Arc<AtomicBool>,
    /// M3.6.3 spec §5: event-loop-held ticket verification cache. `Clone`
    /// shares the moka cache and the hit/miss counters (Arc-backed).
    ticket_cache: crate::ticket_cache::TicketCache,
    /// M3.6.4 overload protection (spec §2): per-peer submit token buckets,
    /// created lazily on first submit and dropped on full disconnect.
    peer_buckets: HashMap<PeerId, crate::rate_limit::TokenBucket>,
    /// M3.6.4: the ResourceLimits this relay was spawned with (rate limits,
    /// quota caps, admission ceilings).
    limits: crate::node::ResourceLimits,
    /// M3.6.4: shared with the store's `EvictionCounters` (same Arc pair);
    /// the admin snapshot reads the totals it accumulates (Task 6).
    quota_counters: ocn_store::EvictionCounters,
    /// M3.6.4 §6 observability: gate rejection counters.
    peer_rate_limited_total: Arc<AtomicU64>,
    route_rate_limited_total: Arc<AtomicU64>,
    routes_admission_rejected_total: Arc<AtomicU64>,
    /// M3.6.5 spec §3: relay-evaluated health state (hysteresis memory).
    health_state: crate::health::HealthState,
    bootstrap_configured: bool,
    bootstrap_peers: std::collections::HashSet<PeerId>,
    bootstrap_has_bare_addr: bool,
    /// M3.6.5 spec §4.2: shared with the store writer thread.
    write_timing: ocn_store::WriteTiming,
    /// docs/13 Phase 1: role, external addresses and AutoNAT settings this
    /// relay was spawned with (read by Task 4's wiring).
    discovery: DiscoverySettings,
    /// docs/13 Phase 1: role, external addresses, AutoNAT knobs.
    gate: ReachabilityGate,
    /// Whether the DHT provider record is currently published.
    announcing: bool,
    /// docs/13 §9.4: the live UPnP mappings behind `upnp_status`.
    upnp: UpnpTracker,
    /// Whether the "UPnP found no gateway yet" warning was already logged.
    upnp_warned: bool,
    /// docs/13 §9.4: the Kademlia mode last applied. libp2p-kad 0.46 has no
    /// getter, so the relay keeps the label itself.
    kad_mode: &'static str,
    /// docs/13 §9.5: listen addresses that could not be bound.
    listen_failures: Vec<String>,
    /// docs/15 §3: `None` when blob is off — every blob request answers 5001.
    blob: Option<Arc<BlobStore>>,
    blob_tx: mpsc::UnboundedSender<BlobCompletion>,
    blob_rx: mpsc::UnboundedReceiver<BlobCompletion>,
    /// Spec §3.2 step 6: file operations in flight.
    blob_slots: BlobSlots,
    /// Spec §3.2 step 5: route token buckets for blob requests. Kept apart
    /// from the submit route buckets (ruling P5): blob never calls
    /// `ensure_joined`, so a blob flood cannot create a gossipsub
    /// subscription or a `RouteState`. The connection bucket is the same one
    /// the submit gate uses.
    blob_route_buckets: HashMap<[u8; 32], crate::rate_limit::TokenBucket>,
    /// Stability batch spec §4: watches the routing table's disconnected
    /// peers on the topology tick, counts the evictions.
    dead_peers: DeadPeerReaper,
}

impl Relay {
    async fn run(mut self, mut shutdown: oneshot::Receiver<()>) {
        self.maybe_ready();
        // W4/W5 periodic emission (5s): an independent tick; Delay prevents
        // backlog catch-up bursts.
        let mut topology_tick = tokio::time::interval(std::time::Duration::from_secs(5));
        topology_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // M3.6.3 maintenance loop (docs/03 §2.2 item 5, spec §4): route expiry
        // advance + SQLite TTL purge; Delay prevents backlog catch-up bursts.
        let mut maintenance_tick = tokio::time::interval(self.maintenance_tick_period);
        maintenance_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                event = self.swarm.select_next_some() => self.on_swarm_event(event),
                _ = topology_tick.tick() => {
                    self.emit_topology_metrics();
                    self.reap_dead_peers();
                    self.warn_if_upnp_silent();
                }
                _ = maintenance_tick.tick() => self.on_maintenance_tick(),
                Some((token, result)) = self.completion_rx.recv() => self.on_persisted(token, result),
                Some((channel, peer, sync_id, route_id, fingerprint, shape_fingerprint, result)) = self.sync_rx.recv() => self.on_sync_completed(channel, peer, sync_id, route_id, fingerprint, shape_fingerprint, result),
                Some(completion) = self.blob_rx.recv() => self.on_blob_completed(completion),
                Some((topic, data, attempt)) = self.retry_rx.recv() => self.publish(topic, data, attempt),
                Some(command) = self.command_rx.recv() => {
                    if self.on_command(command) {
                        break;
                    }
                }
                Some(completion) = self.range_sync_rx.recv() => self.on_range_sync_completed(completion),
                Some((route_id, outcomes)) = self.range_apply_rx.recv() => {
                    // Backfill advances our own watermark; never publishes or pushes
                    // (docs/07 §9). Receipts are not issued for backfill.
                    // An applied page is route activity per spec §3.3
                    // (submit/gossip/range-sync/anti-entropy pages all refresh
                    // last_activity): a replica-only relay fed by replication
                    // must not have its idle route expired out of the mesh.
                    self.touch_route_activity(route_id);
                    for outcome in outcomes {
                        if let InsertOutcome::Inserted { local_sequence } = outcome {
                            self.current_watermark = self.current_watermark.max(local_sequence);
                        }
                    }
                }
                Some(addr) = self.redialer.next_due() => {
                    tracing::info!("redialing bootstrap peer");
                    let _ = self.swarm.dial(addr);
                }
                _ = &mut shutdown => break,
            }
        }
        if let Some(tx) = self.shutdown_ack.take() {
            let _ = tx.send(());
        }
    }

    fn maybe_ready(&mut self) {
        if self.ready.is_none() || (self.expect_listen && self.listen_addrs.is_empty()) {
            return;
        }
        let addrs = self
            .listen_addrs
            .iter()
            .map(|addr| addr.clone().with(Protocol::P2p(self.peer_id)))
            .collect();
        if let Some(tx) = self.ready.take() {
            let _ = tx.send(addrs);
        }
    }

    /// W4+W5+W7a periodic emission (5s): pure reads — kbuckets occupancy,
    /// connected-peer snapshot, and mesh size. `behaviour_mut()` is only there
    /// to satisfy the `kad.kbuckets(&mut self)` signature (api-verification.md
    /// #8); no state is modified here.
    fn emit_topology_metrics(&mut self) {
        let buckets: Vec<usize> = self.swarm.behaviour_mut().kad.kbuckets()
            .map(|b| b.num_entries()).collect();
        let total: usize = buckets.iter().sum();
        let mut peers: Vec<String> = self.connected_peers.iter()
            .map(|p| p.to_string()).collect();
        peers.sort();
        tracing::info!(target: "ocn_metrics", "{}", kad_table_line(mono_ns(), total, &buckets));
        tracing::info!(target: "ocn_metrics", "{}", conn_peers_line(mono_ns(), &peers));
        // W7a: topic_routes (topic string -> route_id) carries the
        // subscription set; mesh member counts come from gossipsub's
        // read-only mesh_peers. Route prefixes are hex8 identifiers (same
        // 4-byte convention as fingerprint); sorting keeps output
        // deterministic (comparable across relays within the same window).
        let mut mesh: Vec<(String, usize)> = self.topic_routes.iter()
            .map(|(topic, route_id)| (
                hex::encode(&route_id[..4]),
                self.swarm.behaviour().gossipsub
                    .mesh_peers(&gossipsub::TopicHash::from_raw(topic.clone()))
                    .count(),
            ))
            .collect();
        mesh.sort();
        tracing::info!(target: "ocn_metrics", "{}", mesh_line(mono_ns(), &mesh));
        tracing::info!(target: "ocn_metrics", "{}", intake_line(mono_ns(), &self.intake));
    }

    /// Stability batch spec §4: the peers whose connection is gone are
    /// probed and, when they stay away, removed from the routing table and
    /// the local provider records. Everything is judged on this tick.
    fn reap_dead_peers(&mut self) {
        let now = Instant::now();
        let mut table = Vec::new();
        for bucket in self.swarm.behaviour_mut().kad.kbuckets() {
            for entry in bucket.iter() {
                table.push(*entry.node.key.preimage());
            }
        }
        let swarm = &mut self.swarm;
        let actions = self
            .dead_peers
            .scan(now, table, |peer| swarm.is_connected(peer));
        for action in actions {
            match action {
                Action::Probe(peer) => match self.swarm.dial(peer) {
                    // A dial already out for this peer is the probe.
                    Ok(()) | Err(libp2p::swarm::DialError::Aborted) => {}
                    Err(err) => {
                        tracing::debug!(peer = %peer, error = %err, "a probe dial could not start");
                        if let Some(away_for) = self.dead_peers.dial_failed(&peer, now) {
                            self.remove_dead_peer(&peer, away_for);
                        }
                    }
                },
                Action::Abort(peer) => {
                    let _ = self.swarm.disconnect_peer_id(peer);
                }
                Action::Evict { peer, away_for } => self.remove_dead_peer(&peer, away_for),
            }
        }
    }

    /// Spec §4 rule 7: out of the table, out of the provider records, counted, said.
    fn remove_dead_peer(&mut self, peer: &PeerId, away_for: Duration) {
        let kad = &mut self.swarm.behaviour_mut().kad;
        let in_table = kad.remove_peer(peer).is_some();
        // libp2p-kad 0.46's `remove_provider` returns nothing, so the record's
        // presence is read before the removal (spec §4 rule 7's boolean).
        let key = RecordKey::new(&RELAY_PROVIDER_KEY);
        let had_record = kad.store_mut().providers(&key).iter().any(|record| record.provider == *peer);
        if had_record {
            kad.store_mut().remove_provider(&key, peer);
        }
        tracing::info!(
            peer = %peer,
            away_secs = away_for.as_secs(),
            probes = self.dead_peers.probe_failures(),
            in_table,
            provider_record_removed = had_record,
            "a peer that stayed away was removed from the routing table"
        );
    }

    /// The routing table's size for the admin snapshot, counted like the topology metrics.
    fn kad_peer_count(&mut self) -> usize {
        self.swarm
            .behaviour_mut()
            .kad
            .kbuckets()
            .map(|bucket| bucket.num_entries())
            .sum()
    }

    fn on_swarm_event(&mut self, event: SwarmEvent<OcnBehaviourEvent>) {
        match event {
            SwarmEvent::NewListenAddr { address, .. } => {
                self.listen_addrs.push(address);
                self.refresh_advertisement();
                self.announce_provider();
                self.maybe_ready();
            }
            // docs/13 §9.4: a confirmed address left the swarm's external
            // address set (the UPnP mapping expired): the gate forgets it
            // and the announcement decision is recomputed. The matching
            // `OcnBehaviourEvent::Upnp(ExpiredExternalAddr)` goes through
            // `on_mapping_event`; the second visit is a no-op.
            // `SwarmEvent::ExternalAddrConfirmed` — the gateway's claim
            // that a mapping exists — is deliberately NOT handled: under
            // `role = auto` only an AutoNAT verdict lists the relay.
            SwarmEvent::ExternalAddrExpired { address } => {
                if self.gate.on_probe(Probe::Expired(address)) {
                    self.announce_provider();
                }
            }
            SwarmEvent::ConnectionEstablished { peer_id, num_established, endpoint, .. } => {
                if num_established.get() == 1 {
                    self.connected_peers.insert(peer_id); // W5 observational state
                    self.connected.fetch_add(1, Ordering::SeqCst);
                    self.forward_trigger(SchedulerInput::PeerConnected { peer: peer_id, now_ms: now_ms() });
                }
                self.peer_addrs.insert(peer_id, endpoint.get_remote_address().clone());
                self.redialer.on_connected(&peer_id);
            }
            SwarmEvent::ConnectionClosed { peer_id, num_established, .. } => {
                if num_established == 0 {
                    self.connected_peers.remove(&peer_id); // W5 observational state
                    self.peer_addrs.remove(&peer_id);
                    self.peers.remove(&peer_id);
                    // M3.6.4 spec §2: the peer is fully gone — its lazy peer
                    // bucket dies with the connection; a fresh dial starts
                    // with a fresh 1s burst.
                    self.peer_buckets.remove(&peer_id);
                    // docs/15 §3.2: the peer's blob slots go back with it.
                    self.blob_slots.forget(&peer_id);
                    self.connected.fetch_sub(1, Ordering::SeqCst);
                    self.redialer.on_disconnected(&peer_id);
                    self.forward_trigger(SchedulerInput::PeerDisconnected { peer: peer_id, now_ms: now_ms() });
                    // M3.6.3 spec §3.3: the peer left — drop it from every
                    // route it touched; routes losing their last live
                    // subscriber go Idle with the window starting now.
                    for state in self.routes.values_mut() {
                        state.push_peers.remove(&peer_id);
                        if state.live_subscribers.remove(&peer_id)
                            && state.live_subscribers.is_empty()
                        {
                            state.status = crate::admin::RouteStatus::Idle;
                            state.last_activity = std::time::Instant::now();
                        }
                    }
                }
            }
            SwarmEvent::OutgoingConnectionError { peer_id: Some(peer_id), .. } => {
                self.redialer.on_disconnected(&peer_id);
            }
            SwarmEvent::Behaviour(event) => self.on_behaviour(event),
            _ => {}
        }
    }

    fn on_behaviour(&mut self, event: OcnBehaviourEvent) {
        match event {
            OcnBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
                // W6 (M3.6.2): application-layer network formation from the
                // relay's viewpoint — the identify arrival line.
                tracing::info!(target: "ocn_metrics", "{}",
                    relay_hs_line(mono_ns(), &peer_id.to_string(), "identify"));
                for addr in info.listen_addrs {
                    self.swarm.behaviour_mut().kad.add_address(&peer_id, addr);
                }
                self.announce_provider();
            }
            // W6 (M3.6.2): kad record write event (RoutingUpdated = a table
            // update triggered by add_address or by a query result;
            // is_new distinguishes a new record from an addr refresh).
            // bucket = ilog2 of the distance, i.e. the k-bucket index (same
            // formula as libp2p-kad's BucketIndex::new).
            OcnBehaviourEvent::Kad(kad::Event::RoutingUpdated { peer, is_new_peer, bucket_range, .. }) => {
                let bucket = bucket_range.0.ilog2().unwrap_or(0);
                tracing::info!(target: "ocn_metrics", "{}",
                    kad_record_line(mono_ns(), &peer.to_string(), is_new_peer, bucket));
            }
            // docs/13 §4.1: one AutoNAT verdict for one address. (The Right
            // side is libp2p's uninhabited `Void`, so `Either::Left` is
            // irrefutable here; anything else falls through to `_ => {}`.)
            OcnBehaviourEvent::AutonatClient(Either::Left(event)) => {
                self.on_probe(event);
            }
            OcnBehaviourEvent::AutonatServer(Either::Left(event)) => {
                tracing::debug!(client = %event.client, tested = %event.tested_addr, ok = event.result.is_ok(), "answered an AutoNAT probe");
            }
            // docs/13 §9.4: libp2p-upnp's report. `Left` is the only
            // inhabited side (the Right is `Void`); anything else falls
            // through to `_ => {}`.
            OcnBehaviourEvent::Upnp(Either::Left(event)) => self.on_upnp_event(event),
            // docs/13 §9.2: a relay logs what mDNS sees and nothing more:
            // neighbours dial it, it never dials them.
            OcnBehaviourEvent::Mdns(Either::Left(event)) => {
                tracing::debug!(?event, "mDNS neighbour change (not dialled)");
            }
            OcnBehaviourEvent::Handshake(event) => self.on_handshake_event(event),
            OcnBehaviourEvent::Discovery(request_response::Event::Message {
                message: request_response::Message::Request { channel, .. },
                ..
            }) => self.on_discovery(channel),
            OcnBehaviourEvent::Group(request_response::Event::Message {
                message: request_response::Message::Request { request, channel, .. },
                peer,
                ..
            }) => self.on_group(peer, &request, channel),
            OcnBehaviourEvent::Message(request_response::Event::Message {
                peer,
                message: request_response::Message::Request { request, channel, .. },
                ..
            }) => {
                self.intake.record_submit(request.len()); // W7b
                self.on_submit(peer, &request, channel);
            }
            OcnBehaviourEvent::Blob(request_response::Event::Message {
                peer,
                message: request_response::Message::Request { request, channel, .. },
                ..
            }) => self.on_blob(peer, request, channel),
            OcnBehaviourEvent::Sync(request_response::Event::Message {
                peer,
                message: request_response::Message::Request { request, channel, .. },
                ..
            }) => {
                self.intake.record_ae(request.len()); // W7b
                self.on_sync(peer, &request, channel);
            }
            OcnBehaviourEvent::RangeSync(request_response::Event::Message {
                peer,
                message: request_response::Message::Request { request, channel, .. },
                ..
            }) => {
                self.intake.record_rs(request.len()); // W7b
                self.on_range_sync(peer, &request, channel);
            }
            OcnBehaviourEvent::RangeSync(request_response::Event::Message {
                peer,
                message: request_response::Message::Response { request_id, response },
                ..
            }) => {
                self.intake.record_rs(response.len()); // W7b
                self.on_range_sync_response(peer, request_id, response);
            }
            OcnBehaviourEvent::RangeSync(request_response::Event::OutboundFailure { request_id, .. }) => {
                if let Some(pending) = self.pending_range_syncs.remove(&request_id) {
                    tracing::info!(
                        target: "ocn_metrics",
                        "{}",
                        rs_page_line(pending.sent_at.elapsed().as_millis() as u64)
                    );
                    let _ = pending.reply.send(Err(OcnError::RelayUnavailable));
                }
            }
            OcnBehaviourEvent::Gossipsub(gossipsub::Event::Message {
                propagation_source,
                message_id,
                message,
            }) => {
                self.intake.record_gossip(message.data.len()); // W7b
                self.on_gossip(propagation_source, message_id, message.data);
            }
            // A remote peer subscribed to a topic we also joined: that peer is
            // a candidate source for anti-entropy on that route. Unknown
            // topics (we never joined them) are ignored. Unsubscribed is
            // deliberately ignored too: scheduler peer state self-expires
            // (docs/08 — no GRAFT/PRUNE reliance).
            OcnBehaviourEvent::Gossipsub(gossipsub::Event::Subscribed { peer_id, topic }) => {
                if let Some(route_id) = self.topic_routes.get(&topic.to_string()) {
                    self.forward_trigger(SchedulerInput::PeerSubscribed {
                        peer: peer_id,
                        route_id: *route_id,
                        now_ms: now_ms(),
                    });
                }
            }
            _ => {}
        }
    }

    fn refresh_advertisement(&mut self) {
        let role = self.discovery.role;
        let spec = AdvertisementSpec {
            // docs/13 §4.1: external_addresses when set, otherwise the
            // routable listen addresses plus the AutoNAT-confirmed ones.
            addresses: advertisement_addresses(
                role,
                &self.listen_addrs,
                &self.discovery.external_addresses,
                &self.gate,
            ),
            limits: RelayLimits {
                max_connections: 500,
                max_routes: 2000,
                max_message_size: MAX_ENVELOPE_BYTES,
                max_cache_bytes: MAX_CACHE_BYTES,
                default_ttl_seconds: 600,
            },
            reachability: advertisement_reachability(role, self.announcing),
            issued_at_ms: now_ms(),
            expires_at_ms: now_ms() + ADVERTISEMENT_TTL_MS,
        };
        self.advertisement = Some(sign_advertisement(&self.identity, &self.peer_id.to_bytes(), spec));
    }

    /// docs/13 §2 rule 1: the provider record is published only while the
    /// role and the probe verdicts allow it. A flip is logged and re-signs
    /// the advertisement (its reachability follows). While announced, every
    /// call re-issues a kad AddProvider query (`start_providing` has no
    /// TTL-refresh notion), which is what keeps the record alive in the DHT.
    fn announce_provider(&mut self) {
        let role = self.discovery.role;
        match announcement_decision(role, &self.gate, self.announcing) {
            Announcement::Start => {
                self.announcing = true;
                tracing::info!(role = role.as_str(), "announcing the relay to the DHT");
                self.refresh_advertisement();
            }
            Announcement::Stop => {
                self.announcing = false;
                self.swarm.behaviour_mut().kad.stop_providing(&RecordKey::new(&RELAY_PROVIDER_KEY));
                tracing::info!(role = role.as_str(), "withdrew the relay from the DHT: no address is confirmed reachable");
                self.refresh_advertisement();
            }
            Announcement::Keep => {}
        }
        self.sync_kad_mode();
        if self.announcing {
            let _ = self
                .swarm
                .behaviour_mut()
                .kad
                .start_providing(RecordKey::new(&RELAY_PROVIDER_KEY));
        }
    }

    /// docs/13 §9.4: `auto` is a DHT client while unlisted and a server
    /// while it announces. Called after every announcement flip; for the
    /// other roles the label never changes, so kad is left alone.
    fn sync_kad_mode(&mut self) {
        let mode = kad_mode_after(self.discovery.role, self.announcing);
        if self.kad_mode != kad_mode_label(mode) {
            tracing::info!(kad_mode = kad_mode_label(mode), "Kademlia mode changed");
            self.swarm.behaviour_mut().kad.set_mode(mode);
            self.kad_mode = kad_mode_label(mode);
        }
    }

    fn on_upnp_event(&mut self, event: ocn_net::upnp::Event) {
        let event = match event {
            ocn_net::upnp::Event::NewExternalAddr(addr) => MappingEvent::Mapped(addr),
            ocn_net::upnp::Event::ExpiredExternalAddr(addr) => MappingEvent::Expired(addr),
            ocn_net::upnp::Event::GatewayNotFound => MappingEvent::GatewayNotFound,
            ocn_net::upnp::Event::NonRoutableGateway => MappingEvent::NonRoutableGateway,
        };
        self.on_mapping_event(event);
    }

    /// docs/13 §9.4: one UPnP report. Every report moves `upnp_status`; a
    /// mapping restores a confirmation only for an address AutoNAT
    /// confirmed before, an expiry withdraws it (`ReachabilityGate`).
    fn on_mapping_event(&mut self, event: MappingEvent) {
        if matches!(event, MappingEvent::NonRoutableGateway) {
            tracing::warn!(
                "UPnP gateway is not on a public address (double NAT / CGNAT): its mappings are not reachable from the internet, so the relay lists itself only if AutoNAT confirms another address (a public IPv6 address needs no mapping)"
            );
        }
        if self.upnp.on_event(&event) {
            tracing::info!(
                upnp_status = self.upnp.status().as_str(),
                "UPnP status changed"
            );
        }
        let probe = match &event {
            MappingEvent::Mapped(addr) => {
                tracing::info!(address = %addr, "UPnP mapping established");
                Some(Probe::Remapped(addr.clone()))
            }
            MappingEvent::Expired(addr) => {
                tracing::info!(address = %addr, "UPnP mapping expired");
                Some(Probe::Expired(addr.clone()))
            }
            MappingEvent::GatewayNotFound | MappingEvent::NonRoutableGateway => None,
        };
        if let Some(probe) = probe {
            if self.gate.on_probe(probe) {
                tracing::info!(
                    nat_status = self.gate.status().as_str(),
                    role = self.discovery.role.as_str(),
                    "reachability verdict changed"
                );
                self.announce_provider();
            }
        }
    }

    /// docs/13 §9.4: libp2p-upnp emits nothing while the gateway stays
    /// silent; after a minute say so once instead of leaving
    /// `upnp_status = "searching"` unexplained.
    fn warn_if_upnp_silent(&mut self) {
        if upnp_silence_warning_due(self.upnp.status(), self.started.elapsed(), self.upnp_warned) {
            self.upnp_warned = true;
            tracing::warn!(
                "UPnP has had no live mapping for {}s: check that the router has UPnP enabled and accepts port mappings; the relay still lists itself once AutoNAT confirms an address (a public IPv6 address needs no mapping)",
                UPNP_SILENCE_WARN_AFTER.as_secs()
            );
        }
    }

    /// docs/13 §4.1: an AutoNAT verdict for one address. Under `role = auto`
    /// the verdict decides whether the relay is listed at all; under
    /// `role = public` it is a watchdog — a failed probe is a warning, the
    /// announcement stays.
    fn on_probe(&mut self, event: autonat_client::Event) {
        let addr = &event.tested_addr;
        match &event.result {
            Ok(()) => {
                tracing::info!(address = %addr, server = %event.server, "AutoNAT confirmed the address is reachable from the internet");
            }
            Err(error) if self.discovery.autonat_server() => {
                tracing::warn!(
                    address = %addr,
                    %error,
                    "AutoNAT probe failed: the address is not reachable from the internet; role = {} keeps announcing, check external_addresses / port forwarding",
                    self.discovery.role.as_str()
                );
            }
            Err(error) => {
                tracing::warn!(address = %addr, %error, "AutoNAT probe failed: the address is not reachable from the internet");
            }
        }
        let probe = if event.result.is_ok() {
            Probe::Confirmed(event.tested_addr.clone())
        } else {
            Probe::Failed(event.tested_addr.clone())
        };
        if self.gate.on_probe(probe) {
            tracing::info!(nat_status = self.gate.status().as_str(), role = self.discovery.role.as_str(), "reachability verdict changed");
            self.announce_provider();
        }
    }

    fn on_handshake_event(&mut self, event: request_response::Event<Vec<u8>, Vec<u8>>) {
        match event {
            request_response::Event::Message {
                peer,
                message: request_response::Message::Request { request, channel, .. },
                ..
            } => self.on_handshake(peer, &request, channel),
            request_response::Event::Message {
                peer,
                message: request_response::Message::Response { request_id, response },
                ..
            } => {
                let decoded = HandshakeResponse::decode(response.as_slice()).ok();
                if let Some(ref handshake) = decoded {
                    if handshake.accepted {
                        self.record_peer_session(peer, handshake.role, &handshake.common_features);
                    }
                }
                if let Some(reply) = self.pending_handshakes.remove(&request_id) {
                    let _ = reply.send(decoded.ok_or(OcnError::InvalidFormat));
                }
            }
            request_response::Event::OutboundFailure { request_id, .. } => {
                if let Some(reply) = self.pending_handshakes.remove(&request_id) {
                    let _ = reply.send(Err(OcnError::RelayUnavailable));
                }
            }
            _ => {}
        }
    }

    fn record_peer_session(&mut self, peer: PeerId, role: i32, features: &[String]) {
        self.peers.insert(
            peer,
            PeerSession {
                role,
                range_sync: features.iter().any(|feature| feature == RANGE_SYNC_FEATURE),
            },
        );
    }

    /// Returns true when the relay loop should stop (admin shutdown).
    fn on_command(&mut self, command: RelayCommand) -> bool {
        match command {
            RelayCommand::Handshake { peer, reply } => {
                let request = HandshakeRequest {
                    version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
                    peer_id: self.peer_id.to_bytes(),
                    role: NodeRole::Relay as i32,
                    supported_features: vec![
                        SYNC_WATERMARK_FEATURE.into(),
                        RANGE_SYNC_FEATURE.into(),
                        "ocn.r2.v1".into(),
                    ],
                    max_message_size: MAX_ENVELOPE_BYTES,
                    nonce: now_ms().to_be_bytes().to_vec(),
                    timestamp_ms: now_ms(),
                };
                let id = self
                    .swarm
                    .behaviour_mut()
                    .handshake
                    .send_request(&peer, request.encode_to_vec());
                self.pending_handshakes.insert(id, reply);
                false
            }
            RelayCommand::RangeSync { peer, request, reply } => {
                // Only shape checks apply to the requester: H/cursor validity is
                // defined in the *responder's* sequence space (docs/07 §5.2).
                // Local shape errors are reported in the same `response.error`
                // form as responder errors, so callers always inspect one place.
                if let Err(error) = validate_range_sync_request_shape(&request) {
                    let response = RelayRangeSyncResponse {
                        error: Some(proto_error(error)),
                        sync_id: request.sync_id.clone(),
                        ..Default::default()
                    };
                    let _ = reply.send(Ok(response));
                    return false;
                }
                if let Err(error) = range_sync_admission(
                    self.pending_range_syncs.values().map(|pending| pending.peer),
                    peer,
                ) {
                    let response = RelayRangeSyncResponse {
                        error: Some(proto_error(error)),
                        sync_id: request.sync_id.clone(),
                        ..Default::default()
                    };
                    let _ = reply.send(Ok(response));
                    return false;
                }
                let route_id: [u8; 32] = request
                    .route_id
                    .as_slice()
                    .try_into()
                    .expect("shape validation fixed the length");
                let sync_id = request.sync_id.clone();
                let id = self
                    .swarm
                    .behaviour_mut()
                    .range_sync
                    .send_request(&peer, request.encode_to_vec());
                self.pending_range_syncs.insert(
                    id,
                    PendingRangeSync { reply, peer, route_id, sync_id, sent_at: std::time::Instant::now() },
                );
                false
            }
            RelayCommand::LoadBreakpoints { reply } => {
                // Read-only: opens the RelayStore on an independent connection
                // (WAL-safe for concurrent reads, does not occupy the writer).
                let store_path = self.store_path.clone();
                tokio::task::spawn_blocking(move || {
                    let result = RelayStore::open_readonly(&store_path)
                        .map_err(|_| OcnError::RelayUnavailable)
                        .and_then(|store| store
                            .load_range_sync_breakpoints(now_ms())
                            .map_err(|_| OcnError::RelayUnavailable));
                    let _ = reply.send(result);
                });
                false
            }
            RelayCommand::ExpireBreakpoints { reply } => {
                // Write path: runs through the StoreWriter single writer (docs/09 §2.3).
                let writer = self.writer.clone();
                tokio::task::spawn_blocking(move || {
                    let result = writer
                        .run_breakpoint_op(BreakpointOp::Expire { now_ms: now_ms() })
                        .map_err(|_| OcnError::RelayUnavailable);
                    let _ = reply.send(result);
                });
                false
            }
            RelayCommand::DeletePeerBreakpoints { peer, reply } => {
                // Write path: runs through the StoreWriter single writer (docs/09 §2.3).
                let writer = self.writer.clone();
                tokio::task::spawn_blocking(move || {
                    let result = writer
                        .run_breakpoint_op(BreakpointOp::DeletePeer { peer_id: peer.to_bytes() })
                        .map_err(|_| OcnError::RelayUnavailable);
                    let _ = reply.send(result);
                });
                false
            }
            RelayCommand::Snapshot { reply } => {
                // M3.6.5 spec §3.3: snapshot builds re-evaluate, so /health
                // reflects the current signals without waiting for a tick.
                self.refresh_health_state();
                let mut peers: Vec<crate::admin::PeerBrief> = self
                    .connected_peers
                    .iter()
                    .map(|p| crate::admin::PeerBrief {
                        peer_id: p.to_string(),
                        role: self
                            .peers
                            .get(p)
                            .map(role_label)
                            .unwrap_or_else(|| "unknown".to_string()),
                        addr: self.peer_addrs.get(p).map(|a| a.to_string()),
                    })
                    .collect();
                peers.sort_by(|a, b| a.peer_id.cmp(&b.peer_id));
                let mut routes: Vec<crate::admin::RouteBrief> = self
                    .routes
                    .iter()
                    .map(|(id, state)| crate::admin::RouteBrief {
                        route: fingerprint(id),
                        subscribers: state.push_peers.len(),
                        status: state.status.as_str(),
                    })
                    .collect();
                routes.sort_by(|a, b| a.route.cmp(&b.route));
                let kad_peers = self.kad_peer_count();
                let snapshot = crate::admin::AdminSnapshot {
                    uptime_secs: self.started.elapsed().as_secs(),
                    watermark: self.current_watermark,
                    connected_peers: self.connected_peers.len(),
                    peers,
                    routes,
                    intake: crate::admin::IntakeSnapshot {
                        gossip_n: self.intake.gossip_n,
                        msg_n: self.intake.msg_n,
                        rs_n: self.intake.rs_n,
                        ae_n: self.intake.ae_n,
                        gossip_b: self.intake.gossip_b,
                        msg_b: self.intake.msg_b,
                        rs_b: self.intake.rs_b,
                        ae_b: self.intake.ae_b,
                    },
                    ticket_cache_hits: self.ticket_cache.hits(),
                    ticket_cache_misses: self.ticket_cache.misses(),
                    peer_rate_limited_total: self.peer_rate_limited_total.load(std::sync::atomic::Ordering::Relaxed),
                    route_rate_limited_total: self.route_rate_limited_total.load(std::sync::atomic::Ordering::Relaxed),
                    routes_admission_rejected_total: self.routes_admission_rejected_total.load(std::sync::atomic::Ordering::Relaxed),
                    quota_evicted_messages_total: self.quota_counters.messages.load(std::sync::atomic::Ordering::Relaxed),
                    quota_evicted_bytes_total: self.quota_counters.bytes.load(std::sync::atomic::Ordering::Relaxed),
                    // M3.6.5: health state + writer-thread latency + cache size.
                    health_state: self.health_state.as_str(),
                    sqlite_writes_total: self.write_timing.writes_total.load(Ordering::Relaxed),
                    sqlite_write_duration_ms_total: self.write_timing.duration_ms_total.load(Ordering::Relaxed),
                    sqlite_write_max_ms: self.write_timing.max_ms.load(Ordering::Relaxed),
                    cached_bytes: self.quota_counters.cached_bytes_total.load(Ordering::Relaxed),
                    // docs/13 Phase 1: reachability verdict + announcement state.
                    nat_status: self.gate.status().as_str(),
                    announcing: self.announcing,
                    advertised_addresses: advertisement_addresses(
                        self.discovery.role,
                        &self.listen_addrs,
                        &self.discovery.external_addresses,
                        &self.gate,
                    ),
                    listen_failures: self.listen_failures.clone(),
                    upnp_status: self.upnp.status().as_str(),
                    kad_mode: self.kad_mode,
                    kad_peers,
                    kad_evicted_peers_total: self.dead_peers.evicted_total(),
                    blob: self.blob.as_ref().map(|store| store.snapshot()).unwrap_or_default(),
                };
                let _ = reply.send(snapshot);
                false
            }
            RelayCommand::MappingEvent { event } => {
                self.on_mapping_event(event);
                false
            }
            RelayCommand::Shutdown { reply } => {
                self.shutdown_ack = Some(reply);
                true
            }
        }
    }

    fn on_handshake(&mut self, peer: PeerId, request: &[u8], channel: ResponseChannel<Vec<u8>>) {
        // W6 (M3.6.2): application-layer network formation from the relay's
        // viewpoint — the handshake request arrival line.
        tracing::info!(target: "ocn_metrics", "{}",
            relay_hs_line(mono_ns(), &peer.to_string(), "handshake"));
        let response = match HandshakeRequest::decode(request) {
            Ok(req) if req.peer_id != peer.to_bytes() => handshake_rejected(OcnError::InvalidPeerId),
            Ok(req) if req.version.map(|v| v.major) != Some(1) => {
                handshake_rejected(OcnError::VersionUnsupported)
            }
            Ok(req) => {
                let common_features: Vec<String> = req
                    .supported_features
                    .iter()
                    .filter(|feature| {
                        feature.as_str() == SYNC_WATERMARK_FEATURE
                            || feature.as_str() == RANGE_SYNC_FEATURE
                            || feature.as_str() == "ocn.r2.v1"
                    })
                    .cloned()
                    .collect();
                // An authenticated handshake request declares the caller's role.
                // Keep it as the connection-layer authorization state for Range Sync.
                self.record_peer_session(peer, req.role, &common_features);
                HandshakeResponse {
                    accepted: true,
                    selected_version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
                    peer_id: self.peer_id.to_bytes(),
                    role: NodeRole::Relay as i32,
                    common_features,
                    max_message_size: MAX_ENVELOPE_BYTES,
                    nonce: req.nonce,
                    error: None,
                }
            }
            Err(_) => handshake_rejected(OcnError::InvalidFormat),
        };
        let _ = self
            .swarm
            .behaviour_mut()
            .handshake
            .send_response(channel, response.encode_to_vec());
    }

    fn on_discovery(&mut self, channel: ResponseChannel<Vec<u8>>) {
        // Lazy re-sign (see `advertisement_stale`): the TTL is 30 minutes but
        // uptime is not — serve a fresh advertisement instead of the expired
        // startup one.
        if self
            .advertisement
            .as_ref()
            .is_some_and(|ad| advertisement_stale(ad, now_ms()))
        {
            self.refresh_advertisement();
        }
        let response = GetAdvertisementResponse {
            advertisement: self.advertisement.clone(),
            current_connected_peers: 0,
            current_active_routes: self.routes.len() as u32,
            error: self.advertisement.is_none().then(|| proto_error(OcnError::RelayNotReady)),
        };
        let _ = self
            .swarm
            .behaviour_mut()
            .discovery
            .send_response(channel, response.encode_to_vec());
    }

    fn on_group(&mut self, peer: PeerId, request: &[u8], channel: ResponseChannel<Vec<u8>>) {
        let response = match RouteSubscribeRequest::decode(request)
            .map_err(|_| OcnError::InvalidFormat)
            .and_then(|req| validate_subscription(&req, now_ms(), peer, &self.ticket_cache).map(|expires| (req, expires)))
        {
            Ok((req, expires)) => {
                let route_id: [u8; 32] = req.route_id.as_slice().try_into().expect("validated length");
                // M3.6.4 admission (spec §2.3 step 1): unknown routes above
                // the cap are refused at OCN_3002; existing routes always
                // admit (the ceiling was spent at creation).
                if !admits_route(
                    self.routes.len(),
                    self.limits.max_active_routes,
                    self.routes.contains_key(&route_id),
                ) {
                    self.routes_admission_rejected_total.fetch_add(1, Ordering::SeqCst);
                    tracing::warn!(peer = %peer, code = OcnError::RelayOverloaded.code(), "subscribe rejected: route admission");
                    RouteSubscribeResponse {
                        accepted: false,
                        route_id: Vec::new(),
                        subscription_expires_at_ms: 0,
                        current_max_local_sequence: 0,
                        error: Some(proto_error(OcnError::RelayOverloaded)),
                    }
                } else {
                self.ensure_joined(route_id);
                // M3.6.3 spec §3.3: a valid subscribe (push or pull-only)
                // makes this peer live; a live subscriber means Active.
                let state = self.routes.get_mut(&route_id).expect("ensure_joined inserted");
                if req.enable_realtime_push {
                    state.push_peers.insert(peer);
                }
                state.live_subscribers.insert(peer);
                state.status = crate::admin::RouteStatus::Active;
                state.last_activity = std::time::Instant::now();
                tracing::info!(peer = %peer, route = %fingerprint(&route_id), push = req.enable_realtime_push, "route subscribed");
                RouteSubscribeResponse {
                    accepted: true,
                    route_id: route_id.to_vec(),
                    subscription_expires_at_ms: expires,
                    current_max_local_sequence: self.current_watermark,
                    error: None,
                }
                }
            }
            Err(err) => RouteSubscribeResponse {
                accepted: false,
                route_id: Vec::new(),
                subscription_expires_at_ms: 0,
                current_max_local_sequence: 0,
                error: Some(proto_error(err)),
            },
        };
        let _ = self
            .swarm
            .behaviour_mut()
            .group
            .send_response(channel, response.encode_to_vec());
    }

    /// docs/15 §3.2. Everything cheap runs here — decode, parameters,
    /// ticket, rate limit, concurrency slot — and every refusal answers
    /// before anything is queued. The file step runs on `spawn_blocking` and
    /// answers through `blob_rx`, so the loop never waits on the disk.
    fn on_blob(&mut self, peer: PeerId, request: Vec<u8>, channel: ResponseChannel<Vec<u8>>) {
        let kind = match BlobRequest::decode(request.as_slice()).ok().and_then(|request| request.request) {
            Some(blob_request::Request::Put(put)) => BlobKind::Put(put),
            Some(blob_request::Request::Head(head)) => BlobKind::Head(head),
            Some(blob_request::Request::Get(get)) => BlobKind::Get(get),
            // Step 2: an empty oneof, or one this binary does not know, is
            // answered in the put branch (spec §3.1).
            _ => return self.send_blob(channel, put_refusal(proto_error(OcnError::InvalidFormat))),
        };
        let refused = |err: BlobError| blob_refusal(&kind, BlobFailure::from(err).proto());
        let rate_limited = || blob_refusal(&kind, proto_error(OcnError::RateLimited));
        // Step 1: blob is off on this relay.
        let Some(store) = self.blob.clone() else {
            return self.send_blob(channel, refused(BlobError::Disabled));
        };
        // Step 3: parameters.
        let (route_id, cipher_hash, epoch, ticket) = match &kind {
            BlobKind::Put(put) => (put.route_id.clone(), put.cipher_hash.clone(), put.epoch, put.ticket.clone()),
            BlobKind::Head(head) => (head.route_id.clone(), head.cipher_hash.clone(), head.epoch, head.ticket.clone()),
            BlobKind::Get(get) => (get.route_id.clone(), get.cipher_hash.clone(), get.epoch, get.ticket.clone()),
        };
        let (Ok(route_id), Ok(cipher_hash)) = (
            <[u8; 32]>::try_from(route_id.as_slice()),
            <[u8; 32]>::try_from(cipher_hash.as_slice()),
        ) else {
            tracing::warn!(peer = %peer, code = BlobError::InvalidRequest.code(), "blob rejected: route id or hash length");
            return self.send_blob(channel, refused(BlobError::InvalidRequest));
        };
        if let BlobKind::Put(put) = &kind {
            if let Err(err) = check_put_params(
                &cipher_hash,
                put.cipher_size,
                put.chunk_size,
                put.chunk_index,
                put.chunk_count,
                put.chunk.len(),
                store.max_file_bytes(),
            ) {
                tracing::warn!(peer = %peer, code = err.code(), "blob rejected: parameters");
                return self.send_blob(channel, refused(err));
            }
        }
        // Step 4: the door a submitted message passes too.
        if let Err(err) = self.blob_ticket(peer, &route_id, ticket, epoch) {
            store.count_rejected_auth();
            tracing::warn!(peer = %peer, code = err.code, "blob rejected: ticket");
            return self.send_blob(channel, blob_refusal(&kind, err));
        }
        // Step 5: the two buckets the submit gate uses — the connection's, and a route bucket.
        let now = Instant::now();
        let peer_rate = self.limits.peer_rate_limit_msg_per_sec;
        let peer_ok = self
            .peer_buckets
            .entry(peer)
            .or_insert_with(|| crate::rate_limit::TokenBucket::new(peer_rate))
            .can_take(now);
        if !peer_ok {
            self.peer_rate_limited_total.fetch_add(1, Ordering::SeqCst);
            tracing::warn!(peer = %peer, code = OcnError::RateLimited.code(), "blob rejected: peer rate limit");
            return self.send_blob(channel, rate_limited());
        }
        // Ruling P5: no `ensure_joined`. A route the relay already knows
        // spends its own bucket, exactly like a submitted message does; any
        // other route gets one in the blob map. Nothing removes those on
        // their own, so that map is cleared at the admission ceiling — a
        // bucket is only ever created for a route a ticket was verified for.
        let route_rate = self.limits.route_rate_limit_msg_per_sec;
        let route_ok = match self.routes.get_mut(&route_id) {
            Some(state) => state.route_bucket.get_or_insert_with(|| crate::rate_limit::TokenBucket::new(route_rate)).can_take(now),
            None => {
                if !self.blob_route_buckets.contains_key(&route_id) && self.blob_route_buckets.len() >= self.limits.max_active_routes {
                    self.blob_route_buckets.clear();
                }
                self.blob_route_buckets.entry(route_id).or_insert_with(|| crate::rate_limit::TokenBucket::new(route_rate)).can_take(now)
            }
        };
        if !route_ok {
            self.route_rate_limited_total.fetch_add(1, Ordering::SeqCst);
            tracing::warn!(peer = %peer, code = OcnError::RateLimited.code(), "blob rejected: route rate limit");
            return self.send_blob(channel, rate_limited());
        }
        self.peer_buckets.get_mut(&peer).expect("inserted above").take(now);
        match self.routes.get_mut(&route_id) {
            Some(state) => state.route_bucket.as_mut().expect("inserted above").take(now),
            None => self.blob_route_buckets.get_mut(&route_id).expect("inserted above").take(now),
        }
        // Step 6 (ruling P6): at most four file operations per peer, thirty-two
        // relay-wide. Head only reads the index, so it takes no slot and is
        // answered inline.
        let takes_slot = !matches!(kind, BlobKind::Head(_));
        if takes_slot && !self.blob_slots.admit(&peer) {
            tracing::warn!(peer = %peer, code = BlobError::Busy.code(), "blob rejected: concurrency cap");
            return self.send_blob(channel, refused(BlobError::Busy));
        }
        // Step 7 (the record's parameters) is the store's own check.
        let tx = self.blob_tx.clone();
        match kind {
            BlobKind::Put(put) => {
                tokio::task::spawn_blocking(move || {
                    let answer = match store.put(
                        now_ms(),
                        &route_id,
                        &cipher_hash,
                        put.cipher_size,
                        put.chunk_size,
                        put.chunk_index,
                        put.chunk_count,
                        &put.chunk,
                    ) {
                        Ok(outcome) => put_ok(outcome),
                        Err(err) => put_refusal(err.proto()),
                    };
                    let _ = tx.send((channel, peer, answer));
                });
            }
            BlobKind::Head(_) => {
                let answer = match store.head(now_ms(), &route_id, &cipher_hash) {
                    Ok(outcome) => head_ok(outcome),
                    Err(err) => head_refusal(err.proto()),
                };
                self.send_blob(channel, answer);
            }
            BlobKind::Get(get) => {
                tokio::task::spawn_blocking(move || {
                    let answer = match store.get(now_ms(), &route_id, &cipher_hash, get.chunk_index) {
                        Ok(chunk) => get_ok(chunk),
                        Err(err) => get_refusal(err.proto()),
                    };
                    let _ = tx.send((channel, peer, answer));
                });
            }
        }
    }

    /// Spec §3.2 step 4: the door a submitted message passes — the cached
    /// ticket check against this route and epoch, then the binding of the
    /// ticket's member to this connection.
    fn blob_ticket(
        &self,
        peer: PeerId,
        route_id: &[u8],
        ticket: Option<GroupAdmissionTicket>,
        epoch: u64,
    ) -> Result<(), ProtoError> {
        let ticket = ticket.as_ref().ok_or(OcnError::InvalidTicket).map_err(proto_error)?;
        let claims = verify_with_cache(&self.ticket_cache, ticket, now_ms(), route_id, epoch).map_err(proto_error)?;
        crate::pipeline::check_member_binding(&claims, Ingress::Client(peer)).map_err(proto_error)?;
        Ok(())
    }

    /// docs/15 §3.3: a Put or Get finished on `spawn_blocking` — the slot
    /// goes back and the answer is sent. A peer that went away meanwhile
    /// loses nothing: its response channel is simply closed.
    fn on_blob_completed(&mut self, completion: BlobCompletion) {
        let (channel, peer, answer) = completion;
        self.blob_slots.release(&peer);
        self.send_blob(channel, answer);
    }

    fn send_blob(&mut self, channel: ResponseChannel<Vec<u8>>, answer: Vec<u8>) {
        let _ = self.swarm.behaviour_mut().blob.send_response(channel, answer);
    }

    fn on_submit(&mut self, peer: PeerId, request: &[u8], channel: ResponseChannel<Vec<u8>>) {
        let envelope = match MessageSubmitRequest::decode(request)
            .ok()
            .and_then(|req| req.envelope)
        {
            Some(envelope) => envelope,
            None => return self.reply_submit(channel, Vec::new(), SubmitStatus::Rejected, None, Some(OcnError::InvalidFormat)),
        };

        match validate_envelope(&envelope, now_ms(), Ingress::Client(peer), &self.ticket_cache) {
            Err(err) => {
                tracing::warn!(peer = %peer, code = err.code(), "submit rejected");
                self.reply_submit(channel, envelope.message_id, SubmitStatus::Rejected, None, Some(err))
            }
            Ok(validated) => {
                if let Some(receipt_bytes) = self.dedup.get(&validated.message_id) {
                    let receipt = RelayReceipt::decode(receipt_bytes.as_slice()).ok();
                    let message_id = validated.message_id.to_vec();
                    return self.reply_submit(channel, message_id, SubmitStatus::Duplicate, receipt, None);
                }
                // M3.6.4 three-step gate (spec §2.3, exact order). Step 1:
                // admission + peer bucket — NO route creation, NO token
                // consumption, so a flood of 3006/3002 rejections never
                // grows the routes table.
                let now = std::time::Instant::now();
                if !admits_route(
                    self.routes.len(),
                    self.limits.max_active_routes,
                    self.routes.contains_key(&validated.route_id),
                ) {
                    self.routes_admission_rejected_total.fetch_add(1, Ordering::SeqCst);
                    tracing::warn!(peer = %peer, code = OcnError::RelayOverloaded.code(), "submit rejected: route admission");
                    return self.reply_submit(channel, validated.message_id.to_vec(), SubmitStatus::Rejected, None, Some(OcnError::RelayOverloaded));
                }
                // 4003 precheck (spec §3.3): a single message bigger than
                // either cap can never fit — reject before touching anything,
                // so the quota pass never has to reject a whole page later.
                let envelope_len = validated.encoded.len() as u64;
                if envelope_len > self.limits.max_route_bytes || envelope_len > self.limits.max_total_bytes {
                    tracing::warn!(peer = %peer, code = OcnError::CacheQuotaExceeded.code(), "submit rejected: quota");
                    return self.reply_submit(channel, validated.message_id.to_vec(), SubmitStatus::Rejected, None, Some(OcnError::CacheQuotaExceeded));
                }
                let peer_rate = self.limits.peer_rate_limit_msg_per_sec;
                let route_rate = self.limits.route_rate_limit_msg_per_sec;
                let peer_bucket = self
                    .peer_buckets
                    .entry(peer)
                    .or_insert_with(|| crate::rate_limit::TokenBucket::new(peer_rate));
                if !peer_bucket.can_take(now) {
                    self.peer_rate_limited_total.fetch_add(1, Ordering::SeqCst);
                    tracing::warn!(peer = %peer, code = OcnError::RateLimited.code(), "submit rejected: peer rate limit");
                    return self.reply_submit(channel, validated.message_id.to_vec(), SubmitStatus::Rejected, None, Some(OcnError::RateLimited));
                }
                // Step 2: safe to create the RouteState (and its route bucket).
                self.ensure_joined(validated.route_id);
                // Step 3: route bucket — can_take only; BOTH takes happen
                // together below (no half-decrement).
                let route_ok = {
                    let state = self.routes.get_mut(&validated.route_id).expect("ensure_joined inserted");
                    let route_bucket = state
                        .route_bucket
                        .get_or_insert_with(|| crate::rate_limit::TokenBucket::new(route_rate));
                    route_bucket.can_take(now)
                };
                if !route_ok {
                    self.route_rate_limited_total.fetch_add(1, Ordering::SeqCst);
                    tracing::warn!(peer = %peer, code = OcnError::RateLimited.code(), "submit rejected: route rate limit");
                    return self.reply_submit(channel, validated.message_id.to_vec(), SubmitStatus::Rejected, None, Some(OcnError::RateLimited));
                }
                // Both buckets passed — take together.
                self.peer_buckets.get_mut(&peer).expect("inserted above").take(now);
                self.routes
                    .get_mut(&validated.route_id)
                    .expect("inserted above")
                    .route_bucket
                    .as_mut()
                    .expect("inserted above")
                    .take(now);
                self.persist(Origin::Client(channel), validated);
            }
        }
    }

    fn on_sync(&mut self, peer: PeerId, encoded: &[u8], channel: ResponseChannel<Vec<u8>>) {
        let mut request = match CacheSyncRequest::decode(encoded) {
            Ok(request) => request,
            Err(_) => {
                let response = CacheSyncResponse { error: Some(proto_error(OcnError::InvalidFormat)), ..Default::default() };
                let _ = self.swarm.behaviour_mut().sync.send_response(channel, response.encode_to_vec());
                return;
            }
        };
        if request.high_watermark == 0 {
            request.high_watermark = self
                .replay
                .known_high_watermark(peer, &request.sync_id)
                .unwrap_or(self.current_watermark);
        }
        let fingerprint = SyncReplayCache::fingerprint(&request);
        let shape_fingerprint = SyncReplayCache::shape_fingerprint(&request);
        match self.replay.begin(peer, &request) {
            Ok(ReplayDecision::Replay(bytes)) => {
                let _ = self.swarm.behaviour_mut().sync.send_response(channel, bytes);
                return;
            }
            Ok(ReplayDecision::InProgress) => {
                let response = CacheSyncResponse { error: Some(proto_error(OcnError::RelayNotReady)), ..Default::default() };
                let _ = self.swarm.behaviour_mut().sync.send_response(channel, response.encode_to_vec());
                return;
            }
            Ok(ReplayDecision::New | ReplayDecision::Continue) => {}
            Err(error) => {
                let response = CacheSyncResponse { error: Some(proto_error(error)), ..Default::default() };
                let _ = self.swarm.behaviour_mut().sync.send_response(channel, response.encode_to_vec());
                return;
            }
        }

        if self.sync_in_flight >= MAX_SYNC_IN_FLIGHT {
            self.replay.abort(peer, &request.sync_id);
            let response = CacheSyncResponse {
                error: Some(proto_error(OcnError::RelayOverloaded)),
                ..Default::default()
            };
            let _ = self.swarm.behaviour_mut().sync.send_response(channel, response.encode_to_vec());
            return;
        }
        self.sync_in_flight += 1;

        let store_path = self.store_path.clone();
        let sync_tx = self.sync_tx.clone();
        let sync_id = request.sync_id.clone();
        let route_id = request.route_id.clone();
        // TicketCache clone shares the moka cache and counters (spec §5).
        let ticket_cache = self.ticket_cache.clone();
        tokio::task::spawn_blocking(move || {
            let result = (|| -> Result<CacheSyncResponse, OcnError> {
                let store = RelayStore::open_readonly(&store_path).map_err(|_| OcnError::RelayUnavailable)?;
                let current = store.current_high_watermark().map_err(|_| OcnError::RelayUnavailable)?;
                let validated = validate_sync_request(&request, peer, current, now_ms(), &ticket_cache)?;
                let page = store
                    .read_sync_page(
                        &validated.route_id,
                        validated.after_local_sequence,
                        validated.high_watermark,
                        validated.max_messages,
                        validated.max_bytes,
                        now_ms(),
                    )
                    .map_err(|_| OcnError::RelayUnavailable)?;
                let mut items = Vec::with_capacity(page.items.len());
                for item in page.items {
                    let envelope = MessageEnvelope::decode(item.envelope_bytes.as_slice())
                        .map_err(|_| OcnError::InvalidFormat)?;
                    items.push(ocn_proto::v1::CacheSyncItem {
                        envelope: Some(envelope),
                        local_sequence: item.local_sequence,
                    });
                }
                Ok(CacheSyncResponse {
                    items,
                    next_local_sequence: page.next_scan_sequence,
                    has_more: page.has_more,
                    cache_gap: page.cache_gap,
                    error: None,
                    high_watermark: page.high_watermark,
                    next_scan_sequence: page.next_scan_sequence,
                    gap_through_sequence: page.gap_through_sequence.unwrap_or(0),
                    sync_complete: page.sync_complete,
                    sync_id: request.sync_id.clone(),
                })
            })();
            let _ = sync_tx.send((channel, peer, sync_id, route_id, fingerprint, shape_fingerprint, result));
        });
    }

    fn on_sync_completed(
        &mut self,
        channel: ResponseChannel<Vec<u8>>,
        peer: PeerId,
        sync_id: Vec<u8>,
        route_id: Vec<u8>,
        fingerprint: crate::replay::SyncRequestFingerprint,
        shape_fingerprint: crate::replay::SyncRequestFingerprint,
        result: Result<CacheSyncResponse, OcnError>,
    ) {
        self.sync_in_flight = self.sync_in_flight.saturating_sub(1);
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                self.replay.abort(peer, &sync_id);
                CacheSyncResponse { error: Some(proto_error(error)), ..Default::default() }
            }
        };
        if response.error.is_none() {
            let response_bytes = response.encode_to_vec();
            self.replay.complete(
                peer,
                sync_id,
                route_id,
                response.high_watermark,
                response.next_scan_sequence,
                fingerprint,
                shape_fingerprint,
                response_bytes.clone(),
            );
            let _ = self.swarm.behaviour_mut().sync.send_response(channel, response_bytes);
        } else {
            let _ = self.swarm.behaviour_mut().sync.send_response(channel, response.encode_to_vec());
        }
    }

    /// Responder side of `/ocn/range-sync/1.0.0` (M3.5.3).
    /// Authorization and all protocol checks run on the swarm loop; only the
    /// SQLite page read is moved to `spawn_blocking`.
    fn on_range_sync(&mut self, peer: PeerId, encoded: &[u8], channel: ResponseChannel<Vec<u8>>) {
        let request = match RelayRangeSyncRequest::decode(encoded) {
            Ok(request) => request,
            Err(_) => {
                return self.send_range_sync_error(channel, OcnError::InvalidFormat, Vec::new());
            }
        };
        let sync_id = request.sync_id.clone();
        if self.range_sync_in_flight >= MAX_RANGE_SYNC_IN_FLIGHT {
            return self.send_range_sync_error(channel, OcnError::RelayOverloaded, sync_id);
        }
        let (validated, replay) = match self.prepare_range_sync(peer, &request) {
            Ok(pair) => pair,
            Err(error) => {
                tracing::warn!(peer = %peer, code = error.code(), "range sync rejected");
                return self.send_range_sync_error(channel, error, sync_id);
            }
        };
        if let RangeReplayDecision::Replay(bytes) = replay {
            // Exact replay: skip the SQLite read (docs/09 §3.2 cache-hit path).
            let _ = self.swarm.behaviour_mut().range_sync.send_response(channel, bytes);
            return;
        }
        if let RangeReplayDecision::InProgress = replay {
            return self.send_range_sync_error(channel, OcnError::RelayOverloaded, sync_id);
        }
        self.range_sync_in_flight += 1;
        let store_path = self.store_path.clone();
        let tx = self.range_sync_tx.clone();
        tokio::task::spawn_blocking(move || {
            let result = build_range_sync_response(&store_path, &request, &validated);
            let fingerprint = range_fingerprint(&request);
            let _ = tx.send((channel, peer, sync_id, fingerprint, result));
        });
    }

    fn prepare_range_sync(
        &mut self,
        peer: PeerId,
        request: &RelayRangeSyncRequest,
    ) -> Result<(ValidatedRangeSyncRequest, RangeReplayDecision), OcnError> {
        if !self.allowed_range_sync_peers.is_empty() && !self.allowed_range_sync_peers.contains(&peer) {
            return Err(OcnError::UnauthorizedRoute);
        }
        let session = self.peers.get(&peer);
        authorize_range_sync_peer(session.map(|state| state.role), session.is_some_and(|state| state.range_sync))?;
        let mut validated = validate_range_sync_request(request, self.current_watermark)?;
        // H=0 opens a new responder-local snapshot; later pages must reuse the
        // same H. Exact retries replay the cached page bytes (M3.5.5).
        let replay = self.range_sessions.begin(peer, request, validated.high_watermark)?;
        if matches!(replay, RangeReplayDecision::Proceed) {
            // A rescan after a cache miss must use the session-bound original
            // H: an H=0 retry resolves through validate to the responder's
            // *current* watermark, so the snapshot would drift.
            if let Some(session_h) = self.range_sessions.session_high_watermark(peer, &request.sync_id) {
                validated.high_watermark = session_h;
            }
        }
        Ok((validated, replay))
    }

    fn on_range_sync_completed(&mut self, completion: RangeSyncCompletion) {
        self.range_sync_in_flight = self.range_sync_in_flight.saturating_sub(1);
        let (channel, peer, sync_id, fingerprint, result) = completion;
        let encoded = match result {
            Ok(response) => {
                let encoded = response.encode_to_vec();
                self.range_sessions
                    .complete(peer, &sync_id, response.next_scan_sequence, fingerprint, encoded.clone());
                encoded
            }
            Err(error) => {
                self.range_sessions.abort(peer, &sync_id);
                RelayRangeSyncResponse {
                    error: Some(proto_error(error)),
                    sync_id,
                    ..Default::default()
                }
                .encode_to_vec()
            }
        };
        let _ = self
            .swarm
            .behaviour_mut()
            .range_sync
            .send_response(channel, encoded);
    }

    fn send_range_sync_error(&mut self, channel: ResponseChannel<Vec<u8>>, error: OcnError, sync_id: Vec<u8>) {
        let response = RelayRangeSyncResponse {
            error: Some(proto_error(error)),
            sync_id,
            ..Default::default()
        };
        let _ = self
            .swarm
            .behaviour_mut()
            .range_sync
            .send_response(channel, response.encode_to_vec());
    }

    /// Requester side of `/ocn/range-sync/1.0.0` (M3.5.3).
    /// Every returned Envelope goes through the full normal validation pipeline
    /// before StoreWriter; invalid ones are dropped without any write or
    /// propagation (docs/07 §3.2, §9).
    fn on_range_sync_response(
        &mut self,
        peer: PeerId,
        request_id: request_response::OutboundRequestId,
        bytes: Vec<u8>,
    ) {
        let Some(pending) = self.pending_range_syncs.remove(&request_id) else {
            return;
        };
        tracing::info!(
            target: "ocn_metrics",
            "{}",
            rs_page_line(pending.sent_at.elapsed().as_millis() as u64)
        );
        let response = match RelayRangeSyncResponse::decode(bytes.as_slice()) {
            Ok(response) => response,
            Err(_) => {
                let _ = pending.reply.send(Err(OcnError::InvalidFormat));
                return;
            }
        };
        if response.sync_id != pending.sync_id {
            let _ = pending.reply.send(Err(OcnError::InvalidFormat));
            return;
        }
        if response.error.is_some() {
            // A protocol-level rejection still carries the exact error code;
            // hand it back so the caller can decide to reset its snapshot.
            let _ = pending.reply.send(Ok(response));
            return;
        }

        let wire_bytes = response
            .missing_envelopes
            .iter()
            .fold(0u64, |sum, envelope| sum.saturating_add(envelope.encoded_len() as u64));
        if response.missing_envelopes.len() > MAX_SYNC_MESSAGES as usize
            || wire_bytes > u64::from(MAX_SYNC_BYTES)
        {
            let _ = pending.reply.send(Err(OcnError::SyncLimitExceeded));
            return;
        }

        let mut accepted = Vec::new();
        for envelope in &response.missing_envelopes {
            match validate_envelope(envelope, now_ms(), Ingress::Relay, &self.ticket_cache) {
                Ok(validated) if validated.route_id == pending.route_id => accepted.push(validated),
                Ok(_) => tracing::warn!(peer = %peer, "range sync envelope route mismatch rejected"),
                Err(error) => {
                    tracing::warn!(peer = %peer, code = error.code(), "range sync envelope rejected");
                }
            }
        }

        // M3.5.5: the whole page + the requester-side breakpoint advance in
        // ONE SQLite transaction (docs/09 §2.2). A failed transaction returns
        // OCN_3004 and the caller keeps its old breakpoint (docs/07 §10).
        // An empty accepted page (all duplicates/expired/invalid) is still a
        // successful page: no messages, breakpoint still advances.
        let breakpoint = RangeSyncBreakpoint {
            peer_id: pending.peer.to_bytes(),
            route_id: pending.route_id,
            sync_id: breakpoint_sync_id(&pending.sync_id),
            high_watermark: response.high_watermark,
            next_scan_sequence: response.next_scan_sequence,
            updated_at_ms: now_ms(),
        };
        let mut msgs = Vec::with_capacity(accepted.len());
        for validated in accepted {
            msgs.push(NewMessage {
                message_id: validated.message_id,
                route_id: validated.route_id,
                topic_id: topic_id_from_route(&validated.route_id),
                sender_peer_id: validated.body.sender_peer_id.clone(),
                epoch: validated.body.epoch,
                message_type: validated.body.message_type,
                envelope_bytes: validated.encoded.clone(),
                created_at_ms: validated.body.created_at_ms,
                received_at_ms: now_ms(),
                expires_at_ms: validated.expires_at_ms,
            });
        }
        let writer = self.writer.clone();
        let reply = pending.reply;
        let apply_tx = self.range_apply_tx.clone();
        let sync_complete = response.sync_complete;
        let applied_route = pending.route_id;
        tokio::task::spawn_blocking(move || {
            let result = writer.apply_page(msgs, breakpoint, sync_complete);
            match result {
                Ok(outcomes) => {
                    let _ = apply_tx.send((applied_route, outcomes));
                    let _ = reply.send(Ok(response));
                }
                Err(_) => {
                    // Any write failure: the whole page stays unacknowledged;
                    // the caller keeps the old breakpoint and retries.
                    let _ = reply.send(Err(OcnError::ReplicationFailed));
                }
            }
        });
    }

    fn on_gossip(&mut self, source: PeerId, message_id: gossipsub::MessageId, data: Vec<u8>) {
        let validated = MessageEnvelope::decode(data.as_slice())
            .map_err(|_| OcnError::InvalidFormat)
            .and_then(|env| validate_envelope(&env, now_ms(), Ingress::Relay, &self.ticket_cache));
        match validated {
            Err(_) => {
                let _ = self
                    .swarm
                    .behaviour_mut()
                    .gossipsub
                    .report_message_validation_result(&message_id, &source, MessageAcceptance::Reject);
            }
            Ok(validated) => {
                let _ = self
                    .swarm
                    .behaviour_mut()
                    .gossipsub
                    .report_message_validation_result(&message_id, &source, MessageAcceptance::Accept);
                if self.dedup.get(&validated.message_id).is_none() {
                    self.persist(Origin::Gossip, validated);
                }
            }
        }
    }

    /// Forward one anti-entropy trigger event (M3.5.4). Always try_send: a
    /// full scheduler queue only drops this event with a warning — the Swarm
    /// loop must never block. Queue-full drops are counted (docs/08 §2) in the
    /// Relay-side atomic surfaced through `anti_entropy_stats`.
    fn forward_trigger(&self, input: SchedulerInput) {
        try_forward_trigger(&self.scheduler_tx, &self.dropped_triggers, input);
    }

    fn ensure_joined(&mut self, route_id: [u8; 32]) {
        let topic = topic_id_from_route(&route_id);
        self.topic_routes.insert(topic.clone(), route_id);
        let _ = self.swarm.behaviour_mut().gossipsub.subscribe(&IdentTopic::new(topic));
        let existed = self.routes.contains_key(&route_id);
        self.routes.entry(route_id).or_insert_with(|| RouteState {
            push_peers: HashSet::new(),
            live_subscribers: HashSet::new(),
            status: crate::admin::RouteStatus::Idle,
            last_activity: std::time::Instant::now(),
            route_bucket: None,
        });
        self.forward_trigger(SchedulerInput::RoutePresent { route_id });
        if !existed {
            self.forward_trigger(SchedulerInput::RouteActive { route_id });
        }
    }

    /// M3.6.3 spec §3.3: any ingress message refreshes the route's activity
    /// clock. Never creates a route — only refreshes one that already exists.
    fn touch_route_activity(&mut self, route_id: [u8; 32]) {
        if let Some(state) = self.routes.get_mut(&route_id) {
            state.last_activity = std::time::Instant::now();
            if !state.live_subscribers.is_empty() {
                state.status = crate::admin::RouteStatus::Active;
            }
        }
    }

    fn persist(&mut self, origin: Origin, validated: ValidatedEnvelope) {
        self.touch_route_activity(validated.route_id);
        let token = self.next_token;
        self.next_token += 1;
        let message = NewMessage {
            message_id: validated.message_id,
            route_id: validated.route_id,
            topic_id: topic_id_from_route(&validated.route_id),
            sender_peer_id: validated.body.sender_peer_id.clone(),
            epoch: validated.body.epoch,
            message_type: validated.body.message_type,
            envelope_bytes: validated.encoded.clone(),
            created_at_ms: validated.body.created_at_ms,
            received_at_ms: now_ms(),
            expires_at_ms: validated.expires_at_ms,
        };
        self.pending.insert(token, Persist { origin, validated });

        let completion_tx = self.completion_tx.clone();
        if let Err(err) = self.writer.try_insert_with_callback(
            message,
            Box::new(move |result| {
                let _ = completion_tx.send((token, result));
            }),
        ) {
            let _ = self.completion_tx.send((token, Err(err)));
        }
    }

    fn on_persisted(&mut self, token: u64, result: Result<InsertOutcome, StoreError>) {
        let Some(Persist { origin, validated }) = self.pending.remove(&token) else {
            return;
        };
        let (publish, push) = propagation_flags(&origin);
        match (origin, result) {
            (Origin::Client(channel), Ok(InsertOutcome::Inserted { local_sequence })) => {
                self.current_watermark = self.current_watermark.max(local_sequence);
                tracing::info!(
                    msg = %fingerprint(&validated.message_id),
                    route = %fingerprint(&validated.route_id),
                    seq = local_sequence,
                    "message persisted"
                );
                let receipt = self.issue_receipt(&validated, local_sequence);
                self.dedup.insert(validated.message_id, receipt.encode_to_vec());
                self.reply_submit(
                    channel,
                    validated.message_id.to_vec(),
                    SubmitStatus::Accepted,
                    Some(receipt),
                    None,
                );
                if publish {
                    self.publish(topic_id_from_route(&validated.route_id), validated.encoded.clone(), 0);
                }
                if push {
                    self.push_to_subscribers(validated.route_id, &validated.encoded, local_sequence);
                }
            }
            (Origin::Client(channel), Ok(InsertOutcome::Duplicate { local_sequence })) => {
                let sequence = local_sequence.unwrap_or(UNKNOWN_SEQUENCE);
                tracing::debug!(msg = %fingerprint(&validated.message_id), seq = sequence, "duplicate submit");
                let receipt = self.issue_receipt(&validated, sequence);
                self.reply_submit(
                    channel,
                    validated.message_id.to_vec(),
                    SubmitStatus::Duplicate,
                    Some(receipt),
                    None,
                );
            }
            (Origin::Client(channel), Err(err)) => {
                tracing::error!(msg = %fingerprint(&validated.message_id), error = %err, "persist failed");
                self.reply_submit(
                channel,
                validated.message_id.to_vec(),
                SubmitStatus::Rejected,
                None,
                Some(OcnError::RelayUnavailable),
            );
            }
            (Origin::Gossip, Ok(InsertOutcome::Inserted { local_sequence })) => {
                self.current_watermark = self.current_watermark.max(local_sequence);
                if push {
                    self.push_to_subscribers(validated.route_id, &validated.encoded, local_sequence);
                }
            }
            (Origin::Gossip, _) => {}
        }
    }

    fn issue_receipt(&self, validated: &ValidatedEnvelope, local_sequence: u64) -> RelayReceipt {
        let body = RelayReceiptBody {
            message_id: validated.message_id.to_vec(),
            route_id: validated.route_id.to_vec(),
            relay_id: self.peer_id.to_bytes(),
            local_sequence,
            accepted_at_ms: now_ms(),
            expires_at_ms: validated.expires_at_ms,
        };
        sign_receipt(&self.identity, &body)
    }

    fn reply_submit(
        &mut self,
        channel: ResponseChannel<Vec<u8>>,
        message_id: Vec<u8>,
        status: SubmitStatus,
        receipt: Option<RelayReceipt>,
        error: Option<OcnError>,
    ) {
        let response = MessageSubmitResponse {
            message_id,
            status: status as i32,
            receipt,
            error: error.map(proto_error),
        };
        let _ = self
            .swarm
            .behaviour_mut()
            .message
            .send_response(channel, response.encode_to_vec());
    }

    fn publish(&mut self, topic: String, data: Vec<u8>, attempt: u32) {
        match self
            .swarm
            .behaviour_mut()
            .gossipsub
            .publish(IdentTopic::new(topic.clone()), data.clone())
        {
            Err(PublishError::InsufficientPeers) if attempt < PUBLISH_RETRY_LIMIT => {
                let retry_tx = self.retry_tx.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(PUBLISH_RETRY_DELAY).await;
                    let _ = retry_tx.send((topic, data, attempt + 1));
                });
            }
            Err(PublishError::MessageTooLarge) => tracing::warn!(
                topic,
                bytes = data.len(),
                limit = ocn_net::behaviour::GOSSIP_MAX_TRANSMIT_BYTES,
                "an envelope over the gossipsub limit was not published; the other relays get it by anti-entropy"
            ),
            _ => {}
        }
    }

    /// M3.6.5 spec §3.2: gather the current signals from in-memory state
    /// and shared atomics (no I/O).
    fn health_signals(&self) -> crate::health::HealthSignals {
        crate::health::HealthSignals {
            connected_peers: self.connected_peers.len(),
            active_routes: self.routes.len(),
            cached_bytes: self.quota_counters.cached_bytes_total.load(Ordering::Relaxed),
            bootstrap_configured: self.bootstrap_configured,
            any_bootstrap_reachable: crate::health::any_bootstrap_reachable(
                &self.connected_peers,
                &self.bootstrap_peers,
                self.bootstrap_has_bare_addr,
            ),
        }
    }

    fn refresh_health_state(&mut self) {
        self.health_state =
            crate::health::evaluate(self.health_state, &self.health_signals(), &self.limits);
    }

    /// M3.6.3 spec §4: one maintenance round. Route advancement is
    /// synchronous in-memory work (microseconds); the SQLite purge rides
    /// spawn_blocking behind a single-flight guard so the swarm loop never
    /// blocks on IO.
    fn on_maintenance_tick(&mut self) {
        self.advance_routes();
        if !self.purge_in_flight.swap(true, Ordering::SeqCst) {
            let writer = self.writer.clone();
            // docs/15 §3.6: the blob TTL and idle sweep rides the same tick.
            let blob = self.blob.clone();
            let guard = self.purge_in_flight.clone();
            tokio::task::spawn_blocking(move || {
                let purged = writer.purge_expired(now_ms()).unwrap_or(0);
                if purged > 0 {
                    tracing::debug!(purged, "maintenance ttl purge");
                }
                if let Some(blob) = blob {
                    blob.purge(now_ms());
                }
                guard.store(false, Ordering::SeqCst);
            });
        }
        // M3.6.5 spec §3.3: soft-signal re-evaluation; the 30s conversion
        // delay is acceptable (hard gates never consult this state).
        self.refresh_health_state();
    }

    /// M3.6.3 spec §3.3: Idle routes past the idle window are unsubscribed
    /// from gossipsub and dropped from memory. SQLite history is NOT deleted
    /// here — purge_expired owns that by each message's own TTL.
    fn advance_routes(&mut self) {
        let expired: Vec<[u8; 32]> = self
            .routes
            .iter()
            .filter(|(_, state)| {
                state.status == crate::admin::RouteStatus::Idle
                    && state.last_activity.elapsed() >= self.route_idle_timeout
            })
            .map(|(id, _)| *id)
            .collect();
        for route_id in expired {
            self.routes.remove(&route_id);
            let topic = topic_id_from_route(&route_id);
            self.topic_routes.remove(&topic);
            let _ = self
                .swarm
                .behaviour_mut()
                .gossipsub
                .unsubscribe(&IdentTopic::new(topic));
            self.forward_trigger(SchedulerInput::RouteExpired { route_id });
            tracing::debug!(route = %fingerprint(&route_id), "route expired, unsubscribed");
        }
    }

    fn push_to_subscribers(&mut self, route_id: [u8; 32], encoded: &[u8], local_sequence: u64) {
        let Some(state) = self.routes.get(&route_id) else {
            return;
        };
        let peers: Vec<PeerId> = state.push_peers.iter().copied().collect();
        if peers.is_empty() {
            return;
        }
        let Ok(envelope) = MessageEnvelope::decode(encoded) else {
            return;
        };
        let notify = MessagePushNotify {
            envelope: Some(envelope),
            relay_local_sequence: local_sequence,
        }
        .encode_to_vec();
        for peer in peers {
            self.swarm.behaviour_mut().push.send_request(&peer, notify.clone());
        }
    }
}

/// Blocking half of the responder path for `/ocn/range-sync/1.0.0`.
///
/// `prepare_range_sync` already fixed the snapshot H on the swarm loop, so the
/// page read here must use exactly that H. Store failures are mapped through
/// `map_store_error` instead of being collapsed into `RelayUnavailable`: the
/// requester needs 4004 vs 4006 to decide whether to re-open the snapshot.
fn build_range_sync_response(
    store_path: &Path,
    request: &RelayRangeSyncRequest,
    validated: &ValidatedRangeSyncRequest,
) -> Result<RelayRangeSyncResponse, OcnError> {
    let store = RelayStore::open_readonly(store_path).map_err(map_store_error)?;
    let page = store
        .read_range_sync_page(
            &validated.route_id,
            validated.window_start_ms,
            validated.window_end_ms,
            &validated.known_message_ids,
            validated.after_local_sequence,
            validated.high_watermark,
            validated.max_messages,
            validated.max_bytes,
            now_ms(),
        )
        .map_err(map_store_error)?;

    let mut missing_envelopes = Vec::with_capacity(page.items.len());
    let mut returned_bytes = 0u64;
    for item in &page.items {
        // Stored bytes are the canonical encoded Envelope; never re-encode a
        // decode/re-encode pair into the response (MessageID must stay exact).
        let envelope = MessageEnvelope::decode(item.envelope_bytes.as_slice())
            .map_err(|_| OcnError::InvalidFormat)?;
        returned_bytes = returned_bytes.saturating_add(item.envelope_bytes.len() as u64);
        missing_envelopes.push(envelope);
    }

    Ok(RelayRangeSyncResponse {
        missing_envelopes,
        has_more: page.has_more,
        error: None,
        high_watermark: page.high_watermark,
        next_scan_sequence: page.next_scan_sequence,
        gap_through_sequence: page.gap_through_sequence.unwrap_or(0),
        cache_gap: page.cache_gap,
        sync_complete: page.sync_complete,
        sync_id: request.sync_id.clone(),
        returned_messages: page.items.len() as u32,
        returned_bytes: u32::try_from(returned_bytes).unwrap_or(u32::MAX),
    })
}

fn handshake_rejected(err: OcnError) -> HandshakeResponse {
    HandshakeResponse {
        accepted: false,
        selected_version: None,
        peer_id: Vec::new(),
        role: NodeRole::Relay as i32,
        common_features: Vec::new(),
        max_message_size: 0,
        nonce: Vec::new(),
        error: Some(proto_error(err)),
    }
}

pub(crate) fn proto_error(err: OcnError) -> ProtoError {
    ProtoError {
        code: err.code(),
        message: err.to_string(),
        retryable: err.retryable(),
        retry_after_ms: 0,
        request_id: 0,
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the unix epoch")
        .as_millis() as u64
}

/// Cross-process monotonic clock (docs/12 §1.4), same implementation as
/// ocn-bench/ocn-client's mono_ns. Used only for instrumentation line ts_ns;
/// never enters any control flow.
fn mono_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut ts) }, 0);
    (ts.tv_sec as u64) * 1_000_000_000 + ts.tv_nsec as u64
}

/// W4: kad routing table periodic line — occupancy of each non-empty bucket
/// (farthest to nearest) + total size. Key order is fixed by hand (the bench
/// parser anchors on a leading `{"t":`); numeric fields need no escaping.
fn kad_record_line(ts_ns: u64, peer: &str, is_new: bool, bucket: u32) -> String {
    format!("{{\"t\":\"kad_record\",\"ts_ns\":{ts_ns},\"peer\":\"{peer}\",\"is_new\":{is_new},\"bucket\":{bucket}}}")
}

fn relay_hs_line(ts_ns: u64, peer: &str, kind: &str) -> String {
    format!("{{\"t\":\"relay_hs\",\"ts_ns\":{ts_ns},\"peer\":\"{peer}\",\"kind\":\"{kind}\"}}")
}

fn kad_table_line(ts_ns: u64, total: usize, buckets: &[usize]) -> String {
    let buckets = buckets.iter().map(|n| n.to_string()).collect::<Vec<_>>().join(",");
    format!("{{\"t\":\"kad_table\",\"ts_ns\":{ts_ns},\"total\":{total},\"buckets\":[{buckets}]}}")
}

/// W5: connected-peer list periodic line (sorting inside the function keeps
/// output deterministic — comparable across relays within the same window;
/// source of topology edges). Peer ids are base58 (no JSON-special
/// characters), so manual concatenation is safe.
fn conn_peers_line(ts_ns: u64, peers: &[String]) -> String {
    let mut sorted: Vec<&String> = peers.iter().collect();
    sorted.sort();
    let peers = sorted.into_iter().map(|p| format!("\"{p}\"")).collect::<Vec<_>>().join(",");
    format!("{{\"t\":\"conn_peers\",\"ts_ns\":{ts_ns},\"peers\":[{peers}]}}")
}

/// W7b (M3.6.2): cumulative counters for the four intake sources — gossipsub
/// propagation / client submit / range sync / anti-entropy sync. n = message
/// count, b = bytes; the values are cumulative snapshots; attribution rates
/// are computed on the bench side by differencing adjacent lines (the relay
/// only counts, it does not judge). Incremented via &mut inside a single task
/// loop, no locks.
#[derive(Default)]
struct IntakeCounters {
    gossip_n: u64,
    msg_n: u64,
    rs_n: u64,
    ae_n: u64,
    gossip_b: u64,
    msg_b: u64,
    rs_b: u64,
    ae_b: u64,
}

impl IntakeCounters {
    fn record_gossip(&mut self, bytes: usize) {
        self.gossip_n += 1;
        self.gossip_b += bytes as u64;
    }
    fn record_submit(&mut self, bytes: usize) {
        self.msg_n += 1;
        self.msg_b += bytes as u64;
    }
    fn record_rs(&mut self, bytes: usize) {
        self.rs_n += 1;
        self.rs_b += bytes as u64;
    }
    fn record_ae(&mut self, bytes: usize) {
        self.ae_n += 1;
        self.ae_b += bytes as u64;
    }
}

/// W7b: cumulative snapshot line for the four intake sources. Key order is
/// fixed by hand (the bench parser anchors on `{"t":`).
fn intake_line(ts_ns: u64, c: &IntakeCounters) -> String {
    format!("{{\"t\":\"intake\",\"ts_ns\":{ts_ns},\"gossip_n\":{},\"msg_n\":{},\"rs_n\":{},\"ae_n\":{},\"gossip_b\":{},\"msg_b\":{},\"rs_b\":{},\"ae_b\":{}}}",
        c.gossip_n, c.msg_n, c.rs_n, c.ae_n, c.gossip_b, c.msg_b, c.rs_b, c.ae_b)
}

/// W7a (M3.6.2): mesh size periodic line — route prefix (hex8) -> gossipsub
/// mesh member count. Direct observation of mesh rebuild cost (Table 6).
/// Sort routes before passing them in to keep output deterministic; empty
/// sets are still emitted (a fully empty mesh must be visible, same
/// convention as conn_peers). Route prefixes are hex (no JSON-special
/// characters), so manual concatenation is safe.
fn mesh_line(ts_ns: u64, routes: &[(String, usize)]) -> String {
    let items = routes.iter()
        .map(|(r, p)| format!("{{\"r\":\"{r}\",\"peers\":{p}}}"))
        .collect::<Vec<_>>()
        .join(",");
    format!("{{\"t\":\"mesh\",\"ts_ns\":{ts_ns},\"routes\":[{items}]}}")
}

/// Non-blocking forwarding on a bounded trigger channel (M3.5.4, docs/08 §2):
/// when the queue is full, drop the event and increment the `dropped` counter
/// — the Swarm loop is never blocked; drop behavior is identical to
/// pre-fix behavior.
fn try_forward_trigger(
    tx: &mpsc::Sender<SchedulerInput>,
    dropped: &AtomicU64,
    input: SchedulerInput,
) {
    if tx.try_send(input).is_err() {
        dropped.fetch_add(1, Ordering::SeqCst);
        tracing::warn!("anti-entropy trigger channel full, event dropped");
    }
}

/// Adds the Swarm-side trigger-drop counter to the driver snapshot (the
/// composition point of `anti_entropy_stats`; the pure state machine itself
/// never increments this field — it cannot see channel drops).
fn overlay_dropped_triggers(
    mut metrics: SchedulerMetrics,
    dropped: &AtomicU64,
) -> SchedulerMetrics {
    metrics.dropped_triggers = dropped.load(Ordering::SeqCst);
    metrics
}

#[cfg(test)]
impl RelayChannels {
    /// Test-only constructor: a command channel nobody answers (used by the
    /// scheduler_driver budget-leak tests).
    pub(crate) fn unanswered() -> Self {
        let (commands, _rx) = mpsc::unbounded_channel();
        Self { commands }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Well above the wall clock of the test runner, so seeded rows are never
    // treated as expired by `read_range_sync_page(..., now_ms())`.
    const TEST_NOW: u64 = 1_900_000_000_000;
    const ROUTE: [u8; 32] = [0x5a; 32];

    #[test]
    fn rs_page_line_shape() {
        // M3.6.0 read-only instrumentation (docs/12 §2): range-sync per-page
        // round trip time; the hand-built JSON is pinned by ocn-bench
        // collect.rs on the "t":"rs_page" tag.
        let line = rs_page_line(42);
        let parsed: serde_json::Value = serde_json::from_str(&line).expect("valid JSON");
        assert_eq!(parsed["t"], "rs_page");
        assert_eq!(parsed["ms"], 42);
    }

    fn seed(store_path: &Path, count: u64) -> Vec<Vec<u8>> {
        let mut store = RelayStore::open(store_path).unwrap();
        let mut encoded = Vec::new();
        let mut rows = Vec::new();
        for i in 1..=count as u8 {
            // build_range_sync_response only decodes stored bytes; it does not
            // validate signatures here (that is the requester's job).
            let bytes = MessageEnvelope {
                body_bytes: vec![i; 64],
                message_id: vec![i; 32],
                admission_ticket: None,
                signature: vec![i; 64],
            }
            .encode_to_vec();
            encoded.push(bytes.clone());
            rows.push(NewMessage {
                message_id: [i; 32],
                route_id: ROUTE,
                topic_id: "unit-test-route".into(),
                sender_peer_id: vec![i; 32],
                epoch: 1,
                message_type: 1,
                envelope_bytes: bytes,
                created_at_ms: TEST_NOW - 1_000,
                received_at_ms: TEST_NOW - 1_000,
                expires_at_ms: TEST_NOW + 600_000,
            });
        }
        let outcomes = store.insert_batch(&rows).unwrap();
        assert!(outcomes.iter().all(|o| matches!(o, InsertOutcome::Inserted { .. })));
        encoded
    }

    fn request(sync_id: &[u8]) -> RelayRangeSyncRequest {
        RelayRangeSyncRequest {
            route_id: ROUTE.to_vec(),
            window_start_ms: 0,
            window_end_ms: TEST_NOW + 1_000,
            known_message_ids: Vec::new(),
            after_local_sequence: 0,
            high_watermark: 0,
            max_messages: 100,
            max_bytes: MAX_SYNC_BYTES,
            sync_id: sync_id.to_vec(),
            want_summary: false,
        }
    }

    #[test]
    fn range_sync_response_fills_all_fields_and_paginates_without_skipping() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("responder.db");
        let encoded = seed(&path, 3);

        let mut first = request(b"page");
        first.max_messages = 2;
        let validated = validate_range_sync_request(&first, 3).unwrap();
        assert_eq!(validated.high_watermark, 3, "H=0 resolves to the responder's own snapshot");
        let page1 = build_range_sync_response(&path, &first, &validated).unwrap();
        assert_eq!(page1.missing_envelopes.len(), 2);
        assert_eq!(page1.returned_messages, 2);
        assert_eq!(page1.returned_bytes as u64, (encoded[0].len() + encoded[1].len()) as u64);
        assert_eq!(page1.high_watermark, 3);
        assert_eq!(page1.next_scan_sequence, 2);
        assert!(page1.has_more);
        assert!(!page1.sync_complete);
        assert_eq!(page1.sync_id, b"page");

        // The row that triggered the page limit must be the first row of page 2.
        let mut second = request(b"page");
        second.max_messages = 2;
        second.high_watermark = page1.high_watermark;
        second.after_local_sequence = page1.next_scan_sequence;
        let validated = validate_range_sync_request(&second, 3).unwrap();
        let page2 = build_range_sync_response(&path, &second, &validated).unwrap();
        assert_eq!(page2.missing_envelopes.len(), 1);
        assert_eq!(page2.missing_envelopes[0].message_id, vec![3u8; 32]);
        assert_eq!(page2.returned_bytes as usize, encoded[2].len());
        assert_eq!(page2.next_scan_sequence, 3);
        assert!(!page2.has_more);
        assert!(page2.sync_complete);
    }

    #[test]
    fn range_sync_response_maps_store_errors_to_4004_and_4006() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("responder.db");
        seed(&path, 3);

        // StoreError::SyncLimitExceeded from a single message that cannot fit.
        let mut tiny = request(b"tiny");
        tiny.max_bytes = 16;
        let validated = validate_range_sync_request(&tiny, 3).unwrap();
        assert_eq!(build_range_sync_response(&path, &tiny, &validated).unwrap_err().code(), 4006);

        // StoreError::InvalidCursor must not be collapsed into 3001.
        let base = request(b"cursor");
        let mut validated = validate_range_sync_request(&base, 3).unwrap();
        validated.window_start_ms = validated.window_end_ms + 1;
        assert_eq!(build_range_sync_response(&path, &base, &validated).unwrap_err().code(), 4004);
    }

    #[test]
    fn range_sync_response_filters_known_message_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("responder.db");
        seed(&path, 3);
        let mut req = request(b"known");
        req.known_message_ids = vec![vec![1u8; 32], vec![1u8; 32]];
        let validated = validate_range_sync_request(&req, 3).unwrap();
        let response = build_range_sync_response(&path, &req, &validated).unwrap();
        assert_eq!(response.returned_messages, 2);
        assert_eq!(response.missing_envelopes[0].message_id, vec![2u8; 32]);
        assert!(response.sync_complete);
    }

    #[test]
    fn range_sync_backfill_never_gossips_or_pushes() {
        assert_eq!(propagation_flags(&Origin::Gossip), (false, true));
    }

    #[test]
    fn range_sync_admission_bounds_global_and_per_peer_concurrency() {
        let peer = PeerId::random();
        let other = PeerId::random();
        assert_eq!(range_sync_admission([], peer), Ok(()));
        assert_eq!(range_sync_admission([peer], peer), Ok(()));
        assert_eq!(range_sync_admission([peer, peer], peer), Err(OcnError::RelayOverloaded));
        // Other peers do not consume this peer's per-peer budget...
        assert_eq!(range_sync_admission([other, other], peer), Ok(()));
        // ...but they do consume the global budget.
        let saturated: Vec<PeerId> = (0..MAX_RANGE_SYNC_IN_FLIGHT).map(|_| PeerId::random()).collect();
        assert_eq!(range_sync_admission(saturated, peer), Err(OcnError::RelayOverloaded));
    }

    //
    // M3.6.4: route admission predicate (spec §2.3 step 1)
    //

    #[test]
    fn admits_route_rejects_unknown_routes_at_the_cap() {
        // Directly exercise the extracted predicate: an existing route always
        // admits; below the cap an unknown route admits; at the cap it
        // rejects (OCN_3002).
        assert!(admits_route(3, 5, true), "existing route always admits");
        assert!(admits_route(4, 5, false), "below cap admits");
        assert!(!admits_route(5, 5, false), "at cap, unknown route rejects");
    }

    //
    // M3.5.4.1 Task B: trigger drop counting (docs/08 §2 "drop and count")
    //

    fn tick(now_ms: u64) -> SchedulerInput {
        SchedulerInput::Tick { now_ms }
    }

    #[tokio::test]
    async fn trigger_forward_succeeding_send_does_not_count() {
        let (tx, _rx) = mpsc::channel(4);
        let dropped = AtomicU64::new(0);
        try_forward_trigger(&tx, &dropped, tick(1));
        try_forward_trigger(&tx, &dropped, tick(2));
        assert_eq!(dropped.load(Ordering::SeqCst), 0, "successful sends must not count");
    }

    #[tokio::test]
    async fn trigger_forward_full_channel_counts_each_drop() {
        let (tx, _rx) = mpsc::channel(1);
        let dropped = AtomicU64::new(0);
        try_forward_trigger(&tx, &dropped, tick(1)); // fill the capacity
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        for i in 0..5 {
            try_forward_trigger(&tx, &dropped, tick(2 + i));
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 5, "each dropped trigger counts exactly once");
    }

    #[tokio::test]
    async fn trigger_forward_concurrent_drops_have_no_data_race() {
        let (tx, _rx) = mpsc::channel(1);
        let dropped = Arc::new(AtomicU64::new(0));
        try_forward_trigger(&tx, &dropped, tick(1)); // fill the capacity
        let mut tasks = Vec::new();
        for t in 0..8 {
            let tx = tx.clone();
            let dropped = Arc::clone(&dropped);
            tasks.push(tokio::spawn(async move {
                for i in 0..25u64 {
                    try_forward_trigger(&tx, &dropped, tick(t * 100 + i));
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            8 * 25,
            "atomic counting is race-free under concurrent drops"
        );
    }

    #[test]
    fn stats_overlay_surfaces_dropped_trigger_count() {
        let dropped = AtomicU64::new(7);
        let metrics = overlay_dropped_triggers(SchedulerMetrics::default(), &dropped);
        assert_eq!(metrics.dropped_triggers, 7);
        let zero = overlay_dropped_triggers(SchedulerMetrics::default(), &AtomicU64::new(0));
        assert_eq!(zero.dropped_triggers, 0);
    }

    #[test]
    fn kad_table_line_schema() {
        let line = kad_table_line(3000, 84, &[3, 7, 20]);
        assert_eq!(line, "{\"t\":\"kad_table\",\"ts_ns\":3000,\"total\":84,\"buckets\":[3,7,20]}");
    }

    #[test]
    fn kad_record_line_schema() {
        let line = kad_record_line(1234, "12D3KooABC", true, 3);
        assert!(line.starts_with("{\"t\":\"kad_record\",\"ts_ns\":1234,"));
        assert!(line.contains("\"peer\":\"12D3KooABC\",\"is_new\":true,\"bucket\":3}"));
        // Parse round trip (schema-frozen convention): collect.rs consumes verbatim
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["t"], "kad_record");
    }

    #[test]
    fn relay_hs_line_schema() {
        let line = relay_hs_line(1234, "12D3KooABC", "identify");
        assert!(line.starts_with("{\"t\":\"relay_hs\",\"ts_ns\":1234,"));
        assert!(line.contains("\"peer\":\"12D3KooABC\",\"kind\":\"identify\"}"));
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["kind"], "identify");
    }

    #[test]
    fn conn_peers_line_schema_sorted_and_empty() {
        // Sorting keeps output deterministic (comparable across relays within
        // the same window); empty sets are still emitted (dropouts visible).
        let line = conn_peers_line(4000, &["12D3B".to_string(), "12D3A".to_string()]);
        assert_eq!(line, "{\"t\":\"conn_peers\",\"ts_ns\":4000,\"peers\":[\"12D3A\",\"12D3B\"]}");
        let empty = conn_peers_line(4001, &[]);
        assert_eq!(empty, "{\"t\":\"conn_peers\",\"ts_ns\":4001,\"peers\":[]}");
    }

    #[test]
    fn mesh_line_schema() {
        // W7a (M3.6.2): mesh size periodic line — route prefix hex8 -> mesh member count.
        let line = mesh_line(5000, &[("ab12cd34".to_string(), 3), ("9f8e7d6c".to_string(), 0)]);
        assert_eq!(line, "{\"t\":\"mesh\",\"ts_ns\":5000,\"routes\":[{\"r\":\"ab12cd34\",\"peers\":3},{\"r\":\"9f8e7d6c\",\"peers\":0}]}");
        let empty = mesh_line(5001, &[]);
        assert_eq!(empty, "{\"t\":\"mesh\",\"ts_ns\":5001,\"routes\":[]}");
        // Parse round trip (schema-frozen convention): collect.rs consumes verbatim
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["t"], "mesh");
        assert_eq!(v["routes"][0]["r"], "ab12cd34");
        assert_eq!(v["routes"][0]["peers"], 3);
    }

    #[test]
    fn intake_line_schema() {
        // W7b (M3.6.2): cumulative snapshot line for the four intake sources —
        // n = message count / b = bytes, cumulative values (rates are computed
        // on the bench side by differencing adjacent lines; the relay only
        // counts, it does not judge).
        let c = IntakeCounters { gossip_n: 3, msg_n: 5, rs_n: 7, ae_n: 1,
            gossip_b: 300, msg_b: 500, rs_b: 700, ae_b: 100 };
        let line = intake_line(6000, &c);
        assert_eq!(line, "{\"t\":\"intake\",\"ts_ns\":6000,\"gossip_n\":3,\"msg_n\":5,\"rs_n\":7,\"ae_n\":1,\"gossip_b\":300,\"msg_b\":500,\"rs_b\":700,\"ae_b\":100}");
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["t"], "intake");
        assert_eq!(v["ae_b"], 100);
    }

    #[test]
    fn intake_counters_increment_per_source() {
        // Review Focus #3 pin: each source gets its own +n/+bytes, no cross-talk.
        let mut c = IntakeCounters::default();
        c.record_gossip(120);
        c.record_gossip(80);
        c.record_submit(64);
        c.record_rs(1_000);
        c.record_ae(2_000);
        assert_eq!((c.gossip_n, c.gossip_b), (2, 200));
        assert_eq!((c.msg_n, c.msg_b), (1, 64));
        assert_eq!((c.rs_n, c.rs_b), (1, 1_000));
        assert_eq!((c.ae_n, c.ae_b), (1, 2_000));
    }

    #[test]
    fn relay_mono_ns_is_non_decreasing() {
        let a = mono_ns();
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(mono_ns() > a);
    }

    // Regression (acceptance 2026-11-23): a relay running longer than the
    // 30-minute advertisement TTL kept serving its startup-signed (expired)
    // advertisement, so every client's discover_relays silently dropped it —
    // connections were fine, the relay panel stayed empty. Serving must
    // re-sign anything expired or about to expire.
    fn adv_with_expiry(expires_at_ms: u64) -> RelayAdvertisement {
        use ocn_proto::v1::RelayAdvertisementBody;
        let body = RelayAdvertisementBody {
            expires_at_ms,
            ..Default::default()
        };
        RelayAdvertisement {
            body_bytes: body.encode_to_vec(),
            signature: Vec::new(),
        }
    }

    #[test]
    fn advertisement_stale_flags_expired_and_near_expiry() {
        const NOW: u64 = 1_900_000_000_000;
        assert!(
            advertisement_stale(&adv_with_expiry(NOW - 1), NOW),
            "expired advertisement must be stale"
        );
        assert!(
            advertisement_stale(&adv_with_expiry(NOW + 30_000), NOW),
            "advertisement inside the refresh margin must be stale"
        );
        assert!(
            !advertisement_stale(&adv_with_expiry(NOW + 600_000), NOW),
            "fresh advertisement must not be stale"
        );
    }

    #[test]
    fn advertisement_stale_flags_undecodable_body() {
        assert!(advertisement_stale(
            &RelayAdvertisement {
                body_bytes: vec![0xff, 0xff, 0xff],
                signature: Vec::new(),
            },
            0,
        ));
    }

    fn blob_peer(seed: u8) -> PeerId {
        PeerId::from(keypair_from_secret([seed; 32]).public())
    }

    /// Review Focus 1.
    #[test]
    fn a_disconnected_peer_gets_its_blob_slots_back() {
        let mut slots = BlobSlots::default();
        let peer = blob_peer(7);
        for _ in 0..BLOB_SLOTS_PER_PEER {
            assert!(slots.admit(&peer));
        }
        assert!(!slots.admit(&peer), "the fifth concurrent file operation waits");
        assert_eq!(slots.free(), BLOB_SLOTS_RELAY_WIDE - BLOB_SLOTS_PER_PEER);
        slots.forget(&peer);
        assert_eq!(slots.free(), BLOB_SLOTS_RELAY_WIDE, "a peer that went away holds nothing");
        assert!(slots.admit(&peer));
        slots.release(&peer);
        slots.release(&peer);
        assert_eq!(slots.free(), BLOB_SLOTS_RELAY_WIDE, "a release without a slot stays at zero");
    }

    #[test]
    fn the_relay_wide_blob_cap_counts_every_peer() {
        let mut slots = BlobSlots::default();
        for seed in 0..(BLOB_SLOTS_RELAY_WIDE / BLOB_SLOTS_PER_PEER) as u8 {
            let peer = blob_peer(seed + 1);
            for _ in 0..BLOB_SLOTS_PER_PEER {
                assert!(slots.admit(&peer), "peer {seed}");
            }
        }
        assert_eq!(slots.free(), 0);
        assert!(!slots.admit(&blob_peer(99)), "the relay as a whole is full");
        slots.release(&blob_peer(1));
        assert!(slots.admit(&blob_peer(99)), "one finished operation frees one slot");
    }
}
