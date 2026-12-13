use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::direct::{self, DIRECT_DIAL_POLL, DIRECT_DIAL_TIMEOUT, DirectInbound, DirectView};
use either::Either;
use ocn_net::mdns;
use futures::StreamExt;
use libp2p::kad::{self, GetProvidersOk, QueryId, QueryResult, RecordKey};
use libp2p::request_response::{self, OutboundRequestId};
use libp2p::swarm::SwarmEvent;
use libp2p::{identify, Multiaddr, PeerId, Swarm};
use ocn_core::relay::{verify_advertisement, verify_receipt};
use ocn_core::OcnError;
use ocn_net::behaviour::OcnBehaviourEvent;
use ocn_net::protocol::{RELAY_PROVIDER_KEY, SYNC_WATERMARK_FEATURE};
use ocn_net::swarm::{build_swarm, keypair_from_secret, multiaddr_without_peer, peer_id_from_multiaddr};
use ocn_net::{OcnBehaviour, Redialer};
use ocn_proto::v1::{
    CacheSyncRequest, CacheSyncResponse, GetAdvertisementRequest, GetAdvertisementResponse, HandshakeRequest, HandshakeResponse, MessageEnvelope,
    MessagePushAck, MessagePushNotify, MessageSubmitRequest, MessageSubmitResponse, NodeRole, ProtocolVersion,
    RouteSubscribeRequest, RouteSubscribeResponse, SubmitStatus,
};
use prost::Message;
use tokio::sync::{mpsc, oneshot};

/// How long find_providers waits for the kad query to finish before it
/// answers with the providers found so far (M3.6.2 §A2 fix: the backstop
/// when a kad query's `step.last` never arrives). A query visits every
/// peer near the key, and kad waits 10 s of its own for a peer that does
/// not answer (a LAN peer that went away) before it gives up on it; that
/// clock starts once the query reaches the peer, later than this one, so
/// this deadline fires while the query is still out. The live relays have
/// answered long before; with two of them in, the grace below ends the
/// search earlier still.
const FIND_PROVIDERS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Stability batch spec §3: how long one candidate gets to answer its
/// advertisement, dial included. The request-response timeout (10 s)
/// starts only once a connection is up, so a candidate whose dial hangs
/// held a discovery longer than that.
const DISCOVERY_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// What a relay search is for: the two relays a message is submitted to.
const ENOUGH_PROVIDERS: usize = 2;

/// How much longer the query may run once that many providers answered,
/// for a third to come in. A peer the query cannot reach holds the query
/// until the deadline above — a relay that went away and is still named
/// in the public relays' routing tables did so for every search
/// (acceptance 2026-12-06: a fresh app showed no relay for 10 s). The
/// grace ends the search long before that, with the relays it heard.
const ENOUGH_PROVIDERS_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

/// How often a search looks at what the query heard so far: the actor
/// fills the answer as peers answer, and only speaks when the query ends.
const FIND_PROVIDERS_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// What a provider search has so far. The actor fills it as peers answer;
/// the caller reads it while the query is out, and when it ends the
/// search before the query does.
#[derive(Debug, Default)]
struct ProviderSearch {
    id: Option<QueryId>,
    found: HashSet<PeerId>,
}

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("network request failed: {0}")]
    Network(String),
    #[error("malformed response from relay")]
    Malformed,
    #[error(transparent)]
    Protocol(#[from] OcnError),
    #[error("client actor stopped")]
    ActorStopped,
    #[error("need exactly two distinct relays for R2 submission")]
    InvalidRelaySet,
    #[error("only {0} relay(s) returned a valid receipt; R2 requires 2")]
    NotReplicated(usize),
    #[error("LAN discovery could not be started: {0}")]
    Mdns(String),
    #[error("the relay does not serve the blob protocol")]
    BlobUnsupported,
    /// LAN direct transfer could not start (spec 2026-12-12 §8).
    #[error("LAN direct transfer failed: {0}")]
    Direct(String),
    /// A peer-blob request was asked while LAN direct transfer is off.
    #[error("LAN direct transfer is off")]
    DirectDisabled,
}

pub struct ClientConfig {
    pub secret: [u8; 32],
    pub bootstrap: Vec<Multiaddr>,
    /// docs/13 §9.2: start with mDNS on. Off by default: binding the
    /// multicast group on every interface is something only the caller asks
    /// for (the desktop turns it on through `ClientHandle::set_mdns` instead).
    /// A mDNS that cannot be installed never fails the spawn: the node
    /// starts without it and the log says why.
    pub mdns: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayInfo {
    pub peer_id: PeerId,
    pub public_key: [u8; 32],
    /// docs/13 §9.2: met over mDNS on this node's LAN (a `lan` / `auto`
    /// relay), not through the DHT.
    pub lan: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct R2Outcome {
    pub message_id: [u8; 32],
    pub relay_ids: Vec<PeerId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Handshake,
    Discovery,
    Group,
    Message,
    Sync,
    Blob,
    PeerBlob,
}

type RpcReply = oneshot::Sender<Result<Vec<u8>, ClientError>>;

/// A provider search the actor is running: what it has found, and where
/// its answer goes when the query ends.
type ProviderQuery = (Arc<Mutex<ProviderSearch>>, oneshot::Sender<Vec<PeerId>>);

/// The providers of a search, and whether its kad query ended by itself.
/// `false`: the query was still out at the caller's deadline (peers that
/// do not answer hold it), so providers may be missing.
type ProviderAnswer = (Vec<PeerId>, bool);

enum Command {
    FindProviders { reply: oneshot::Sender<Vec<PeerId>>, search: Arc<Mutex<ProviderSearch>> },
    /// The caller stopped waiting: forget the search and finish its query.
    AbandonFindProviders { id: QueryId },
    IsConnected { peer: PeerId, reply: oneshot::Sender<bool> },
    Rpc { peer: PeerId, kind: Kind, payload: Vec<u8>, reply: RpcReply },
    SetMdns { enabled: bool, reply: oneshot::Sender<Result<(), ClientError>> },
    LanPeers { reply: oneshot::Sender<Vec<PeerId>> },
    SetDirect { enabled: bool, listen: Vec<Multiaddr>, reply: oneshot::Sender<Result<(), ClientError>> },
    DirectPeers { reply: oneshot::Sender<DirectView> },
    AddDirectPeer { peer: PeerId, addr: Multiaddr, reply: oneshot::Sender<Result<(), ClientError>> },
    PeerBlobRespond { id: u64, payload: Vec<u8>, reply: oneshot::Sender<Result<(), ClientError>> },
    DirectDial { peer: PeerId, reply: oneshot::Sender<Result<(), ClientError>> },
}

/// The command side of the client, without the push stream. It is
/// `Clone`, so a caller can hand one copy to a task of its own — a relay
/// search that must not hold up a loop — and keep asking with the other.
#[derive(Clone)]
pub struct ClientSender {
    peer_id: PeerId,
    cmd_tx: mpsc::UnboundedSender<Command>,
}

pub struct ClientHandle {
    sender: ClientSender,
    push_rx: mpsc::UnboundedReceiver<MessageEnvelope>,
    /// Bumped by every change of the direct switch or the direct peer table.
    direct_gen: Arc<AtomicU64>,
    /// The inbound direct requests, handed out once by `take_direct_inbound`.
    direct_rx: Option<mpsc::UnboundedReceiver<DirectInbound>>,
}

pub async fn spawn(config: ClientConfig) -> Result<ClientHandle, Box<dyn Error + Send + Sync>> {
    let keypair = keypair_from_secret(config.secret);
    let peer_id = PeerId::from(keypair.public());
    let mut swarm = build_swarm(keypair)?;
    let mut mdns_on = false;
    if config.mdns {
        // docs/13 §9.2 "never fails to start over this": a mDNS that cannot
        // be installed (no interface watcher) leaves the behaviour absent
        // and the node on its bootstrap relays, `mdns_on` telling the truth
        // so a later `set_mdns(true)` through the handle is a real attempt
        // that still reports the failure.
        match swarm
            .behaviour_mut()
            .set_mdns(Some(ocn_net::lan_mdns_config()), &peer_id)
        {
            Ok(()) => mdns_on = true,
            Err(err) => tracing::warn!(
                error = %err,
                "mDNS could not be started at spawn; LAN discovery stays off"
            ),
        }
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
        emit_metrics(dial_line(mono_ns(), &dial_peer_label(addr), "bootstrap"));
        swarm.dial(addr.clone())?;
    }
    let _ = swarm.behaviour_mut().kad.bootstrap();
    let bootstrap_peers: HashSet<PeerId> = config.bootstrap.iter().filter_map(peer_id_from_multiaddr).collect();

    let (direct, direct_rx) = direct::DirectState::new();
    let direct_gen = direct.gen.clone();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (push_tx, push_rx) = mpsc::unbounded_channel();
    let actor = Client {
        swarm,
        providers: HashMap::new(),
        rpcs: HashMap::new(),
        push_tx,
        redialer,
        connected_at: HashMap::new(),
        mdns_peers: HashMap::new(),
        lan_peers: HashSet::new(),
        ocn_peers: HashSet::new(),
        bootstrap_peers,
        mdns_on,
        direct,
    };
    tokio::spawn(actor.run(cmd_rx));

    Ok(ClientHandle {
        sender: ClientSender { peer_id, cmd_tx },
        push_rx,
        direct_gen,
        direct_rx: Some(direct_rx),
    })
}

impl ClientHandle {
    /// The command side, for a task of the caller's own.
    pub fn sender(&self) -> ClientSender {
        self.sender.clone()
    }

    pub fn peer_id(&self) -> PeerId {
        self.sender.peer_id()
    }

    pub async fn is_connected(&self, peer: PeerId) -> Result<bool, ClientError> {
        self.sender.is_connected(peer).await
    }

    pub async fn set_mdns(&self, enabled: bool) -> Result<(), ClientError> {
        self.sender.set_mdns(enabled).await
    }

    /// How many times the direct switch or the direct peer table changed:
    /// a caller polls it to learn that another attempt is worth making.
    pub fn direct_gen(&self) -> u64 {
        self.direct_gen.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The direct transfer state, for the settings panel.
    pub async fn direct_view(&self) -> Result<DirectView, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender
            .cmd_tx
            .send(Command::DirectPeers { reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)
    }

    /// Turn LAN direct transfer on or off (spec §5), listening on
    /// [`ocn_net::direct::DIRECT_LISTEN_ADDRS`].
    pub async fn set_direct(&self, enabled: bool) -> Result<(), ClientError> {
        let listen: Vec<Multiaddr> = ocn_net::direct::DIRECT_LISTEN_ADDRS
            .iter()
            .map(|a| a.parse().expect("a constant multiaddr"))
            .collect();
        self.set_direct_listening(enabled, &listen).await
    }

    /// `set_direct` with the listen addresses given by the caller: the tests
    /// inject loopback ones.
    pub async fn set_direct_listening(&self, enabled: bool, listen: &[Multiaddr]) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender
            .cmd_tx
            .send(Command::SetDirect { enabled, listen: listen.to_vec(), reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)?
    }

    /// Put a client and one of its addresses into the direct peer table.
    /// For the tests and the chat service; mDNS fills it in production.
    pub async fn add_direct_peer(&self, peer: PeerId, addr: Multiaddr) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender
            .cmd_tx
            .send(Command::AddDirectPeer { peer, addr, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)?
    }

    /// The stream of inbound peer-blob requests, handed out once.
    pub fn take_direct_inbound(&mut self) -> Option<mpsc::UnboundedReceiver<DirectInbound>> {
        self.direct_rx.take()
    }

    pub async fn lan_peers(&self) -> Result<Vec<PeerId>, ClientError> {
        self.sender.lan_peers().await
    }

    pub async fn discover_relays(&self) -> Result<Vec<RelayInfo>, ClientError> {
        self.sender.discover_relays().await
    }

    /// `discover_relays`, and whether the provider search behind it ended
    /// in time. `false`: the list may lack relays that are out there, so a
    /// relay missing from it proves nothing.
    pub async fn discover_relays_checked(&self) -> Result<(Vec<RelayInfo>, bool), ClientError> {
        self.sender.discover_relays_checked().await
    }

    pub async fn subscribe(
        &self,
        relay: PeerId,
        request: RouteSubscribeRequest,
    ) -> Result<RouteSubscribeResponse, ClientError> {
        self.sender.subscribe(relay, request).await
    }

    pub async fn sync(
        &self,
        relay: PeerId,
        request: CacheSyncRequest,
    ) -> Result<CacheSyncResponse, ClientError> {
        self.sender.sync(relay, request).await
    }

    pub async fn submit(
        &self,
        relay: PeerId,
        envelope: &MessageEnvelope,
    ) -> Result<MessageSubmitResponse, ClientError> {
        self.sender.submit(relay, envelope).await
    }

    pub async fn submit_r2(
        &self,
        relays: &[RelayInfo],
        envelope: &MessageEnvelope,
    ) -> Result<R2Outcome, ClientError> {
        self.sender.submit_r2(relays, envelope).await
    }

    pub async fn handshake(&self, relay: PeerId) -> Result<HandshakeResponse, ClientError> {
        self.sender.handshake(relay).await
    }

    /// `ClientSender::blob_rpc` on this handle's sender.
    pub async fn blob_rpc(&self, peer: PeerId, payload: Vec<u8>) -> Result<Vec<u8>, ClientError> {
        self.sender.blob_rpc(peer, payload).await
    }

    /// `ClientSender::peer_blob_rpc` on this handle's sender.
    pub async fn peer_blob_rpc(&self, peer: PeerId, payload: Vec<u8>) -> Result<Vec<u8>, ClientError> {
        self.sender.peer_blob_rpc(peer, payload).await
    }

    /// `ClientSender::direct_connect` on this handle's sender.
    pub async fn direct_connect(&self, peer: PeerId) -> Result<(), ClientError> {
        self.sender.direct_connect(peer).await
    }

    pub async fn recv_push(&mut self) -> Option<MessageEnvelope> {
        self.push_rx.recv().await
    }
}

impl ClientHandle {
    /// Asks the actor for the providers of the key record, with the test's own timeout.
    #[cfg(test)]
    pub(crate) async fn find_providers_with(&self, timeout: std::time::Duration) -> Result<ProviderAnswer, ClientError> {
        self.sender.find_providers_with(timeout).await
    }

    /// The same, with the grace after the second provider given too.
    #[cfg(test)]
    pub(crate) async fn find_providers_bounded(
        &self,
        timeout: std::time::Duration,
        grace: std::time::Duration,
    ) -> Result<ProviderAnswer, ClientError> {
        self.sender.find_providers_bounded(timeout, grace).await
    }
}

impl ClientSender {
    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Whether the swarm holds an established connection to `peer` right
    /// now (the relay panel's status column).
    pub async fn is_connected(&self, peer: PeerId) -> Result<bool, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::IsConnected { peer, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)
    }

    /// docs/13 §9.2: turn LAN discovery on or off. Turning it on installs
    /// the mDNS behaviour (failure → `ClientError::Mdns`, nothing changes);
    /// turning it off forgets every address mDNS brought, except for peers
    /// the bootstrap list also names.
    pub async fn set_mdns(&self, enabled: bool) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::SetMdns { enabled, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)?
    }

    /// Peers met over mDNS whose identify says they are OCN nodes (relays
    /// and clients alike).
    pub async fn lan_peers(&self) -> Result<Vec<PeerId>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::LanPeers { reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)
    }

    pub async fn discover_relays(&self) -> Result<Vec<RelayInfo>, ClientError> {
        self.discover_relays_checked().await.map(|(relays, _)| relays)
    }

    /// `discover_relays`, and whether the provider search behind it ended
    /// in time. `false`: the list may lack relays that are out there, so a
    /// relay missing from it proves nothing.
    pub async fn discover_relays_checked(&self) -> Result<(Vec<RelayInfo>, bool), ClientError> {
        use futures::stream::{self, StreamExt};
        // docs/13 §9.2: the DHT answer and the LAN answer are unioned. A
        // `lan` relay is a kad client that answers no provider query, so on
        // an intranet the DHT query fails or comes back empty, so its error is
        // worth passing on only when the LAN brought nothing either.
        let lan = self.lan_peers().await?;
        let (mut candidates, complete) = match self.find_providers().await {
            Ok(answer) => answer,
            Err(err) if lan.is_empty() => return Err(err),
            Err(_) => (Vec::new(), false),
        };
        let lan_only: Vec<PeerId> = lan.iter().copied().filter(|peer| !candidates.contains(peer)).collect();
        candidates.extend(lan_only);
        let relays = stream::iter(candidates)
            .map(|peer| {
                let lan = lan.contains(&peer);
                async move {
                    let request = GetAdvertisementRequest {}.encode_to_vec();
                    let rpc = self.rpc(peer, Kind::Discovery, request);
                    let bytes = match tokio::time::timeout(DISCOVERY_RPC_TIMEOUT, rpc).await {
                        Ok(Ok(bytes)) => bytes,
                        Ok(Err(err)) => {
                            tracing::debug!(peer = %peer, error = %err, "advertisement request failed");
                            return None;
                        }
                        Err(_) => {
                            tracing::debug!(peer = %peer, "advertisement request timed out");
                            return None;
                        }
                    };
                    let response = GetAdvertisementResponse::decode(bytes.as_slice()).ok()?;
                    let advertisement = response.advertisement?;
                    let body = verify_advertisement(&advertisement, &peer.to_bytes(), now_ms()).ok()?;
                    let public_key = <[u8; 32]>::try_from(body.public_key.as_slice()).ok()?;
                    Some(RelayInfo { peer_id: peer, public_key, lan })
                }
            })
            .buffer_unordered(8)
            .filter_map(|opt| async move { opt })
            .collect()
            .await;
        Ok((relays, complete))
    }

    pub async fn handshake(&self, relay: PeerId) -> Result<HandshakeResponse, ClientError> {
        let request = HandshakeRequest {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            peer_id: self.peer_id.to_bytes(),
            role: NodeRole::Client as i32,
            supported_features: vec!["ocn.r2.v1".into(), SYNC_WATERMARK_FEATURE.into()],
            max_message_size: 1_048_576,
            nonce: now_ms().to_be_bytes().to_vec(),
            timestamp_ms: now_ms(),
        };
        let bytes = self.rpc(relay, Kind::Handshake, request.encode_to_vec()).await?;
        HandshakeResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn subscribe(
        &self,
        relay: PeerId,
        request: RouteSubscribeRequest,
    ) -> Result<RouteSubscribeResponse, ClientError> {
        let bytes = self.rpc(relay, Kind::Group, request.encode_to_vec()).await?;
        RouteSubscribeResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn sync(
        &self,
        relay: PeerId,
        request: CacheSyncRequest,
    ) -> Result<CacheSyncResponse, ClientError> {
        let bytes = self.rpc(relay, Kind::Sync, request.encode_to_vec()).await?;
        CacheSyncResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn submit(
        &self,
        relay: PeerId,
        envelope: &MessageEnvelope,
    ) -> Result<MessageSubmitResponse, ClientError> {
        let request = MessageSubmitRequest {
            envelope: Some(envelope.clone()),
            request_id: 0,
        };
        let bytes = self.rpc(relay, Kind::Message, request.encode_to_vec()).await?;
        MessageSubmitResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn submit_r2(
        &self,
        relays: &[RelayInfo],
        envelope: &MessageEnvelope,
    ) -> Result<R2Outcome, ClientError> {
        let [first, second] = relays else {
            return Err(ClientError::InvalidRelaySet);
        };
        if first.peer_id == second.peer_id {
            return Err(ClientError::InvalidRelaySet);
        }
        let (a, b) = futures::future::join(
            self.submit(first.peer_id, envelope),
            self.submit(second.peer_id, envelope),
        )
        .await;

        let message_id: [u8; 32] = envelope
            .message_id
            .as_slice()
            .try_into()
            .map_err(|_| OcnError::InvalidFormat)?;
        let mut relay_ids = Vec::new();
        for (info, result) in relays.iter().zip([a, b]) {
            let Ok(response) = result else { continue };
            let accepted = response.status == SubmitStatus::Accepted as i32
                || response.status == SubmitStatus::Duplicate as i32;
            let Some(receipt) = response.receipt.filter(|_| accepted) else {
                continue;
            };
            let Ok(body) = verify_receipt(&receipt, &info.public_key) else {
                continue;
            };
            if body.message_id == message_id && body.relay_id == info.peer_id.to_bytes() {
                relay_ids.push(info.peer_id);
            }
        }

        if relay_ids.len() < 2 {
            return Err(ClientError::NotReplicated(relay_ids.len()));
        }
        Ok(R2Outcome { message_id, relay_ids })
    }

    async fn find_providers(&self) -> Result<ProviderAnswer, ClientError> {
        self.find_providers_with(FIND_PROVIDERS_TIMEOUT).await
    }

    pub(crate) async fn find_providers_with(&self, timeout: std::time::Duration) -> Result<ProviderAnswer, ClientError> {
        self.find_providers_bounded(timeout, ENOUGH_PROVIDERS_GRACE)
            .await
    }

    /// `find_providers_with` with the grace after the second provider
    /// given too (the tests'; the product uses `ENOUGH_PROVIDERS_GRACE`).
    pub(crate) async fn find_providers_bounded(
        &self,
        timeout: std::time::Duration,
        grace: std::time::Duration,
    ) -> Result<ProviderAnswer, ClientError> {
        let search = Arc::new(Mutex::new(ProviderSearch::default()));
        let (reply, mut rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::FindProviders {
                reply,
                search: Arc::clone(&search),
            })
            .map_err(|_| ClientError::ActorStopped)?;
        // §A2 fix (M3.6.2): when a kad query's step.last never arrives, an
        // unbounded oneshot await used to block the discovery loop forever
        // (campaign A2: 3 worker pairs per round silently stuck at 55k
        // kad_steps, the deadline backstop forever unreachable). Timeout →
        // Err → the caller (bench discovery loop retrying every 100ms /
        // product-side caller error handling) can recover.
        //
        // The deadline stays the backstop. A search that heard enough
        // relays keeps only `grace` more: the poll below watches the
        // answer the actor fills in, and `None` is its "the grace is over".
        let mut poll = tokio::time::interval(FIND_PROVIDERS_POLL);
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        poll.tick().await; // the first tick is at once
        let mut enough_since: Option<std::time::Instant> = None;
        let answered = tokio::time::timeout(timeout, async {
            loop {
                tokio::select! {
                    answer = &mut rx => return Some(answer),
                    _ = poll.tick() => {
                        if enough_since.is_none()
                            && search.lock().unwrap().found.len() >= ENOUGH_PROVIDERS
                        {
                            enough_since = Some(std::time::Instant::now());
                        }
                        if enough_since.is_some_and(|since| since.elapsed() >= grace) {
                            return None;
                        }
                    }
                }
            }
        })
        .await;
        match answered {
            Ok(Some(Ok(found))) => Ok((found, true)),
            Ok(Some(Err(_))) => Err(ClientError::ActorStopped),
            // The deadline, or the grace: the query is still out, held by
            // peers that do not answer. What the others said is the answer.
            answer @ (Ok(None) | Err(_)) => {
                let (id, found) = {
                    let search = search.lock().unwrap();
                    (search.id, search.found.iter().copied().collect::<Vec<_>>())
                };
                if let Some(id) = id {
                    let _ = self.cmd_tx.send(Command::AbandonFindProviders { id });
                }
                if found.is_empty() {
                    return Err(ClientError::Network(
                        "find_providers: query did not complete in time".into(),
                    ));
                }
                if matches!(answer, Ok(None)) {
                    tracing::warn!(
                        grace_ms = grace.as_millis() as u64,
                        found = found.len(),
                        "find_providers: enough providers answered and the grace is over; answered with the providers found so far"
                    );
                } else {
                    tracing::warn!(
                        timeout_ms = timeout.as_millis() as u64,
                        found = found.len(),
                        "find_providers: query still running at the deadline; answered with the providers found so far"
                    );
                }
                Ok((found, false))
            }
        }
    }

    async fn rpc(&self, peer: PeerId, kind: Kind, payload: Vec<u8>) -> Result<Vec<u8>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::Rpc { peer, kind, payload, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)?
    }

    /// One blob request to `peer` on the 30 s behaviour (spec §6.1).
    pub async fn blob_rpc(&self, peer: PeerId, payload: Vec<u8>) -> Result<Vec<u8>, ClientError> {
        self.rpc(peer, Kind::Blob, payload).await
    }

    /// One peer-blob request to `peer` on the 30 s behaviour (spec §4).
    pub async fn peer_blob_rpc(&self, peer: PeerId, payload: Vec<u8>) -> Result<Vec<u8>, ClientError> {
        self.rpc(peer, Kind::PeerBlob, payload).await
    }

    /// Answer the inbound request `id` (see `ClientHandle::take_direct_inbound`).
    pub async fn peer_blob_respond(&self, id: u64, payload: Vec<u8>) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::PeerBlobRespond { id, payload, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)?
    }

    /// Connect to a client in the direct peer table (spec §5): only the
    /// addresses the table keeps, no DHT, no kad. Returns once the
    /// connection is up, or after `DIRECT_DIAL_TIMEOUT` without one.
    pub async fn direct_connect(&self, peer: PeerId) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::DirectDial { peer, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)??;
        let deadline = Instant::now() + DIRECT_DIAL_TIMEOUT;
        while !self.is_connected(peer).await.map_err(|_| ClientError::ActorStopped)? {
            if Instant::now() >= deadline {
                return Err(ClientError::Direct(format!("{peer} did not answer on the LAN")));
            }
            tokio::time::sleep(DIRECT_DIAL_POLL).await;
        }
        Ok(())
    }
}

struct Client {
    swarm: Swarm<OcnBehaviour>,
    providers: HashMap<QueryId, ProviderQuery>,
    rpcs: HashMap<(Kind, OutboundRequestId), RpcReply>,
    push_tx: mpsc::UnboundedSender<MessageEnvelope>,
    redialer: Redialer,
    /// W2 observational state: the peer→ConnectionEstablished instant
    /// (in-process Instant), used only by the identify_done row's
    /// since_conn_ms; never enters any control flow.
    connected_at: HashMap<PeerId, std::time::Instant>,
    /// docs/13 §9.2: the addresses mDNS currently reports per peer, bare (no
    /// `/p2p`), which is the form kad stores them in.
    mdns_peers: HashMap<PeerId, Vec<Multiaddr>>,
    /// Peers met over mDNS whose identify says they are OCN nodes.
    lan_peers: HashSet<PeerId>,
    /// Peers whose identify has said `/ocn/1.0.0` at least once. Identify
    /// only runs on a new connection (the periodic re-identify interval is
    /// 1 h), so this cache is what re-marks an already-connected peer when
    /// mDNS sees it again after an off → on round trip.
    ocn_peers: HashSet<PeerId>,
    /// Peers named by a bootstrap address: never forgotten when mDNS goes off.
    bootstrap_peers: HashSet<PeerId>,
    mdns_on: bool,
    /// LAN direct transfer (spec 2026-12-12 §5), owned by `crate::direct`.
    direct: direct::DirectState,
}

impl Client {
    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) {
        loop {
            tokio::select! {
                event = self.swarm.select_next_some() => self.on_event(event),
                Some(addr) = self.redialer.next_due() => {
                    emit_metrics(dial_line(mono_ns(), &dial_peer_label(&addr), "redial"));
                    let _ = self.swarm.dial(addr);
                }
                command = commands.recv() => match command {
                    Some(command) => self.on_command(command),
                    None => break,
                },
            }
        }
    }

    fn on_command(&mut self, command: Command) {
        match command {
            Command::IsConnected { peer, reply } => {
                let _ = reply.send(self.swarm.is_connected(&peer));
            }
            Command::FindProviders { reply, search } => {
                let id = self
                    .swarm
                    .behaviour_mut()
                    .kad
                    .get_providers(RecordKey::new(&RELAY_PROVIDER_KEY));
                search.lock().unwrap().id = Some(id);
                self.providers.insert(id, (search, reply));
            }
            Command::AbandonFindProviders { id } => {
                // The reply is dropped with the entry. Finishing the query
                // stops it waiting on peers that do not answer; its last
                // step then finds no entry, which is fine.
                self.providers.remove(&id);
                if let Some(mut query) = self.swarm.behaviour_mut().kad.query_mut(&id) {
                    query.finish();
                }
            }
            Command::Rpc { peer, kind, payload, reply } => {
                let behaviour = self.swarm.behaviour_mut();
                // The peer-blob behaviour is only installed while the direct
                // switch is on: an ask while it is off is refused by name,
                // with nothing parked under an id nobody will answer.
                if kind == Kind::PeerBlob && behaviour.peer_blob.is_right() {
                    let _ = reply.send(Err(ClientError::DirectDisabled));
                    return;
                }
                let id = match kind {
                    Kind::Handshake => behaviour.handshake.send_request(&peer, payload),
                    Kind::Discovery => behaviour.discovery.send_request(&peer, payload),
                    Kind::Group => behaviour.group.send_request(&peer, payload),
                    Kind::Message => behaviour.message.send_request(&peer, payload),
                    Kind::Sync => behaviour.sync.send_request(&peer, payload),
                    Kind::Blob => behaviour.blob.send_request(&peer, payload),
                    Kind::PeerBlob => match &mut behaviour.peer_blob {
                        Either::Left(peer_blob) => peer_blob.send_request(&peer, payload),
                        Either::Right(_) => unreachable!("checked above"),
                    },
                };
                self.rpcs.insert((kind, id), reply);
            }
            Command::SetMdns { enabled, reply } => {
                if enabled == self.mdns_on {
                    let _ = reply.send(Ok(()));
                    return;
                }
                let local = *self.swarm.local_peer_id();
                let config = enabled.then(ocn_net::lan_mdns_config);
                match self.swarm.behaviour_mut().set_mdns(config, &local) {
                    Ok(()) => {
                        self.mdns_on = enabled;
                        if !enabled {
                            self.forget_mdns_addresses();
                        }
                        let _ = reply.send(Ok(()));
                    }
                    Err(err) => {
                        let _ = reply.send(Err(ClientError::Mdns(err.to_string())));
                    }
                }
            }
            Command::LanPeers { reply } => {
                let _ = reply.send(self.lan_peers.iter().copied().collect());
            }
            Command::SetDirect { enabled, listen, reply } => {
                let _ = reply.send(direct::set_direct_listening(&mut self.swarm, &mut self.direct, enabled, &listen));
            }
            Command::DirectPeers { reply } => {
                let _ = reply.send(self.direct.view());
            }
            Command::AddDirectPeer { peer, addr, reply } => {
                let _ = reply.send(direct::add_direct_peer(&mut self.direct, peer, addr));
            }
            Command::PeerBlobRespond { id, payload, reply } => {
                let _ = reply.send(direct::answer_peer_blob(&mut self.swarm, &mut self.direct, id, payload));
            }
            Command::DirectDial { peer, reply } => {
                let _ = reply.send(direct::dial_direct(&mut self.swarm, &mut self.direct, peer));
            }
        }
    }

    fn on_event(&mut self, event: SwarmEvent<OcnBehaviourEvent>) {
        let event = match event {
            SwarmEvent::ConnectionEstablished { peer_id, established_in, endpoint, .. } => {
                emit_metrics(conn_established_line(mono_ns(), &peer_id.to_string(),
                    established_in.as_millis() as u64, endpoint.is_dialer()));
                self.connected_at.insert(peer_id, std::time::Instant::now());
                self.redialer.on_connected(&peer_id);
                return;
            }
            SwarmEvent::ConnectionClosed { peer_id, num_established: 0, .. } => {
                self.connected_at.remove(&peer_id);
                self.redialer.on_disconnected(&peer_id);
                direct::on_connection_closed(&mut self.direct, peer_id);
                return;
            }
            SwarmEvent::NewListenAddr { listener_id, address } => {
                direct::on_new_listen_addr(&mut self.direct, listener_id, &address);
                return;
            }
            SwarmEvent::OutgoingConnectionError { peer_id: Some(peer_id), error, .. } => {
                emit_metrics(conn_failed_line(mono_ns(), &peer_id.to_string(), &error.to_string()));
                self.redialer.on_disconnected(&peer_id);
                return;
            }
            SwarmEvent::Behaviour(event) => event,
            _ => return,
        };
        match event {
            OcnBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
                let since = self.connected_at.get(&peer_id)
                    .map(|t| t.elapsed().as_millis() as u64).unwrap_or(0);
                let relay_proto = info.protocols.iter()
                    .any(|p| p.as_ref().starts_with("/ocn"));
                emit_metrics(identify_done_line(mono_ns(), &peer_id.to_string(), since,
                    info.protocols.len(), relay_proto, None));
                self.on_identified(peer_id, info);
            }
            OcnBehaviourEvent::Identify(identify::Event::Error { peer_id, error, .. }) => {
                let since = self.connected_at.get(&peer_id)
                    .map(|t| t.elapsed().as_millis() as u64).unwrap_or(0);
                emit_metrics(identify_done_line(mono_ns(), &peer_id.to_string(), since,
                    0, false, Some(&error.to_string())));
            }
            OcnBehaviourEvent::Kad(kad::Event::OutboundQueryProgressed {
                id, result, stats, step,
            }) => {
                // W3: every query (bootstrap included) emits a progress row
                // (degraded measurement basis, ruling R1).
                emit_metrics(kad_step_line(mono_ns(), &id.to_string(), step.count.get(),
                    step.last, stats.num_requests(), stats.num_successes(),
                    stats.num_failures(), stats.num_pending(),
                    stats.duration().map(|d| d.as_millis() as u64).unwrap_or(0)));
                if let QueryResult::GetProviders(result) = result {
                    if let Some((search, _)) = self.providers.get_mut(&id) {
                        if let Ok(GetProvidersOk::FoundProviders { providers, .. }) = result {
                            search.lock().unwrap().found.extend(providers);
                        }
                    }
                    if step.last {
                        if let Some((search, reply)) = self.providers.remove(&id) {
                            let _ = reply.send(search.lock().unwrap().found.iter().copied().collect());
                        }
                    }
                }
            }
            OcnBehaviourEvent::Handshake(e) => self.on_response(Kind::Handshake, e),
            OcnBehaviourEvent::Discovery(e) => self.on_response(Kind::Discovery, e),
            OcnBehaviourEvent::Group(e) => self.on_response(Kind::Group, e),
            OcnBehaviourEvent::Message(e) => self.on_response(Kind::Message, e),
            OcnBehaviourEvent::Sync(e) => self.on_response(Kind::Sync, e),
            OcnBehaviourEvent::Blob(e) => self.on_response(Kind::Blob, e),
            OcnBehaviourEvent::PeerBlob(Either::Left(request_response::Event::Message {
                message: request_response::Message::Request { request, channel, .. },
                peer,
                ..
            })) => direct::on_peer_blob_request(&mut self.direct, peer, request, channel),
            OcnBehaviourEvent::PeerBlob(Either::Left(e)) => self.on_response(Kind::PeerBlob, e),
            OcnBehaviourEvent::Push(request_response::Event::Message {
                message: request_response::Message::Request { request, channel, .. },
                ..
            }) => self.on_push(&request, channel),
            OcnBehaviourEvent::Mdns(Either::Left(event)) => self.on_mdns(event),
            _ => {}
        }
    }

    fn on_response(&mut self, kind: Kind, event: request_response::Event<Vec<u8>, Vec<u8>>) {
        match event {
            request_response::Event::Message {
                message: request_response::Message::Response { request_id, response },
                ..
            } => {
                if let Some(reply) = self.rpcs.remove(&(kind, request_id)) {
                    let _ = reply.send(Ok(response));
                }
            }
            request_response::Event::OutboundFailure { request_id, error, .. } => {
                if let Some(reply) = self.rpcs.remove(&(kind, request_id)) {
                    // A relay built before the blob protocol refuses it by
                    // name; the attachment transfer must not retry that.
                    let failure = match (kind, &error) {
                        (Kind::Blob, request_response::OutboundFailure::UnsupportedProtocols) => ClientError::BlobUnsupported,
                        _ => ClientError::Network(format!("{error:?}")),
                    };
                    let _ = reply.send(Err(failure));
                }
            }
            _ => {}
        }
    }

    fn on_push(&mut self, request: &[u8], channel: request_response::ResponseChannel<Vec<u8>>) {
        let Ok(notify) = MessagePushNotify::decode(request) else {
            return;
        };
        let Some(envelope) = notify.envelope else {
            return;
        };
        let ack = MessagePushAck {
            message_id: envelope.message_id.clone(),
            accepted: true,
        };
        let _ = self.swarm.behaviour_mut().push.send_response(channel, ack.encode_to_vec());
        let _ = self.push_tx.send(envelope);
    }

    /// docs/13 §9.2: a peer met over mDNS counts as a LAN peer only once it
    /// identified as an OCN node. Any other libp2p program on the LAN (Kubo,
    /// IPFS Desktop) answers the same mDNS query; it must neither show up as
    /// a relay candidate nor be redialled forever.
    fn on_identified(&mut self, peer_id: PeerId, info: identify::Info) {
        if direct::is_direct_client(&info) {
            direct::on_direct_client(
                &mut self.direct,
                &mut self.swarm,
                &mut self.ocn_peers,
                &mut self.lan_peers,
                &self.bootstrap_peers,
                &mut self.redialer,
                peer_id,
                &info,
            );
            return;
        }
        let over_mdns = self.mdns_peers.contains_key(&peer_id);
        if over_mdns && info.protocol_version != ocn_net::protocol::IDENTIFY {
            tracing::debug!(peer = %peer_id, protocol_version = %info.protocol_version,
                "mDNS neighbour is not an OCN node: not remembered, not redialled");
            self.ocn_peers.remove(&peer_id);
            if !self.bootstrap_peers.contains(&peer_id) {
                self.redialer.untrack(&peer_id);
            }
            return;
        }
        if info.protocol_version == ocn_net::protocol::IDENTIFY {
            self.ocn_peers.insert(peer_id);
        }
        if over_mdns {
            self.lan_peers.insert(peer_id);
        }
        for addr in info.listen_addrs {
            self.swarm.behaviour_mut().kad.add_address(&peer_id, addr);
        }
    }

    /// docs/13 §9.2: mDNS hands out `(peer, address)` pairs with
    /// `/p2p/<peer>` appended. A new address is remembered bare (kad's
    /// form), dialed at once and tracked for redial; an expired address is
    /// forgotten, and a peer with no address left is dropped.
    fn on_mdns(&mut self, event: mdns::Event) {
        match event {
            mdns::Event::Discovered(pairs) => {
                for (peer, addr) in pairs {
                    let bare = multiaddr_without_peer(&addr);
                    // A client with LAN direct transfer on: only its address
                    // is kept. No kad entry, no redial target, no dial here —
                    // a pull dials it when there is a file to fetch (spec §5).
                    if self.direct.peers.contains_key(&peer) {
                        direct::on_mdns_discovered(&mut self.direct, peer, bare);
                        continue;
                    }
                    // An OCN peer that is already connected never re-identifies
                    // (the periodic re-identify interval is 1 h), so a fresh
                    // `identify::Received` will not follow this event. The
                    // cached identify result is the same authenticated identity
                    // — re-mark it right away.
                    if self.ocn_peers.contains(&peer) {
                        self.lan_peers.insert(peer);
                    }
                    let addrs = self.mdns_peers.entry(peer).or_default();
                    if addrs.iter().any(|known| known == &bare) {
                        continue;
                    }
                    addrs.push(bare.clone());
                    self.swarm.behaviour_mut().kad.add_address(&peer, bare);
                    if !self.bootstrap_peers.contains(&peer) {
                        self.redialer.track(&addr);
                    }
                    if !self.swarm.is_connected(&peer) {
                        emit_metrics(dial_line(mono_ns(), &peer.to_string(), "mdns"));
                        let _ = self.swarm.dial(addr);
                    }
                }
            }
            mdns::Event::Expired(pairs) => {
                for (peer, gone) in pairs {
                    let gone = multiaddr_without_peer(&gone);
                    if self.direct.peers.contains_key(&peer) {
                        self.direct.forget_address(&peer, &gone);
                    }
                    let Some(addrs) = self.mdns_peers.get_mut(&peer) else { continue };
                    addrs.retain(|known| known != &gone);
                    self.swarm.behaviour_mut().kad.remove_address(&peer, &gone);
                    if addrs.is_empty() {
                        self.mdns_peers.remove(&peer);
                        self.lan_peers.remove(&peer);
                        if !self.bootstrap_peers.contains(&peer) {
                            self.redialer.untrack(&peer);
                        }
                    } else if !self.bootstrap_peers.contains(&peer) {
                        // The redialer holds one address per peer, which may
                        // be the one that just expired: re-point it at a
                        // surviving address so the dead one is not redialled
                        // forever while the live one is never retried.
                        let mut tracked = addrs.last().expect("non-empty").clone();
                        tracked.push(libp2p::multiaddr::Protocol::P2p(peer));
                        self.redialer.track(&tracked);
                    }
                }
            }
        }
    }

    /// Drop every address mDNS brought (the behaviour that reported them is
    /// gone, so nothing will ever say `Expired` for them); bootstrap peers
    /// keep their redial target. Established connections stay up.
    fn forget_mdns_addresses(&mut self) {
        for (peer, addrs) in self.mdns_peers.drain() {
            self.direct.forget(&peer);
            for addr in addrs {
                self.swarm.behaviour_mut().kad.remove_address(&peer, &addr);
            }
            if !self.bootstrap_peers.contains(&peer) {
                self.redialer.untrack(&peer);
            }
        }
        self.lan_peers.clear();
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the unix epoch")
        .as_millis() as u64
}

/// Cross-process monotonic clock (docs/12 §1.4): CLOCK_MONOTONIC_RAW, a
/// machine-wide uniform baseline, in nanoseconds. Same implementation as
/// ocn-bench worker::mono_ns — instrumentation rows use it for ts_ns,
/// guaranteeing direct subtraction against worker events.jsonl.
#[cfg(unix)]
pub(crate) fn mono_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut ts) }, 0);
    (ts.tv_sec as u64) * 1_000_000_000 + ts.tv_nsec as u64
}

/// Windows has no CLOCK_MONOTONIC_RAW and the bench never runs there, so
/// the cross-process guarantee is not needed: a process-wide baseline is
/// enough for the rows a client writes about itself.
#[cfg(not(unix))]
pub(crate) fn mono_ns() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    START.get_or_init(std::time::Instant::now).elapsed().as_nanos() as u64
}

/// JSON escaping for string values (quotes/backslashes included); the key
/// order is pinned by format! — serde_json::json! outputs a BTreeMap in
/// alphabetical order by default, and a "t" not at line start would break
/// the bench parser's `{"t":` anchor entirely.
fn json_str(s: &str) -> String {
    serde_json::to_string(s).unwrap()
}

/// W1: peer label for the dial row — if the multiaddr carries a /p2p segment
/// take the PeerId, otherwise fall back to the address string (the
/// orchestrator's seed addresses have no /p2p segment; read-only measurement,
/// no effect on control flow).
fn dial_peer_label(addr: &libp2p::Multiaddr) -> String {
    peer_id_from_multiaddr(addr)
        .map(|p| p.to_string())
        .unwrap_or_else(|| addr.to_string())
}

/// W1: dial initiation (origin = bootstrap | redial | direct).
pub(crate) fn dial_line(ts_ns: u64, peer: &str, origin: &str) -> String {
    format!("{{\"t\":\"dial\",\"ts_ns\":{ts_ns},\"peer\":{},\"origin\":\"{origin}\"}}", json_str(peer))
}

/// W1: connection established — established_in = in-process Duration from
/// dial initiation to connection established (QUIC handshake included);
/// measurement basis per api-verification.md ruling R2.
fn conn_established_line(ts_ns: u64, peer: &str, established_in_ms: u64, outgoing: bool) -> String {
    format!(
        "{{\"t\":\"conn_established\",\"ts_ns\":{ts_ns},\"peer\":{},\"established_in_ms\":{established_in_ms},\"outgoing\":{outgoing}}}",
        json_str(peer)
    )
}

/// W1: connection failed (error truncated to 120 chars so long stacks cannot blow up the row).
fn conn_failed_line(ts_ns: u64, peer: &str, error: &str) -> String {
    let error = &error.chars().take(120).collect::<String>();
    format!(
        "{{\"t\":\"conn_failed\",\"ts_ns\":{ts_ns},\"peer\":{},\"error\":{}}}",
        json_str(peer),
        json_str(error)
    )
}

pub(crate) fn emit_metrics(line: String) {
    tracing::info!(target: "ocn_metrics", "{line}");
}

/// W3: kad query progress. Degraded measurement basis (api-verification.md
/// ruling R1): libp2p-kad 0.46.2 QueryStats has no per-phase timings, so
/// dur_ms covers the whole query; "queued / concurrency-limited" is inferred
/// indirectly from pend changing across steps (default concurrency α=3).
// 9 params = one per field of the row schema (frozen at collect.rs:23-47);
// a packed struct would hide the correspondence between the schema and the
// emitted rows — the lint is explicitly waived here, not a real warning.
#[allow(clippy::too_many_arguments)]
fn kad_step_line(ts_ns: u64, query: &str, step: usize, last: bool, req: u32, succ: u32, fail: u32, pend: u32, dur_ms: u64) -> String {
    format!(
        "{{\"t\":\"kad_step\",\"ts_ns\":{ts_ns},\"query\":\"{query}\",\"step\":{step},\"last\":{last},\"req\":{req},\"succ\":{succ},\"fail\":{fail},\"pend\":{pend},\"dur_ms\":{dur_ms}}}"
    )
}

/// W2: identify done (or failed). since_conn_ms = in-process delta from
/// ConnectionEstablished to the identify event. Protocol-set summary =
/// total protocol count + whether the /ocn protocol is present (a relay
/// identity signal); not listed one by one to keep rows from bloating.
fn identify_done_line(ts_ns: u64, peer: &str, since_conn_ms: u64, protocols: usize, relay_proto: bool, error: Option<&str>) -> String {
    match error {
        None => format!(
            "{{\"t\":\"identify_done\",\"ts_ns\":{ts_ns},\"peer\":{},\"since_conn_ms\":{since_conn_ms},\"protocols\":{protocols},\"relay_proto\":{relay_proto}}}",
            json_str(peer)
        ),
        Some(e) => format!(
            "{{\"t\":\"identify_done\",\"ts_ns\":{ts_ns},\"peer\":{},\"since_conn_ms\":{since_conn_ms},\"protocols\":{protocols},\"relay_proto\":{relay_proto},\"error\":{}}}",
            json_str(peer),
            json_str(&e.chars().take(120).collect::<String>())
        ),
    }
}

#[cfg(test)]
mod discovery_metrics_tests {
    use super::*;

    #[tokio::test]
    async fn find_providers_bounded_when_query_never_completes() {
        // §A2 fix RED (named by the M3.6.2 campaign): when a kad get_providers
        // query's step.last never arrives (campaign A2: exactly 3 worker pairs
        // per round silently stuck at 55k kad_steps), an unbounded oneshot
        // await blocks the discovery loop forever — the deadline check is
        // never reached. The actor holds the reply without sending it
        // (simulating a hung query) → the timeout must return Err, not hang.
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut parked = Vec::new();
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    Command::FindProviders { reply, search } => {
                        parked.push((reply, search)); // held without sending: the receiving end stays pending
                    }
                    Command::AbandonFindProviders { .. } => {}
                    _ => {}
                }
            }
        });
        let handle = ClientHandle {
            sender: ClientSender { peer_id: PeerId::random(), cmd_tx },
            push_rx,
            direct_gen: Arc::new(AtomicU64::new(0)),
            direct_rx: None,
        };
        let started = std::time::Instant::now();
        let r = handle.find_providers_with(std::time::Duration::from_millis(50)).await;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "the timeout must take effect; elapsed {:?}",
            started.elapsed()
        );
        assert!(
            matches!(r, Err(ClientError::Network(ref m)) if m.contains("find_providers")),
            "a timeout must answer a Network error, neither hang nor ActorStopped: {r:?}"
        );
    }

    /// Stability batch spec §3 (plan A): the advertisement request's own
    /// timeout is 10 s and starts once a connection is up; a candidate
    /// that never answers the dial held a discovery for longer. The actor
    /// parks the RPC and answers only when the library's own 10 s would
    /// have given up: the discovery must give up on that candidate after
    /// five seconds, not ten.
    #[tokio::test]
    async fn a_silent_advertisement_costs_five_seconds_not_ten() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        let silent = PeerId::random();
        let (asked_tx, mut asked_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    Command::LanPeers { reply } => {
                        let _ = reply.send(vec![silent]);
                    }
                    // The search died before it could answer: the answer is
                    // not a complete one, and the LAN candidate is all the
                    // discovery has.
                    Command::FindProviders { reply, .. } => {
                        drop(reply);
                    }
                    Command::Rpc {
                        kind: Kind::Discovery,
                        reply,
                        ..
                    } => {
                        let _ = asked_tx.send(());
                        // Held, never answered: a relay whose dial hangs.
                        // The request-response layer gives up after 10 s of
                        // its own; only then does the caller see an error.
                        tokio::spawn(async move {
                            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                            drop(reply);
                        });
                    }
                    _ => {}
                }
            }
        });
        let handle = ClientHandle {
            sender: ClientSender { peer_id: PeerId::random(), cmd_tx },
            push_rx,
            direct_gen: Arc::new(AtomicU64::new(0)),
            direct_rx: None,
        };
        let started = std::time::Instant::now();
        let wait = std::time::Duration::from_secs(20);
        let (relays, complete) = tokio::time::timeout(wait, handle.discover_relays_checked())
            .await
            .expect("the discovery did not end")
            .unwrap();
        let elapsed = started.elapsed();
        assert!(
            asked_rx.try_recv().is_ok(),
            "the candidate was asked for its advertisement"
        );
        assert!(
            relays.is_empty(),
            "a candidate that never answered is not a relay: {relays:?}"
        );
        // A search that died before answering is not a complete search;
        // the LAN candidate is still asked for its advertisement.
        assert!(!complete);
        assert!(
            elapsed >= DISCOVERY_RPC_TIMEOUT
                && elapsed < DISCOVERY_RPC_TIMEOUT + std::time::Duration::from_secs(3),
            "the silent candidate cost {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn a_search_out_of_time_answers_with_the_providers_found_so_far() {
        // The live relays answer in milliseconds, but the query goes on
        // visiting peers that do not answer (an offline LAN peer). The
        // deadline must not throw their answer away.
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        let relay = PeerId::random();
        let (started_tx, started_rx) = mpsc::unbounded_channel();
        let (abandoned_tx, abandoned_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            // A real kad behaviour, for a real query id.
            let keypair = keypair_from_secret([9; 32]);
            let peer_id = PeerId::from(keypair.public());
            let mut kad = kad::Behaviour::with_config(
                peer_id,
                kad::store::MemoryStore::new(peer_id),
                kad::Config::new(libp2p::StreamProtocol::new("/ocn/kad/1.0.0")),
            );
            let mut parked = Vec::new();
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    Command::FindProviders { reply, search } => {
                        // The live relay answered at once; the query itself never ends.
                        let id = kad.get_providers(RecordKey::new(&RELAY_PROVIDER_KEY));
                        let mut search = search.lock().unwrap();
                        search.id = Some(id);
                        search.found.insert(relay);
                        drop(search);
                        let _ = started_tx.send(id);
                        parked.push(reply); // held without sending: the receiving end stays pending
                    }
                    // Sent by reference: the actor loop may see more than one.
                    Command::AbandonFindProviders { id } => {
                        let _ = abandoned_tx.send(id);
                    }
                    _ => {}
                }
            }
        });
        let handle = ClientHandle {
            sender: ClientSender { peer_id: PeerId::random(), cmd_tx },
            push_rx,
            direct_gen: Arc::new(AtomicU64::new(0)),
            direct_rx: None,
        };
        // Room for the actor to take the command and fill in its answer
        // before the deadline, on a loaded machine.
        let r = handle.find_providers_with(std::time::Duration::from_millis(200)).await;
        assert_eq!(r.unwrap(), (vec![relay], false), "found so far, and not a finished query");
        assert_abandoned(started_rx, abandoned_rx).await;
    }

    /// An actor whose query never ends and which records `relays` as the
    /// providers it heard; `started` / `abandoned` as `assert_abandoned` reads.
    fn parked_search_actor(
        relays: Vec<PeerId>,
    ) -> (
        mpsc::UnboundedSender<Command>,
        ClientHandle,
        mpsc::UnboundedReceiver<QueryId>,
        mpsc::UnboundedReceiver<QueryId>,
    ) {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        let (started_tx, started_rx) = mpsc::unbounded_channel();
        let (abandoned_tx, abandoned_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let keypair = keypair_from_secret([9; 32]);
            let peer_id = PeerId::from(keypair.public());
            let mut kad = kad::Behaviour::with_config(
                peer_id,
                kad::store::MemoryStore::new(peer_id),
                kad::Config::new(libp2p::StreamProtocol::new("/ocn/kad/1.0.0")),
            );
            let mut parked = Vec::new();
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    Command::FindProviders { reply, search } => {
                        // The live relays answered at once; the query itself never ends.
                        let id = kad.get_providers(RecordKey::new(&RELAY_PROVIDER_KEY));
                        let mut search = search.lock().unwrap();
                        search.id = Some(id);
                        search.found.extend(relays.iter().copied());
                        drop(search);
                        let _ = started_tx.send(id);
                        parked.push(reply); // held without sending: the receiving end stays pending
                    }
                    // Sent by reference: the actor loop may see more than one.
                    Command::AbandonFindProviders { id } => {
                        let _ = abandoned_tx.send(id);
                    }
                    _ => {}
                }
            }
        });
        let handle = ClientHandle {
            sender: ClientSender { peer_id: PeerId::random(), cmd_tx: cmd_tx.clone() },
            push_rx,
            direct_gen: Arc::new(AtomicU64::new(0)),
            direct_rx: None,
        };
        (cmd_tx, handle, started_rx, abandoned_rx)
    }

    #[tokio::test]
    async fn a_search_that_heard_two_relays_ends_after_a_short_grace_not_the_deadline() {
        // Acceptance 2026-12-06: the live relays answer in a second, but a
        // peer the query cannot reach (a relay that went away, still named
        // in the public relays' routing tables) held every search to the
        // 10 s deadline, and a fresh app showed no relay for that long.
        // Two relays are what a search is for: once they are in, only a
        // short grace is left for a third, and the query is ended there.
        let relays = vec![PeerId::random(), PeerId::random()];
        let (_cmd_tx, handle, started_rx, abandoned_rx) = parked_search_actor(relays.clone());
        let started = std::time::Instant::now();
        let r = handle
            .find_providers_bounded(std::time::Duration::from_secs(10), std::time::Duration::from_millis(200))
            .await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "two relays in: the grace ends the search, not the deadline; elapsed {elapsed:?}"
        );
        let (found, complete) = r.expect("what the two relays said is the answer");
        let mut found = found;
        found.sort();
        let mut relays = relays;
        relays.sort();
        assert_eq!(found, relays);
        // Not the whole query: a third relay may still have been out there.
        assert!(!complete, "a search cut short does not claim to be complete");
        assert_abandoned(started_rx, abandoned_rx).await;
    }

    #[tokio::test]
    async fn a_search_that_heard_one_relay_waits_for_its_deadline() {
        // One relay is not enough to send through: the grace is for after
        // the second, so a search that heard one keeps the whole deadline.
        let (_cmd_tx, handle, started_rx, abandoned_rx) = parked_search_actor(vec![PeerId::random()]);
        let started = std::time::Instant::now();
        let r = handle
            .find_providers_bounded(std::time::Duration::from_millis(400), std::time::Duration::from_millis(50))
            .await;
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(400),
            "one relay: the deadline, not the grace, ends the search"
        );
        let (_, complete) = r.expect("the one relay it heard is the answer");
        assert!(!complete);
        assert_abandoned(started_rx, abandoned_rx).await;
    }

    /// `started` carries the id the actor gave the search; the abandon the
    /// caller sends must name that same id.
    async fn assert_abandoned(
        mut started: mpsc::UnboundedReceiver<QueryId>,
        mut abandoned: mpsc::UnboundedReceiver<QueryId>,
    ) {
        let id = started.recv().await.unwrap();
        let within = std::time::Duration::from_secs(5);
        let got = tokio::time::timeout(within, abandoned.recv())
            .await
            .expect("the search the caller gave up on is abandoned")
            .expect("the actor is still up");
        assert_eq!(got, id, "abandoned by the id its query got");
    }

    #[tokio::test]
    async fn a_search_out_of_time_that_heard_nobody_is_an_error_and_is_abandoned() {
        // No provider answered before the deadline: there is nothing to
        // answer with, so the caller gets the error — and the query is not
        // left running either.
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        let (started_tx, started_rx) = mpsc::unbounded_channel();
        let (abandoned_tx, abandoned_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let keypair = keypair_from_secret([9; 32]);
            let peer_id = PeerId::from(keypair.public());
            let mut kad = kad::Behaviour::with_config(
                peer_id,
                kad::store::MemoryStore::new(peer_id),
                kad::Config::new(libp2p::StreamProtocol::new("/ocn/kad/1.0.0")),
            );
            let mut parked = Vec::new();
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    Command::FindProviders { reply, search } => {
                        let id = kad.get_providers(RecordKey::new(&RELAY_PROVIDER_KEY));
                        search.lock().unwrap().id = Some(id);
                        let _ = started_tx.send(id);
                        parked.push(reply);
                    }
                    Command::AbandonFindProviders { id } => {
                        let _ = abandoned_tx.send(id);
                    }
                    _ => {}
                }
            }
        });
        let handle = ClientHandle {
            sender: ClientSender { peer_id: PeerId::random(), cmd_tx },
            push_rx,
            direct_gen: Arc::new(AtomicU64::new(0)),
            direct_rx: None,
        };
        let r = handle.find_providers_with(std::time::Duration::from_millis(50)).await;
        assert!(
            matches!(r, Err(ClientError::Network(ref m)) if m.contains("find_providers")),
            "nothing found by the deadline is the error: {r:?}"
        );
        assert_abandoned(started_rx, abandoned_rx).await;
    }

    #[tokio::test]
    async fn is_connected_is_false_for_a_peer_never_dialed() {
        let handle = spawn(ClientConfig { secret: [9; 32], bootstrap: vec![], mdns: false })
            .await
            .expect("spawn client");
        assert!(!handle.is_connected(PeerId::random()).await.unwrap());
    }

    #[tokio::test]
    async fn a_sender_copy_asks_the_same_actor_from_a_task_of_its_own() {
        let handle = spawn(ClientConfig { secret: [9; 32], bootstrap: vec![], mdns: false })
            .await
            .expect("spawn client");
        let peer = PeerId::random();
        let sender = handle.sender();
        let copy = sender.clone();
        let asked = tokio::spawn(async move {
            futures::future::join(sender.is_connected(peer), copy.is_connected(peer)).await
        });
        let (first, second) = asked.await.unwrap();
        // ClientError does not compare: the Ok shape is the assertion.
        assert!(matches!((first, second), (Ok(false), Ok(false))));
        // The handle still asks the same actor.
        assert!(matches!(handle.is_connected(peer).await, Ok(false)));
        assert_eq!(sender_peer_id(&handle), handle.peer_id());
    }

    fn sender_peer_id(handle: &ClientHandle) -> PeerId {
        handle.sender().peer_id()
    }

    #[tokio::test]
    async fn is_connected_reports_a_stopped_actor() {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        drop(cmd_rx);
        let handle = ClientHandle {
            sender: ClientSender { peer_id: PeerId::random(), cmd_tx },
            push_rx,
            direct_gen: Arc::new(AtomicU64::new(0)),
            direct_rx: None,
        };
        assert!(matches!(
            handle.is_connected(PeerId::random()).await,
            Err(ClientError::ActorStopped)
        ));
    }

    #[test]
    fn mono_ns_is_non_decreasing() {
        let a = mono_ns();
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(mono_ns() > a);
    }

    #[test]
    fn dial_line_schema() {
        let line = dial_line(123, "12D3KooW", "bootstrap");
        assert_eq!(line, "{\"t\":\"dial\",\"ts_ns\":123,\"peer\":\"12D3KooW\",\"origin\":\"bootstrap\"}");
    }

    #[test]
    fn dial_peer_label_falls_back_to_addr() {
        // Regression (observed in the M3.6.1 campaign smoke run): the
        // orchestrator's seed addresses are bare /ip4/../udp/../quic-v1
        // (no /p2p segment) — the dial row must still be emitted, with the
        // peer label falling back to the address string; otherwise the
        // segment-1+2 distribution stays at n=0 forever and every
        // established connection is misattributed to peer_dial.
        let kp = libp2p::identity::ed25519::Keypair::generate();
        let peer = libp2p::PeerId::from(libp2p::identity::PublicKey::from(kp.public()));
        let with_peer: libp2p::Multiaddr =
            format!("/ip4/127.0.0.1/udp/41000/quic-v1/p2p/{peer}").parse().unwrap();
        assert_eq!(dial_peer_label(&with_peer), peer.to_string());
        let bare: libp2p::Multiaddr = "/ip4/127.0.0.1/udp/41000/quic-v1".parse().unwrap();
        assert_eq!(dial_peer_label(&bare), "/ip4/127.0.0.1/udp/41000/quic-v1");
    }

    #[test]
    fn conn_established_line_schema() {
        let line = conn_established_line(456, "12D3KooW", 812, true);
        assert_eq!(line, "{\"t\":\"conn_established\",\"ts_ns\":456,\"peer\":\"12D3KooW\",\"established_in_ms\":812,\"outgoing\":true}");
    }

    #[test]
    fn conn_failed_line_schema() {
        let line = conn_failed_line(789, "12D3KooW", "DialFailure");
        assert_eq!(line, "{\"t\":\"conn_failed\",\"ts_ns\":789,\"peer\":\"12D3KooW\",\"error\":\"DialFailure\"}");
    }

    #[test]
    fn conn_failed_line_escapes_json() {
        // The error string may contain quotes — the serde_json assembly must
        // escape them; a hand-rolled format! would produce a broken row.
        let line = conn_failed_line(1, "12D3KooW", "oops \"}\" {");
        assert!(serde_json::from_str::<serde_json::Value>(&line).is_ok());
    }

    #[test]
    fn identify_done_line_schema() {
        let line = identify_done_line(1000, "12D3KooW", 45, 7, true, None);
        assert_eq!(line, "{\"t\":\"identify_done\",\"ts_ns\":1000,\"peer\":\"12D3KooW\",\"since_conn_ms\":45,\"protocols\":7,\"relay_proto\":true}");
    }

    #[test]
    fn identify_done_line_with_error() {
        let line = identify_done_line(5, "12D3KooW", 0, 0, false, Some("StreamTimeout"));
        assert_eq!(line, "{\"t\":\"identify_done\",\"ts_ns\":5,\"peer\":\"12D3KooW\",\"since_conn_ms\":0,\"protocols\":0,\"relay_proto\":false,\"error\":\"StreamTimeout\"}");
    }

    #[test]
    fn kad_step_line_schema() {
        let line = kad_step_line(2000, "17", 2, false, 6, 4, 1, 1, 822);
        assert_eq!(line, "{\"t\":\"kad_step\",\"ts_ns\":2000,\"query\":\"17\",\"step\":2,\"last\":false,\"req\":6,\"succ\":4,\"fail\":1,\"pend\":1,\"dur_ms\":822}");
    }
}

/// docs/13 §9.2: the client is the only side that dials what mDNS finds.
/// These tests drive the actor's handlers directly on a hand-built `Client`
/// - no mDNS behaviour is ever installed here (test isolation, spec §9.6).
#[cfg(test)]
mod lan_discovery_tests {
    use super::*;
    use libp2p::Multiaddr;

    fn bare_client() -> Client {
        Client {
            swarm: build_swarm(keypair_from_secret([9; 32])).expect("swarm"),
            providers: HashMap::new(),
            rpcs: HashMap::new(),
            push_tx: mpsc::unbounded_channel().0,
            redialer: Redialer::new(),
            connected_at: HashMap::new(),
            mdns_peers: HashMap::new(),
            lan_peers: HashSet::new(),
            ocn_peers: HashSet::new(),
            bootstrap_peers: HashSet::new(),
            mdns_on: false,
            direct: direct::DirectState::new().0,
        }
    }

    fn identify_info(protocol_version: &str) -> identify::Info {
        identify::Info {
            public_key: keypair_from_secret([9; 32]).public(),
            protocol_version: protocol_version.into(),
            agent_version: "test/1.0.0".into(),
            listen_addrs: Vec::new(),
            protocols: Vec::new(),
            observed_addr: "/ip4/127.0.0.1".parse().unwrap(),
        }
    }

    fn mdns_addr(peer: PeerId, port: u16) -> Multiaddr {
        format!("/ip4/192.168.1.5/udp/{port}/quic-v1/p2p/{peer}").parse().unwrap()
    }

    /// One progress event of the provider query `id`.
    fn kad_progress(id: QueryId, ok: GetProvidersOk, last: bool) -> kad::Event {
        kad::Event::OutboundQueryProgressed {
            id,
            result: QueryResult::GetProviders(Ok(ok)),
            step: kad::ProgressStep {
                count: std::num::NonZeroUsize::new(1).expect("1 > 0"),
                last,
            },
            stats: kad::QueryStats::empty(),
        }
    }

    fn started_search(client: &mut Client) -> (QueryId, Arc<Mutex<ProviderSearch>>, oneshot::Receiver<Vec<PeerId>>) {
        let search = Arc::new(Mutex::new(ProviderSearch::default()));
        let (reply, rx) = oneshot::channel();
        client.on_command(Command::FindProviders {
            reply,
            search: Arc::clone(&search),
        });
        let id = search.lock().unwrap().id.expect("the search names its query");
        (id, search, rx)
    }

    /// Providers a peer reports before the query's last step are what the
    /// reply carries once that step arrives.
    #[tokio::test]
    async fn providers_reported_before_the_last_step_are_the_reply() {
        let mut client = bare_client();
        let (id, search, mut rx) = started_search(&mut client);
        let relay = PeerId::random();
        client.on_event(SwarmEvent::Behaviour(OcnBehaviourEvent::Kad(kad_progress(
            id,
            GetProvidersOk::FoundProviders {
                key: RecordKey::new(&RELAY_PROVIDER_KEY),
                providers: HashSet::from([relay]),
            },
            false,
        ))));
        assert!(
            matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the query is not over: no reply yet"
        );
        assert_eq!(search.lock().unwrap().found, HashSet::from([relay]));

        client.on_event(SwarmEvent::Behaviour(OcnBehaviourEvent::Kad(kad_progress(
            id,
            GetProvidersOk::FinishedWithNoAdditionalRecord { closest_peers: Vec::new() },
            true,
        ))));
        assert_eq!(rx.try_recv().unwrap(), vec![relay]);
        assert!(client.providers.is_empty(), "a finished search is forgotten");
    }

    /// A search the caller gave up on: the entry is gone, the query is
    /// finished (nothing keeps waiting on a peer that does not answer), and
    /// the last step it emits afterwards finds nothing to answer.
    #[tokio::test]
    async fn an_abandoned_search_is_forgotten_and_its_query_finished() {
        let mut client = bare_client();
        let (id, _search, mut rx) = started_search(&mut client);
        assert!(client.swarm.behaviour().kad.query(&id).is_some(), "the query is running");

        client.on_command(Command::AbandonFindProviders { id });

        assert!(client.providers.is_empty(), "the entry is gone");
        assert!(client.swarm.behaviour().kad.query(&id).is_none(), "the query is finished");
        client.on_event(SwarmEvent::Behaviour(OcnBehaviourEvent::Kad(kad_progress(
            id,
            GetProvidersOk::FinishedWithNoAdditionalRecord { closest_peers: Vec::new() },
            true,
        ))));
        assert!(
            matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Closed)),
            "nobody is answered for an abandoned search"
        );
        assert!(client.providers.is_empty());

        // Abandoning twice, or after the query ended by itself, is harmless.
        client.on_command(Command::AbandonFindProviders { id });
        assert!(client.providers.is_empty());
    }

    #[tokio::test]
    async fn an_mdns_neighbour_that_speaks_ocn_is_a_lan_peer() {
        let mut client = bare_client();
        let relay = PeerId::random();
        let addr = mdns_addr(relay, 4001);
        client.on_mdns(mdns::Event::Discovered(vec![(relay, addr.clone())]));
        // The address is kept bare for kad and tracked for redial with its /p2p.
        assert_eq!(client.mdns_peers[&relay], vec![multiaddr_without_peer(&addr)]);
        assert!(client.redialer.is_tracked(&relay));
        assert!(!client.lan_peers.contains(&relay), "identify has not answered yet");
        client.on_identified(relay, identify_info(ocn_net::protocol::IDENTIFY));
        assert!(client.lan_peers.contains(&relay));
    }

    #[tokio::test]
    async fn a_neighbour_that_is_not_ocn_is_dropped_and_never_remembered() {
        // Kubo / IPFS Desktop answer the same `_p2p._udp` mDNS query. It is
        // the identify protocol version that tells them apart.
        let mut client = bare_client();
        let stranger = PeerId::random();
        client.on_mdns(mdns::Event::Discovered(vec![(stranger, mdns_addr(stranger, 4001))]));
        assert!(client.redialer.is_tracked(&stranger));
        client.on_identified(stranger, identify_info("ipfs/0.0.0"));
        assert!(!client.lan_peers.contains(&stranger), "not an OCN node");
        assert!(!client.redialer.is_tracked(&stranger), "and never redialled");
    }

    #[tokio::test]
    async fn an_expired_mdns_address_is_forgotten_while_the_peer_keeps_its_other_address() {
        // A LAN relay that restarted on another port announces the new
        // address; when the old one expires only that one goes.
        let mut client = bare_client();
        let relay = PeerId::random();
        let old = mdns_addr(relay, 4001);
        let new = mdns_addr(relay, 4002);
        client.on_mdns(mdns::Event::Discovered(vec![(relay, old.clone())]));
        client.on_mdns(mdns::Event::Discovered(vec![(relay, new.clone())]));
        assert_eq!(client.mdns_peers[&relay].len(), 2);
        client.on_identified(relay, identify_info(ocn_net::protocol::IDENTIFY));
        client.on_mdns(mdns::Event::Expired(vec![(relay, old)]));
        assert_eq!(client.mdns_peers[&relay], vec![multiaddr_without_peer(&new)]);
        client.on_mdns(mdns::Event::Expired(vec![(relay, new)]));
        assert!(!client.mdns_peers.contains_key(&relay));
        assert!(!client.lan_peers.contains(&relay), "no address left: no longer a LAN relay");
        assert!(!client.redialer.is_tracked(&relay));
    }

    #[tokio::test]
    async fn an_expired_tracked_address_is_replaced_by_a_surviving_one() {
        // The redialer holds one address per peer and `track` replaces: when
        // the newest mDNS address expires while an older one survives, the
        // surviving one must become the redial target — otherwise the
        // redialer hammers the dead address forever and never retries the
        // live one.
        let mut client = bare_client();
        let relay = PeerId::random();
        let a = mdns_addr(relay, 4001);
        let b = mdns_addr(relay, 4002);
        client.on_mdns(mdns::Event::Discovered(vec![(relay, a.clone())]));
        client.on_mdns(mdns::Event::Discovered(vec![(relay, b.clone())]));
        client.on_mdns(mdns::Event::Expired(vec![(relay, b.clone())]));
        assert_eq!(client.mdns_peers[&relay], vec![multiaddr_without_peer(&a)]);
        client.redialer.on_disconnected(&relay);
        let due = tokio::time::timeout(std::time::Duration::from_secs(3), client.redialer.next_due())
            .await
            .expect("a live redial target must still answer the timer")
            .expect("the peer stays tracked");
        assert_eq!(due, a, "the surviving address is the new redial target, not the expired one");
        client.on_mdns(mdns::Event::Expired(vec![(relay, a)]));
        assert!(!client.redialer.is_tracked(&relay));
    }

    #[tokio::test]
    async fn a_rediscovered_peer_with_cached_identify_is_a_lan_peer_again() {
        // set_mdns(false) forgets the mDNS bookkeeping but keeps the
        // established connection, so turning mDNS on again re-discovers a
        // peer that will never re-identify on that connection (the periodic
        // re-identify interval is 1 h). The cached OCN identify result must
        // re-mark it as a LAN peer without a new identify exchange.
        let mut client = bare_client();
        let relay = PeerId::random();
        let addr = mdns_addr(relay, 4001);
        client.on_mdns(mdns::Event::Discovered(vec![(relay, addr.clone())]));
        client.on_identified(relay, identify_info(ocn_net::protocol::IDENTIFY));
        assert!(client.lan_peers.contains(&relay));
        client.forget_mdns_addresses();
        assert!(client.lan_peers.is_empty(), "off: the LAN is forgotten");
        client.on_mdns(mdns::Event::Discovered(vec![(relay, addr)]));
        assert!(client.lan_peers.contains(&relay), "on again: the cached identify re-marks the peer");
    }

    #[tokio::test]
    async fn turning_mdns_off_forgets_its_addresses_except_bootstrap_peers() {
        let mut client = bare_client();
        let boot = PeerId::random();
        let lan = PeerId::random();
        client.bootstrap_peers.insert(boot);
        // spawn() tracks every bootstrap address before the actor ever sees an
        // mDNS event; reproduce that state here so the assertion below means
        // "the tracker entry survives", not "the entry was invented".
        client.redialer.track(&mdns_addr(boot, 4001));
        client.on_mdns(mdns::Event::Discovered(vec![(boot, mdns_addr(boot, 4001)), (lan, mdns_addr(lan, 4002))]));
        client.on_identified(lan, identify_info(ocn_net::protocol::IDENTIFY));
        client.forget_mdns_addresses();
        assert!(client.mdns_peers.is_empty());
        assert!(client.lan_peers.is_empty());
        // The bootstrap peer keeps its redial target: it is a real bootstrap.
        assert!(client.redialer.is_tracked(&boot));
        assert!(!client.redialer.is_tracked(&lan));
    }

    #[tokio::test]
    async fn turning_off_what_is_off_answers_ok_without_installing_anything() {
        let handle = spawn(ClientConfig { secret: [9; 32], bootstrap: vec![], mdns: false })
            .await
            .expect("spawn client");
        handle.set_mdns(false).await.expect("no-op");
        assert!(handle.lan_peers().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_unsupported_blob_protocol_comes_back_as_blob_unsupported() {
        let mut client = bare_client();
        let peer = PeerId::random();
        let id = client.swarm.behaviour_mut().blob.send_request(&peer, vec![0]);
        let (reply, rx) = oneshot::channel();
        client.rpcs.insert((Kind::Blob, id), reply);
        client.on_response(
            Kind::Blob,
            request_response::Event::OutboundFailure {
                peer,
                request_id: id,
                error: request_response::OutboundFailure::UnsupportedProtocols,
            },
        );
        assert!(
            matches!(rx.await, Ok(Err(ClientError::BlobUnsupported))),
            "a relay without the blob protocol must be told apart from a network failure"
        );
    }
}
