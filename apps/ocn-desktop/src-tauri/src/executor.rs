//! The command executor: `ServiceCore` wraps one `ChatService` and maps
//! every `Command` onto the ocn-chat service layer (M5.3 shell core).
//! Arms stay thin mapping; the AddContact arm composes the M5.2 closed
//! loop exactly as relay_e2e::qr_handshake does on the scanner side.
//! Identity lifecycle commands (create/restore/import) are NOT here:
//! they run at the main.rs layer before the pump task exists (spec §2).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

// The LAN discovery test seam's recorder (docs/13 section 9.6).
#[cfg(test)]
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

use ocn_chat::card::CardValidity;
use ocn_chat::chat::{
    display_name_for, AppliedContact, ChatError, ChatEvent, ChatService, INVITE_TTL_MS,
};
use ocn_chat::profile::PictureError;
use ocn_chat::{NewAttachment, RetryPlan};
use ocn_client::store::{
    ChatConversationDetail, ChatConversationRow, ChatProfileRow, ChatUsage, ClientStoreError,
    CHAT_INVITE_DECLINED, CHAT_REQUEST_KIND_CONTACT, CHAT_ROW_KIND_GROUP_INVITE,
    CHAT_ROW_KIND_INVITE_ACCEPTED, CHAT_ROW_KIND_SYSTEM,
};
use ocn_client::{ClientConfig, RelayInfo};
use ocn_proto::v1::GroupAdmissionTicket;
use rand::RngCore;

use crate::jobs::{Job, JobKind, JobQueue, Unit, UnitRun};
use crate::protocol::{
    attachment_row_kind, hex, media_row_kind, AddContactOutcome, AttachmentInfoDto,
    CardValidityDto, ChatEventDto, ChatStorageDto, ChatStorageEntryDto, Command, CommandError,
    ContactRequestOutDto, ConversationDto, GapEntry, IdentityDto, InviteRequestDto,
    PendingInviteDto, PictureDto, RelayViewDto, Reply, RowKindDto, StatusDto, StickerInfoDto,
};
use crate::qr::qr_matrix;

/// Client config for shell-opened services: the secret is replaced by the
/// derived device secret inside `ChatService::open`. Bootstrap relays come
/// from [`crate::bootstrap::bootstrap_relays`] over the injected app
/// config dir (`OCN_BOOTSTRAP` env, then `relays.txt`, then the built-in
/// seed relay) — every lifecycle open (create/restore/open_persisted)
/// dials real relays.
pub fn client_config(config_dir: &Path) -> ClientConfig {
    ClientConfig {
        secret: [0; 32],
        bootstrap: crate::bootstrap::bootstrap_relays(config_dir),
        mdns: false,
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// How long a start may go without a single relay link before the pump
/// turns LAN discovery on by itself (docs/13 section 9.2): a node that
/// reaches no public relay in that time is probably behind a corporate
/// firewall or offline, and a relay on the local network is then the only
/// way in.
pub const MDNS_FALLBACK_AFTER: Duration = Duration::from_secs(10);

/// How long the pump waits before another relay search once a search
/// found nothing new while a relay link is up. A start that reaches one
/// public relay of two would otherwise search every sync tick — each
/// search a DHT query plus advertisement round trips — for a second
/// relay the network does not have. Nothing found and no link at all
/// keeps the sync-tick cadence, as does a search that found a relay.
pub const RELAY_SEARCH_BACKOFF: Duration = Duration::from_secs(5 * 60);

/// The LAN discovery (mDNS) switch as the status bar reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LanDiscovery {
    pub enabled: bool,
    /// The pump's fallback turned it on, not the user: shown, never
    /// persisted.
    pub auto: bool,
}

impl LanDiscovery {
    pub const OFF: Self = Self {
        enabled: false,
        auto: false,
    };
}

/// What the mDNS fallback does at its deadline (docs/13 section 9.6: a
/// pure decision, no real waiting in tests).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MdnsFallback {
    /// The grace period is still running.
    Wait,
    /// A relay linked inside it: stay off, and drop the fallback.
    Linked,
    /// No link: turn LAN discovery on, once.
    TurnOn,
}

pub fn mdns_fallback_decision(
    started_at: Instant,
    grace: Duration,
    now: Instant,
    any_relay_linked: bool,
) -> MdnsFallback {
    if now.saturating_duration_since(started_at) < grace {
        MdnsFallback::Wait
    } else if any_relay_linked {
        MdnsFallback::Linked
    } else {
        MdnsFallback::TurnOn
    }
}

/// The peers named by the bootstrap addresses (`/p2p/<id>`): the relays
/// the client dialed at spawn, before any discovery answer. An address
/// without the segment names no peer to ask the swarm about.
fn bootstrap_peer_ids(addrs: &[libp2p::Multiaddr]) -> HashSet<libp2p::PeerId> {
    addrs
        .iter()
        .filter_map(|addr| {
            addr.iter().find_map(|protocol| match protocol {
                libp2p::multiaddr::Protocol::P2p(peer) => Some(peer),
                _ => None,
            })
        })
        .collect()
}

/// The name the list shows (V1.1-B spec §6): the local remark, then the
/// synced nickname, then the short-id default. Groups keep their row name.
fn shown_name(row: &ChatConversationRow, profile: Option<&ChatProfileRow>) -> String {
    let fallback = match row.peer_user_id {
        Some(peer) => display_name_for(&peer),
        None => display_name_for(&row.group_id),
    };
    if row.kind != "dm" {
        return row.display_name.clone().unwrap_or(fallback);
    }
    row.display_name
        .clone()
        .or_else(|| profile.map(|p| p.nickname.clone()).filter(|nickname| !nickname.is_empty()))
        .unwrap_or(fallback)
}

/// What the list shows of a conversation's last row: the text of a
/// message, or the type of a line it words itself — "invite accepted"
/// (2026-11-29), a group invite card, a group system line (V1.2 spec
/// §7.1) — plus who sent / acted, for a group's "Name: text" preview.
struct LastRow {
    preview: Option<String>,
    kind: Option<RowKindDto>,
    inbound: Option<bool>,
    at_ms: Option<u64>,
    sender_name: Option<String>,
    system_event: Option<u32>,
}

/// The picture the list shows (spec §6): the local one, then the profile's.
fn shown_picture(row: &ChatConversationRow, profile: Option<&ChatProfileRow>) -> Option<PictureDto> {
    let local = row.local_avatar.as_ref().zip(row.local_avatar_mime.as_deref());
    let synced = profile.and_then(|p| p.avatar.as_ref().zip(p.avatar_mime.as_deref()));
    let (bytes, mime) = local.or(synced)?;
    Some(PictureDto { mime: mime.to_string(), bytes: bytes.clone() })
}

/// The manager's rows (spec 2026-11-28 §6.2): every established
/// conversation that is on the chats list, largest first (the id breaks a
/// tie); an empty one at 0 / 0, since `chat_usage` only lists groups that
/// still have rows. A group whose rows outlived their conversation row is
/// left out, here and in the sum, and so is a removed (`hidden`)
/// conversation: it has no history to manage, and a row that stays after
/// Delete would read as "not deleted".
fn storage_entries(
    usage: Vec<ChatUsage>,
    established: &HashSet<[u8; 32]>,
) -> Vec<ChatStorageEntryDto> {
    let usage: HashMap<[u8; 32], ChatUsage> = usage
        .into_iter()
        .map(|entry| (entry.group_id, entry))
        .collect();
    let mut entries: Vec<ChatStorageEntryDto> = established
        .iter()
        .map(|group_id| match usage.get(group_id) {
            Some(entry) => ChatStorageEntryDto {
                group_id: hex(group_id),
                messages: entry.messages,
                bytes: entry.bytes,
            },
            // Established, but nothing stored yet (or all of it gone).
            None => ChatStorageEntryDto {
                group_id: hex(group_id),
                messages: 0,
                bytes: 0,
            },
        })
        .collect();
    entries.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.group_id.cmp(&b.group_id)));
    entries
}

/// Run `compact` after a clear that took `messages` rows (spec §6.3):
/// nothing to free means no VACUUM. A failed compaction is logged and
/// forgotten — the deletion itself is already committed.
fn compact_after(messages: u64, compact: impl FnOnce() -> Result<(), ClientStoreError>) {
    if messages == 0 {
        return;
    }
    if let Err(err) = compact() {
        tracing::warn!(error = %err, "store compaction after a clear failed");
    }
}

/// V1.1-C spec §7.1: the expired set moves to `current` and every group
/// that entered or left it is one ConversationUpdated — the list re-reads
/// and the chat page shows or forgets the line. An unchanged set is silent.
fn ticket_expiry_events(
    previous: &mut HashSet<[u8; 32]>,
    current: &[([u8; 32], bool)],
) -> Vec<ChatEvent> {
    let mut next = HashSet::new();
    let mut events = Vec::new();
    for (group_id, expired) in current {
        if !expired {
            continue;
        }
        next.insert(*group_id);
        if !previous.contains(group_id) {
            events.push(ChatEvent::ConversationUpdated { group_id: *group_id });
        }
    }
    for group_id in previous.difference(&next) {
        events.push(ChatEvent::ConversationUpdated { group_id: *group_id });
    }
    *previous = next;
    events
}

/// When a pending invite stops being acceptable: creation + TTL.
fn invite_expires_at_ms(created_at_ms: u64) -> u64 {
    created_at_ms + INVITE_TTL_MS
}

/// One relay's latest RTT probe: when it ran and what it found. `None`
/// means the relay did not answer within the budget, and replaces any
/// sample an earlier probe left.
#[derive(Clone, Copy)]
struct RttProbe {
    at_ms: u64,
    rtt_ms: Option<u64>,
}

/// A successful probe older than this is no longer shown.
const RTT_FRESH_MS: u64 = 30_000;
/// A relay that failed its probe waits this long before the next one, so
/// a relay that holds a connection but never answers costs one bounded
/// probe per interval instead of one per panel read.
const RTT_RETRY_MS: u64 = 30_000;
/// The whole budget for one probe. The handshake RPC alone waits up to
/// 10 s, and the pump serves no other command until this one returns.
const RTT_PROBE_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// The RTT a panel row shows for the relay's last probe: the value of a
/// successful probe younger than `RTT_FRESH_MS`, else None.
fn shown_rtt(probe: Option<RttProbe>, now_ms: u64) -> Option<u64> {
    let probe = probe?;
    if probe.rtt_ms.is_none() || now_ms.saturating_sub(probe.at_ms) >= RTT_FRESH_MS {
        return None;
    }
    probe.rtt_ms
}

/// Whether a panel read measures this relay: only relays with a live
/// connection the user did not block, and a failed probe is not retried
/// within `RTT_RETRY_MS`.
fn probe_due(probe: Option<RttProbe>, connected: bool, blocked: bool, now_ms: u64) -> bool {
    if !connected || blocked {
        return false;
    }
    match probe {
        None => true,
        Some(p) => match p.rtt_ms {
            Some(_) => true,
            None => now_ms.saturating_sub(p.at_ms) >= RTT_RETRY_MS,
        },
    }
}

/// Run one RTT measurement under a budget; a relay that answers late or
/// not at all counts as failed.
async fn bounded_probe<F: std::future::Future<Output = Result<u64, ChatError>>>(
    budget: std::time::Duration,
    measurement: F,
) -> Option<u64> {
    tokio::time::timeout(budget, measurement).await.ok()?.ok()
}

/// Test seam for the pump's background relay search: sweeps park here
/// until the test answers them, so a test can hold a search open for as
/// long as it likes and ask what the loop answered meanwhile. A gated
/// sweep starts no task at all: the test answers in its place through
/// the same channel the sweep would have used.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct DiscoveryGate {
    held: Mutex<std::collections::VecDeque<mpsc::UnboundedSender<Sweep>>>,
}

#[cfg(test)]
impl DiscoveryGate {
    /// Park one sweep: its `done` sender waits here for the test's answer.
    fn hold(&self, done: mpsc::UnboundedSender<Sweep>) {
        self.held.lock().unwrap().push_back(done);
    }

    /// How many sweeps were parked and not answered yet.
    pub fn parked(&self) -> usize {
        self.held.lock().unwrap().len()
    }

    /// Answer the oldest parked sweep the way the network would have:
    /// the relays it found (a search that ended in time), or `None` for a
    /// failed sweep. False when no sweep was parked.
    pub fn answer(&self, found: Option<Vec<RelayInfo>>) -> bool {
        let found = found.map(|found| (found, true));
        let done = self.held.lock().unwrap().pop_front();
        done.is_some_and(|done| done.send(found).is_ok())
    }
}

/// A relay search is due while fewer than two discovered relays hold a
/// live connection (the R2 redundancy the send path wants).
fn search_due(linked: usize) -> bool {
    linked < 2
}

/// One sweep's outcome, as the sweep task reports it: the relays it found
/// and whether its provider search ended in time — `false` when peers
/// that did not answer held it past the deadline, so relays may be missing
/// from the list and a cached relay's absence proves nothing. `None` for a
/// failed sweep.
pub(crate) type Sweep = Option<(Vec<RelayInfo>, bool)>;

/// Merge one discovery sweep into the cached relay list. What the sweep
/// found leads, in its order; a cached relay the sweep did not see trails
/// and gains a miss, and is dropped after three misses in a row (a relay
/// that is merely late to answer must not vanish). A search that did not
/// end in time (`complete` false) adds no miss: it did not look everywhere.
/// Returns whether the set of relays changed: the sweep's order is not
/// stable (providers come out of a hash set), so the same relays in another
/// order are not a find.
fn merge_discovery(
    relays: &mut Vec<RelayInfo>,
    misses: &mut HashMap<[u8; 32], u32>,
    found: &[RelayInfo],
    complete: bool,
) -> bool {
    if found.is_empty() {
        return false;
    }
    let old = std::mem::take(relays);
    let mut seen = HashSet::new();
    let mut merged: Vec<RelayInfo> = Vec::with_capacity(old.len() + found.len());
    for relay in found {
        if seen.insert(relay.public_key) {
            misses.remove(&relay.public_key);
            merged.push(relay.clone());
        }
    }
    for relay in &old {
        if seen.contains(&relay.public_key) {
            continue;
        }
        if !complete {
            merged.push(relay.clone());
            continue;
        }
        let count = misses.entry(relay.public_key).or_insert(0);
        *count += 1;
        if *count < 3 {
            merged.push(relay.clone());
        }
    }
    let same_set = old.len() == merged.len() && old.iter().all(|relay| merged.contains(relay));
    *relays = merged;
    !same_set
}

/// The panel's Remove is for a relay that holds no link; one that does is
/// muted with Block instead.
fn ensure_removable(peer_id: [u8; 32], connected: &HashSet<[u8; 32]>) -> Result<(), CommandError> {
    if connected.contains(&peer_id) {
        return Err(CommandError::new(
            "relay_connected",
            "a relay that holds a link cannot be removed; block it instead",
        ));
    }
    Ok(())
}

/// The groups whose routes this device follows: every conversation, plus
/// — until a removed invite can no longer be accepted — a conversation
/// whose invite the user removed (ruling B11). Each resend tick re-dates
/// the welcome on the relay (`created_at_ms` = resend time + a full TTL),
/// so the last resent welcome stays acceptable for up to 2 * INVITE_TTL_MS
/// after the invite's creation; the grace entry covers that whole window
/// (see the `RemovePendingInvite` arm). Expired entries are dropped on the
/// way; a conversation is never listed twice.
fn tracked_groups(
    conversations: &[[u8; 32]],
    removed: &mut Vec<([u8; 32], u64)>,
    now_ms: u64,
) -> Vec<[u8; 32]> {
    removed.retain(|(_, expires_at_ms)| *expires_at_ms > now_ms);
    let mut groups = conversations.to_vec();
    for (group_id, _) in removed.iter() {
        if !conversations.contains(group_id) {
            groups.push(*group_id);
        }
    }
    groups
}

pub struct ServiceCore {
    /// Crate-visible only so the pump's tests can seed store rows
    /// directly (the brief's `seed` closure reads `core.chat`).
    pub(crate) chat: ChatService,
    /// Last discovery cache (RelayInfo carries the libp2p PeerId submit
    /// and sync need); refreshed at startup, on demand, and while fewer
    /// than two relays hold a live connection.
    relays: Vec<RelayInfo>,
    /// Consecutive sweeps without a cached relay, by public key.
    discovery_misses: HashMap<[u8; 32], u32>,
    /// A relay search is running (the status bar shows it).
    relay_searching: bool,
    /// Until when a search that found nothing new (with a link up) put
    /// the next one off; `None` when the next due check searches.
    relay_search_backoff: Option<Instant>,
    /// Test seam (pump tests): when set, a background sweep is reported
    /// to the gate and never asked of the network until the test answers it.
    #[cfg(test)]
    discovery_gate: Option<Arc<DiscoveryGate>>,
    /// Each relay's latest RTT probe by public key (never persisted, spec R14).
    rtt_probes: HashMap<[u8; 32], RttProbe>,
    /// Pump health for the ServiceStatus command (updated by the pump task).
    consecutive_failures: u32,
    last_error: Option<String>,
    /// Shown through `IdentityDto` for the "backup not confirmed" dot
    /// (V1.1-A §7.3). Owned by the pump's Session, mirrored here.
    backup_confirmed: bool,
    /// Groups whose pending invite the user removed, with the moment the
    /// invite would have expired (ruling B11): until then their route
    /// stays subscribed and synced, so a peer who joins late is heard.
    /// Memory only (spec §1.3).
    removed_invite_routes: Vec<([u8; 32], u64)>,
    /// Established conversations whose member ticket ran out, last tick
    /// (V1.1-C spec §7.1): each change to this set is one
    /// ConversationUpdated. Memory only.
    expired_tickets: HashSet<[u8; 32]>,
    /// Chat events a command produced, for the pump to emit after the
    /// reply (the executor owns no sink).
    events: Vec<ChatEvent>,
    /// The pump's job queue (stability batch spec §5): rounds planned,
    /// taken one unit per wake-up. Empty between ticks.
    jobs: JobQueue,
    /// The round whose units are being taken; None when none is running.
    current_job: Option<Job>,
    /// "Find now" asked for: the pump starts the search right behind the
    /// reply (spec §5.4).
    manual_search_requested: bool,
    /// Test seam (pump tests): while the gate is closed the job arm of
    /// the loop is not ready.
    #[cfg(test)]
    unit_gate: Option<Arc<crate::jobs::UnitGate>>,
    /// The LAN discovery switch (docs/13 section 9.2), mirrored for the
    /// status bar.
    lan_discovery: LanDiscovery,
    /// The LAN direct file transfer switch (LAN direct transfer spec
    /// §8), mirrored for the status bar and the send gate.
    lan_direct: bool,
    /// Start moment and grace period of the mDNS fallback while it is
    /// pending; `None` once decided, or when discovery is already on.
    mdns_fallback: Option<(Instant, Duration)>,
    /// The bootstrap peers (docs/13 section 9.2): a connected one is a
    /// linked relay for the fallback even before the discovery cache
    /// names it.
    bootstrap_peers: HashSet<libp2p::PeerId>,
    /// Test seam: what `set_lan_discovery` was asked, instead of the
    /// network (docs/13 section 9.6: no test but the lan_discovery
    /// integration test opens mDNS).
    #[cfg(test)]
    lan_discovery_recorder: Option<Arc<Mutex<Vec<bool>>>>,
    /// Test seam: what `set_lan_direct` was asked, instead of listening
    /// on the LAN (the chat service's own tests cover the listening).
    #[cfg(test)]
    lan_direct_recorder: Option<Arc<Mutex<Vec<bool>>>>,
    /// Test seam (pump tests): chat events the next `poll_transfers`
    /// hands back, as a finished job would report them.
    #[cfg(test)]
    transfer_events: Vec<ChatEvent>,
}

impl ServiceCore {
    pub fn new(chat: ChatService) -> Self {
        let bootstrap_peers = bootstrap_peer_ids(chat.bootstrap());
        Self {
            chat,
            relays: Vec::new(),
            discovery_misses: HashMap::new(),
            relay_searching: false,
            relay_search_backoff: None,
            #[cfg(test)]
            discovery_gate: None,
            rtt_probes: HashMap::new(),
            consecutive_failures: 0,
            last_error: None,
            backup_confirmed: false,
            removed_invite_routes: Vec::new(),
            expired_tickets: HashSet::new(),
            events: Vec::new(),
            jobs: JobQueue::default(),
            current_job: None,
            manual_search_requested: false,
            #[cfg(test)]
            unit_gate: None,
            lan_discovery: LanDiscovery::OFF,
            lan_direct: false,
            mdns_fallback: None,
            bootstrap_peers,
            #[cfg(test)]
            lan_discovery_recorder: None,
            #[cfg(test)]
            lan_direct_recorder: None,
            #[cfg(test)]
            transfer_events: Vec::new(),
        }
    }

    /// Seed the discovery cache without a live network (executor tests).
    #[cfg(test)]
    pub(crate) fn set_relays_for_test(&mut self, relays: Vec<RelayInfo>) {
        self.relays = relays;
    }

    /// Whether a relay search is due: fewer than two discovered relays
    /// hold a live connection, and no back-off is running.
    pub async fn relay_search_due(&mut self) -> bool {
        let linked = self.live_relay_count().await as usize;
        self.search_due(linked, Instant::now())
    }

    /// `relay_search_due` on a link count the caller read: with no link
    /// at all the back-off is dropped — finding a relay is the only way
    /// forward, whatever the last search saw.
    fn search_due(&mut self, linked: usize, now: Instant) -> bool {
        if linked == 0 {
            self.relay_search_backoff = None;
            return true;
        }
        if self.relay_search_backoff.is_some_and(|until| now < until) {
            return false;
        }
        search_due(linked)
    }

    /// The pump's own relay search, started: the flag goes up and any
    /// back-off is over — the first tick after a search was due lands here.
    pub fn begin_relay_search(&mut self) {
        self.relay_search_backoff = None;
        self.relay_searching = true;
    }

    /// The pump's own relay search, over. A search that found nothing
    /// new while a relay is linked puts the next one off
    /// (`RELAY_SEARCH_BACKOFF`); one that found a relay, or ran with no
    /// link at all, leaves the sync-tick cadence alone.
    pub async fn end_relay_search(&mut self, changed: bool) {
        let linked = self.live_relay_count().await as usize;
        self.search_ended(linked, changed, Instant::now());
    }

    /// `end_relay_search` on a link count the caller read.
    fn search_ended(&mut self, linked: usize, changed: bool, now: Instant) {
        self.relay_searching = false;
        self.relay_search_backoff = if !changed && linked > 0 {
            Some(now + RELAY_SEARCH_BACKOFF)
        } else {
            None
        };
    }

    /// A manual "find now" ends any back-off: the next due check
    /// decides on its own.
    pub(crate) fn clear_relay_search_backoff(&mut self) {
        self.relay_search_backoff = None;
    }

    /// Stability batch spec §5.5: a job unit that held the pump this long
    /// is said on a warn line, for the log file.
    const UNIT_WARN_AFTER: Duration = Duration::from_secs(3);

    /// "Find now" asked for: the pump takes it once.
    pub(crate) fn take_manual_search_request(&mut self) -> bool {
        std::mem::take(&mut self.manual_search_requested)
    }

    /// Whether the job arm of the pump has a unit to take now.
    pub(crate) fn jobs_pending(&self) -> bool {
        (self.current_job.is_some() || !self.jobs.is_idle()) && self.unit_gate_open()
    }

    #[cfg(not(test))]
    fn unit_gate_open(&self) -> bool {
        true
    }

    #[cfg(test)]
    fn unit_gate_open(&self) -> bool {
        self.unit_gate.as_ref().map_or(true, |gate| gate.is_open())
    }

    #[cfg(not(test))]
    fn take_unit_permit(&self) -> bool {
        true
    }

    #[cfg(test)]
    fn take_unit_permit(&self) -> bool {
        self.unit_gate
            .as_ref()
            .map_or(true, |gate| gate.take_permit())
    }

    /// Test seam (pump tests, stability batch spec §9): hold every job
    /// unit until the test releases it.
    #[cfg(test)]
    pub(crate) fn hold_units(&mut self) -> Arc<crate::jobs::UnitGate> {
        let gate = Arc::new(crate::jobs::UnitGate::default());
        self.unit_gate = Some(Arc::clone(&gate));
        gate
    }

    /// Pump tests cannot build an MLS conversation: start from "the
    /// ticket expired", the way `a_sync_tick_reports_a_conversation_that_
    /// recovered_from_an_expired_ticket` does, so the sync round's last
    /// unit has one event to report.
    #[cfg(test)]
    pub(crate) fn seed_expired_conversation(&mut self, group_id: [u8; 32]) {
        self.chat
            .core()
            .store()
            .chat_upsert_conversation(&ChatConversationRow {
                group_id,
                kind: "dm".into(),
                display_name: Some("Ada".into()),
                note: None,
                pending_peer: false,
                created_at_ms: 1_800_000_000_000,
                peer_user_id: Some([7u8; 32]),
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
        self.expired_tickets.insert(group_id);
    }

    /// Plan a round and put it in the queue (R4). What the ticks and the
    /// search's end call; the pump takes the units one at a time.
    pub(crate) fn enqueue_job(&mut self, kind: JobKind) {
        if let Some(job) = self.plan(kind) {
            let running = self.current_job.as_ref().map(Job::kind);
            self.jobs.enqueue(job, running);
        }
    }

    /// One unit of the round at the head (stability batch spec §5.3 R1),
    /// for the pump's job arm. `Idle` when nothing may run now.
    pub(crate) async fn run_next_unit(&mut self) -> UnitRun {
        // Ruling P5: the permit comes before anything is taken. A closed
        // gate leaves the queue as it is — no "again" mark is spent, no
        // waiting round becomes the running one.
        if !self.take_unit_permit() {
            return UnitRun::Idle;
        }
        if self.current_job.is_none() {
            // R4: a round asked for again while one of its kind ran is
            // planned now, on the relays of this moment.
            if let Some(kind) = self.jobs.pop_rerun() {
                self.enqueue_job(kind);
            }
        }
        let Some(mut job) = self.current_job.take().or_else(|| self.jobs.pop_front()) else {
            return UnitRun::Idle;
        };
        let round = job.kind().label();
        let ran = self.step(&mut job).await;
        if job.is_empty() {
            drop(job);
        } else {
            self.current_job = Some(job);
        }
        let drained = self.current_job.is_none() && self.jobs.is_idle();
        // A round whose last units were all dropped on the way (R2, R3)
        // still ran: its permit is spent and the queue changed.
        let (label, events) = ran.unwrap_or((round, Vec::new()));
        UnitRun::Ran {
            label,
            events,
            drained,
        }
    }

    /// Take and run the job's next runnable unit. `None`: the job has
    /// nothing left to run. The unit's events are returned (R5); a
    /// unit's own failure is handled where the old tick handled it, and
    /// the round goes on.
    async fn step(&mut self, job: &mut Job) -> Option<(&'static str, Vec<ChatEvent>)> {
        let unit = job.next_runnable(|group| self.chat.core().route_is_followed(group))?;
        let label = unit.label();
        let started = Instant::now();
        let events = self.run_unit(job, unit).await;
        let elapsed = started.elapsed();
        if elapsed > Self::UNIT_WARN_AFTER {
            tracing::warn!(
                job = job.kind().label(),
                unit = label,
                waiting = ?self.jobs.labels(),
                elapsed_ms = elapsed.as_millis() as u64,
                "a job unit held the pump for more than three seconds"
            );
        }
        #[cfg(test)]
        if let Some(gate) = &self.unit_gate {
            gate.passed(label);
        }
        Some((label, events))
    }

    /// A whole round in one go, for the whole-round forms the tests
    /// call. The pump takes the units one at a time (`run_next_unit`).
    #[cfg(test)]
    async fn run_whole(&mut self, kind: JobKind) -> Vec<ChatEvent> {
        let mut events = Vec::new();
        if let Some(mut job) = self.plan(kind) {
            while let Some((_, more)) = self.step(&mut job).await {
                events.extend(more);
            }
        }
        events
    }

    /// The sweeps of one relay search and the delay before each, shared
    /// by the pump's background search and the synchronous one.
    pub(crate) fn discovery_delays(&self) -> &'static [u64] {
        if self.relays.is_empty() {
            &[0, 200, 400, 800]
        } else {
            &[0]
        }
    }

    /// Merge one discovery sweep's result into the cached relay list (the
    /// step the pump's background search takes as each sweep answers).
    /// Returns true when the list changed.
    pub fn merge_discovered(&mut self, found: &[RelayInfo], complete: bool) -> bool {
        merge_discovery(&mut self.relays, &mut self.discovery_misses, found, complete)
    }

    /// One discovery sweep, on a task of its own: the caller's loop keeps
    /// answering commands while the DHT query and the advertisement round
    /// trips run. The outcome lands on `done` — the relays found, or
    /// `None` when the sweep failed (a failed sweep is not a change).
    pub fn start_discovery_sweep(
        &mut self,
        delay: Duration,
        done: &mpsc::UnboundedSender<Sweep>,
    ) {
        let sender = self.chat.handle().sender();
        let done = done.clone();
        #[cfg(test)]
        if let Some(gate) = &self.discovery_gate {
            gate.hold(done);
            return;
        }
        let sweep = async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            match sender.discover_relays_checked().await {
                Ok(sweep) => {
                    let _ = done.send(Some(sweep));
                }
                Err(err) => {
                    tracing::info!(error = %err, "relay discovery sweep failed");
                    let _ = done.send(None);
                }
            }
        };
        tokio::spawn(sweep);
    }

    /// Test seam (pump tests): from now on `start_discovery_sweep` parks
    /// every sweep instead of asking the network; the returned gate
    /// answers them.
    #[cfg(test)]
    pub(crate) fn hold_discovery_sweeps(&mut self) -> Arc<DiscoveryGate> {
        let gate = Arc::new(DiscoveryGate::default());
        self.discovery_gate = Some(Arc::clone(&gate));
        gate
    }

    /// How many bootstrap peers the identity was opened with: the
    /// "service started" line says it.
    pub(crate) fn bootstrap_count(&self) -> usize {
        self.bootstrap_peers.len()
    }

    /// Discovered relays with a live connection right now.
    pub async fn live_relay_count(&self) -> u32 {
        self.linked_relays().await.map_or(0, |set| set.len() as u32)
    }

    /// Whether any relay is linked for the mDNS fallback (docs/13 section
    /// 9.2): a discovered relay with a live connection, or a bootstrap
    /// peer with one. The discovery cache fills only after the first relay
    /// search answered; on a slow link that search times out while the
    /// bootstrap relay is already connected, and the fallback must not
    /// then turn LAN discovery on with the status bar saying no public
    /// relay is linked. A peer the swarm cannot answer about counts as
    /// not connected.
    pub async fn any_relay_linked(&self) -> bool {
        if self.live_relay_count().await > 0 {
            return true;
        }
        let handle = self.chat.handle();
        for peer in &self.bootstrap_peers {
            if matches!(handle.is_connected(*peer).await, Ok(true)) {
                return true;
            }
        }
        false
    }

    /// Whether a relay search is running.
    pub fn relay_searching(&self) -> bool {
        self.relay_searching
    }

    #[cfg(test)]
    pub(crate) fn set_relay_searching(&mut self, searching: bool) {
        self.relay_searching = searching;
    }

    /// The LAN discovery switch as the status bar reports it: on while the
    /// direct transfer runs mDNS, whatever the user's own switch says.
    pub fn lan_discovery_state(&self) -> LanDiscovery {
        crate::lan_direct::lan_discovery_reported(self.lan_discovery, self.lan_direct)
    }

    /// Turn LAN discovery on or off (docs/13 section 9.2). `auto` marks
    /// the pump's own fallback; the user's switch passes false. A manual
    /// call is the user's word: it disarms a pending fallback and clears
    /// the automatic mark, even when the switch itself does not move.
    /// Returns true when the reported state changed (the switch moved, or
    /// the mark went), false for a pure no-op. Test builds record the ask
    /// instead of opening mDNS.
    pub async fn set_lan_discovery(&mut self, enabled: bool, auto: bool) -> Result<bool, CommandError> {
        if !auto {
            self.mdns_fallback = None;
        }
        if self.lan_discovery.enabled == enabled {
            let cleared = !auto && self.lan_discovery.auto;
            self.lan_discovery.auto &= auto;
            return Ok(cleared);
        }
        #[cfg(not(test))]
        self.chat.set_lan_discovery(enabled).await.map_err(command_error)?;
        #[cfg(test)]
        if let Some(recorder) = &self.lan_discovery_recorder {
            recorder.lock().unwrap().push(enabled);
        }
        self.lan_discovery = LanDiscovery {
            enabled,
            auto: enabled && auto,
        };
        Ok(true)
    }

    /// Where `set_lan_discovery` records its asks in tests.
    #[cfg(test)]
    pub(crate) fn record_lan_discovery_for_test(&mut self, recorder: Arc<Mutex<Vec<bool>>>) {
        self.lan_discovery_recorder = Some(recorder);
    }

    /// Whether LAN direct file transfer is on (LAN direct transfer spec §8).
    pub fn lan_direct_on(&self) -> bool {
        self.lan_direct
    }

    /// Turn LAN direct file transfer on or off. Returns true when the
    /// switch moved. A pull cut short comes back as its row's event, like
    /// any the service reports. Test builds record the ask instead of
    /// listening on the LAN.
    pub async fn set_lan_direct(&mut self, enabled: bool) -> Result<bool, CommandError> {
        if self.lan_direct == enabled {
            return Ok(false);
        }
        #[cfg(not(test))]
        {
            let events = self.chat.set_lan_direct(enabled).await.map_err(command_error)?;
            self.events.extend(events);
        }
        #[cfg(test)]
        if let Some(recorder) = &self.lan_direct_recorder {
            recorder.lock().unwrap().push(enabled);
        }
        self.lan_direct = enabled;
        Ok(true)
    }

    /// Where `set_lan_direct` records its asks in tests.
    #[cfg(test)]
    pub(crate) fn record_lan_direct_for_test(&mut self, recorder: Arc<Mutex<Vec<bool>>>) {
        self.lan_direct_recorder = Some(recorder);
    }

    /// Devices found on this LAN that run LAN direct file transfer too.
    pub async fn lan_direct_peers(&self) -> Result<u32, CommandError> {
        let peers = self.chat.direct_peer_count().await.map_err(command_error)?;
        Ok(u32::try_from(peers).unwrap_or(u32::MAX))
    }

    /// Arm the mDNS fallback at startup. Nothing to arm while discovery
    /// is on (the user's persisted switch): the fallback is only about
    /// turning it on.
    pub fn arm_mdns_fallback(&mut self, started_at: Instant, grace: Duration) {
        self.mdns_fallback = (!self.lan_discovery_state().enabled).then_some((started_at, grace));
    }

    /// When the pending fallback is decided, for the pump's `sleep_until`.
    pub fn mdns_fallback_deadline(&self) -> Option<Instant> {
        self.mdns_fallback.map(|(started_at, grace)| started_at + grace)
    }

    /// The fallback's step, for the pump to call once the deadline has
    /// passed. Returns true when the reported LAN discovery state changed
    /// and the status bar needs a new report. Whatever it decides, it is
    /// decided once: the switch never flaps on and off.
    pub async fn decide_mdns_fallback(&mut self, now: Instant, any_relay_linked: bool) -> bool {
        let Some((started_at, grace)) = self.mdns_fallback else {
            return false;
        };
        match mdns_fallback_decision(started_at, grace, now, any_relay_linked) {
            MdnsFallback::Wait => false,
            MdnsFallback::Linked => {
                tracing::debug!("a relay linked inside the grace period; LAN discovery stays off");
                self.mdns_fallback = None;
                false
            }
            MdnsFallback::TurnOn => {
                self.mdns_fallback = None;
                tracing::info!("no relay linked within the grace period; turning LAN discovery on");
                match self.set_lan_discovery(true, true).await {
                    Ok(changed) => changed,
                    Err(err) => {
                        tracing::warn!(
                            code = %err.code,
                            error = %err.message,
                            "LAN discovery could not be turned on"
                        );
                        false
                    }
                }
            }
        }
    }

    /// Run a relay search when one is due, with `relay_searching` raised
    /// for the whole pass. Returns true when the cached relay set changed.
    pub async fn ensure_relays(&mut self) -> bool {
        if !self.relay_search_due().await {
            return false;
        }
        self.relay_searching = true;
        let changed = self.search_relays().await;
        self.relay_searching = false;
        changed
    }

    /// One relay search (no flag of its own: the pump announces it
    /// around this call). On cold start the libp2p bootstrap dials run
    /// asynchronously, so an empty cache retries briefly with backoff
    /// until two relays answer. A failed sweep is not a change. Returns
    /// true when the cached relay set changed.
    pub async fn search_relays(&mut self) -> bool {
        let mut changed = false;
        for &delay in self.discovery_delays() {
            if delay > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            }
            let Ok((found, complete)) = self.chat.handle().discover_relays_checked().await else {
                continue;
            };
            changed |= self.merge_discovered(&found, complete);
            if found.len() >= 2 {
                break;
            }
        }
        changed
    }

    /// Subscribe to the invite route AND every persisted conversation's
    /// group route across all active relays. Called whenever a relay
    /// search changed the relay list, and periodically to heal after
    /// relay restarts or connection drops. Nothing to do while the cache
    /// is empty.
    pub async fn subscribe_all_routes(&mut self) {
        let relays = self.active_relays();
        if relays.is_empty() {
            return;
        }
        let _ = self.chat.subscribe_invite_route(&relays).await;
        // Every (group, relay) ask is in flight together: this runs on
        // the pump loop, which answers no command until it returns.
        let groups = self.tracked_groups();
        for (group_id, result) in self.chat.subscribe_push_many(&groups, &relays).await {
            match result {
                Err(err @ ChatError::TicketExpired) => tracing::debug!(
                    group = %crate::protocol::hex(&group_id)[..8].to_string(),
                    error = %err,
                    "subscribe skipped an expired conversation"
                ),
                Err(err) => tracing::warn!(
                    group = %crate::protocol::hex(&group_id)[..8].to_string(),
                    error = %err,
                    "subscribe_push failed for a group"
                ),
                Ok(()) => {}
            }
        }
    }

    /// What `subscribe_all_routes` and `sync_all` follow: the
    /// conversation groups plus the removed invites still in their
    /// grace window (ruling B11). A group this side was removed from
    /// is followed until its MLS row is Inactive (V1.2 R8): the commit
    /// that ends the membership still has to land.
    fn tracked_groups(&mut self) -> Vec<[u8; 32]> {
        let core = self.chat.core();
        let conversations: Vec<[u8; 32]> = core
            .store()
            .chat_list_conversations()
            .map(|rows| {
                rows.into_iter()
                    .filter(|row| row.kind != "group" || core.route_is_followed(row.group_id))
                    .map(|row| row.group_id)
                    .collect()
            })
            .unwrap_or_default();
        tracked_groups(
            &conversations,
            &mut self.removed_invite_routes,
            now_ms(),
        )
    }

    /// Every conversation whose relay cursor carries a gap, one entry
    /// each at the furthest gap any active relay reports. A store read
    /// over the routes the next sync will dial — no network. This is what
    /// puts the gap bar back after a start or an unlock, when the first
    /// sync pass's `gap_detected` events are gone.
    fn gap_state(&mut self) -> Vec<GapEntry> {
        let relays = self.active_relays();
        let mut through: HashMap<[u8; 32], u64> = HashMap::new();
        for group_id in self.tracked_groups() {
            // A pending invite has no MLS conversation yet: nothing to read.
            let Ok(route) = self.chat.core().route_of_group(group_id) else {
                continue;
            };
            for relay in &relays {
                let events = self
                    .chat
                    .core()
                    .gap_events(&relay.public_key, &[route])
                    .unwrap_or_default();
                for event in events {
                    if let ChatEvent::GapDetected {
                        group_id,
                        through_sequence,
                    } = event
                    {
                        through
                            .entry(group_id)
                            .and_modify(|t| *t = (*t).max(through_sequence))
                            .or_insert(through_sequence);
                    }
                }
            }
        }
        let mut gaps: Vec<GapEntry> = through
            .into_iter()
            .map(|(group_id, through_sequence)| GapEntry {
                group_id,
                through_sequence,
            })
            .collect();
        gaps.sort_by_key(|gap| gap.group_id);
        gaps
    }

    /// Real `ChatService::open` over a temp dir with an empty bootstrap:
    /// a live (idle, relay-less) network stack. Offline commands work;
    /// network commands return typed errors — relay composition is
    /// covered by relay_e2e at the ocn-chat layer, not here.
    #[cfg(test)]
    pub(crate) async fn open_test(dir: &Path) -> ServiceCore {
        let (chat, _mnemonic) = ChatService::open(
            None,
            ClientConfig {
                secret: [0; 32],
                bootstrap: vec![],
                mdns: false,
            },
            &dir.join("chat.db"),
        )
        .await
        .expect("open chat service");
        Self::new(chat)
    }

    /// The discovered relays with an established connection right now,
    /// by public key. A relay that only has a saved preference is not in
    /// the discovery set, so nothing can be asked about it.
    async fn linked_relays(&self) -> Result<HashSet<[u8; 32]>, CommandError> {
        let mut connected = HashSet::new();
        for relay in &self.relays {
            let linked = self
                .chat
                .handle()
                .is_connected(relay.peer_id)
                .await
                .map_err(|e| command_error(ChatError::Client(e)))?;
            if linked {
                connected.insert(relay.public_key);
            }
        }
        Ok(connected)
    }

    /// The panel rows: discovery set, preferences, live link state and
    /// a fresh RTT where the link allows one. A plain read: it never
    /// searches (the pump does, and the page's button does on demand).
    async fn relay_panel(&mut self) -> Result<Reply, CommandError> {
        let prefs = self
            .chat
            .core()
            .store()
            .relay_prefs()
            .map_err(store_error)?;
        // The status column is the live connection, and a relay that
        // holds one is measured on every read (the panel polls).
        let connected = self.linked_relays().await?;
        let blocked: HashSet<[u8; 32]> =
            prefs.iter().filter(|p| p.blocked).map(|p| p.peer_id).collect();
        let now = now_ms();
        let due: Vec<RelayInfo> = self
            .relays
            .iter()
            .filter(|relay| {
                probe_due(
                    self.rtt_probes.get(&relay.public_key).copied(),
                    connected.contains(&relay.public_key),
                    blocked.contains(&relay.public_key),
                    now,
                )
            })
            .cloned()
            .collect();
        self.probe_relays(&due).await;
        Ok(Reply::RelayPanel(self.relay_rows(&prefs, &connected, now_ms())))
    }

    /// Measure every relay in `due` at once — one probe budget for the
    /// lot — and record what each answered.
    async fn probe_relays(&mut self, due: &[RelayInfo]) {
        if due.is_empty() {
            return;
        }
        let chat = &self.chat;
        let outcomes: Vec<([u8; 32], Option<u64>)> = futures::future::join_all(due.iter().map(
            |relay| async move {
                (
                    relay.public_key,
                    bounded_probe(RTT_PROBE_BUDGET, chat.measure_rtt(relay.peer_id)).await,
                )
            },
        ))
        .await;
        let at_ms = now_ms();
        for (public_key, rtt_ms) in outcomes {
            self.rtt_probes.insert(public_key, RttProbe { at_ms, rtt_ms });
        }
    }

    /// The panel rows: the discovery set merged with saved preferences,
    /// each with its live link state and fresh RTT (if any).
    fn relay_rows(
        &self,
        prefs: &[ocn_client::store::RelayPrefRow],
        connected: &HashSet<[u8; 32]>,
        now_ms: u64,
    ) -> Vec<RelayViewDto> {
        let send_order: Vec<[u8; 32]> =
            self.active_relays().iter().map(|r| r.public_key).collect();
        let row = |public_key: [u8; 32], label: Option<String>, blocked: bool, lan: bool| RelayViewDto {
            peer_id: hex(&public_key),
            short_id: hex(&public_key[..4]),
            label,
            blocked,
            connected: connected.contains(&public_key),
            rtt_ms: shown_rtt(self.rtt_probes.get(&public_key).copied(), now_ms),
            role: relay_role(public_key, &send_order).to_string(),
            lan,
        };
        let mut rows: Vec<RelayViewDto> = self
            .relays
            .iter()
            .map(|r| {
                let pref = prefs.iter().find(|p| p.peer_id == r.public_key);
                row(
                    r.public_key,
                    pref.and_then(|p| p.label.clone()),
                    pref.map(|p| p.blocked).unwrap_or(false),
                    r.lan,
                )
            })
            .collect();
        for pref in prefs {
            if !self.relays.iter().any(|r| r.public_key == pref.peer_id) {
                // A saved preference alone is never a LAN relay.
                rows.push(row(pref.peer_id, pref.label.clone(), pref.blocked, false));
            }
        }
        rows
    }

    /// Discovered relays minus the user-blocked ones (M5.3 panel flag):
    /// the set submits, syncs, and resends go to.
    fn active_relays(&self) -> Vec<RelayInfo> {
        let Ok(prefs) = self.chat.core().store().relay_prefs() else {
            return self.relays.clone();
        };
        let blocked: HashSet<[u8; 32]> = prefs
            .iter()
            .filter(|p| p.blocked)
            .map(|p| p.peer_id)
            .collect();
        self.relays
            .iter()
            .filter(|r| !blocked.contains(&r.public_key))
            .cloned()
            .collect()
    }

    /// The list row of one conversation (V1.1-B spec §6; group facts
    /// V1.2 spec §7.1). The group facts read the store and MLS live: a
    /// row without an MLS group (a seed, a dissolved one this side
    /// owned) counts zero members and no owner.
    fn conversation_dto(
        &self,
        detail: &ChatConversationDetail,
        last: LastRow,
        invite_expires_at_ms: Option<u64>,
        ticket_expired: bool,
    ) -> ConversationDto {
        let row = &detail.conversation;
        let core = self.chat.core();
        let group = row.kind == "group";
        let member_count = if group {
            core.group_members(row.group_id).map(|members| members.len() as u32).unwrap_or(0)
        } else {
            0
        };
        let is_owner = group
            && core
                .group_owner_user_id(row.group_id)
                .map(|owner| owner == core.user_id())
                .unwrap_or(false);
        let removed = if group {
            core.store().chat_removed(row.group_id).ok().flatten().unwrap_or(0)
        } else {
            0
        };
        ConversationDto {
            group_id: hex(&row.group_id),
            kind: row.kind.clone(),
            display_name: Some(shown_name(row, detail.profile.as_ref())),
            remark: row.display_name.clone(),
            pending_peer: row.pending_peer,
            last_message_preview: last.preview,
            last_message_kind: last.kind,
            last_message_inbound: last.inbound,
            last_message_at_ms: last.at_ms,
            invite_expires_at_ms,
            peer_user_id: row.peer_user_id.as_ref().map(|peer| hex(peer)),
            profile_updated_at_ms: detail.profile.as_ref().map(|p| p.updated_at_ms),
            local_avatar_updated_at_ms: row.local_avatar_updated_at_ms,
            ticket_expired,
            hidden: row.hidden,
            member_count,
            is_owner,
            removed,
            last_message_sender_name: last.sender_name,
            last_message_system_event: last.system_event,
        }
    }

    /// The relays a group command needs (V1.2 spec §7.1): every group
    /// command queues an envelope that leaves in the same command, so the
    /// SendMessage rule applies — on-demand discovery first, then refuse
    /// before anything is constructed.
    async fn relays_for_group_command(&mut self) -> Result<Vec<RelayInfo>, CommandError> {
        if self.active_relays().is_empty() && self.ensure_relays().await {
            self.subscribe_all_routes().await;
        }
        let relays = self.active_relays();
        if relays.is_empty() {
            return Err(CommandError::new(
                "no_relays",
                "no relay is reachable — connect a relay before group actions",
            ));
        }
        Ok(relays)
    }

    /// Park a command's or a tick's events for the pump, after doing what
    /// they call for right away (spec §7.2).
    async fn record_events(&mut self, events: Vec<ChatEvent>) {
        let followed = self.follow_events(&events).await;
        self.events.extend(events);
        self.events.extend(followed);
    }

    /// What a group event makes the pump do now (V1.2 spec §7.2): a group
    /// this side just created or joined, or whose route just changed,
    /// gets its push subscription, the queued envelopes leave, and one
    /// pull runs so the first messages do not wait a tick. A `ContactJoined`
    /// only subscribes (as before: the Welcome comes back on the invite
    /// route). Returns the pull's events; without a relay, nothing.
    async fn follow_events(&mut self, events: &[ChatEvent]) -> Vec<ChatEvent> {
        let relays = self.active_relays();
        if relays.is_empty() {
            return Vec::new();
        }
        let mut pull = Vec::new();
        for event in events {
            let (group_id, pull_now) = match event {
                ChatEvent::ContactJoined { group_id } => (*group_id, false),
                ChatEvent::GroupCreated { group_id }
                | ChatEvent::GroupJoined { group_id }
                | ChatEvent::RouteRotated { group_id } => (*group_id, true),
                _ => continue,
            };
            if let Err(err) = self.chat.subscribe_push(group_id, &relays).await {
                tracing::warn!(
                    group = %crate::protocol::hex(&group_id)[..8].to_string(),
                    error = %err,
                    "subscribe_push failed for a new group"
                );
            }
            if pull_now && !pull.contains(&group_id) {
                pull.push(group_id);
            }
        }
        if pull.is_empty() {
            return Vec::new();
        }
        self.chat.flush_pending_envelopes(&relays).await;
        let mut out = Vec::new();
        for group_id in pull {
            match self.chat.resolve_gap(group_id, &relays).await {
                Ok((_, events)) => out.extend(events),
                Err(err) => tracing::debug!(
                    group = %crate::protocol::hex(&group_id)[..8].to_string(),
                    error = %err,
                    "immediate sync after a group event failed"
                ),
            }
        }
        out
    }

    /// The relays a send goes to, finding them first when none is active.
    async fn relays_for_send(&mut self) -> Result<Vec<RelayInfo>, CommandError> {
        if self.active_relays().is_empty() && self.ensure_relays().await {
            self.subscribe_all_routes().await;
        }
        let relays = self.active_relays();
        if relays.is_empty() {
            return Err(CommandError::new(
                "no_relays",
                "no relay is reachable — connect a relay before sending",
            ));
        }
        Ok(relays)
    }

    pub async fn execute(&mut self, command: Command) -> Result<Reply, CommandError> {
        match command {
            Command::Conversations => {
                let rows = self
                    .chat
                    .core()
                    .store()
                    .chat_list_conversation_details()
                    .map_err(store_error)?;
                let invite_expiries: HashMap<[u8; 32], u64> = self
                    .chat
                    .core()
                    .store()
                    .chat_list_pending_invites()
                    .map_err(store_error)?
                    .into_iter()
                    .map(|invite| (invite.group_id, invite_expires_at_ms(invite.created_at_ms)))
                    .collect();
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    // The preview is the last row alone, read as one row:
                    // not the whole timeline of every conversation.
                    let last = self.chat.core().timeline_last(r.conversation.group_id).ok().flatten();
                    let last = match last {
                        // An attachment (docs/15 §8.2): the list words the
                        // kind and names the file.
                        Some(msg) if msg.attachment.is_some() => LastRow {
                            preview: msg.attachment.as_ref().map(|a| a.name.clone()),
                            kind: msg.attachment.as_ref().map(|a| attachment_row_kind(a.kind)),
                            inbound: Some(msg.inbound),
                            at_ms: Some(msg.created_at_ms),
                            sender_name: msg.sender_name,
                            system_event: None,
                        },
                        // Inline media (V1.3 spec §3.4): the list words the
                        // kind itself; the row's body is empty.
                        Some(msg) if msg.media.is_some() => LastRow {
                            preview: None,
                            kind: msg.media.as_ref().map(|m| media_row_kind(m.kind)),
                            inbound: Some(msg.inbound),
                            at_ms: Some(msg.created_at_ms),
                            sender_name: msg.sender_name,
                            system_event: None,
                        },
                        Some(msg) if msg.kind == CHAT_ROW_KIND_INVITE_ACCEPTED => LastRow {
                            preview: None,
                            kind: Some(RowKindDto::InviteAccepted),
                            inbound: Some(msg.inbound),
                            at_ms: Some(msg.created_at_ms),
                            sender_name: None,
                            system_event: None,
                        },
                        // The list words the card itself: it needs the group's name.
                        Some(msg) if msg.kind == CHAT_ROW_KIND_GROUP_INVITE => LastRow {
                            preview: msg.group_invite.as_ref().map(|view| view.group_name.clone()),
                            kind: Some(RowKindDto::GroupInvite),
                            inbound: None,
                            at_ms: Some(msg.created_at_ms),
                            sender_name: msg.group_invite.map(|view| view.inviter_name),
                            system_event: None,
                        },
                        Some(msg) if msg.kind == CHAT_ROW_KIND_SYSTEM => LastRow {
                            preview: None,
                            kind: Some(RowKindDto::System),
                            inbound: None,
                            at_ms: Some(msg.created_at_ms),
                            sender_name: msg.system.as_ref().map(|view| view.actor_name.clone()),
                            system_event: msg.system.as_ref().map(|view| view.event),
                        },
                        Some(msg) => LastRow {
                            preview: Some(String::from_utf8_lossy(&msg.body).into_owned()),
                            kind: None,
                            inbound: None,
                            at_ms: Some(msg.created_at_ms),
                            sender_name: msg.sender_name,
                            system_event: None,
                        },
                        None => LastRow {
                            preview: None,
                            kind: None,
                            inbound: None,
                            at_ms: Some(r.conversation.created_at_ms),
                            sender_name: None,
                            system_event: None,
                        },
                    };
                    out.push(self.conversation_dto(
                        &r,
                        last,
                        if r.conversation.pending_peer {
                            invite_expiries.get(&r.conversation.group_id).copied()
                        } else {
                            None
                        },
                        if r.conversation.pending_peer {
                            false
                        } else {
                            self.chat.core().ticket_expired(r.conversation.group_id, now_ms())
                        },
                    ));
                }
                Ok(Reply::Conversations(out))
            }
            Command::Timeline { group_id, before_seq, limit } => {
                // One page, never the whole history: opening a long
                // conversation reads its newest rows alone.
                let items = self
                    .chat
                    .core()
                    .timeline_page(group_id, before_seq, limit)
                    .map_err(command_error)?;
                Ok(Reply::Timeline(items.into_iter().map(Into::into).collect()))
            }
            Command::SessionFingerprint { group_id } => {
                let fingerprint = self
                    .chat
                    .core()
                    .session_fingerprint(group_id)
                    .map_err(command_error)?;
                Ok(Reply::SessionFingerprint {
                    fingerprint: hex(&fingerprint),
                })
            }
            Command::SendMessage { group_id, body } => {
                // Messages (unlike invites) have no resend path: sending
                // with zero active relays would park the row at R0 forever
                // as a silent failure. Try an on-demand discovery first.
                let relays = self.relays_for_send().await?;
                let (local_seq, events) = self
                    .chat
                    .send_message_r2(group_id, &body, &relays)
                    .await
                    .map_err(command_error)?;
                // A refused round failed the row and may have latched the
                // expired line: the list hears of it like a pushed change.
                self.events.extend(events);
                Ok(Reply::Sent { local_seq })
            }
            Command::SendMedia { group_id, media } => {
                // Stickers are sent from the library (`SendSticker`): what
                // the page hands over is a picture or a voice note, and it
                // passes the gate before any relay work.
                if media.kind != ocn_chat::media_kind::IMAGE && media.kind != ocn_chat::media_kind::VOICE {
                    return Err(CommandError::new(
                        "media_invalid",
                        "send_media carries a picture or a voice note",
                    ));
                }
                ocn_chat::media::check_media(&media)
                    .map_err(|err| command_error(ChatError::Media(err)))?;
                let relays = self.relays_for_send().await?;
                let (local_seq, events) = self
                    .chat
                    .send_media_r2(group_id, media, &relays)
                    .await
                    .map_err(command_error)?;
                self.events.extend(events);
                Ok(Reply::Sent { local_seq })
            }
            Command::SendSticker { group_id, sticker_id } => {
                // The sticker is read before any relay work: a missing one
                // is not_found whether or not a relay is up.
                self.chat
                    .core()
                    .sticker_data(sticker_id)
                    .map_err(command_error)?
                    .ok_or_else(|| CommandError::new("not_found", "the sticker is no longer in the library"))?;
                let relays = self.relays_for_send().await?;
                let (local_seq, events) = self
                    .chat
                    .send_sticker_r2(group_id, sticker_id, &relays)
                    .await
                    .map_err(command_error)?;
                self.events.extend(events);
                Ok(Reply::Sent { local_seq })
            }
            Command::MediaData { local_seq } => {
                let found = self.chat.core().media_data(local_seq).map_err(command_error)?;
                Ok(Reply::Media(found.map(|(bytes, _mime)| bytes)))
            }
            Command::StickerList => {
                let stickers = self
                    .chat
                    .core()
                    .sticker_list()
                    .map_err(command_error)?
                    .into_iter()
                    .map(|s| StickerInfoDto {
                        sticker_id: s.sticker_id,
                        mime: s.mime,
                        width: s.width,
                        height: s.height,
                        added_at_ms: s.added_at_ms,
                    })
                    .collect();
                Ok(Reply::Stickers(stickers))
            }
            Command::StickerData { sticker_id } => {
                let found = self.chat.core().sticker_data(sticker_id).map_err(command_error)?;
                Ok(Reply::Media(found.map(|(bytes, _mime)| bytes)))
            }
            Command::StickerAdd { mime, width, height, bytes } => {
                let (sticker_id, added) = self
                    .chat
                    .core_mut()
                    .sticker_add(&mime, &bytes, width, height)
                    .map_err(command_error)?;
                Ok(Reply::StickerAdded { sticker_id, added })
            }
            Command::StickerRemove { sticker_id } => {
                self.chat.core().sticker_remove(sticker_id).map_err(command_error)?;
                Ok(Reply::Unit)
            }
            Command::SaveMedia { local_seq, out_path } => {
                // Same check as the recovery phrase export (the save panel
                // answers an absolute path; a relative one is a bug).
                let path = expand_home(&out_path);
                if !path.is_absolute() {
                    return Err(CommandError::new("invalid_path", "choose an absolute path for the file"));
                }
                let found = self.chat.core().media_data(local_seq).map_err(command_error)?;
                let Some((bytes, _mime)) = found else {
                    return Err(CommandError::new("not_found", "the message has no media to save"));
                };
                // The reason stays in the log; the page gets the code.
                if let Err(err) = std::fs::write(&path, bytes) {
                    tracing::error!(path = %path.display(), error = %err, "save_media failed");
                    return Err(CommandError::new("save_failed", "the file could not be written"));
                }
                Ok(Reply::Unit)
            }
            Command::AttachmentInfo { path } => {
                let (name, size) = picked_file(&expand_home(&path))?;
                Ok(Reply::AttachmentInfo(AttachmentInfoDto {
                    mime: attachment_mime(&name).into(),
                    name,
                    size,
                }))
            }
            Command::AttachmentPreview { path } => {
                // The page decodes a picture and makes a thumb of it; the
                // bytes go over for an image no larger than a send, and
                // for nothing else.
                let path = expand_home(&path);
                let (name, size) = picked_file(&path)?;
                let image = attachment_mime(&name).starts_with("image/")
                    && ocn_chat::attachment::check_plain_size(size).is_ok();
                let bytes = if image {
                    std::fs::read(&path).map_err(|_| {
                        CommandError::new("invalid_path", "the file could not be read")
                    })?
                } else {
                    Vec::new()
                };
                Ok(Reply::Media((!bytes.is_empty()).then_some(bytes)))
            }
            Command::SendAttachment {
                group_id,
                path,
                name,
                mime,
                kind,
                thumb,
                thumb_mime,
            } => {
                // The gate, before any relay work (docs/15 §7.1): the
                // kind, the thumb, then the file's path and size.
                if kind != ocn_chat::attachment::attachment_kind::FILE
                    && kind != ocn_chat::attachment::attachment_kind::ORIGINAL
                {
                    return Err(CommandError::new(
                        "attachment_invalid",
                        "send_attachment carries a file or an original picture",
                    ));
                }
                if thumb.len() > ocn_chat::attachment::ATTACHMENT_THUMB_MAX_BYTES {
                    return Err(CommandError::new(
                        "attachment_too_large",
                        "the thumb is over 16 KB",
                    ));
                }
                let source = expand_home(&path);
                let (_, size) = picked_file(&source)?;
                crate::lan_direct::check_send_size(size, self.lan_direct)?;
                let relays = self.relays_for_send().await?;
                let (local_seq, events) = self
                    .chat
                    .send_attachment(
                        group_id,
                        NewAttachment {
                            name,
                            mime,
                            kind,
                            thumb: (!thumb.is_empty()).then_some(thumb),
                            thumb_mime: thumb_mime.filter(|mime| !mime.is_empty()),
                            source,
                        },
                        &relays,
                    )
                    .await
                    .map_err(command_error)?;
                self.events.extend(events);
                Ok(Reply::Sent { local_seq })
            }
            Command::AttachmentData { local_seq } => {
                let bytes = self
                    .chat
                    .core()
                    .attachment_original(local_seq)
                    .map_err(command_error)?;
                Ok(Reply::Media(bytes))
            }
            Command::SaveAttachment {
                local_seq,
                out_path,
            } => {
                // The same two checks as `SaveMedia`: an absolute path,
                // then a file the row has to give.
                let path = expand_home(&out_path);
                if !path.is_absolute() {
                    return Err(CommandError::new(
                        "invalid_path",
                        "choose an absolute path for the file",
                    ));
                }
                let source = self
                    .chat
                    .core()
                    .attachment_kept_path(local_seq)
                    .map_err(command_error)?
                    .ok_or_else(|| {
                        CommandError::new("not_found", "the message has no finished file to save")
                    })?;
                std::fs::copy(&source, &path).map_err(|err| {
                    tracing::error!(code = %err, "save_attachment could not write the file");
                    CommandError::new("save_failed", "the file could not be written")
                })?;
                Ok(Reply::Unit)
            }
            Command::ExportLogs { out_path } => {
                let path = expand_home(&out_path);
                // The two guards (stability batch spec §6.5): an absolute
                // path, as for a saved picture; and outside the log
                // directory, so the export cannot write over the file it
                // is reading.
                if !path.is_absolute()
                    || crate::logging::inside_log_dir(&path, crate::logging::log_dir())
                {
                    return Err(CommandError::new(
                        "invalid_path",
                        "choose an absolute path outside the log folder for the file",
                    ));
                }
                let header = crate::logging::export_header(env!("CARGO_PKG_VERSION"));
                match crate::logging::write_export(crate::logging::log_dir(), &path, &header) {
                    Ok(bytes) => Ok(Reply::LogsExported { bytes }),
                    Err(err) => {
                        tracing::warn!(error = %err, "the logs were not exported");
                        Err(CommandError::new(
                            "save_failed",
                            "the file could not be written",
                        ))
                    }
                }
            }
            Command::RetryMessage { local_seq } => {
                // The core says what "again" means (docs/15 §6.3, §6.4).
                let plan = self
                    .chat
                    .core()
                    .plan_retry(local_seq)
                    .map_err(command_error)?
                    .ok_or_else(|| {
                        CommandError::new(
                            "not_failed",
                            "only a message that failed can be sent again",
                        )
                    })?;
                // A download goes to the relay the file is on (its address
                // is in the message): only a send or an upload needs this
                // device's relay list.
                if matches!(plan, RetryPlan::Send | RetryPlan::Upload)
                    && self.active_relays().is_empty()
                {
                    return Err(CommandError::new(
                        "no_relays",
                        "no relay is reachable — connect a relay before sending",
                    ));
                }
                let relays = self.active_relays();
                let events = self
                    .chat
                    .retry_message(local_seq, &relays, now_ms())
                    .await
                    .map_err(command_error)?;
                self.events.extend(events);
                Ok(Reply::Sent { local_seq })
            }
            // --- Groups (V1.2 spec §7.1). Each arm maps one ChatCore
            // call; the envelopes it queued leave in the same command.
            Command::CreateGroup { name, member_user_ids } => {
                let relays = self.relays_for_group_command().await?;
                let (group_id, events) = self
                    .chat
                    .core_mut()
                    .create_group(&name, &member_user_ids, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::GroupCreated { group_id })
            }
            Command::InviteToGroup { group_id, member_user_id } => {
                let relays = self.relays_for_group_command().await?;
                let events = self
                    .chat
                    .core_mut()
                    .invite_to_group(group_id, member_user_id, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::Unit)
            }
            Command::RequestGroupJoin { target_group_id } => {
                let relays = self.relays_for_group_command().await?;
                let events = self
                    .chat
                    .core_mut()
                    .request_group_join(target_group_id, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::Unit)
            }
            Command::CancelGroupJoin { target_group_id } => {
                let relays = self.relays_for_group_command().await?;
                let events = self
                    .chat
                    .core_mut()
                    .cancel_group_join(target_group_id, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::Unit)
            }
            Command::GroupMembers { group_id } => {
                let members = self.chat.core().group_members(group_id).map_err(command_error)?;
                Ok(Reply::GroupMembers(members.into_iter().map(Into::into).collect()))
            }
            Command::KickMember { group_id, member_user_id } => {
                let relays = self.relays_for_group_command().await?;
                let events = self
                    .chat
                    .core_mut()
                    .kick_member(group_id, member_user_id, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::Unit)
            }
            Command::LeaveGroup { group_id } => {
                let relays = self.relays_for_group_command().await?;
                let events = self
                    .chat
                    .core_mut()
                    .leave_group(group_id, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::Unit)
            }
            Command::DissolveGroup { group_id } => {
                let relays = self.relays_for_group_command().await?;
                let events = self
                    .chat
                    .core_mut()
                    .dissolve_group(group_id, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::Unit)
            }
            Command::RenameGroup { group_id, name } => {
                let relays = self.relays_for_group_command().await?;
                let events = self
                    .chat
                    .core_mut()
                    .rename_group(group_id, &name, now_ms())
                    .map_err(command_error)?;
                self.chat.flush_pending_envelopes(&relays).await;
                self.record_events(events).await;
                Ok(Reply::Unit)
            }
            Command::UserPicture { user_id } => {
                let picture = self.chat.core().user_picture(user_id).map_err(command_error)?;
                Ok(Reply::Picture(picture.map(|(bytes, mime)| PictureDto { mime, bytes })))
            }
            Command::ResolveGap { group_id } => {
                let relays = self.active_relays();
                let (summary, events) = self
                    .chat
                    .resolve_gap(group_id, &relays)
                    .await
                    .map_err(command_error)?;
                // The merged messages and the re-check's GapDetected ride
                // the pump channel like a sync tick's do; dropping them
                // left merged messages off screen until the next refresh.
                self.events.extend(events);
                Ok(Reply::GapResolved {
                    merged: summary.merged,
                    gaps_remaining: summary.gaps_remaining,
                })
            }
            Command::MyQr { validity } => {
                // preferred_relays: V1 cards carry none — RelayInfo exposes
                // no multiaddr; the scanner's welcome goes to every relay
                // the scanner itself knows (AddContact arm below).
                let validity = match validity {
                    CardValidityDto::Short => CardValidity::Short,
                    CardValidityDto::Long => CardValidity::Long,
                };
                let now = now_ms();
                let card = self
                    .chat
                    .core_mut()
                    .identity_card(&[], validity)
                    .map_err(command_error)?;
                let bytes = card.encode();
                Ok(Reply::Qr(qr_matrix(&bytes, now + validity.ms())?))
            }
            Command::AddContact { card_bytes, greeting } => self.add_contact(card_bytes, greeting).await,
            Command::PendingInvites => {
                let now = now_ms();
                let rows = self
                    .chat
                    .core()
                    .store()
                    .chat_list_pending_invites()
                    .map_err(store_error)?;
                Ok(Reply::PendingInvites(
                    rows.into_iter()
                        .map(|r| PendingInviteDto {
                            group_id: hex(&r.group_id),
                            created_at_ms: r.created_at_ms,
                            ttl_remaining_ms: INVITE_TTL_MS
                                .saturating_sub(now.saturating_sub(r.created_at_ms)),
                        })
                        .collect(),
                ))
            }
            Command::ResendInvites => {
                let relays = self.active_relays();
                let attempted = self
                    .chat
                    .resend_pending_invites(&relays)
                    .await
                    .map_err(command_error)?;
                Ok(Reply::Resent { attempted })
            }
            Command::RemovePendingInvite { group_id } => {
                let store = self.chat.core().store();
                // Ruling B6: only a pending invite goes. An established
                // conversation, or one that is already gone, is refused
                // before anything is touched.
                let pending = matches!(
                    store.chat_get_conversation(group_id).map_err(store_error)?,
                    Some(row) if row.pending_peer
                );
                if !pending {
                    return Err(CommandError::new(
                        "not_pending",
                        "the conversation is not a pending invite",
                    ));
                }
                let now = now_ms();
                let expires_at_ms = store
                    .chat_list_pending_invites()
                    .map_err(store_error)?
                    .into_iter()
                    .find(|invite| invite.group_id == group_id)
                    .map(|invite| {
                        // Each resend re-dates the welcome on the relay
                        // (created_at_ms = resend time + a full TTL), so the
                        // last resent welcome stays acceptable for up to one
                        // more TTL after the row has expired: the grace
                        // window is the earlier of removal + TTL and
                        // creation + 2 * TTL.
                        (now + INVITE_TTL_MS).min(invite_expires_at_ms(invite.created_at_ms) + INVITE_TTL_MS)
                    })
                    .filter(|expires_at_ms| *expires_at_ms > now);
                self.chat
                    .core_mut()
                    .remove_pending_invite(group_id)
                    .map_err(command_error)?;
                if let Some(expires_at_ms) = expires_at_ms {
                    self.removed_invite_routes.push((group_id, expires_at_ms));
                }
                self.events.push(ChatEvent::ConversationUpdated { group_id });
                Ok(Reply::Unit)
            }
            Command::InviteRequests => Ok(Reply::InviteRequests(self.invite_requests()?)),
            Command::GapState => Ok(Reply::GapState { gaps: self.gap_state() }),
            Command::ContactRequests => Ok(Reply::ContactRequests(self.contact_requests()?)),
            Command::CancelContactRequest { target_device_pk } => {
                self.chat
                    .core_mut()
                    .cancel_contact_request(target_device_pk)
                    .map_err(command_error)?;
                Ok(Reply::ContactRequestCancelled)
            }
            Command::AcceptInvite { sender_device_pk } => self.accept_invite(sender_device_pk).await,
            Command::DeclineInvite { sender_device_pk } => {
                // Ruling P4: only a pending request can be declined; the
                // typed code lets the page re-read instead of complaining.
                match self.chat.core_mut().decline_invite(sender_device_pk) {
                    Ok(()) => Ok(Reply::Unit),
                    Err(ChatError::NotPendingInvite) => Err(CommandError::new(
                        "not_pending",
                        "the invite request is not pending",
                    )),
                    Err(err) => Err(command_error(err)),
                }
            }
            Command::DeleteInviteRequest { sender_device_pk } => {
                // Ruling P4 / ★2: only a declined request goes.
                match self.chat.core_mut().delete_invite_request(sender_device_pk) {
                    Ok(()) => Ok(Reply::Unit),
                    Err(ChatError::NotPendingInvite) => Err(CommandError::new(
                        "not_pending",
                        "the invite request is not declined",
                    )),
                    Err(err) => Err(command_error(err)),
                }
            }
            Command::ClearHistory { group_ids } => {
                let store = self.chat.core().store();
                let (conversations, stats) = self
                    .chat
                    .core()
                    .clear_history(&group_ids)
                    .map_err(command_error)?;
                compact_after(stats.messages, || store.compact());
                Ok(Reply::HistoryCleared {
                    conversations,
                    messages: stats.messages,
                    bytes: stats.bytes,
                })
            }
            Command::DeleteConversations { group_ids } => {
                // A removed group's MLS state goes with its history
                // (R18): the core needs to be mutable; the store after.
                let (conversations, stats) = self
                    .chat
                    .core_mut()
                    .delete_conversations(&group_ids)
                    .map_err(command_error)?;
                let store = self.chat.core().store();
                compact_after(stats.messages, || store.compact());
                Ok(Reply::ConversationsDeleted {
                    conversations,
                    messages: stats.messages,
                    bytes: stats.bytes,
                })
            }
            Command::DeleteContact { group_id } => {
                // `delete_contact` may withdraw an application of ours too,
                // so it needs the core mutably; the store is taken after.
                let gone = self
                    .chat
                    .core_mut()
                    .delete_contact(group_id)
                    .map_err(command_error)?;
                let store = self.chat.core().store();
                compact_after(gone.messages, || store.compact());
                Ok(Reply::ContactDeleted {
                    conversations: gone.conversations,
                    messages: gone.messages,
                    bytes: gone.bytes,
                })
            }
            Command::ShowConversation { group_id } => {
                self.chat
                    .core()
                    .store()
                    .chat_set_hidden(group_id, false)
                    .map_err(store_error)?;
                Ok(Reply::Unit)
            }
            Command::ChatStorage => {
                let store = self.chat.core().store();
                let usage = store.chat_usage().map_err(store_error)?;
                let established: HashSet<[u8; 32]> = store
                    .chat_list_conversations()
                    .map_err(store_error)?
                    .into_iter()
                    .filter(|row| !row.pending_peer && !row.hidden)
                    .map(|row| row.group_id)
                    .collect();
                let entries = storage_entries(usage, &established);
                let chat_bytes = entries.iter().map(|entry| entry.bytes).sum();
                let db_bytes = store.db_bytes().map_err(store_error)?;
                Ok(Reply::ChatStorage(ChatStorageDto { entries, chat_bytes, db_bytes }))
            }
            Command::RelayPanel => self.relay_panel().await,
            Command::DiscoverRelays => {
                // "Find now" (stability batch spec §5.4): the back-off
                // ends at once and the panel the shell has is the answer;
                // the search itself is the pump's, started right behind
                // the reply. A background search already out keeps its
                // flag and is not started twice.
                self.clear_relay_search_backoff();
                if !self.relay_searching {
                    self.relay_searching = true;
                    self.manual_search_requested = true;
                }
                self.relay_panel().await
            }
            Command::SetRelayBlocked { peer_id, blocked } => {
                self.chat
                    .set_relay_blocked(peer_id, blocked)
                    .await
                    .map_err(command_error)?;
                Ok(Reply::Unit)
            }
            Command::RemoveRelay { peer_id } => {
                // The link state is read before anything is touched: a
                // relay that holds one is muted with Block, not removed.
                let connected = self.linked_relays().await?;
                ensure_removable(peer_id, &connected)?;
                self.chat.remove_relay(peer_id).await.map_err(command_error)?;
                self.relays.retain(|r| r.public_key != peer_id);
                self.discovery_misses.remove(&peer_id);
                self.rtt_probes.remove(&peer_id);
                self.relay_panel().await
            }
            Command::IdentityInfo => Ok(Reply::Identity(self.identity_dto())),
            Command::ExportBackup { out_path, include_history } => {
                let target = expand_home(&out_path);
                if target.extension().and_then(|e| e.to_str()) != Some("ocnbk") {
                    return Err(CommandError::new(
                        "invalid_extension",
                        "backup path must end with .ocnbk",
                    ));
                }
                let scope = if include_history {
                    ocn_chat::backup::BackupScope::Full
                } else {
                    ocn_chat::backup::BackupScope::ContactsOnly
                };
                let exported = self
                    .chat
                    .export_backup(&target, scope)
                    .map_err(command_error)?;
                Ok(Reply::Backup {
                    bytes: exported.bytes,
                    path: exported.path.to_string_lossy().into_owned(),
                })
            }
            Command::RenameConversation {
                group_id,
                display_name,
            } => {
                let store = self.chat.core().store();
                let mut row = store
                    .chat_get_conversation(group_id)
                    .map_err(store_error)?
                    .ok_or_else(|| CommandError::new("not_found", "conversation not found"))?;
                // A group's name is the owner's to change (spec §5.8):
                // the remark is a DM thing.
                if row.kind != "dm" {
                    return Err(command_error(ChatError::NotADm));
                }
                let trimmed = display_name.trim();
                row.display_name = if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_string())
                };
                store
                    .chat_upsert_conversation(&row)
                    .map_err(store_error)?;
                Ok(Reply::Unit)
            }
            Command::SetOwnProfile { nickname, avatar } => {
                let now = now_ms();
                // Borrowed from the owned PictureIn, which outlives the call.
                let avatar = avatar.as_ref().map(|picture| (picture.bytes.as_slice(), picture.mime.as_str()));
                let events = self
                    .chat
                    .core_mut()
                    .set_own_profile(now, nickname.as_deref(), avatar)
                    .map_err(command_error)?;
                self.events.extend(events);
                // The push travels the pending queue like an ack: no
                // relay, nothing sent (the next message pulls it).
                let relays = self.active_relays();
                self.chat.flush_pending_envelopes(&relays).await;
                Ok(Reply::Identity(self.identity_dto()))
            }
            Command::SetContactAvatar { group_id, avatar } => {
                // Borrowed from the owned PictureIn, which outlives the call.
                let avatar = avatar.as_ref().map(|picture| (picture.bytes.as_slice(), picture.mime.as_str()));
                self.chat
                    .core_mut()
                    .set_local_avatar(group_id, avatar, now_ms())
                    .map_err(command_error)?;
                self.events.push(ChatEvent::ConversationUpdated { group_id });
                let detail = self
                    .chat
                    .core()
                    .store()
                    .chat_get_conversation_detail(group_id)
                    .map_err(store_error)?
                    .ok_or_else(|| CommandError::new("not_found", "conversation not found"))?;
                Ok(Reply::Conversation(self.conversation_dto(
                    &detail,
                    LastRow {
                        preview: None,
                        kind: None,
                        inbound: None,
                        at_ms: None,
                        sender_name: None,
                        system_event: None,
                    },
                    None,
                    false,
                )))
            }
            Command::ConversationPicture { group_id } => {
                Ok(Reply::Picture(self.conversation_picture(group_id)?))
            }
            Command::OwnPicture => {
                let own = self.chat.core().user_id();
                let picture = self
                    .chat
                    .core()
                    .store()
                    .chat_get_profile(own)
                    .map_err(store_error)?
                    .and_then(|row| row.avatar.zip(row.avatar_mime))
                    .map(|(bytes, mime)| PictureDto { mime, bytes });
                Ok(Reply::Picture(picture))
            }
            Command::ServiceStatus => {
                let connected_relays = self.live_relay_count().await;
                let lan = self.lan_discovery_state();
                let lan_direct_peers = self.lan_direct_peers().await?;
                Ok(Reply::Status(StatusDto {
                    connected_relays,
                    searching_relays: self.relay_searching,
                    consecutive_failures: self.consecutive_failures,
                    last_error: self.last_error.clone(),
                    lan_discovery: lan.enabled,
                    lan_discovery_auto: lan.auto,
                    lan_direct: self.lan_direct,
                    lan_direct_peers,
                }))
            }
            // Answered by the pump's Session before the executor is
            // reached (session.rs); one arriving here is a wiring bug.
            Command::AppState
            | Command::Unlock { .. }
            | Command::LockNow
            | Command::TouchActivity
            | Command::RevealMnemonic { .. }
            | Command::HideMnemonic
            | Command::ExportMnemonic { .. }
            | Command::MarkBackupWritten
            | Command::BeginCreationProtection
            | Command::EndCreationProtection
            | Command::ConfirmBackup { .. }
            | Command::SetIdleLock { .. }
            | Command::SetLanDiscovery { .. }
            | Command::SetLanDirect { .. } => Err(CommandError::new(
                "internal",
                "a session-level command reached the executor",
            )),
        }
    }

    /// The M5.2 closed loop, composed as relay_e2e::qr_handshake does on
    /// the scanner (B) side: verify the card, mint a fresh group with
    /// three independent random 32-byte ids, subscribe, and submit the
    /// welcome to every known relay (best-effort; all-rejected = typed
    /// error). Refuses up front with zero active relays (I1): building a
    /// welcome nobody can deliver would park the DM as pending forever.
    async fn add_contact(&mut self, card_bytes: Vec<u8>, greeting: Option<String>) -> Result<Reply, CommandError> {
        // Same guard as SendMessage: check BEFORE anything is constructed,
        // so a refused add leaves no conversation/pending-invite rows.
        if self.active_relays().is_empty() && self.ensure_relays().await {
            self.subscribe_all_routes().await;
        }
        let relays = self.active_relays();
        if relays.is_empty() {
            return Err(CommandError::new(
                "no_relays",
                "no relay is reachable — connect a relay before adding a contact",
            ));
        }
        // Fresh ids from the same RNG the chat layer uses (OsRng).
        // route_id is derived inside add_contact_from_qr from (group_id, route_key, root_pk).
        let mut invited_group = [0u8; 32];
        let mut route_key = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut invited_group);
        rand::rngs::OsRng.fill_bytes(&mut route_key);
        let now = now_ms();
        let (applied, envelope, _targets) = self
            .chat
            .core_mut()
            .add_contact_from_card(&card_bytes, now, invited_group, route_key, greeting.as_deref())
            .map_err(command_error)?;
        // An application needs no group subscription (spec 2026-11-29
        // §7.1): the holder's Welcome comes back on our invite route.
        let group_id = match applied {
            AppliedContact::Invited { group_id } => {
                self.chat
                    .subscribe_push(group_id, &relays)
                    .await
                    .map_err(command_error)?;
                group_id
            }
            AppliedContact::Requested { target_user_id, .. } => {
                for info in &relays {
                    let _ = self.chat.handle().submit(info.peer_id, &envelope).await;
                }
                return Ok(Reply::AddContact {
                    outcome: AddContactOutcome::Requested { user_id: hex(&target_user_id) },
                });
            }
        };
        let mut accepted = 0u32;
        for info in &relays {
            if let Ok(response) = self.chat.handle().submit(info.peer_id, &envelope).await {
                if response.status != ocn_proto::v1::SubmitStatus::Rejected as i32 {
                    accepted += 1;
                }
            }
        }
        if !relays.is_empty() && accepted == 0 {
            return Err(CommandError::new(
                "submit_rejected",
                "every known relay rejected the welcome envelope",
            ));
        }
        Ok(Reply::AddContact {
            outcome: AddContactOutcome::Invited { group_id: hex(&group_id) },
        })
    }

    /// The invite requests (spec 2026-11-29 §6), in the core's order
    /// (pending first, newest first). The short id is computed here, once.
    fn invite_requests(&self) -> Result<Vec<InviteRequestDto>, CommandError> {
        let rows = self.chat.core().list_invite_requests().map_err(command_error)?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let no_card = r.inviter_user_id.iter().all(|&b| b == 0);
                InviteRequestDto {
                    kind: if r.kind == CHAT_REQUEST_KIND_CONTACT { "request" } else { "welcome" },
                    short_id: if no_card { hex(&r.sender_device_pk[..4]) } else { hex(&r.inviter_user_id[..4]) },
                    sender_device_pk: hex(&r.sender_device_pk),
                    inviter_user_id: (!no_card).then(|| hex(&r.inviter_user_id)),
                    nickname: r.nickname,
                    greeting: r.greeting,
                    created_at_ms: r.created_at_ms,
                    status: if r.status == CHAT_INVITE_DECLINED { "declined" } else { "pending" },
                }
            })
            .collect())
    }

    /// The applications we sent (spec 2026-11-29 §9), oldest first — the
    /// core's order. The short id is computed here, once.
    fn contact_requests(&self) -> Result<Vec<ContactRequestOutDto>, CommandError> {
        let rows = self.chat.core().store().chat_list_contact_requests().map_err(store_error)?;
        Ok(rows
            .into_iter()
            .map(|r| ContactRequestOutDto {
                target_device_pk: hex(&r.target_device_pk),
                target_user_id: hex(&r.target_user_id),
                short_id: hex(&r.target_user_id[..4]),
                nickname: r.nickname,
                created_at_ms: r.created_at_ms,
            })
            .collect())
    }

    /// Join the group of a pending request (spec 2026-11-29 §5): what the
    /// pump does on a join — follow the group's push route, let the queued
    /// notice out — and the events of the join go back in the reply for
    /// the page to open the conversation (ruling P6). Not on the pump's
    /// event channel.
    async fn accept_invite(&mut self, sender_device_pk: [u8; 32]) -> Result<Reply, CommandError> {
        let events = match self.chat.core_mut().accept_invite(sender_device_pk) {
            Ok(events) => events,
            Err(ChatError::NotPendingInvite) => {
                return Err(CommandError::new("not_pending", "the invite request is not pending"));
            }
            Err(ChatError::CardExpired) => {
                // The applicant's card ran out while the request waited
                // (spec 2026-11-29 §7.5): the fix is a new card, not
                // "invite me again", so the page gets its own code. The
                // request stays pending.
                return Err(CommandError::new(
                    "card_expired",
                    "the applicant's card expired; the request stays pending",
                ));
            }
            Err(err) => {
                // Two-tier copy: the page words the code; the detail stays here.
                tracing::warn!(sender = %hex(&sender_device_pk), error = %err, "accept invite failed");
                return Err(CommandError::new("accept_failed", err.to_string()));
            }
        };
        let relays = self.active_relays();
        if !relays.is_empty() {
            for event in &events {
                match event {
                    ChatEvent::ContactJoined { group_id }
                    | ChatEvent::ContactInvited { group_id, .. } => {
                        let _ = self.chat.subscribe_push(*group_id, &relays).await;
                    }
                    _ => {}
                }
            }
            self.chat.flush_pending_envelopes(&relays).await;
        }
        Ok(Reply::Accepted(events.into_iter().map(ChatEventDto::from).collect()))
    }

    /// Plan a round (stability batch spec §5.2): its units in their
    /// order, on the relays and conversations of this moment. None when
    /// there is nothing to do — a round that only talks to relays has
    /// none, or the invite route is not due.
    fn plan(&mut self, kind: JobKind) -> Option<Job> {
        let relays = self.active_relays();
        let now = now_ms();
        match kind {
            JobKind::InviteRoute => {
                let due = self.chat.invite_route_due()?;
                let mut job = Job::new(kind, due.clone());
                job.extend(due.into_iter().map(Unit::SubscribeInvite));
                job.push(Unit::InviteSubscribed);
                Some(job)
            }
            JobKind::Subscribe | JobKind::Resend => {
                if relays.is_empty() {
                    return None;
                }
                let mut job = Job::new(kind, relays.clone());
                // The invite route first, then every conversation's.
                job.extend(relays.into_iter().map(Unit::SubscribeInvite));
                job.push(Unit::InviteSubscribed);
                let groups = self.tracked_groups();
                job.extend(groups.into_iter().map(Unit::SubscribeGroup));
                if kind == JobKind::Resend {
                    // Best-effort, as the tick was: a selection that fails
                    // selects nothing this minute.
                    match self.chat.core_mut().invites_due_for_resend(now) {
                        Ok(rows) => job.extend(rows.into_iter().map(Unit::ResendInvite)),
                        Err(err) => tracing::debug!(error = %err, "invite resend selection failed"),
                    }
                    match self.chat.core_mut().contact_requests_due_for_resend(now) {
                        Ok(rows) => job.extend(rows.into_iter().map(Unit::ResendRequest)),
                        Err(err) => {
                            tracing::debug!(error = %err, "application resend selection failed")
                        }
                    }
                    job.push(Unit::JoinRequests);
                    job.push(Unit::DrainEnvelopes);
                }
                Some(job)
            }
            JobKind::Sync => {
                let mut job = Job::new(kind, relays.clone());
                job.push(Unit::ExpireSends);
                match self.chat.core().sending_rows() {
                    Ok(rows) => job.extend(rows.into_iter().map(Unit::RetryRow)),
                    Err(err) => tracing::debug!(error = %err, "send retry selection failed"),
                }
                // V1.1-C spec §5.1 / §6.1: the renewal before the pulls.
                // With no relay nothing could leave; the state is
                // untouched (ruling P2).
                if !relays.is_empty() {
                    job.push(Unit::Maintain);
                }
                for group_id in self.tracked_groups() {
                    match self.gap_target(group_id) {
                        Ok(_) => {
                            job.extend(relays.iter().cloned().map(|relay| Unit::Pull {
                                group: group_id,
                                relay,
                            }));
                            job.push(Unit::FinishGroup { group: group_id });
                        }
                        // The same lines the sync tick wrote before the queue.
                        Err(err) => self.log_sync_skip(group_id, &err),
                    }
                }
                // R4: the retiring routes, read after the pulls (a replay
                // may retire one).
                if !relays.is_empty() {
                    job.push(Unit::PlanOld);
                }
                job.push(Unit::TicketExpiry);
                Some(job)
            }
        }
    }

    /// Whether a conversation is still followed, with its live route and
    /// a ticket for it: what its pull units need.
    fn gap_target(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<([u8; 32], GroupAdmissionTicket), ChatError> {
        let core = self.chat.core_mut();
        // The follow predicate (R8), not `group_is_live`: a DM has no
        // group row at all and a kick victim must keep pulling until the
        // commit that ends its membership lands.
        if !core.route_is_followed(group_id) {
            return Err(ChatError::GroupRemoved);
        }
        let route = core.route_of_group(group_id)?;
        let ticket = core.group_route_ticket(group_id)?;
        Ok((route, ticket))
    }

    /// Why a conversation got no pull units — the sync tick's own lines.
    fn log_sync_skip(&self, group_id: [u8; 32], err: &ChatError) {
        let group = hex(&group_id)[..8].to_string();
        if matches!(err, ChatError::TicketExpired) {
            tracing::debug!(group, error = %err, "sync tick skipped an expired conversation");
        } else {
            tracing::warn!(group, error = %err, "sync tick failed for a group");
        }
    }

    /// Ruling P4: after a unit that may have queued envelopes, a submit
    /// unit goes to the front of the job while there is an envelope and a
    /// relay of this round left to send it to (P1: with none, the
    /// envelope stays queued for a round that has one).
    fn queue_envelopes(&self, job: &mut Job) {
        if self.chat.has_pending_envelopes() && !job.live_relays().is_empty() {
            job.push_front(Unit::SubmitEnvelope);
        }
    }

    /// Run one unit. Every failure is handled here, where the tick
    /// handled it: logged, this unit's part skipped, the round goes on.
    async fn run_unit(&mut self, job: &mut Job, unit: Unit) -> Vec<ChatEvent> {
        let now = now_ms();
        let tag = |id: [u8; 32]| hex(&id)[..8].to_string();
        match unit {
            Unit::ExpireSends => match self.chat.expire_sends(job.relays(), now) {
                Ok(events) => events,
                Err(err) => {
                    tracing::debug!(error = %err, "send retry tick failed");
                    Vec::new()
                }
            },
            Unit::Maintain => {
                if let Err(err) = self.chat.core_mut().maintain_tickets(now) {
                    tracing::debug!(error = %err, "renewal tick failed");
                }
                // V1.2 spec §6.5: a rotation left unapplied goes again,
                // and a DualTrack window that closed retires its old
                // route. The RouteRetired events ride the unit.
                let events = match self.chat.core_mut().maintain_routes(now) {
                    Ok(more) => more,
                    Err(err) => {
                        tracing::debug!(error = %err, "route maintenance tick failed");
                        Vec::new()
                    }
                };
                self.queue_envelopes(job);
                events
            }
            Unit::TicketExpiry => self.ticket_expiry_events(),
            Unit::PlanOld => {
                // R4: the routes being retired are pulled too, with their
                // own tickets — the commits the replay lets land are
                // handled by the receive path itself. Read here, not at
                // planning: the pulls above may have retired one.
                let targets = self.chat.core().old_route_targets(now).unwrap_or_default();
                let relays = job.live_relays();
                let mut next = Vec::new();
                for (group_id, route) in targets {
                    for relay in &relays {
                        next.push(Unit::PullOld {
                            group: group_id,
                            route,
                            relay: relay.clone(),
                        });
                    }
                    next.push(Unit::FinishOld {
                        group: group_id,
                        route,
                    });
                }
                for unit in next.into_iter().rev() {
                    job.push_front(unit);
                }
                Vec::new()
            }
            Unit::JoinRequests => {
                // V1.2 spec §4.4: join requests the owner has not answered
                // go again; their envelopes ride the submit units behind.
                let events = match self.chat.core_mut().resend_group_join_requests(now) {
                    Ok(events) => events,
                    Err(err) => {
                        tracing::debug!(error = %err, "join request resend tick failed");
                        Vec::new()
                    }
                };
                self.queue_envelopes(job);
                events
            }
            Unit::DrainEnvelopes => {
                self.queue_envelopes(job);
                Vec::new()
            }
            Unit::SubmitEnvelope => {
                let outcome = self.chat.submit_envelope(&job.live_relays()).await;
                // R3: a relay whose submit errored is asked nothing more
                // this round — the envelope behind would wait it out again.
                for peer in &outcome.errored {
                    job.relay_failed(*peer);
                }
                // One envelope per unit (R6): the next waits for its own.
                // One that stayed is not asked for again by this unit, and
                // the unit behind it is no submit; the next ask comes from a
                // later unit's `queue_envelopes` — or from the next round,
                // when every relay errored and none is left this round.
                if outcome.left && self.chat.has_pending_envelopes() {
                    self.queue_envelopes(job);
                }
                Vec::new()
            }
            Unit::RetryRow(row) => {
                let relays = job.live_relays();
                let events = match self.chat.retry_sending_row(row, &relays, now).await {
                    Ok(events) => events,
                    Err(err) => {
                        tracing::debug!(error = %err, "send retry tick failed");
                        Vec::new()
                    }
                };
                self.queue_envelopes(job);
                events
            }
            Unit::Pull { group, relay } => {
                // Read when the unit runs, not at planning: the ticket may
                // have been renewed by the maintenance unit before it.
                let (route, ticket) = match self.gap_target(group) {
                    Ok(target) => target,
                    Err(err) => {
                        self.log_sync_skip(group, &err);
                        return Vec::new();
                    }
                };
                let pull = match self.chat.pull_relay(group, route, ticket, &relay).await {
                    Ok(pull) => pull,
                    Err(err) => {
                        tracing::warn!(group = %tag(group), error = %err, "sync tick failed for a group");
                        return Vec::new();
                    }
                };
                if pull.relay_failed {
                    job.relay_failed(relay.peer_id);
                }
                job.tally(group, route, &relay, pull.merged, pull.stalled);
                self.queue_envelopes(job);
                pull.events
            }
            Unit::FinishGroup { group } => match self.chat.core().route_of_group(group) {
                Ok(route) => {
                    let (merged, stalled) = job.tally_sums(group, route);
                    match self.chat.finish_pull(route, job.relays(), merged, stalled) {
                        Ok((_, remaining)) => remaining,
                        Err(err) => {
                            // The gap flags stay as the pulls left them.
                            tracing::debug!(group = %tag(group), error = %err, "gap recheck failed for a group");
                            Vec::new()
                        }
                    }
                }
                Err(err) => {
                    self.log_sync_skip(group, &err);
                    Vec::new()
                }
            },
            Unit::PullOld {
                group,
                route,
                relay,
            } => {
                let ticket = match self.chat.core().retiring_route_ticket(group) {
                    Ok(ticket) => ticket,
                    Err(err) => {
                        tracing::debug!(group = %tag(group), error = %err, "old-route sync failed for a group");
                        return Vec::new();
                    }
                };
                let pull = match self.chat.pull_relay(group, route, ticket, &relay).await {
                    Ok(pull) => pull,
                    Err(err) => {
                        tracing::debug!(group = %tag(group), error = %err, "old-route sync failed for a group");
                        return Vec::new();
                    }
                };
                if pull.relay_failed {
                    job.relay_failed(relay.peer_id);
                }
                job.tally(group, route, &relay, pull.merged, pull.stalled);
                self.queue_envelopes(job);
                pull.events
            }
            Unit::FinishOld { group, route } => {
                let (merged, stalled) = job.tally_sums(group, route);
                match self.chat.finish_pull(route, job.relays(), merged, stalled) {
                    Ok((_, remaining)) => remaining,
                    Err(err) => {
                        // The gap flags stay as the pulls left them.
                        tracing::debug!(group = %tag(group), error = %err, "gap recheck failed for a group");
                        Vec::new()
                    }
                }
            }
            Unit::SubscribeInvite(relay) => {
                match self.chat.subscribe_invite_route_on(&relay).await {
                    Ok(true) => job.add_accepted(),
                    Ok(false) => {}
                    Err(err) => {
                        // R3: the round asks this relay nothing more — the
                        // group subscribes behind would each wait it out.
                        tracing::debug!(relay = %tag(relay.public_key), error = %err, "invite route subscribe failed; relay skipped this round");
                        job.relay_failed(relay.peer_id);
                    }
                }
                Vec::new()
            }
            Unit::InviteSubscribed => {
                // A job is planned only with relays, so "none accepted"
                // means every relay refused or failed: the 10 s tier.
                let live = job.live_relays();
                self.chat.invite_route_subscribed(&live, job.accepted());
                Vec::new()
            }
            Unit::SubscribeGroup(group) => {
                let relays = job.live_relays();
                match self.chat.subscribe_push(group, &relays).await {
                    Err(err @ ChatError::TicketExpired) => {
                        tracing::debug!(group = %tag(group), error = %err, "subscribe skipped an expired conversation");
                    }
                    Err(err) => {
                        tracing::warn!(group = %tag(group), error = %err, "subscribe_push failed for a group");
                    }
                    Ok(()) => {}
                }
                Vec::new()
            }
            Unit::ResendInvite(row) => {
                self.chat
                    .resend_invite_row(row, &job.live_relays(), now)
                    .await;
                Vec::new()
            }
            Unit::ResendRequest(row) => {
                self.chat
                    .resend_request_row(row, &job.live_relays(), now)
                    .await;
                Vec::new()
            }
        }
    }

    /// Periodic sync tick: resolve_gap over every conversation against all
    /// active relays. Best-effort — transient failures heal on the next tick.
    /// Returns every ChatEvent the synced envelopes produced so the pump
    /// task can emit them to the UI: the sync tick is the only delivery
    /// path once a group-route push subscription has died (relay bounce),
    /// and swallowing these events left the UI stale (acceptance ③).
    /// An expired conversation is skipped at debug level and reported
    /// through the expired set (V1.1-C spec §7).
    /// Runs every unit now; the pump takes them one at a time.
    /// Tests only: the pump plans `JobKind::Sync` instead.
    #[cfg(test)]
    pub async fn sync_all(&mut self) -> Vec<ChatEvent> {
        self.run_whole(JobKind::Sync).await
    }

    /// Recompute the expired set over the established conversations.
    fn ticket_expiry_events(&mut self) -> Vec<ChatEvent> {
        let now = now_ms();
        let groups = self.tracked_groups();
        let core = self.chat.core();
        let mut current = Vec::new();
        for group_id in groups {
            let Ok(Some(detail)) = core.store().chat_get_conversation_detail(group_id) else {
                continue;
            };
            let expired = !detail.conversation.pending_peer && core.ticket_expired(group_id, now);
            current.push((group_id, expired));
        }
        ticket_expiry_events(&mut self.expired_tickets, &current)
    }

    /// Periodic resend tick: the pending invites whose tier is due
    /// (V1.1-C spec §9.2), with rebuilt envelopes. Best-effort. Without a
    /// relay nothing is selected, so an offline minute spends no tier stamp.
    /// Runs every unit now; the pump takes them one at a time.
    /// Tests only: the pump plans `JobKind::Resend` instead.
    #[cfg(test)]
    pub async fn resend_due(&mut self) {
        let events = self.run_whole(JobKind::Resend).await;
        // The whole-round form keeps its old contract: the events wait in
        // `events` for the next command reply. The pump's unit form
        // emits each unit's events with the unit (R5).
        self.events.extend(events);
    }

    /// One receive tick (PUSH_WAIT bounded); the pump task maps the result
    /// onto chat://event and service://status.
    pub async fn pump_once(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        self.chat.pump_once().await
    }

    pub async fn recv_push(&mut self) -> Option<ocn_proto::v1::MessageEnvelope> {
        self.chat.recv_push().await
    }

    pub async fn process_pushed_envelope(
        &mut self,
        envelope: ocn_proto::v1::MessageEnvelope,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = self.chat.process_pushed_envelope(envelope).await?;
        // A joined DM, a group just entered, a route just rotated:
        // subscribe now and, for the group, pull once (V1.2 spec §7.2).
        events.extend(self.follow_events(&events).await);
        Ok(events)
    }

    pub fn record_pump_success(&mut self) {
        self.consecutive_failures = 0;
        self.last_error = None;
    }

    pub fn record_pump_failure(&mut self, code: &str) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.last_error = Some(code.to_string());
    }

    /// The transfers' report round (docs/15 §6.5), run by the pump at the
    /// top of every loop iteration. Returns the events.
    pub async fn poll_transfers(&mut self) -> Vec<ChatEvent> {
        let events = self.chat.poll_transfers().await;
        // Test seam: what a test queued, after what the jobs said. The
        // append lives on the shadowed binding so the release build never
        // holds a `mut` it does not use.
        #[cfg(test)]
        let events = {
            let mut events = events;
            events.append(&mut std::mem::take(&mut self.transfer_events));
            events
        };
        events
    }

    /// Signalled whenever an upload or download job has something to
    /// report; the pump waits on it beside its other wake-ups.
    pub fn transfer_notify(&self) -> std::sync::Arc<tokio::sync::Notify> {
        self.chat.transfer_notify()
    }

    /// Test seam (pump tests): one chat event the next `poll_transfers`
    /// hands back, as a finished job would report it.
    #[cfg(test)]
    pub(crate) fn queue_attachment_event_for_test(&mut self, event: ChatEvent) {
        self.transfer_events.push(event);
    }

    pub fn user_id_hex(&self) -> String {
        crate::protocol::hex(&self.chat.core().user_id())
    }

    /// The identity with the own profile as stored (V1.1-B spec §7).
    fn identity_dto(&self) -> IdentityDto {
        let row = self.chat.core().own_profile_row().ok().flatten();
        IdentityDto {
            user_id: self.user_id_hex(),
            backup_confirmed: self.backup_confirmed,
            nickname: row.as_ref().map(|r| r.nickname.clone()).filter(|nickname| !nickname.is_empty()),
            profile_updated_at_ms: row.map(|r| r.updated_at_ms),
        }
    }

    /// The picture one conversation shows now, or None; `not_found` for
    /// an unknown conversation.
    fn conversation_picture(&self, group_id: [u8; 32]) -> Result<Option<PictureDto>, CommandError> {
        self.chat
            .core()
            .store()
            .chat_get_conversation_detail(group_id)
            .map_err(store_error)?
            .ok_or_else(|| CommandError::new("not_found", "conversation not found"))
            .map(|detail| shown_picture(&detail.conversation, detail.profile.as_ref()))
    }

    pub fn set_backup_confirmed(&mut self, confirmed: bool) {
        self.backup_confirmed = confirmed;
    }

    /// Chat events produced by the commands run since the last call.
    pub fn take_events(&mut self) -> Vec<ChatEvent> {
        std::mem::take(&mut self.events)
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

}

/// R14 routing-role chip for one relay-panel row (I2): positions 0 and 1
/// in the send-preference order are labelled "primary" and "backup";
/// every other row (blocked, undiscovered, or beyond the second) is "".
/// The send-preference order is `active_relays()` — the discovery-cache
/// order minus the user-blocked keys, i.e. exactly the list the send,
/// sync, resend, and add-contact paths submit to.
fn relay_role(peer_id: [u8; 32], send_order: &[[u8; 32]]) -> &'static str {
    match send_order.iter().position(|p| *p == peer_id) {
        Some(0) => "primary",
        Some(1) => "backup",
        _ => "",
    }
}

/// Stable machine codes for ChatError (spec §4: never a Debug dump).
/// Resolve a leading `~/` against the HOME env var; everything else
/// (absolute, relative, `~` without a separator) passes through
/// untouched. The frontend pre-fills backup paths as `~/Documents/...`,
/// and `std::fs` does no tilde expansion on its own. Windows sets
/// `USERPROFILE` where Unix sets `HOME`.
pub(crate) fn expand_home(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = home_var() {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(path)
}

fn home_var() -> Option<std::ffi::OsString> {
    ["HOME", "USERPROFILE"]
        .iter()
        .filter_map(|key| std::env::var_os(key))
        .find(|value| !value.is_empty())
}

/// A file the user picked (docs/15 §7.1): its name and size. The path
/// must be absolute and name a plain file; anything else is
/// `invalid_path`, before a byte is read.
fn picked_file(path: &Path) -> Result<(String, u64), CommandError> {
    let invalid = || CommandError::new("invalid_path", "choose an absolute path to a plain file");
    if !path.is_absolute() {
        return Err(invalid());
    }
    let metadata = std::fs::metadata(path).map_err(|_| invalid())?;
    if !metadata.is_file() {
        return Err(invalid());
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(invalid)?
        .to_string();
    Ok((name, metadata.len()))
}

/// The mime a picked file is named by: its extension, and
/// `application/octet-stream` for everything else. A word on the card
/// and in the message; nothing is read from the file's bytes. Every
/// answer fits the meta's 64-byte mime field (docs/15 §5).
fn attachment_mime(name: &str) -> &'static str {
    let ext = name
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "bmp" => "image/bmp",
        "avif" => "image/avif",
        "heic" | "heif" => "image/heic",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "mp4" | "m4v" => "video/mp4",
        "mov" => "video/quicktime",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        "wav" => "audio/wav",
        "txt" | "md" | "csv" => "text/plain",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
}

pub fn chat_error_code(err: &ChatError) -> &'static str {
    match err {
        // The scanned card's ticket ran out (2026-11-29): they need a new card.
        ChatError::CardExpired => "card_expired",
        ChatError::Card(_) => "card_malformed",
        ChatError::Store(_) => "store",
        ChatError::Identity(_) => "identity_invalid",
        // mDNS could not start for the LAN discovery switch (docs/13
        // section 9.2): the relays page words it; the node runs on.
        ChatError::Client(ocn_client::ClientError::Mdns(_)) => "lan_discovery",
        // LAN direct file transfer could not start for the switch (LAN
        // direct transfer spec §8): the relays page words it; the node runs on.
        ChatError::Client(
            ocn_client::ClientError::Direct(_) | ocn_client::ClientError::DirectDisabled,
        ) => "lan_direct",
        ChatError::Client(_) => "network",
        ChatError::SubscribeRejected => "subscribe_rejected",
        // The conversation's ticket ran out and this device cannot renew it
        // (V1.1-C spec §7.1): the chat page shows the "add again" line.
        ChatError::TicketExpired => "ticket_expired",
        ChatError::NoTicket => "no_ticket",
        ChatError::Malformed => "malformed",
        ChatError::NotPendingInvite => "not_pending",
        // One conversation per contact (2026-11-29): the page words each.
        ChatError::CannotAddSelf => "cannot_add_self",
        ChatError::AlreadyContact { .. } => "already_contact",
        ChatError::InviteAlreadyPending { .. } => "invite_already_pending",
        // A new-format card's application already waits (spec 2026-11-29
        // §7.1); the shell's requested/invited split is Task 6.
        ChatError::RequestAlreadyPending { .. } => "request_already_pending",
        // The card's invite was already accepted over there: they need a
        // new card (2026-11-29).
        ChatError::CardUsed { .. } => "card_used",
        // The application's greeting is over the cap (2026-12-01): the
        // page shortens it; nothing was sent.
        ChatError::GreetingTooLong => "greeting_too_long",
        // Wrong-but-valid phrase over an existing store (I3): the recovery
        // screen maps this code to dedicated copy; never re-keys the store.
        ChatError::IdentityMismatch => "identity_mismatch",
        ChatError::Mls(_) => "mls",
        ChatError::Picture(PictureError::Invalid) => "avatar_invalid",
        ChatError::Picture(PictureError::TooLarge) => "avatar_too_large",
        ChatError::NotFound => "not_found",
        // An attachment (docs/15 §6.3): the file is gone here and never reached the relays.
        ChatError::AttachmentFileGone => "attachment_file_gone",
        // A file the gate refused (docs/15 §3.9): the limit has its own word, the rest is "not a sendable file".
        ChatError::Attachment(ocn_chat::attachment::AttachmentError::TooLarge) => "attachment_too_large",
        ChatError::Attachment(_) => "attachment_invalid",
        // Inline media (V1.3 spec §5): the page words each.
        ChatError::Media(ocn_chat::media::MediaError::TooLarge) => "media_too_large",
        ChatError::Media(ocn_chat::media::MediaError::Invalid) => "media_invalid",
        // V1.2 groups: the page words each (spec §7.1, §4, §5).
        ChatError::InvalidGroupName => "invalid_group_name",
        ChatError::GroupFull => "group_full",
        ChatError::NotGroupOwner => "not_group_owner",
        ChatError::AlreadyGroupMember => "already_group_member",
        ChatError::GroupRemoved => "group_removed",
        ChatError::OwnerCannotLeave => "owner_cannot_leave",
        ChatError::InvalidKeyPackage => "invalid_key_package",
        // The remark / delete-contact commands on a group row (spec §6.5).
        ChatError::NotADm => "not_a_dm",
        ChatError::Spawn(msg) => {
            // Deferred minor from Task 2: export_backup folds
            // BackupError::Busy into Spawn(String). String-match the
            // Display content pending a dedicated ChatError variant
            // (ledgered) so the shell can show the retry-later copy.
            if msg.to_lowercase().contains("busy") {
                "backup_busy"
            } else if msg.to_lowercase().contains("too many backups") {
                // Same string match, for the same reason.
                "backup_too_many_copies"
            } else {
                "internal"
            }
        }
    }
}

pub(crate) fn command_error(err: ChatError) -> CommandError {
    CommandError::new(chat_error_code(&err), err.to_string())
}

/// Store errors surface directly (code "store"): they are local-database
/// failures, never network input.
fn store_error(err: ClientStoreError) -> CommandError {
    CommandError::new("store", err.to_string())
}

#[cfg(test)]
mod tests {
    use ocn_chat::chat::GREETING_MAX_BYTES;
    use super::*;
    use crate::protocol::{MediaKindDto, PictureIn};
    use ocn_chat::{ChatMedia, InvitePolicy, media_kind};
    use prost::Message as _;

    #[test]
    fn client_config_dials_relays_txt_from_config_dir() {
        // C1 wiring: every lifecycle open (create/restore/open_persisted)
        // builds its config through client_config — the bootstrap it dials
        // comes from the injected config dir. Skipped when the env override
        // is active in the surrounding environment (precedence tier 1).
        if std::env::var(crate::bootstrap::BOOTSTRAP_ENV).is_ok() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(crate::bootstrap::RELAYS_FILE),
            "/ip4/127.0.0.1/udp/41001/quic-v1\n",
        )
        .unwrap();
        let cfg = client_config(dir.path());
        // The seed first, then the file's address (ruling 2026-12-01).
        let seed = crate::bootstrap::DEFAULT_BOOTSTRAP[0].parse().unwrap();
        let extra = "/ip4/127.0.0.1/udp/41001/quic-v1".parse().unwrap();
        assert_eq!(cfg.bootstrap, vec![seed, extra]);
        // Empty dir (or missing relays.txt): the built-in seed relay alone.
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(
            client_config(empty.path()).bootstrap,
            crate::bootstrap::DEFAULT_BOOTSTRAP
                .iter()
                .map(|s| s.parse().unwrap())
                .collect::<Vec<_>>()
        );
    }

    fn relay_info(key: [u8; 32]) -> RelayInfo {
        RelayInfo { peer_id: libp2p::PeerId::random(), public_key: key, lan: false }
    }

    #[tokio::test]
    async fn relay_roles_follow_send_order_and_skip_blocked() {
        // I2/R14: primary/backup are the first two UNBLOCKED relays in the
        // send-preference order — active_relays(), the very list every
        // send/sync/resend/add path submits to (discovery order minus the
        // user-blocked keys). Blocked rows render no chip; order is stable.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([1; 32]), relay_info([2; 32]), relay_info([3; 32])]);
        // Block the first discovered relay: the roles shift to the next
        // two in line, they do not disappear.
        core.chat
            .core()
            .store()
            .relay_pref_upsert([1; 32], None, true, 0)
            .unwrap();
        let order: Vec<[u8; 32]> = core.active_relays().iter().map(|r| r.public_key).collect();
        assert_eq!(order, vec![[2u8; 32], [3u8; 32]], "blocked skipped, order stable");
        assert_eq!(relay_role([1; 32], &order), "", "blocked relay: no role");
        assert_eq!(relay_role([2; 32], &order), "primary");
        assert_eq!(relay_role([3; 32], &order), "backup");
        assert_eq!(relay_role([9; 32], &order), "", "undiscovered/pref-only row: no role");
        // Single active relay: primary only, no backup invented.
        let single = vec![[7u8; 32]];
        assert_eq!(relay_role([7; 32], &single), "primary");
    }

    #[tokio::test]
    async fn relay_block_button_round_trips_on_a_fresh_store() {
        // Acceptance ⑤: the block button went through a bare UPDATE on a
        // relay_prefs table that no product path ever inserts into, so it
        // returned Ok while touching 0 rows. Drive the real commands on an
        // empty store: the first block must create the row and shift roles.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([1; 32]), relay_info([2; 32])]);
        assert!(core.chat.core().store().relay_prefs().unwrap().is_empty());

        core.execute(Command::SetRelayBlocked { peer_id: [1; 32], blocked: true })
            .await
            .unwrap();
        let rows = match core.execute(Command::RelayPanel).await.unwrap() {
            Reply::RelayPanel(rows) => rows,
            _ => panic!("expected the relay panel reply"),
        };
        assert!(rows[0].blocked, "the first block on an empty table must persist");
        assert_eq!(rows[0].role, "", "blocked relay carries no role chip");
        assert_eq!(rows[1].role, "primary", "the backup is promoted");

        core.execute(Command::SetRelayBlocked { peer_id: [1; 32], blocked: false })
            .await
            .unwrap();
        let rows = match core.execute(Command::RelayPanel).await.unwrap() {
            Reply::RelayPanel(rows) => rows,
            _ => panic!("expected the relay panel reply"),
        };
        assert!(!rows[0].blocked, "unblocking must persist too");
        assert_eq!(rows[0].role, "primary", "discovery order is restored");
    }

    async fn panel_keys(core: &mut ServiceCore) -> Vec<String> {
        match core.execute(Command::RelayPanel).await.unwrap() {
            Reply::RelayPanel(rows) => rows.iter().map(|r| r.peer_id.clone()).collect(),
            _ => panic!("expected the relay panel reply"),
        }
    }

    #[tokio::test]
    async fn remove_takes_a_relay_without_a_link_off_the_panel_for_good() {
        // Acceptance 2026-11-28: a relay that went away stayed listed for
        // good — in the discovery set while two others held links (no
        // search runs then), and in relay_prefs forever once written there.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([1; 32]), relay_info([2; 32])]);
        let store = core.chat.core().store();
        store.relay_pref_upsert([2u8; 32], None, false, 0).unwrap();
        store.relay_pref_upsert([3u8; 32], None, false, 0).unwrap();
        core.rtt_probes.insert([2u8; 32], RttProbe { at_ms: now_ms(), rtt_ms: Some(7) });
        let panel = [hex(&[1u8; 32]), hex(&[2u8; 32]), hex(&[3u8; 32])];
        assert_eq!(panel_keys(&mut core).await, panel);

        // A discovered relay that holds no link: gone from every set.
        let reply = core.execute(Command::RemoveRelay { peer_id: [2u8; 32] }).await.unwrap();
        assert!(
            matches!(reply, Reply::RelayPanel(rows) if rows.len() == 2),
            "answers with the panel without the relay"
        );
        assert!(!core.relays.iter().any(|r| r.public_key == [2u8; 32]));
        assert!(!core.discovery_misses.contains_key(&[2u8; 32]));
        assert!(!core.rtt_probes.contains_key(&[2u8; 32]));
        let order: Vec<[u8; 32]> = core.active_relays().iter().map(|r| r.public_key).collect();
        assert_eq!(order, vec![[1u8; 32]], "no send goes to a removed relay");
        assert_eq!(core.chat.core().store().relay_prefs().unwrap().len(), 1);

        // A row that only exists as a saved preference.
        core.execute(Command::RemoveRelay { peer_id: [3u8; 32] }).await.unwrap();
        assert_eq!(panel_keys(&mut core).await, vec![hex(&[1u8; 32])]);
        assert!(core.chat.core().store().relay_prefs().unwrap().is_empty());

        // One that is already gone is fine: the end state is the same.
        core.execute(Command::RemoveRelay { peer_id: [3u8; 32] }).await.unwrap();
    }

    #[test]
    fn a_relay_that_holds_a_link_is_refused_as_connected() {
        let linked = HashSet::from([[1u8; 32]]);
        assert_eq!(
            ensure_removable([1u8; 32], &linked).unwrap_err().code,
            "relay_connected"
        );
        assert!(ensure_removable([2u8; 32], &linked).is_ok());
    }

    fn probe(at_ms: u64, rtt_ms: Option<u64>) -> Option<RttProbe> {
        Some(RttProbe { at_ms, rtt_ms })
    }

    #[tokio::test]
    async fn relay_panel_shows_the_real_link_and_probes_only_connected_relays() {
        // Acceptance 2026-11-26: every unblocked relay read "available",
        // relays that had gone away included. The status is now the live
        // connection, and a relay without one is neither measured nor
        // shown with an old sample.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([1; 32]), relay_info([2; 32])]);
        let rows = match core.execute(Command::RelayPanel).await.unwrap() {
            Reply::RelayPanel(rows) => rows,
            _ => panic!("expected the relay panel reply"),
        };
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| !r.connected && r.rtt_ms.is_none()));
        assert!(core.rtt_probes.is_empty(), "a relay without a link is not probed");
    }

    #[test]
    fn a_panel_row_shows_only_a_fresh_successful_probe() {
        let ok = probe(1_000, Some(12));
        assert_eq!(shown_rtt(ok, 1_000 + RTT_FRESH_MS - 1), Some(12));
        assert_eq!(shown_rtt(ok, 1_000 + RTT_FRESH_MS), None, "30 s old is history");
        // A failed probe replaces the sample it had replaced.
        assert_eq!(shown_rtt(probe(5_000, None), 5_001), None);
        assert_eq!(shown_rtt(None, 9_000), None);
    }

    #[test]
    fn a_panel_read_probes_connected_unblocked_relays_and_backs_off_failures() {
        let failed = probe(1_000, None);
        let ok = probe(1_000, Some(12));
        assert!(probe_due(None, true, false, 0));
        assert!(!probe_due(None, false, false, 0), "no link, no probe");
        assert!(!probe_due(None, true, true, 0), "a blocked relay is left alone");
        assert!(!probe_due(failed, true, false, 1_000 + RTT_RETRY_MS - 1));
        assert!(probe_due(failed, true, false, 1_000 + RTT_RETRY_MS));
        assert!(probe_due(ok, true, false, 1_001), "a healthy relay is measured on every read");
        assert!(!probe_due(ok, false, false, 1_001));
    }

    #[tokio::test]
    async fn a_probe_past_its_budget_counts_as_failed() {
        let hanging = std::future::pending::<Result<u64, ChatError>>();
        assert_eq!(bounded_probe(std::time::Duration::from_millis(20), hanging).await, None);
        assert_eq!(
            bounded_probe(std::time::Duration::from_secs(1), async { Ok::<_, ChatError>(7) }).await,
            Some(7)
        );
        assert_eq!(
            bounded_probe(std::time::Duration::from_secs(1), async { Err::<u64, _>(ChatError::Malformed) })
                .await,
            None
        );
    }

    fn keys(relays: &[RelayInfo]) -> Vec<u8> {
        relays.iter().map(|r| r.public_key[0]).collect()
    }

    #[test]
    fn a_discovery_refreshes_the_list_and_drops_a_relay_only_after_three_misses() {
        // Acceptance 2026-11-26: the cache only ever grew, so a relay that
        // had gone away stayed listed (and ahead in send order) for good.
        let mut relays = vec![relay_info([1; 32]), relay_info([2; 32])];
        let mut misses = HashMap::new();

        // Nothing found: the list is left alone.
        assert!(!merge_discovery(&mut relays, &mut misses, &[], true));
        assert_eq!(keys(&relays), [1, 2]);

        // Relay 1 is missing and relay 3 is new: what was found leads,
        // the missing one trails with one miss.
        let found = vec![relay_info([2; 32]), relay_info([3; 32])];
        assert!(merge_discovery(&mut relays, &mut misses, &found, true));
        assert_eq!(keys(&relays), [2, 3, 1]);

        assert!(!merge_discovery(&mut relays, &mut misses, &found, true));
        assert_eq!(keys(&relays), [2, 3, 1], "two misses: kept");
        assert!(merge_discovery(&mut relays, &mut misses, &found, true));
        assert_eq!(keys(&relays), [2, 3], "three misses in a row: dropped");

        // Back again: appended with a clean slate.
        let back = vec![relay_info([1; 32])];
        assert!(merge_discovery(&mut relays, &mut misses, &back, true));
        assert_eq!(keys(&relays), [1, 2, 3]);
    }

    #[test]
    fn a_search_that_ran_out_of_time_adds_no_miss() {
        // Relay search (2026-12-06): a sweep whose provider query was
        // still out at the deadline answers with what it found so far. A
        // relay such a list lacks was not looked for, not found missing:
        // three of those in a row must not drop it.
        let mut relays = vec![relay_info([1; 32]), relay_info([2; 32])];
        let mut misses = HashMap::new();
        let partial = vec![relay_info([2; 32])];
        for _ in 0..5 {
            merge_discovery(&mut relays, &mut misses, &partial, false);
            assert_eq!(keys(&relays), [2, 1], "found leads, the unreached one trails");
        }
        assert!(misses.is_empty(), "nothing is held against the unreached relay");
        // The next sweep that ends in time does count, as before.
        merge_discovery(&mut relays, &mut misses, &partial, true);
        assert_eq!(misses.get(&[1; 32]), Some(&1));
    }

    #[test]
    fn the_same_relays_in_another_order_are_not_a_find() {
        // Unlock latency (2026-12-05): the search back-off keys on this
        // answer. Two relays, one linked: a reordered sweep used to read
        // as a find, re-subscribing and syncing every tick, and the
        // back-off was never set.
        let mut relays = vec![relay_info([1; 32]), relay_info([2; 32])];
        let mut misses = HashMap::new();
        let swapped: Vec<RelayInfo> = relays.iter().rev().cloned().collect();
        assert!(!merge_discovery(&mut relays, &mut misses, &swapped, true));
        assert_eq!(keys(&relays), [2, 1], "the sweep's order still leads");
        // A relay the sweep keeps missing is a change once it is dropped
        // (three misses), not before.
        let one = vec![relays[1].clone()];
        assert!(!merge_discovery(&mut relays, &mut misses, &one, true));
        assert!(!merge_discovery(&mut relays, &mut misses, &one, true));
        assert!(merge_discovery(&mut relays, &mut misses, &one, true));
        assert_eq!(keys(&relays), [1]);
    }

    #[test]
    fn a_search_is_due_below_two_live_links() {
        assert!(search_due(0));
        assert!(search_due(0), "cached but all gone");
        assert!(search_due(1));
        assert!(!search_due(2));
        // One live link is short of R2: look for a second.
        assert!(search_due(1));
    }

    #[tokio::test]
    async fn service_status_counts_live_links_and_reports_a_running_search() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([1; 32]), relay_info([2; 32])]);
        let status = |reply: Reply| match reply {
            Reply::Status(status) => status,
            _ => panic!("expected the status reply"),
        };
        // Two cached relays, no link to either.
        let first = status(core.execute(Command::ServiceStatus).await.unwrap());
        assert_eq!(first.connected_relays, 0);
        assert!(!first.searching_relays);

        core.set_relay_searching(true);
        assert!(status(core.execute(Command::ServiceStatus).await.unwrap()).searching_relays);
    }

    /// Unlock latency (2026-12-05): with one public relay live and
    /// nothing new to find, the pump must not search every sync tick —
    /// the search is put off for `RELAY_SEARCH_BACKOFF`. A search that
    /// found a relay, or ran with no link at all, keeps the cadence, and
    /// so does a link that dropped to nothing meanwhile.
    #[tokio::test]
    async fn a_search_that_found_nothing_new_waits_once_a_relay_is_linked() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let now = Instant::now();

        core.search_ended(1, false, now);
        assert!(!core.search_due(1, now), "one link, nothing new: wait");
        assert!(!core.search_due(2, now), "two links are no reason to search either");
        assert!(core.search_due(1, now + RELAY_SEARCH_BACKOFF), "the wait is over");

        core.search_ended(1, true, now);
        assert!(core.search_due(1, now), "a search that found a relay is not put off");
        core.search_ended(0, false, now);
        assert!(core.search_due(1, now), "nor one that ran with no link at all");

        // The link dropped while the wait was on: due at once, and the
        // wait is gone for good.
        core.search_ended(1, false, now);
        assert!(core.search_due(0, now));
        assert!(core.search_due(1, now));

        // The user's own "find now" ends the wait the same way.
        core.search_ended(1, false, now);
        assert!(!core.search_due(1, now));
        core.execute(Command::DiscoverRelays).await.unwrap();
        assert!(core.search_due(1, now), "the manual search cleared the wait");
        assert!(
            core.relay_searching(),
            "the flag goes up with the reply; the pump runs the search"
        );
        assert!(core.take_manual_search_request(), "and takes the request");
    }

    /// The background search's sweep plan: a few tries with back-off over
    /// an empty cache, one sweep once a relay is known.
    #[tokio::test]
    async fn the_sweep_plan_backs_off_only_over_an_empty_cache() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        assert_eq!(core.discovery_delays(), &[0, 200, 400, 800]);
        let found = vec![relay_info([7; 32])];
        assert!(core.merge_discovered(&found, true), "the first sweep changes the list");
        assert_eq!(core.discovery_delays(), &[0]);
        assert!(!core.merge_discovered(&found, true), "the same sweep again changes nothing");
        assert_eq!(core.active_relays().len(), 1);
    }

    #[test]
    fn expand_home_resolves_leading_tilde_slash_only() {
        let home = home_var().unwrap();
        assert_eq!(expand_home("~/x"), PathBuf::from(&home).join("x"));
        // "~" without the "/" separator is a literal, not a home ref —
        // user homes for other users are not resolvable here.
        assert_eq!(expand_home("~alone"), PathBuf::from("~alone"));
        assert_eq!(expand_home("~"), PathBuf::from("~"));
        // Absolute and relative paths pass through untouched.
        assert_eq!(expand_home("/abs/path.ocnbk"), PathBuf::from("/abs/path.ocnbk"));
        assert_eq!(expand_home("relative/path.ocnbk"), PathBuf::from("relative/path.ocnbk"));
    }

    #[tokio::test]
    async fn add_contact_without_relays_errors_and_constructs_no_welcome() {
        // I1: with zero active relays AddContact used to fall through to
        // Ok while submitting nothing — a pending DM the peer never hears
        // about. Mirror the SendMessage guard: refuse BEFORE the welcome
        // (group, conversation, pending invite) is constructed.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        // A genuinely valid card from a second identity, so the failure
        // below proves the relay guard fired first (not card_malformed).
        let (mut giver, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("giver.db"),
        )
        .await
        .unwrap();
        let card = giver.core_mut().legacy_identity_card(&[]).unwrap().encode();
        let err = core
            .execute(Command::AddContact { card_bytes: card, greeting: None })
            .await
            .unwrap_err();
        assert_eq!(err.code, "no_relays");
        // Nothing landed from the refused add: no conversation row, no
        // pending invite awaiting resend, no welcome dropped on the floor.
        assert!(core
            .chat
            .core()
            .store()
            .chat_list_conversations()
            .unwrap()
            .is_empty());
        assert!(core
            .chat
            .core()
            .store()
            .chat_list_pending_invites()
            .unwrap()
            .is_empty());
    }

    /// A second service that invites this core, and the request that
    /// lands: `Welcome`s reach the core through `receive_envelope`, the
    /// way the pump's push does it.
    async fn invited_core(dir: &Path) -> (ServiceCore, ChatService, [u8; 32]) {
        let mut core = ServiceCore::open_test(dir).await;
        let (mut inviter, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.join("inviter.db"),
        )
        .await
        .unwrap();
        let card = core.chat.core_mut().legacy_identity_card(&[]).unwrap().encode();
        let (_event, welcome, _targets) =
            inviter.core_mut().add_contact_from_qr(&card, now_ms(), [4u8; 32], [5u8; 32]).unwrap();
        let events = core.chat.core_mut().receive_envelope(&welcome).unwrap();
        let sender_device_pk = match &events[..] {
            [ChatEvent::InviteReceived { sender_device_pk }] => *sender_device_pk,
            other => panic!("a request, not a join: {other:?}"),
        };
        (core, inviter, sender_device_pk)
    }

    /// Lowercase hex back to bytes (no hex crate in this bin).
    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len() / 2)
            .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn my_qr_answers_the_tier_asked_for_and_when_it_runs_out() {
        // Spec 2026-11-29 §9: short = 7 days, long = a year, counted from now.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let day = 86_400_000u64;
        for (validity, days) in [(CardValidityDto::Short, 7u64), (CardValidityDto::Long, 365u64)] {
            let before = now_ms();
            let Reply::Qr(dto) = core.execute(Command::MyQr { validity }).await.unwrap() else {
                panic!("Qr reply");
            };
            let after = now_ms();
            assert!(dto.expires_at_ms >= before + days * day && dto.expires_at_ms <= after + days * day, "{validity:?}");
            assert_eq!(dto.cells.len(), dto.size as usize * dto.size as usize);
            // The card on the matrix is the tier asked for: the short one
            // stops verifying after eight days, the long one still does.
            let bytes = unhex(&dto.card_hex);
            let verifies = |at: u64| ocn_chat::card::verify_identity_card(&bytes, at).is_ok();
            assert_eq!(verifies(now_ms() + 8 * day), days > 7, "{validity:?}");
        }
    }

    #[tokio::test]
    async fn add_contact_carries_the_greeting_and_one_over_the_cap_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [0xaa; 32], lan: false }]);
        let (mut target, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("target.db"),
        )
        .await
        .unwrap();
        let card = target.core_mut().identity_card(&[], CardValidity::Short).unwrap().encode();
        let reply = core
            .execute(Command::AddContact { card_bytes: card.clone(), greeting: Some("  it's me, Ada ".into()) })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::AddContact { outcome: AddContactOutcome::Requested { .. } }), "{reply:?}");
        let rows = core.chat.core().store().chat_list_contact_requests().unwrap();
        assert_eq!(rows[0].greeting.as_deref(), Some("it's me, Ada"));

        // Over the cap: a code the page can word, and no second row.
        let long = "x".repeat(GREETING_MAX_BYTES + 1);
        let err = core
            .execute(Command::AddContact { card_bytes: card, greeting: Some(long) })
            .await
            .expect_err("over the cap");
        assert_eq!(err.code, "greeting_too_long");
        assert!(core.chat.core().store().chat_contact_request_count().unwrap() == 1);
    }

    #[tokio::test]
    async fn contact_requests_list_and_cancel_through_the_shell() {
        // Spec 2026-11-29 §9: the outgoing applications, and a withdraw
        // that answers Unit-shaped and refuses what is not there.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        // One fake relay so the no_relays guard passes (the submit to it
        // is best-effort on the Requested path).
        core.set_relays_for_test(vec![RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [0xaa; 32], lan: false }]);
        let (mut target, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("target.db"),
        )
        .await
        .unwrap();
        let card = target.core_mut().identity_card(&[], CardValidity::Short).unwrap().encode();
        let Reply::AddContact { outcome: AddContactOutcome::Requested { user_id } } = core
            .execute(Command::AddContact { card_bytes: card, greeting: None })
            .await
            .unwrap()
        else {
            panic!("an application, not an invite");
        };
        let Reply::ContactRequests(listed) = core.execute(Command::ContactRequests).await.unwrap() else {
            panic!("ContactRequests reply");
        };
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].target_user_id, user_id);
        assert_eq!(listed[0].short_id, user_id[..8]);
        assert_eq!(
            core
                .execute(Command::CancelContactRequest { target_device_pk: [9u8; 32] })
                .await
                .unwrap_err()
                .code,
            "not_found"
        );
        // The listed device key is the row's: withdrawing by it succeeds.
        let pk: [u8; 32] = unhex(&listed[0].target_device_pk).try_into().unwrap();
        assert!(matches!(
            core.execute(Command::CancelContactRequest { target_device_pk: pk }).await.unwrap(),
            Reply::ContactRequestCancelled
        ));
        let Reply::ContactRequests(listed) = core.execute(Command::ContactRequests).await.unwrap() else {
            panic!("ContactRequests reply");
        };
        assert!(listed.is_empty());
        assert!(core.chat.core().store().chat_contact_request_count().unwrap() == 0);
    }

    #[tokio::test]
    async fn an_application_is_listed_as_a_request_with_its_kind() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let (mut applicant, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("applicant.db"),
        )
        .await
        .unwrap();
        let card = core.chat.core_mut().identity_card(&[], CardValidity::Short).unwrap().encode();
        let (_applied, request, _targets) = applicant
            .core_mut()
            .add_contact_from_card(&card, now_ms(), [4u8; 32], [5u8; 32], Some("  Ada, from the meetup "))
            .unwrap();
        assert!(matches!(
            core.chat.core_mut().receive_envelope(&request).unwrap().as_slice(),
            [ChatEvent::InviteReceived { .. }]
        ));
        let Reply::InviteRequests(listed) = core.execute(Command::InviteRequests).await.unwrap() else {
            panic!("InviteRequests reply");
        };
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].kind, "request");
        assert_eq!(listed[0].greeting.as_deref(), Some("Ada, from the meetup"), "the words the applicant attached");
        assert_eq!(listed[0].inviter_user_id.as_deref(), Some(hex(&applicant.core().user_id()).as_str()));
    }

    #[tokio::test]
    async fn accept_invite_joins_and_answers_the_events() {
        // Spec 2026-11-29 §5/§6: the request is listed, accepted through
        // the command, and the reply carries the join's events for the
        // page to open the conversation (ruling P6) — not the pump channel.
        let dir = tempfile::tempdir().unwrap();
        let (mut core, inviter, sender_device_pk) = invited_core(dir.path()).await;

        let Reply::InviteRequests(listed) = core.execute(Command::InviteRequests).await.unwrap() else {
            panic!("InviteRequests reply");
        };
        assert!(matches!(listed.as_slice(), [r] if r.status == "pending"
            && r.sender_device_pk == hex(&sender_device_pk)
            && r.nickname.is_none()
            && r.inviter_user_id.as_deref() == Some(&hex(&inviter.core().user_id()))));
        assert_eq!(listed[0].kind, "welcome");
        assert_eq!(listed[0].short_id, hex(&inviter.core().user_id()[..4]), "eight hex chars of the inviter's user id, as display_name_for");

        let reply = core.execute(Command::AcceptInvite { sender_device_pk }).await.unwrap();
        let Reply::Accepted(events) = reply else {
            panic!("Accepted reply: {reply:?}")
        };
        assert!(matches!(events.as_slice(), [ChatEventDto::ContactJoined { .. }]));
        assert!(core.take_events().is_empty(), "the reply carries the events, not the pump channel");

        let Reply::InviteRequests(listed) = core.execute(Command::InviteRequests).await.unwrap() else {
            panic!("InviteRequests reply");
        };
        assert!(listed.is_empty(), "an accepted request is not listed");

        // Decided: every further decision on it is typed `not_pending`.
        let err = core.execute(Command::DeclineInvite { sender_device_pk }).await.unwrap_err();
        assert_eq!(err.code, "not_pending");
        let err = core.execute(Command::AcceptInvite { sender_device_pk }).await.unwrap_err();
        assert_eq!(err.code, "not_pending");
        let err = core.execute(Command::AcceptInvite { sender_device_pk: [9u8; 32] }).await.unwrap_err();
        assert_eq!(err.code, "not_pending", "unknown sender");
    }

    /// An established conversation on this core, with its group id.
    async fn joined_core(dir: &Path) -> (ServiceCore, [u8; 32]) {
        let (mut core, _inviter, sender_device_pk) = invited_core(dir).await;
        let Reply::Accepted(events) = core
            .execute(Command::AcceptInvite { sender_device_pk })
            .await
            .unwrap()
        else {
            panic!("Accepted reply")
        };
        let [ChatEventDto::ContactJoined { group_id }] = events.as_slice() else {
            panic!("a join: {events:?}")
        };
        (core, unhex(group_id).try_into().unwrap())
    }

    /// A relay cursor for `route`, gapped through `through`. Cursors are
    /// written by the client's sync path only, so the row goes in through
    /// a second handle on the same store file (WAL: the core's connection
    /// reads it back on its next statement).
    fn seed_gap(dir: &Path, relay: [u8; 32], route: [u8; 32], through: u64) {
        let mut store = ocn_client::store::ClientStore::open(&dir.join("chat.db")).unwrap();
        store
            .upsert_cursor(&ocn_client::store::CursorRecord {
                relay_id: relay.to_vec(),
                route_id: route.to_vec(),
                sync_id: vec![2; 16],
                high_watermark: through + 1,
                scan_sequence: through,
                sync_complete: false,
                cache_gap: true,
                gap_through_sequence: Some(through),
                updated_at_ms: now_ms(),
            })
            .unwrap();
    }

    /// The same cursor with its gap synced away.
    fn clear_gap(dir: &Path, relay: [u8; 32], route: [u8; 32]) {
        let mut store = ocn_client::store::ClientStore::open(&dir.join("chat.db")).unwrap();
        store
            .upsert_cursor(&ocn_client::store::CursorRecord {
                relay_id: relay.to_vec(),
                route_id: route.to_vec(),
                sync_id: vec![2; 16],
                high_watermark: 20,
                scan_sequence: 20,
                sync_complete: true,
                cache_gap: false,
                gap_through_sequence: None,
                updated_at_ms: now_ms(),
            })
            .unwrap();
    }

    #[tokio::test]
    async fn gap_state_lists_each_gapped_conversation_once_at_its_furthest_gap() {
        // The gap bar used to depend on a `gap_detected` event the pump
        // emits once per sync pass; after a restart or an unlock that
        // event is gone and the bar waited for the next tick. The state
        // is in the store: this reads it back.
        let dir = tempfile::tempdir().unwrap();
        let (mut core, group_id) = joined_core(dir.path()).await;
        let relay_a: [u8; 32] = [3; 32];
        let relay_b: [u8; 32] = [4; 32];
        let idle_relay: [u8; 32] = [5; 32];
        core.set_relays_for_test(vec![
            relay_info(relay_a),
            relay_info(relay_b),
            relay_info(idle_relay),
        ]);
        let route = core.chat.core().route_of_group(group_id).unwrap();

        let Reply::GapState { gaps } = core.execute(Command::GapState).await.unwrap() else {
            panic!("GapState reply")
        };
        assert!(gaps.is_empty(), "no cursor, no gap");

        // The same gap seen through two relays is one entry; the furthest
        // one wins. A relay with no cursor reports nothing.
        seed_gap(dir.path(), relay_a, route, 9);
        seed_gap(dir.path(), relay_b, route, 12);
        let Reply::GapState { gaps } = core.execute(Command::GapState).await.unwrap() else {
            panic!("GapState reply")
        };
        assert_eq!(
            gaps,
            vec![GapEntry {
                group_id,
                through_sequence: 12
            }]
        );

        // A relay that is not active is not asked: its cursor stays, but
        // the bar follows the relays the next sync will actually dial.
        core.set_relays_for_test(vec![relay_info(relay_a)]);
        let Reply::GapState { gaps } = core.execute(Command::GapState).await.unwrap() else {
            panic!("GapState reply")
        };
        assert_eq!(
            gaps,
            vec![GapEntry {
                group_id,
                through_sequence: 9
            }]
        );

        // A cursor whose gap was synced away reports nothing.
        clear_gap(dir.path(), relay_a, route);
        let Reply::GapState { gaps } = core.execute(Command::GapState).await.unwrap() else {
            panic!("GapState reply")
        };
        assert!(gaps.is_empty());
        // A read: nothing for the pump channel.
        assert!(core.take_events().is_empty());
    }

    #[tokio::test]
    async fn resolve_gap_hands_the_rechecked_gap_to_the_pump_channel() {
        // The re-check after a resolve emits the gap that is still there;
        // the executor used to drop those events, so a merged message or
        // a re-latched gap reached the UI only on the next tick.
        let dir = tempfile::tempdir().unwrap();
        let (mut core, group_id) = joined_core(dir.path()).await;
        let the_relay: [u8; 32] = [3; 32];
        core.set_relays_for_test(vec![relay_info(the_relay)]);
        let route = core.chat.core().route_of_group(group_id).unwrap();
        seed_gap(dir.path(), the_relay, route, 9);
        core.take_events();

        let reply = core
            .execute(Command::ResolveGap { group_id })
            .await
            .unwrap();
        // The fake relay answers nothing: the gap stays, and the UI hears it.
        let Reply::GapResolved {
            merged,
            gaps_remaining,
        } = reply
        else {
            panic!("GapResolved reply: {reply:?}")
        };
        assert_eq!((merged, gaps_remaining), (0, true));
        assert!(matches!(
            core.take_events().as_slice(),
            [ChatEvent::GapDetected { group_id: g, through_sequence: 9 }] if *g == group_id
        ));
    }

    #[tokio::test]
    async fn a_welcome_without_a_card_is_a_request_shown_by_short_id() {
        // Spec §11.6: an old sender's Welcome carries no identity card.
        // It still lands as a request (it is signed by the inviter's
        // device), but the row shows no inviter — the short id of the
        // sending device stands in.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let (mut inviter, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("inviter.db"),
        )
        .await
        .unwrap();
        let card = core.chat.core_mut().legacy_identity_card(&[]).unwrap().encode();
        let (_event, _welcome, _targets) =
            inviter.core_mut().add_contact_from_qr(&card, now_ms(), [4u8; 32], [5u8; 32]).unwrap();
        let row = inviter.core().store().chat_list_pending_invites().unwrap().remove(0);
        let no_card = inviter
            .core()
            .rebuild_welcome_envelope(
                &ocn_client::store::ChatPendingInviteRow { sender_card: Vec::new(), ..row },
                now_ms(),
            )
            .unwrap();
        let events = core.chat.core_mut().receive_envelope(&no_card).unwrap();
        let sender_device_pk = match &events[..] {
            [ChatEvent::InviteReceived { sender_device_pk }] => *sender_device_pk,
            other => panic!("a request, not a join: {other:?}"),
        };

        let Reply::InviteRequests(listed) = core.execute(Command::InviteRequests).await.unwrap() else {
            panic!("InviteRequests reply");
        };
        assert!(matches!(listed.as_slice(), [r] if r.status == "pending"
            && r.sender_device_pk == hex(&sender_device_pk)
            && r.nickname.is_none()
            && r.inviter_user_id.is_none()), "no card, no inviter identity");
        assert_eq!(listed[0].short_id, hex(&sender_device_pk[..4]), "the sending device's short id stands in");
    }

    #[tokio::test]
    async fn an_accept_mls_rejects_answers_accept_failed_and_keeps_the_request() {
        // Two-tier copy: the page gets a code it can word; the MLS detail
        // stays in the log. The request stays pending (★4).
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let (mut inviter, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("inviter.db"),
        )
        .await
        .unwrap();
        let card = core.chat.core_mut().legacy_identity_card(&[]).unwrap().encode();
        let (_event, _welcome, _targets) =
            inviter.core_mut().add_contact_from_qr(&card, now_ms(), [4u8; 32], [5u8; 32]).unwrap();
        let row = inviter.core().store().chat_list_pending_invites().unwrap().remove(0);
        let noise = inviter
            .core()
            .rebuild_welcome_envelope(
                &ocn_client::store::ChatPendingInviteRow { mls_payload: vec![0xA5; 64], ..row },
                now_ms(),
            )
            .unwrap();
        let events = core.chat.core_mut().receive_envelope(&noise).unwrap();
        let sender_device_pk = match &events[..] {
            [ChatEvent::InviteReceived { sender_device_pk }] => *sender_device_pk,
            other => panic!("a request, not a join: {other:?}"),
        };

        let err = core.execute(Command::AcceptInvite { sender_device_pk }).await.unwrap_err();
        assert_eq!(err.code, "accept_failed");
        assert!(err.message.starts_with("mls:"), "the detail is in the error, for the log: {}", err.message);
        let Reply::InviteRequests(listed) = core.execute(Command::InviteRequests).await.unwrap() else {
            panic!("InviteRequests reply");
        };
        assert!(matches!(listed.as_slice(), [r] if r.status == "pending"), "kept for another try");
    }

    #[tokio::test]
    async fn decline_and_delete_follow_the_request_state() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _inviter, sender_device_pk) = invited_core(dir.path()).await;

        // Only a declined request can be deleted (★2).
        let err = core.execute(Command::DeleteInviteRequest { sender_device_pk }).await.unwrap_err();
        assert_eq!(err.code, "not_pending");
        assert!(matches!(core.execute(Command::DeclineInvite { sender_device_pk }).await.unwrap(), Reply::Unit));
        let Reply::InviteRequests(listed) = core.execute(Command::InviteRequests).await.unwrap() else {
            panic!("InviteRequests reply");
        };
        assert!(matches!(listed.as_slice(), [r] if r.status == "declined"));
        assert!(matches!(core.execute(Command::DeleteInviteRequest { sender_device_pk }).await.unwrap(), Reply::Unit));
        let Reply::InviteRequests(listed) = core.execute(Command::InviteRequests).await.unwrap() else {
            panic!("InviteRequests reply");
        };
        assert!(listed.is_empty(), "a real delete");
    }

    #[tokio::test]
    async fn executor_add_contact_garbage_returns_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        // One fake discovered relay so the no_relays guard (I1) passes and
        // the card itself is what fails: card parsing stays the typed
        // rejection for garbage input.
        core.set_relays_for_test(vec![RelayInfo {
            peer_id: libp2p::PeerId::random(),
            public_key: [0xaa; 32],
            lan: false,
        }]);
        let err = core
            .execute(Command::AddContact {
                card_bytes: vec![0xff, 0x00],
                greeting: None,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "card_malformed");
    }

    #[tokio::test]
    async fn executor_conversations_and_timeline_map_dto() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let convs = core.execute(Command::Conversations).await.unwrap();
        // empty store -> empty vec (matches!(...) style asserts on the
        // concrete Reply variants)
        assert!(matches!(convs, Reply::Conversations(v) if v.is_empty()));
        let tl = core
            .execute(Command::Timeline { group_id: [1; 32], before_seq: None, limit: 50 })
            .await
            .unwrap();
        assert!(matches!(tl, Reply::Timeline(v) if v.is_empty()));
    }

    /// Ten-thousand-record conversations (2026-12-06): the panel opens on
    /// one page of the newest rows and pages back from its oldest one.
    #[tokio::test]
    async fn the_timeline_command_answers_one_page_oldest_first() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [7u8; 32];
        let mut seqs = Vec::new();
        for i in 0..7u8 {
            let body = format!("row {i}");
            seqs.push(
                core.chat
                    .core()
                    .store()
                    .chat_insert_outbound(group_id, [i; 32], body.as_bytes(), ocn_chat::state::STATE_R4, 1_000 + u64::from(i))
                    .unwrap(),
            );
        }
        async fn read(core: &mut ServiceCore, group_id: [u8; 32], before_seq: Option<u64>, limit: u32) -> Vec<u64> {
            match core.execute(Command::Timeline { group_id, before_seq, limit }).await.unwrap() {
                Reply::Timeline(items) => items.into_iter().map(|item| item.local_seq).collect(),
                _ => panic!("Timeline reply"),
            }
        }

        let first = read(&mut core, group_id, None, 3).await;
        assert_eq!(first, seqs[4..]);
        assert_eq!(read(&mut core, group_id, Some(first[0]), 3).await, seqs[1..4]);
        assert_eq!(read(&mut core, group_id, Some(seqs[1]), 3).await, seqs[..1]);
        assert!(read(&mut core, group_id, Some(seqs[0]), 3).await.is_empty());
        // A whole history fits in one page when it is shorter than the limit.
        assert_eq!(read(&mut core, group_id, None, 50).await, seqs);
    }

    #[tokio::test]
    async fn resend_counts_attempts_not_deliveries() {
        // No relays reachable: attempted reflects rows tried, sends may be 0.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let reply = core.execute(Command::ResendInvites).await.unwrap();
        assert!(matches!(reply, Reply::Resent { attempted: 0 }));
    }

    /// Seed what a QR "add contact" leaves behind: a pending-invite row
    /// and its conversation row. Returns the invite's expiry in ms.
    fn seed_pending_invite(core: &mut ServiceCore, group_id: [u8; 32], created_at_ms: u64) -> u64 {
        let store = core.chat.core().store();
        store
            .chat_upsert_pending_invite(&ocn_client::store::ChatPendingInviteRow {
                group_id,
                invite_route_id: [9u8; 32],
                peer_user_id: [1u8; 32],
                mls_payload: vec![7u8; 48],
                invite_ticket: Vec::new(),
                created_at_ms,
                sender_card: Vec::new(),
            })
            .unwrap();
        store
            .chat_upsert_conversation(&ocn_client::store::ChatConversationRow {
                group_id,
                kind: "dm".into(),
                display_name: None,
                note: None,
                pending_peer: true,
                created_at_ms,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
        created_at_ms + INVITE_TTL_MS
    }

    #[tokio::test]
    async fn session_fingerprint_is_the_same_digest_the_chat_layer_derives() {
        let dir = tempfile::tempdir().expect("dir");
        let (mut giver, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("giver.db"),
        )
        .await
        .unwrap();
        let card = giver.core_mut().legacy_identity_card(&[]).unwrap().encode();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.chat
            .core_mut()
            .add_contact_from_qr(&card, now_ms(), [4u8; 32], [5u8; 32])
            .expect("add contact");

        let expected = hex(&core.chat.core().session_fingerprint([4u8; 32]).unwrap());
        assert_eq!(expected.len(), 64);
        assert!(expected.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        match core.execute(Command::SessionFingerprint { group_id: [4u8; 32] }).await.unwrap() {
            Reply::SessionFingerprint { fingerprint } => assert_eq!(fingerprint, expected),
            other => panic!("unexpected reply: {other:?}"),
        }
    }

    #[tokio::test]
    async fn session_fingerprint_of_an_unknown_group_is_an_mls_error() {
        let dir = tempfile::tempdir().expect("dir");
        let mut core = ServiceCore::open_test(dir.path()).await;
        let err = core
            .execute(Command::SessionFingerprint { group_id: [9u8; 32] })
            .await
            .expect_err("no such group");
        assert_eq!(err.code, "mls");
    }

    #[tokio::test]
    async fn removing_a_pending_invite_drops_it_reports_it_and_keeps_its_route_until_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        // Seeded just inside its TTL: under the grace rule a row this old
        // still has an entry to follow (creation + TTL).
        let expires_at_ms = seed_pending_invite(&mut core, group_id, now_ms() - 1_000);

        let reply = core
            .execute(Command::RemovePendingInvite { group_id })
            .await
            .unwrap();

        assert!(matches!(reply, Reply::Unit));
        let store = core.chat.core().store();
        assert!(store.chat_list_pending_invites().unwrap().is_empty());
        assert!(store.chat_get_conversation(group_id).unwrap().is_none());
        let events = core.take_events();
        assert!(matches!(
            events.as_slice(),
            [ChatEvent::ConversationUpdated { group_id: g }] if *g == group_id
        ));
        assert!(core.take_events().is_empty(), "reported once");
        // Ruling B11: followed until the invite would have expired (the
        // entry is about the invite's own expiry; ±60 s of slack for the
        // now_ms() readings around the command).
        let (tracked, entry) = match core.removed_invite_routes.as_slice() {
            [(g, e)] => (*g, *e),
            other => panic!("expected exactly one grace entry, got {other:?}"),
        };
        assert_eq!(tracked, group_id);
        assert!(
            entry.abs_diff(expires_at_ms) <= 60_000,
            "grace entry {entry} not within a minute of the invite's expiry {expires_at_ms}"
        );
    }

    #[tokio::test]
    async fn removing_an_already_expired_invite_still_keeps_its_route_for_one_more_ttl() {
        // The last resent welcome was re-dated by the resend tick, so it
        // stays acceptable for up to one more TTL even though the row has
        // run out: the grace entry must cover that window.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        seed_pending_invite(&mut core, group_id, now_ms() - INVITE_TTL_MS - 1_000);

        core.execute(Command::RemovePendingInvite { group_id }).await.unwrap();

        let (tracked, expires_at_ms) = match core.removed_invite_routes.as_slice() {
            [(g, e)] => (*g, *e),
            other => panic!("expected exactly one grace entry, got {other:?}"),
        };
        assert_eq!(tracked, group_id);
        // About one more TTL from the removal instant (±60 s of slack for
        // the two now_ms() readings around the command).
        let now = now_ms();
        let expected = now + INVITE_TTL_MS;
        assert!(
            expires_at_ms.abs_diff(expected) <= 60_000,
            "grace expiry {expires_at_ms} not within a minute of {expected}"
        );
    }

    #[tokio::test]
    async fn removing_an_invite_older_than_two_ttls_leaves_no_grace_entry() {
        // Even a welcome re-dated at the last resend tick has expired by
        // now: nobody can accept this invite any more, so there is nothing
        // to follow.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        seed_pending_invite(&mut core, group_id, now_ms() - 2 * INVITE_TTL_MS - 5_000);

        core.execute(Command::RemovePendingInvite { group_id }).await.unwrap();

        let store = core.chat.core().store();
        assert!(store.chat_list_pending_invites().unwrap().is_empty());
        assert!(store.chat_get_conversation(group_id).unwrap().is_none());
        assert!(core.removed_invite_routes.is_empty());
        assert!(core.tracked_groups().is_empty(), "the route is not followed either");
    }

    #[tokio::test]
    async fn a_freshly_removed_invite_keeps_its_original_expiry() {
        // Inside the TTL the removal + TTL bound is the earlier one, and it
        // sits within moments of the invite's own expiry (±60 s of slack
        // for the now_ms() readings around the command).
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        let expires_at_ms = seed_pending_invite(&mut core, group_id, now_ms() - 1_000);

        core.execute(Command::RemovePendingInvite { group_id }).await.unwrap();

        let entry = core.removed_invite_routes.first().map(|(_, e)| *e).expect("entry present");
        assert!(
            entry.abs_diff(expires_at_ms) <= 60_000,
            "grace entry {entry} not within a minute of the invite's expiry {expires_at_ms}"
        );
    }

    #[tokio::test]
    async fn removing_an_established_conversation_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        core.chat
            .core()
            .store()
            .chat_upsert_conversation(&ocn_client::store::ChatConversationRow {
                group_id,
                kind: "dm".into(),
                display_name: None,
                note: None,
                pending_peer: false,
                created_at_ms: 1_000,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();

        let err = core
            .execute(Command::RemovePendingInvite { group_id })
            .await
            .unwrap_err();
        assert_eq!(err.code, "not_pending");
        // A conversation that does not exist (a second confirm on a page
        // that is already gone): the same refusal, nothing else touched.
        let err = core
            .execute(Command::RemovePendingInvite { group_id: [5u8; 32] })
            .await
            .unwrap_err();
        assert_eq!(err.code, "not_pending");
        assert!(core.chat.core().store().chat_get_conversation(group_id).unwrap().is_some());
        assert!(core.take_events().is_empty());
        assert!(core.removed_invite_routes.is_empty());
    }

    #[tokio::test]
    async fn a_pending_conversation_without_an_invite_row_removes_without_a_grace_entry() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        core.chat
            .core()
            .store()
            .chat_upsert_conversation(&ocn_client::store::ChatConversationRow {
                group_id,
                kind: "dm".into(),
                display_name: None,
                note: None,
                pending_peer: true,
                created_at_ms: 1_000,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();

        assert!(matches!(
            core.execute(Command::RemovePendingInvite { group_id }).await,
            Ok(Reply::Unit)
        ));
        assert!(core.chat.core().store().chat_get_conversation(group_id).unwrap().is_none());
        assert!(core.removed_invite_routes.is_empty(), "no expiry to follow up to");
    }

    #[tokio::test]
    async fn a_fresh_service_core_starts_with_an_empty_grace_list() {
        // Spec §1.3: the list is memory only, so an app restart inside
        // the grace window loses it. Recorded here on purpose.
        let dir = tempfile::tempdir().unwrap();
        let core = ServiceCore::open_test(dir.path()).await;
        assert!(core.removed_invite_routes.is_empty());
    }

    #[test]
    fn a_removed_invite_is_followed_until_it_would_have_expired() {
        let mut removed = vec![([4u8; 32], 700u64), ([5u8; 32], 900)];
        // Before expiry both are followed, on top of the conversations…
        assert_eq!(
            tracked_groups(&[[1u8; 32]], &mut removed, 699),
            vec![[1u8; 32], [4u8; 32], [5u8; 32]]
        );
        // …and a conversation is never listed twice once its row is back.
        assert_eq!(
            tracked_groups(&[[4u8; 32]], &mut removed, 699),
            vec![[4u8; 32], [5u8; 32]]
        );
        // At the expiry instant the entry is gone for good.
        assert_eq!(tracked_groups(&[], &mut removed, 700), vec![[5u8; 32]]);
        assert_eq!(
            tracked_groups(&[] as &[[u8; 32]], &mut removed, 900),
            Vec::<[u8; 32]>::new()
        );
        assert_eq!(
            tracked_groups(&[] as &[[u8; 32]], &mut removed, 901),
            Vec::<[u8; 32]>::new()
        );
        assert!(removed.is_empty());
    }

    #[tokio::test]
    async fn the_sync_tick_and_the_route_subscription_survive_a_grace_entry() {
        // No relay is known here, so both passes do nothing; the test
        // pins that a grace entry alone does not break either.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        // Seeded just inside its TTL: the grace entry must survive the
        // expiry check (a fixed created_at_ms would already be expired).
        seed_pending_invite(&mut core, group_id, now_ms() - 1_000);
        core.execute(Command::RemovePendingInvite { group_id }).await.unwrap();

        assert_eq!(core.tracked_groups(), vec![group_id]);
        assert!(core.sync_all().await.is_empty());
        core.subscribe_all_routes().await;

        // The peer joined late and the row is back: the conversation
        // table covers the group and it is still listed exactly once.
        core.chat
            .core()
            .store()
            .chat_upsert_conversation(&ocn_client::store::ChatConversationRow {
                group_id,
                kind: "dm".into(),
                display_name: None,
                note: None,
                pending_peer: false,
                created_at_ms: 2_000,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
        assert_eq!(core.tracked_groups(), vec![group_id]);
    }

    #[tokio::test]
    async fn conversations_carry_the_invite_expiry_for_pending_only() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let expires_at_ms = seed_pending_invite(&mut core, [4u8; 32], 1_000);
        core.chat
            .core()
            .store()
            .chat_upsert_conversation(&ocn_client::store::ChatConversationRow {
                group_id: [5u8; 32],
                kind: "dm".into(),
                display_name: None,
                note: None,
                pending_peer: false,
                created_at_ms: 1_000,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();

        let rows = match core.execute(Command::Conversations).await.unwrap() {
            Reply::Conversations(rows) => rows,
            _ => panic!("expected the conversations reply"),
        };
        let by_group = |first_byte: u8| {
            rows.iter()
                .find(|row| row.group_id.starts_with(&format!("{first_byte:02x}")))
                .expect("row present")
        };

        assert_eq!(by_group(4).invite_expires_at_ms, Some(expires_at_ms));
        assert_eq!(
            by_group(5).invite_expires_at_ms,
            None,
            "an established conversation has no expiry"
        );
    }

    #[tokio::test]
    async fn send_message_without_relays_errors_and_inserts_nothing() {
        // Messages have no resend path: an empty relay set must refuse
        // BEFORE the R0 row lands (a parked R0 row is a silent failure).
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [2; 32];
        let err = core
            .execute(Command::SendMessage {
                group_id,
                body: b"hello".to_vec(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "no_relays");
        // No row was inserted for the refused send.
        assert!(core
            .chat
            .core()
            .store()
            .chat_list_outbound(group_id)
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn retry_refuses_a_row_that_is_not_failed_and_the_tick_fails_what_nobody_took() {
        // Acceptance 2026-11-28: a row nobody took no longer reads
        // "sending" for ever — the sync tick fails it after the retry
        // window, and only the user's retry sends it again.
        use ocn_chat::chat::SEND_RETRY_WINDOW_MS;
        use ocn_chat::state::{STATE_R0, STATE_R3};
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [2; 32];
        let (in_flight, stale) = {
            let store = core.chat.core().store();
            let in_flight = store
                .chat_insert_outbound(group_id, [0x61; 32], b"in flight", STATE_R0, now_ms())
                .unwrap();
            let stale = store
                .chat_insert_outbound(
                    group_id,
                    [0x62; 32],
                    b"nobody took it",
                    STATE_R0,
                    now_ms() - SEND_RETRY_WINDOW_MS - 1,
                )
                .unwrap();
            (in_flight, stale)
        };
        let failed = {
            let store = core.chat.core().store();
            store
                .chat_insert_outbound(group_id, [0x63; 32], b"failed", STATE_R3, now_ms())
                .unwrap()
        };

        for not_failed in [in_flight, failed + 1] {
            let err = core
                .execute(Command::RetryMessage { local_seq: not_failed })
                .await
                .unwrap_err();
            assert_eq!(err.code, "not_failed");
        }

        let events = core.sync_all().await;
        assert!(
            events.iter().any(
                |e| matches!(e, ChatEvent::MessageStateChanged { local_seq, state: STATE_R3, .. } if *local_seq == stale)
            ),
            "{events:?}"
        );
        let store = core.chat.core().store();
        assert_eq!(store.chat_get_outbound(stale).unwrap().unwrap().state, STATE_R3);
        assert_eq!(store.chat_get_outbound(in_flight).unwrap().unwrap().state, STATE_R0, "inside the window");
        assert_eq!(store.chat_get_outbound(failed).unwrap().unwrap().state, STATE_R3, "only the user sends a failed row again");
    }

    #[test]
    fn chat_error_code_maps_identity_mismatch() {
        // I3: the wrong-phrase-over-existing-store refusal crosses the
        // command boundary as a stable machine code the recovery screen
        // maps to dedicated copy.
        let err = ocn_chat::chat::ChatError::IdentityMismatch;
        assert_eq!(chat_error_code(&err), "identity_mismatch");
    }

    #[test]
    fn chat_error_code_names_a_file_that_is_gone() {
        let err = ChatError::AttachmentFileGone;
        assert_eq!(chat_error_code(&err), "attachment_file_gone");
    }

    #[test]
    fn chat_error_code_splits_the_attachment_limit_from_the_rest_of_the_gate() {
        use ocn_chat::attachment::AttachmentError;
        assert_eq!(
            chat_error_code(&ChatError::Attachment(AttachmentError::TooLarge)),
            "attachment_too_large"
        );
        assert_eq!(
            chat_error_code(&ChatError::Attachment(AttachmentError::Empty)),
            "attachment_invalid"
        );
        assert_eq!(
            chat_error_code(&ChatError::Attachment(AttachmentError::Io)),
            "attachment_invalid"
        );
    }

    #[test]
    fn chat_error_code_names_the_three_refused_adds() {
        // One conversation per contact (2026-11-29): the page words each
        // refusal by code; a repeat is news, own card an error.
        let own = ocn_chat::chat::ChatError::CannotAddSelf;
        assert_eq!(chat_error_code(&own), "cannot_add_self");
        let again = ocn_chat::chat::ChatError::AlreadyContact { group_id: [7; 32] };
        assert_eq!(chat_error_code(&again), "already_contact");
        let waiting = ocn_chat::chat::ChatError::InviteAlreadyPending { group_id: [7; 32] };
        assert_eq!(chat_error_code(&waiting), "invite_already_pending");
        let spent = ocn_chat::chat::ChatError::CardUsed { group_id: [7; 32] };
        assert_eq!(chat_error_code(&spent), "card_used");
        // The card's ticket ran out (2026-11-29): named, not "malformed".
        let expired = ocn_chat::chat::ChatError::CardExpired;
        assert_eq!(chat_error_code(&expired), "card_expired");
        // A repeat application is news for the page, not an error.
        let applied = ocn_chat::chat::ChatError::RequestAlreadyPending { target_user_id: [7; 32] };
        assert_eq!(chat_error_code(&applied), "request_already_pending");
    }

    #[test]
    fn chat_error_code_maps_backup_busy_by_display_match() {
        // export_backup folds BackupError::Busy into ChatError::Spawn(String)
        // (Task 2 deferred minor): the shell string-matches "busy" in the
        // Display content pending a dedicated ChatError variant.
        let err = ocn_chat::chat::ChatError::Spawn(
            "backup: store busy, retry when service is quiet".into(),
        );
        assert_eq!(chat_error_code(&err), "backup_busy");
        let spawn = ocn_chat::chat::ChatError::Spawn("network spawn failed: dial".into());
        assert_eq!(chat_error_code(&spawn), "internal");
    }

    #[test]
    fn chat_error_code_names_a_lan_discovery_start_failure() {
        // docs/13 section 9.2: mDNS that cannot start is its own code, so
        // the relays page words it; the node runs on the public relays.
        let err = ChatError::Client(ocn_client::ClientError::Mdns("bind 0.0.0.0:5353".into()));
        assert_eq!(chat_error_code(&err), "lan_discovery");
    }

    #[test]
    fn chat_error_code_names_a_lan_direct_start_failure() {
        // LAN direct transfer spec §8: a port that cannot be listened on is
        // its own code, so the relays page words it; the node runs on.
        let err = ChatError::Client(ocn_client::ClientError::Direct(
            "listen 0.0.0.0:0: refused".into(),
        ));
        assert_eq!(chat_error_code(&err), "lan_direct");
        let err = ChatError::Client(ocn_client::ClientError::DirectDisabled);
        assert_eq!(chat_error_code(&err), "lan_direct");
    }

    #[tokio::test]
    async fn the_direct_switch_is_recorded_and_shown_with_the_devices_found() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let recorder = Arc::new(Mutex::new(Vec::new()));
        core.record_lan_direct_for_test(Arc::clone(&recorder));
        let asks = || recorder.lock().unwrap().clone();
        let grace = Duration::from_secs(60);

        assert!(!core.lan_direct_on());
        // Asking for the state that already holds is a no-op.
        assert!(!core.set_lan_direct(false).await.unwrap());
        assert!(asks().is_empty());

        assert!(core.set_lan_direct(true).await.unwrap());
        assert!(core.lan_direct_on());
        assert_eq!(asks(), vec![true]);
        let Ok(Reply::Status(status)) = core.execute(Command::ServiceStatus).await else {
            panic!("expected the status reply");
        };
        assert!(status.lan_direct);
        assert_eq!(status.lan_direct_peers, 0, "nothing is found on this test node");
        // The direct transfer runs mDNS: the status bar says so, and there
        // is nothing for the fallback to turn on.
        assert_eq!(
            core.lan_discovery_state(),
            LanDiscovery { enabled: true, auto: false }
        );
        core.arm_mdns_fallback(Instant::now(), grace);
        assert!(core.mdns_fallback_deadline().is_none());

        assert!(core.set_lan_direct(false).await.unwrap());
        assert_eq!(asks(), vec![true, false]);
        assert_eq!(core.lan_discovery_state(), LanDiscovery::OFF);
        core.arm_mdns_fallback(Instant::now(), grace);
        assert!(core.mdns_fallback_deadline().is_some(), "the fallback is back in play");
    }

    #[test]
    fn mdns_fallback_waits_for_the_grace_period_then_follows_the_links() {
        // Pure decision (docs/13 section 9.6): input is the start moment,
        // the grace period, now, and whether any relay is linked.
        let started = Instant::now();
        let grace = Duration::from_secs(10);
        // Inside the grace period: nothing is decided, linked or not.
        let before = started + grace - Duration::from_millis(1);
        assert_eq!(mdns_fallback_decision(started, grace, before, false), MdnsFallback::Wait);
        assert_eq!(mdns_fallback_decision(started, grace, before, true), MdnsFallback::Wait);
        // A link inside it: stay off, for good.
        assert_eq!(
            mdns_fallback_decision(started, grace, started + grace, true),
            MdnsFallback::Linked
        );
        // No link: on. Later askings would say the same; the core drops
        // the fallback after the first one, so it is on once.
        assert_eq!(
            mdns_fallback_decision(started, grace, started + grace, false),
            MdnsFallback::TurnOn
        );
        assert_eq!(
            mdns_fallback_decision(started, grace, started + 5 * grace, false),
            MdnsFallback::TurnOn
        );
    }

    #[tokio::test]
    async fn the_fallback_turns_lan_discovery_on_once_and_the_users_switch_cancels_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let recorder = Arc::new(Mutex::new(Vec::new()));
        core.record_lan_discovery_for_test(Arc::clone(&recorder));
        let asks = || recorder.lock().unwrap().clone();

        // Asking for the state that already holds is a no-op.
        core.set_lan_discovery(false, false).await.unwrap();
        assert!(asks().is_empty());

        // The deadline with a relay linked: stay off, and the fallback is
        // spent, so a later link loss does not turn it on.
        let now = Instant::now();
        core.arm_mdns_fallback(now, Duration::ZERO);
        assert!(core.mdns_fallback_deadline().is_some());
        assert!(!core.decide_mdns_fallback(now, true).await, "nothing changed to report");
        assert_eq!(core.lan_discovery_state(), LanDiscovery::OFF);
        assert!(core.mdns_fallback_deadline().is_none());
        assert!(!core.decide_mdns_fallback(now + Duration::from_secs(99), false).await);
        assert!(asks().is_empty());

        // The deadline with no relay linked: on, marked automatic, once.
        core.arm_mdns_fallback(now, Duration::ZERO);
        assert!(core.decide_mdns_fallback(now, false).await, "a change to report");
        assert_eq!(core.lan_discovery_state(), LanDiscovery { enabled: true, auto: true });
        assert_eq!(asks(), vec![true]);
        assert!(!core.decide_mdns_fallback(now + Duration::from_secs(1), false).await, "not twice");
        assert_eq!(asks(), vec![true]);
        // Already on: there is nothing to arm.
        core.arm_mdns_fallback(now, Duration::ZERO);
        assert!(core.mdns_fallback_deadline().is_none());

        // The user's word beats the automatic state: off is off.
        core.set_lan_discovery(false, false).await.unwrap();
        assert_eq!(core.lan_discovery_state(), LanDiscovery::OFF);
        assert_eq!(asks(), vec![true, false]);
        // A user who turns it on is not "automatic".
        core.set_lan_discovery(true, false).await.unwrap();
        assert_eq!(core.lan_discovery_state(), LanDiscovery { enabled: true, auto: false });
        assert_eq!(asks(), vec![true, false, true]);
    }

    #[tokio::test]
    async fn a_manual_on_onto_an_automatic_on_clears_the_mark_without_a_service_call() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let recorder = Arc::new(Mutex::new(Vec::new()));
        core.record_lan_discovery_for_test(Arc::clone(&recorder));

        // The fallback fired: on, marked automatic.
        let now = Instant::now();
        core.arm_mdns_fallback(now, Duration::ZERO);
        assert!(core.decide_mdns_fallback(now, false).await);
        assert_eq!(core.lan_discovery_state(), LanDiscovery { enabled: true, auto: true });

        // The user's "on" onto the already-on switch (a stale relays page):
        // the mark goes, the service is not asked again, and the status
        // bar hears that the reported state changed.
        assert!(core.set_lan_discovery(true, false).await.unwrap(), "the reported state changed");
        assert_eq!(core.lan_discovery_state(), LanDiscovery { enabled: true, auto: false });
        assert_eq!(*recorder.lock().unwrap(), vec![true], "one ask: the fallback's");

        // From here a manual on is a pure no-op.
        assert!(!core.set_lan_discovery(true, false).await.unwrap());
    }

    #[tokio::test]
    async fn a_manual_toggle_inside_the_grace_period_disarms_the_fallback() {
        let now = Instant::now();
        let past = now + Duration::from_secs(601);

        // On: the user turns it on inside the grace period. The fallback
        // is disarmed, and a later decision finds nothing to turn on: the
        // state stays exactly what the manual call left.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let recorder = Arc::new(Mutex::new(Vec::new()));
        core.record_lan_discovery_for_test(Arc::clone(&recorder));
        core.arm_mdns_fallback(now, Duration::from_secs(600));
        assert!(core.set_lan_discovery(true, false).await.unwrap());
        assert!(core.mdns_fallback_deadline().is_none(), "disarmed by the manual action");
        assert!(!core.decide_mdns_fallback(past, false).await, "no redundant report");
        assert_eq!(core.lan_discovery_state(), LanDiscovery { enabled: true, auto: false });
        assert_eq!(*recorder.lock().unwrap(), vec![true]);

        // Off: a manual off onto the default off does not move the switch,
        // but it is still the user's word: the no-op path disarms too.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.record_lan_discovery_for_test(Arc::clone(&recorder));
        core.arm_mdns_fallback(now, Duration::from_secs(600));
        assert!(!core.set_lan_discovery(false, false).await.unwrap(), "the switch did not move");
        assert!(core.mdns_fallback_deadline().is_none(), "disarmed by the manual action");
        assert!(!core.decide_mdns_fallback(past, false).await);
        assert_eq!(core.lan_discovery_state(), LanDiscovery::OFF);
        assert_eq!(*recorder.lock().unwrap(), vec![true], "the second core was never asked");
    }

    // --- The fallback's link check (docs/13 section 9.2) ---

    #[test]
    fn bootstrap_peer_ids_come_from_the_p2p_segment_only() {
        let id: libp2p::PeerId = "12D3KooWAqws1yPKLKUaezVGLjtW7X152158xUJzvgc1GWrySDQt"
            .parse()
            .unwrap();
        assert!(bootstrap_peer_ids(&[]).is_empty());
        // Without a /p2p segment there is no peer to ask the swarm about.
        let bare: libp2p::Multiaddr = "/ip4/127.0.0.1/udp/4001/quic-v1".parse().unwrap();
        let only_bare = [bare];
        assert!(bootstrap_peer_ids(&only_bare).is_empty());
        let bare = only_bare[0].clone();
        let with: libp2p::Multiaddr = format!("/ip4/127.0.0.1/udp/4002/quic-v1/p2p/{id}")
            .parse()
            .unwrap();
        assert_eq!(
            bootstrap_peer_ids(&[bare, with.clone(), with]),
            HashSet::from([id]),
            "a repeated address is one peer"
        );
    }

    #[tokio::test]
    async fn nothing_is_linked_with_an_empty_cache_and_no_bootstrap_peer_connected() {
        // The fixture opens with no bootstrap relay and an empty discovery
        // cache: the honest answer is "nothing linked". (The positive
        // case, a connected bootstrap peer, needs a listening peer with a
        // known address, which the desktop crate has no fixture for.)
        let dir = tempfile::tempdir().unwrap();
        let core = ServiceCore::open_test(dir.path()).await;
        assert!(
            core.bootstrap_peers.is_empty(),
            "the fixture dials no bootstrap"
        );
        assert!(!core.any_relay_linked().await);
    }

    #[tokio::test]
    async fn export_backup_reports_the_file_it_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let out = dir.path().join("copy.ocnbk");
        std::fs::write(&out, b"earlier").unwrap();
        let command = || Command::ExportBackup {
            out_path: out.to_string_lossy().into_owned(),
            include_history: false,
        };

        // The live service's connection can pin the WAL; retry once quiet.
        let reply = match core.execute(command()).await {
            Ok(reply) => reply,
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                core.execute(command()).await.expect("export after quiet retry")
            }
        };

        let Reply::Backup { bytes, path } = reply else {
            panic!("expected Reply::Backup")
        };
        assert!(bytes > 0);
        assert_eq!(path, dir.path().join("copy-1.ocnbk").to_string_lossy());
        assert_eq!(std::fs::read(&out).unwrap(), b"earlier", "the earlier file is intact");
    }

    #[tokio::test]
    async fn an_export_path_without_the_extension_gets_its_own_code() {
        // The shell shows this code with advice about the file name, not
        // with advice about absolute paths, which would not fix it.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let command = Command::ExportBackup {
            out_path: dir.path().join("copy.txt").to_string_lossy().into_owned(),
            include_history: true,
        };

        let err = core.execute(command).await.unwrap_err();

        assert_eq!(err.code, "invalid_extension");
    }

    #[test]
    fn chat_error_code_maps_too_many_copies() {
        let err =
            ChatError::Spawn("backup: too many backups already share this name".into());
        assert_eq!(chat_error_code(&err), "backup_too_many_copies");
    }

    #[tokio::test]
    async fn identity_info_reports_backup_confirmed() {
        // §7.3: the red dot reads this flag; a fresh identity is unconfirmed.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let dto = match core.execute(Command::IdentityInfo).await.unwrap() {
            Reply::Identity(dto) => dto,
            _ => panic!("expected the identity reply"),
        };
        assert!(!dto.backup_confirmed);
        assert_eq!(dto.user_id, core.user_id_hex());

        core.set_backup_confirmed(true);
        let dto = match core.execute(Command::IdentityInfo).await.unwrap() {
            Reply::Identity(dto) => dto,
            _ => panic!("expected the identity reply"),
        };
        assert!(dto.backup_confirmed);
    }

    /// A 64×64 JPEG: the smallest buffer `check_picture` accepts.
    fn jpeg_header() -> Vec<u8> {
        let mut bytes = vec![
            0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00, 0x01, 0x01, 0x00, 0x00,
            0x01, 0x00, 0x01, 0x00, 0x00,
        ];
        bytes.extend_from_slice(&[0xFF, 0xC0, 0x00, 0x11, 0x08, 0x00, 0x40, 0x00, 0x40]);
        bytes.extend_from_slice(&[0x03, 0x01, 0x11, 0x00, 0x02, 0x11, 0x01, 0x03, 0x11, 0x01, 0xFF, 0xD9]);
        bytes
    }

    fn seed_conversation(
        core: &ServiceCore,
        group_id: [u8; 32],
        kind: &str,
        peer: Option<[u8; 32]>,
        display_name: Option<&str>,
    ) {
        core.chat
            .core()
            .store()
            .chat_upsert_conversation(&ChatConversationRow {
                group_id,
                kind: kind.into(),
                display_name: display_name.map(str::to_string),
                note: None,
                pending_peer: false,
                created_at_ms: 1_800_000_000_000,
                peer_user_id: peer,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
    }

    fn seed_profile(core: &ServiceCore, user_id: [u8; 32], nickname: &str, avatar: Option<Vec<u8>>) {
        core.chat
            .core()
            .store()
            .chat_put_profile_if_newer(&ocn_client::store::ChatProfileRow {
                user_id,
                nickname: nickname.into(),
                avatar: avatar.clone(),
                avatar_mime: avatar.map(|_| "image/jpeg".into()),
                updated_at_ms: 5,
                received_at_ms: 6,
            })
            .unwrap();
    }

    async fn conversations(core: &mut ServiceCore) -> Vec<ConversationDto> {
        match core.execute(Command::Conversations).await.unwrap() {
            Reply::Conversations(list) => list,
            _ => panic!("expected the conversations reply"),
        }
    }

    /// V1.2 spec §7.1: a group row tells the list what came last and
    /// whether this side is still in it; a group command with no relay
    /// constructs nothing.
    #[tokio::test]
    async fn conversations_describe_a_group_row() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [21u8; 32];
        seed_conversation(&core, group_id, "group", None, Some("Plans"));
        let row = &conversations(&mut core).await[0];
        assert_eq!(row.display_name.as_deref(), Some("Plans"));
        assert_eq!(row.member_count, 0, "no MLS row behind this seed");
        assert!(!row.is_owner);
        assert_eq!(row.removed, ocn_client::store::REMOVED_NO);
        assert_eq!(row.last_message_kind, None);

        // The protobuf bytes of `SystemRowBody { event: JOINED (1),
        // actor_user_id: [8; 32], from_name: "" }` written by hand:
        // ocn-desktop has no prost dependency.
        let mut body = vec![0x08, ocn_chat::chat_payload::SYSTEM_EVENT_JOINED, 0x12, 32];
        body.extend_from_slice(&[8u8; 32]);
        body.extend_from_slice(&[0x1A, 0]);
        core.chat
            .core()
            .store()
            .chat_insert_inbound_of_kind(
                group_id,
                [7u8; 32],
                &body,
                ocn_client::store::CHAT_ROW_KIND_SYSTEM,
                &[0u8; 32],
                now_ms(),
            )
            .unwrap();
        let row = &conversations(&mut core).await[0];
        assert_eq!(row.last_message_kind, Some(RowKindDto::System));
        assert_eq!(row.last_message_system_event, Some(1));
        assert!(row.last_message_sender_name.is_some(), "the actor is named");

        core.chat
            .core()
            .store()
            .chat_set_removed(group_id, ocn_client::store::REMOVED_KICKED)
            .unwrap();
        assert_eq!(conversations(&mut core).await[0].removed, ocn_client::store::REMOVED_KICKED);
    }

    /// Every group command queues an envelope: with no relay it refuses
    /// before constructing anything, and the refusal words itself (§7.1).
    #[tokio::test]
    async fn group_commands_need_a_relay_and_word_their_errors() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        // open_test opens with no bootstrap relay: discovery finds
        // nothing, so active_relays() stays empty (the add_contact test
        // above relies on the same).
        for command in [
            Command::CreateGroup { name: "Plans".into(), member_user_ids: vec![[7; 32]] },
            Command::InviteToGroup { group_id: [3; 32], member_user_id: [7; 32] },
            Command::RequestGroupJoin { target_group_id: [3; 32] },
            Command::CancelGroupJoin { target_group_id: [3; 32] },
            Command::KickMember { group_id: [3; 32], member_user_id: [7; 32] },
            Command::LeaveGroup { group_id: [3; 32] },
            Command::DissolveGroup { group_id: [3; 32] },
            Command::RenameGroup { group_id: [3; 32], name: "Trip".into() },
        ] {
            let err = core.execute(command).await.expect_err("refused without a relay");
            assert_eq!(err.code, "no_relays", "{err:?}");
        }
        assert!(core.chat.core().store().chat_list_conversations().unwrap().is_empty());

        // Read-only commands need no relay.
        match core.execute(Command::GroupMembers { group_id: [3; 32] }).await {
            Err(err) => assert_eq!(err.code, "not_found"),
            other => panic!("expected not_found, got {other:?}"),
        }
        match core.execute(Command::UserPicture { user_id: [3; 32] }).await {
            Ok(Reply::Picture(None)) => {}
            other => panic!("expected no picture, got {other:?}"),
        }

        // Every new ChatError has a code the page maps (spec §7.1).
        for (err, code) in [
            (ChatError::InvalidGroupName, "invalid_group_name"),
            (ChatError::GroupFull, "group_full"),
            (ChatError::NotGroupOwner, "not_group_owner"),
            (ChatError::AlreadyGroupMember, "already_group_member"),
            (ChatError::GroupRemoved, "group_removed"),
            (ChatError::OwnerCannotLeave, "owner_cannot_leave"),
            (ChatError::InvalidKeyPackage, "invalid_key_package"),
            (ChatError::NotADm, "not_a_dm"),
        ] {
            assert_eq!(chat_error_code(&err), code, "{err:?}");
        }
    }

    /// R8 (V1.2 spec §6.5): what the tick follows is re-derived every
    /// time — a group this side was removed from and whose MLS state is
    /// gone drops out; a DM and a group still in stay.
    #[tokio::test]
    async fn tracked_groups_drop_a_removed_group_once_mls_is_inactive() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let (dm, live, kicked) = ([1u8; 32], [2u8; 32], [3u8; 32]);
        seed_conversation(&core, dm, "dm", Some([9u8; 32]), None);
        seed_conversation(&core, live, "group", None, Some("Plans"));
        seed_conversation(&core, kicked, "group", None, Some("Old"));
        core.chat
            .core()
            .store()
            .chat_set_removed(kicked, ocn_client::store::REMOVED_KICKED)
            .unwrap();
        let followed = core.tracked_groups();
        assert!(followed.contains(&dm));
        assert!(followed.contains(&live), "not removed: followed, with or without an MLS row");
        assert!(!followed.contains(&kicked), "removed and no active MLS row: dropped");
    }

    /// V1.2 spec §7.2: with no relay there is nothing to follow — no
    /// subscribe, no flush, no pull — and the event still reaches the page.
    #[tokio::test]
    async fn group_events_without_a_relay_are_parked_and_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        seed_conversation(&core, group_id, "group", None, Some("Plans"));
        core.record_events(vec![ChatEvent::GroupCreated { group_id }]).await;
        assert!(matches!(
            core.take_events().as_slice(),
            [ChatEvent::GroupCreated { group_id: id }] if *id == group_id
        ));
    }

    /// The ticks run the group maintenance (spec §6.5 route retirement,
    /// §4.4 join request resend) without tripping on a group row that has
    /// no MLS state behind it.
    #[tokio::test]
    async fn ticks_run_group_maintenance_on_seeded_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [4u8; 32];
        seed_conversation(&core, group_id, "group", None, Some("Plans"));
        core.set_relays_for_test(vec![relay_info([0xaa; 32])]);
        core.sync_all().await;
        core.resend_due().await;
        assert!(core.tracked_groups().contains(&group_id));
    }

    /// The remark command is for DMs (spec §6.5): a group is renamed by
    /// its owner through rename_group, so the remark on a group row
    /// refuses and leaves the name alone.
    #[tokio::test]
    async fn rename_conversation_refuses_a_group_row() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [5u8; 32];
        seed_conversation(&core, group_id, "group", None, Some("Plans"));
        let err = core
            .execute(Command::RenameConversation { group_id, display_name: "Trip".into() })
            .await
            .expect_err("refused");
        assert_eq!(err.code, "not_a_dm");
        let row = core.chat.core().store().chat_get_conversation(group_id).unwrap().unwrap();
        assert_eq!(row.display_name.as_deref(), Some("Plans"));
    }

    /// `messages` delivered rows of four body bytes in one conversation.
    fn seed_history(core: &ServiceCore, group_id: [u8; 32], messages: u64) {
        let store = core.chat.core().store();
        for n in 0..messages {
            let mut message_id = [0u8; 32];
            message_id[..8].copy_from_slice(&n.to_be_bytes());
            store.chat_insert_outbound(group_id, message_id, b"body", 4, 1).unwrap();
        }
    }

    async fn chat_storage(core: &mut ServiceCore) -> ChatStorageDto {
        match core.execute(Command::ChatStorage).await.unwrap() {
            Reply::ChatStorage(dto) => dto,
            _ => panic!("expected the ChatStorage reply"),
        }
    }

    async fn fetch_picture(core: &mut ServiceCore, group_id: [u8; 32]) -> Option<PictureDto> {
        match core.execute(Command::ConversationPicture { group_id }).await.unwrap() {
            Reply::Picture(picture) => picture,
            _ => panic!("expected the picture reply"),
        }
    }

    async fn own_picture(core: &mut ServiceCore) -> Option<PictureDto> {
        match core.execute(Command::OwnPicture).await.unwrap() {
            Reply::Picture(picture) => picture,
            _ => panic!("expected the picture reply"),
        }
    }

    #[tokio::test]
    async fn the_shown_name_is_remark_then_nickname_then_short_id() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [1u8; 32], "dm", Some([7u8; 32]), Some("Boss"));
        seed_conversation(&core, [2u8; 32], "dm", Some([8u8; 32]), None);
        seed_conversation(&core, [3u8; 32], "dm", Some([9u8; 32]), None);
        seed_conversation(&core, [4u8; 32], "dm", None, None);
        seed_conversation(&core, [5u8; 32], "group", None, Some("Trip"));
        seed_profile(&core, [7u8; 32], "Ada", None);
        seed_profile(&core, [8u8; 32], "Grace", None);

        let list = conversations(&mut core).await;

        let by_group = |g: u8| list.iter().find(|c| c.group_id == hex(&[g; 32])).unwrap();
        assert_eq!(by_group(1).display_name.as_deref(), Some("Boss"), "the remark wins");
        assert_eq!(by_group(1).remark.as_deref(), Some("Boss"));
        assert_eq!(by_group(2).display_name.as_deref(), Some("Grace"), "then the synced nickname");
        assert_eq!(by_group(2).remark, None, "the remark box stays empty");
        assert_eq!(by_group(3).display_name.as_deref(), Some("09090909"), "then the peer's short id");
        assert_eq!(by_group(4).display_name.as_deref(), Some("04040404"), "a row without a peer falls back to its group id");
        assert_eq!(by_group(5).display_name.as_deref(), Some("Trip"), "groups keep their name");
        assert_eq!(by_group(2).peer_user_id.as_deref(), Some("08".repeat(32).as_str()));
        assert_eq!(by_group(5).peer_user_id, None);
        assert_eq!(by_group(1).profile_updated_at_ms, Some(5));
        assert_eq!(by_group(3).profile_updated_at_ms, None);
    }

    #[tokio::test]
    async fn the_shown_picture_is_local_then_profile() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let picture = jpeg_header();
        seed_conversation(&core, [1u8; 32], "dm", Some([7u8; 32]), None);
        seed_conversation(&core, [2u8; 32], "dm", Some([8u8; 32]), None);
        seed_conversation(&core, [3u8; 32], "dm", Some([9u8; 32]), None);
        seed_profile(&core, [7u8; 32], "Ada", Some(vec![0xAA; 10]));
        seed_profile(&core, [8u8; 32], "Grace", Some(picture.clone()));
        core.chat
            .core()
            .store()
            .chat_set_local_avatar([1u8; 32], Some((&picture, "image/jpeg")), 77)
            .unwrap();

        let shown = fetch_picture(&mut core, [1u8; 32]).await.unwrap();
        assert_eq!(shown.mime, "image/jpeg");
        assert_eq!(shown.bytes, picture, "the local picture wins");
        assert_eq!(fetch_picture(&mut core, [2u8; 32]).await.unwrap().bytes, picture, "then the profile's");
        assert!(fetch_picture(&mut core, [3u8; 32]).await.is_none(), "nothing to show");

        let err = core
            .execute(Command::ConversationPicture { group_id: [6u8; 32] })
            .await
            .unwrap_err();
        assert_eq!(err.code, "not_found");
    }

    #[tokio::test]
    async fn set_contact_avatar_sets_and_clears_on_a_dm_only() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let picture = jpeg_header();
        seed_conversation(&core, [1u8; 32], "dm", Some([7u8; 32]), None);
        seed_conversation(&core, [2u8; 32], "group", None, None);
        let before = now_ms();

        let dto = match core
            .execute(Command::SetContactAvatar {
                group_id: [1u8; 32],
                avatar: Some(PictureIn { mime: "image/jpeg".into(), bytes: picture.clone() }),
            })
            .await
            .unwrap()
        {
            Reply::Conversation(dto) => dto,
            _ => panic!("expected the conversation reply"),
        };
        assert!(dto.local_avatar_updated_at_ms.is_some_and(|at| at >= before), "stamped at the call");
        assert!(matches!(core.take_events().as_slice(), [ChatEvent::ConversationUpdated { .. }]));

        let dto = match core
            .execute(Command::SetContactAvatar { group_id: [1u8; 32], avatar: None })
            .await
            .unwrap()
        {
            Reply::Conversation(dto) => dto,
            _ => panic!("expected the conversation reply"),
        };
        assert_eq!(dto.local_avatar_updated_at_ms, None, "cleared");

        for group in [[2u8; 32], [9u8; 32]] {
            let err = core
                .execute(Command::SetContactAvatar {
                    group_id: group,
                    avatar: Some(PictureIn { mime: "image/jpeg".into(), bytes: picture.clone() }),
                })
                .await
                .unwrap_err();
            assert_eq!(err.code, "not_found", "a group or an unknown conversation");
        }
        let err = core
            .execute(Command::SetContactAvatar {
                group_id: [1u8; 32],
                avatar: Some(PictureIn { mime: "image/png".into(), bytes: vec![0x89, 0x50, 0x4E, 0x47] }),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "avatar_invalid");
    }

    #[tokio::test]
    async fn set_own_profile_reports_the_stored_profile() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let picture = jpeg_header();
        let own = core.chat.core().user_id();

        let dto = match core
            .execute(Command::SetOwnProfile {
                nickname: Some("  Ada\u{202E}  ".into()),
                avatar: Some(PictureIn { mime: "image/jpeg".into(), bytes: picture.clone() }),
            })
            .await
            .unwrap()
        {
            Reply::Identity(dto) => dto,
            _ => panic!("expected the identity reply"),
        };
        assert_eq!(dto.nickname.as_deref(), Some("Ada"), "cleaned");
        let stamp = dto.profile_updated_at_ms.expect("stamped");
        assert!(stamp >= 1);

        let row = core.chat.core().store().chat_get_profile(own).unwrap().unwrap();
        assert_eq!(row.avatar.as_deref(), Some(picture.as_slice()));
        let dto = match core.execute(Command::IdentityInfo).await.unwrap() {
            Reply::Identity(dto) => dto,
            _ => panic!("expected the identity reply"),
        };
        assert_eq!(dto.nickname.as_deref(), Some("Ada"));
        assert_eq!(dto.profile_updated_at_ms, Some(stamp), "identity_info agrees");
        assert_eq!(own_picture(&mut core).await.unwrap().bytes, picture, "own_picture reads it back");

        // A refused picture changes nothing.
        let err = core
            .execute(Command::SetOwnProfile {
                nickname: Some("Grace".into()),
                avatar: Some(PictureIn { mime: "image/png".into(), bytes: vec![0x89, 0x50, 0x4E, 0x47] }),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "avatar_invalid");
        let row = core.chat.core().store().chat_get_profile(own).unwrap().unwrap();
        assert_eq!(row.nickname, "Ada");
        assert_eq!(row.updated_at_ms, stamp);

        // Whole replacement (spec §7): a call that names no picture clears it.
        let dto = match core
            .execute(Command::SetOwnProfile { nickname: Some("Ada II".into()), avatar: None })
            .await
            .unwrap()
        {
            Reply::Identity(dto) => dto,
            _ => panic!("expected the identity reply"),
        };
        assert_eq!(dto.nickname.as_deref(), Some("Ada II"));
        assert!(own_picture(&mut core).await.is_none(), "a call without the picture clears it");
        // And one that names no nickname clears that, while the picture is back.
        let dto = match core
            .execute(Command::SetOwnProfile {
                nickname: None,
                avatar: Some(PictureIn { mime: "image/jpeg".into(), bytes: picture.clone() }),
            })
            .await
            .unwrap()
        {
            Reply::Identity(dto) => dto,
            _ => panic!("expected the identity reply"),
        };
        assert_eq!(dto.nickname, None, "a call without the nickname clears it");
        assert_eq!(own_picture(&mut core).await.unwrap().bytes, picture);
        assert!(dto.profile_updated_at_ms.unwrap() > stamp, "the stamp moved");
        // Empty bytes are "no picture", same as None.
        let dto = match core
            .execute(Command::SetOwnProfile { nickname: Some("Ada III".into()), avatar: Some(PictureIn { mime: "".into(), bytes: Vec::new() }) })
            .await
            .unwrap()
        {
            Reply::Identity(dto) => dto,
            _ => panic!("expected the identity reply"),
        };
        assert!(own_picture(&mut core).await.is_none(), "empty bytes clear the picture");
        assert_eq!(dto.nickname.as_deref(), Some("Ada III"), "the rest of the call still applies");
    }

    // ---- Expired tickets and the resend tiers at the shell (V1.1-C spec §7, §9.2) ----

    #[test]
    fn an_expired_ticket_has_its_own_error_code() {
        assert_eq!(chat_error_code(&ChatError::TicketExpired), "ticket_expired");
    }

    /// Spec §7.1: every group that entered or left the expired set is one
    /// ConversationUpdated; an unchanged set is silence. (`ChatEvent` has
    /// no PartialEq, so compare the group ids the events name.)
    #[test]
    fn ticket_expiry_events_report_each_change_once() {
        let ids = |events: &[ChatEvent]| -> Vec<[u8; 32]> {
            let mut ids: Vec<[u8; 32]> = events
                .iter()
                .map(|e| match e {
                    ChatEvent::ConversationUpdated { group_id } => *group_id,
                    other => panic!("unexpected event {other:?}"),
                })
                .collect();
            ids.sort();
            ids
        };
        let mut seen = HashSet::new();
        assert!(ids(&ticket_expiry_events(&mut seen, &[])).is_empty(), "nothing yet");
        assert_eq!(
            ids(&ticket_expiry_events(&mut seen, &[([1u8; 32], true), ([2u8; 32], false)])),
            vec![[1u8; 32]],
            "a conversation expired"
        );
        assert_eq!(
            ids(&ticket_expiry_events(&mut seen, &[([1u8; 32], true), ([2u8; 32], false)])),
            Vec::<[u8; 32]>::new(),
            "unchanged: no event"
        );
        assert_eq!(
            ids(&ticket_expiry_events(&mut seen, &[([2u8; 32], true)])),
            vec![[1u8; 32], [2u8; 32]],
            "one recovered (it left the set), one expired"
        );
        assert!(seen.contains(&[2u8; 32]) && !seen.contains(&[1u8; 32]), "the set moved with the input");
    }

    #[tokio::test]
    async fn conversations_report_a_pending_or_healthy_conversation_as_not_expired() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [3u8; 32], "dm", Some([7u8; 32]), Some("Ada"));
        seed_pending_invite(&mut core, [4u8; 32], now_ms() - 1_000);

        let rows = match core.execute(Command::Conversations).await.unwrap() {
            Reply::Conversations(rows) => rows,
            other => panic!("unexpected reply {other:?}"),
        };
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| !r.ticket_expired), "{rows:?}");
        assert!(core.sync_all().await.is_empty(), "nothing changed: no event");
    }

    /// 2026-11-29: the invite-accepted line is the last row of a fresh
    /// conversation — no text to preview, its own kind for the list to word.
    #[tokio::test]
    async fn conversations_name_the_invite_accepted_line_instead_of_previewing_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [3u8; 32];
        seed_conversation(&core, group_id, "dm", Some([7u8; 32]), Some("Ada"));
        core.chat
            .core()
            .store()
            .chat_insert_inbound_of_kind(
                group_id,
                [9u8; 32],
                &[],
                CHAT_ROW_KIND_INVITE_ACCEPTED,
                &[7u8; 32],
                now_ms(),
            )
            .unwrap();

        let rows = match core.execute(Command::Conversations).await.unwrap() {
            Reply::Conversations(rows) => rows,
            other => panic!("unexpected reply {other:?}"),
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].last_message_preview, None, "the line has no text");
        assert_eq!(rows[0].last_message_kind, Some(RowKindDto::InviteAccepted));
        assert_eq!(rows[0].last_message_inbound, Some(true), "the peer's notice, from this side");
        assert!(rows[0].last_message_at_ms.is_some());

        // A message after it is the preview again.
        core.chat
            .core()
            .store()
            .chat_insert_inbound(group_id, [10u8; 32], b"hi", &[7u8; 32], now_ms() + 1)
            .unwrap();
        let rows = match core.execute(Command::Conversations).await.unwrap() {
            Reply::Conversations(rows) => rows,
            other => panic!("unexpected reply {other:?}"),
        };
        assert_eq!(rows[0].last_message_preview.as_deref(), Some("hi"));
        assert_eq!(rows[0].last_message_kind, None);
        assert_eq!(rows[0].last_message_inbound, None);
    }

    /// Spec §7.1: the set is recomputed on the tick; each change is one
    /// ConversationUpdated, so the list re-reads and shows the line.
    #[tokio::test]
    async fn a_sync_tick_reports_a_conversation_that_recovered_from_an_expired_ticket() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [3u8; 32];
        seed_conversation(&core, group_id, "dm", Some([7u8; 32]), Some("Ada"));
        // The true path needs a joined member with an expired ticket, which
        // has no fixture in this crate (ruling P11): start from "expired".
        core.expired_tickets.insert(group_id);

        let events = core.sync_all().await;
        let reported: Vec<[u8; 32]> = events
            .iter()
            .filter_map(|e| match e {
                ChatEvent::ConversationUpdated { group_id } => Some(*group_id),
                _ => None,
            })
            .collect();
        assert_eq!(reported, vec![group_id], "it left the set: the UI forgets the line");
        assert!(core.expired_tickets.is_empty());
        assert!(core.sync_all().await.is_empty(), "steady state is silent");
    }

    /// Spec §9.2: the manual button lists every invite inside the TTL
    /// whatever its age; the automatic path waits for its tier.
    #[tokio::test]
    async fn the_manual_resend_ignores_the_tiers_and_an_offline_tick_spends_no_stamp() {
        let dir = tempfile::tempdir().unwrap();
        let (mut giver, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("giver.db"),
        )
        .await
        .unwrap();
        let card = giver.core_mut().legacy_identity_card(&[]).unwrap().encode();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let created = now_ms();
        core.chat
            .core_mut()
            .add_contact_from_qr(&card, created, [4u8; 32], [5u8; 32])
            .expect("add contact");

        // A real row rebuilds, so the manual path counts it at any age.
        let reply = core.execute(Command::ResendInvites).await.unwrap();
        assert!(matches!(reply, Reply::Resent { attempted: 1 }), "{reply:?}");

        // The automatic tiers: not due at 30 s, due at 61 s.
        let group_id = [4u8; 32];
        assert!(core.chat.core_mut().invites_due_for_resend(created + 30_000).unwrap().is_empty());
        let due: Vec<[u8; 32]> = core
            .chat
            .core_mut()
            .invites_due_for_resend(created + 61_000)
            .unwrap()
            .into_iter()
            .map(|r| r.group_id)
            .collect();
        assert_eq!(due, vec![group_id]);
    }

    /// Ruling: `resend_due` returns before selecting when no relay is
    /// active, so an offline minute spends no tier stamp (P4).
    #[tokio::test]
    async fn a_resend_tick_without_a_relay_selects_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        // Created two minutes ago: inside the first tier, overdue at once.
        // (A fresh identity card is not valid two minutes in the past, so
        // the row is seeded rather than added through a QR card.)
        seed_pending_invite(&mut core, [4u8; 32], now_ms() - 120_000);

        assert!(core.active_relays().is_empty());
        core.resend_due().await;

        // Had the tick selected the invite, it would be stamped with now
        // and not be due again for a minute; it still is.
        assert_eq!(core.chat.core_mut().invites_due_for_resend(now_ms()).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn clear_history_answers_what_went_and_leaves_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [4u8; 32], "dm", Some([1u8; 32]), Some("Ada"));
        seed_conversation(&core, [5u8; 32], "dm", Some([2u8; 32]), None);
        seed_history(&core, [4u8; 32], 3);
        seed_history(&core, [5u8; 32], 1);
        core.chat.core().store().chat_set_hidden([5u8; 32], true).unwrap();

        let reply = core
            .execute(Command::ClearHistory { group_ids: vec![[4u8; 32], [5u8; 32], [9u8; 32]] })
            .await
            .unwrap();

        assert!(matches!(reply, Reply::HistoryCleared { conversations: 2, messages: 4, bytes: 16 }));
        assert!(core.take_events().is_empty(), "no event (spec ★3): the frontend re-reads on its own");
        assert!(core.chat.core().store().chat_list_outbound([4u8; 32]).unwrap().is_empty());
        let list = conversations(&mut core).await;
        let cleared = list.iter().find(|c| c.group_id == hex(&[4u8; 32])).unwrap();
        assert!(!cleared.hidden, "a clear keeps the conversation on the list");
        assert_eq!(cleared.last_message_preview, None, "no preview, as a new conversation");
        assert_eq!(cleared.last_message_at_ms, Some(1_800_000_000_000), "the creation time, as a new conversation");
        assert!(list.iter().find(|c| c.group_id == hex(&[5u8; 32])).unwrap().hidden, "a clear does not put a removed conversation back");
    }

    #[tokio::test]
    async fn delete_conversations_takes_rows_off_the_list_and_counts_each_once() {
        // Review Focus 5: a conversation that is already off the list is
        // counted and left as it is; the same id twice is one conversation;
        // a pending invite among the targets is skipped.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [4u8; 32], "dm", None, Some("Ada"));
        seed_conversation(&core, [5u8; 32], "dm", None, None);
        seed_history(&core, [4u8; 32], 2);
        core.chat.core().store().chat_set_hidden([5u8; 32], true).unwrap();
        seed_pending_invite(&mut core, [7u8; 32], now_ms());

        let reply = core
            .execute(Command::DeleteConversations {
                group_ids: vec![[4u8; 32], [4u8; 32], [5u8; 32], [7u8; 32], [9u8; 32]],
            })
            .await
            .unwrap();

        assert!(matches!(reply, Reply::ConversationsDeleted { conversations: 2, messages: 2, bytes: 8 }));
        assert!(core.chat.core().store().chat_list_outbound([4u8; 32]).unwrap().is_empty());
        assert_eq!(core.chat.core().store().chat_list_conversations().unwrap().len(), 3, "every row stays");
        let list = conversations(&mut core).await;
        assert!(list.iter().find(|c| c.group_id == hex(&[4u8; 32])).unwrap().hidden);
        assert!(list.iter().find(|c| c.group_id == hex(&[5u8; 32])).unwrap().hidden, "already off: counted, unchanged");
        assert!(!list.iter().find(|c| c.group_id == hex(&[7u8; 32])).unwrap().hidden, "the pending invite is not touched");
        assert!(core.take_events().is_empty(), "no event (spec ★3)");
    }

    #[tokio::test]
    async fn delete_contact_removes_the_person_and_refuses_what_is_not_a_contact() {
        // Delete contact (2026-11-29): by person — both DMs of the peer go
        // with the history, the group stays; a group is `not_a_dm`, an
        // unknown id `not_found`, and either touches nothing.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let peer = [0x44u8; 32];
        seed_conversation(&core, [4u8; 32], "dm", Some(peer), Some("Ada"));
        seed_conversation(&core, [5u8; 32], "dm", Some(peer), None);
        seed_history(&core, [4u8; 32], 2);
        seed_conversation(&core, [6u8; 32], "group", None, None);

        let reply = core.execute(Command::DeleteContact { group_id: [5u8; 32] }).await.unwrap();
        assert!(matches!(reply, Reply::ContactDeleted { conversations: 2, messages: 2, bytes: 8 }));
        let list = conversations(&mut core).await;
        assert_eq!(list.len(), 1, "the group stays: {list:?}");
        assert!(core.chat.core().store().chat_list_outbound([4u8; 32]).unwrap().is_empty());
        assert!(core.chat.core().is_deleted_contact(peer).unwrap());
        assert!(core.take_events().is_empty(), "no event");

        let err = core.execute(Command::DeleteContact { group_id: [6u8; 32] }).await.unwrap_err();
        assert_eq!(err.code, "not_a_dm", "a group has no contact to delete");
        let err = core.execute(Command::DeleteContact { group_id: [9u8; 32] }).await.unwrap_err();
        assert_eq!(err.code, "not_found", "no such conversation");
        assert_eq!(conversations(&mut core).await.len(), 1, "a refusal touches nothing");
    }

    #[tokio::test]
    async fn show_conversation_puts_a_hidden_row_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [4u8; 32], "dm", None, None);
        core.chat.core().store().chat_set_hidden([4u8; 32], true).unwrap();

        assert!(matches!(core.execute(Command::ShowConversation { group_id: [4u8; 32] }).await.unwrap(), Reply::Unit));
        assert!(!conversations(&mut core).await[0].hidden);
        assert!(
            matches!(core.execute(Command::ShowConversation { group_id: [9u8; 32] }).await.unwrap(), Reply::Unit),
            "a missing row is not an error"
        );
    }

    #[tokio::test]
    async fn chat_storage_lists_established_conversations_largest_first() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [4u8; 32], "dm", None, Some("Small"));
        seed_conversation(&core, [5u8; 32], "dm", None, Some("Large"));
        seed_conversation(&core, [6u8; 32], "dm", None, Some("Empty"));
        seed_history(&core, [4u8; 32], 2);
        seed_history(&core, [5u8; 32], 5);
        // Rows whose conversation row is gone, and a pending invite's.
        seed_history(&core, [1u8; 32], 9);
        seed_pending_invite(&mut core, [7u8; 32], now_ms());
        seed_history(&core, [7u8; 32], 7);

        let dto = chat_storage(&mut core).await;

        let ids: Vec<String> = dto.entries.iter().map(|e| e.group_id.clone()).collect();
        assert_eq!(ids, vec![hex(&[5u8; 32]), hex(&[4u8; 32]), hex(&[6u8; 32])], "largest first, orphans and pending invites out");
        assert_eq!((dto.entries[0].messages, dto.entries[0].bytes), (5, 20));
        assert_eq!((dto.entries[2].messages, dto.entries[2].bytes), (0, 0), "an established conversation with nothing stored is listed (spec §3.3)");
        assert_eq!(dto.chat_bytes, 28, "the sum of what is listed");
    }

    #[tokio::test]
    async fn chat_storage_leaves_a_removed_conversation_out() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [4u8; 32], "dm", None, Some("Kept"));
        seed_conversation(&core, [5u8; 32], "dm", None, Some("Removed"));
        seed_conversation(&core, [6u8; 32], "dm", None, Some("Back"));
        seed_history(&core, [4u8; 32], 2);
        seed_history(&core, [5u8; 32], 5);
        seed_history(&core, [6u8; 32], 3);

        // A delete hides the row and takes its history with it.
        core.execute(Command::DeleteConversations { group_ids: vec![[5u8; 32]] }).await.unwrap();
        core.chat.core().store().chat_set_hidden([6u8; 32], true).unwrap();
        core.chat.core().store().chat_set_hidden([6u8; 32], false).unwrap();

        let dto = chat_storage(&mut core).await;

        let ids: Vec<String> = dto.entries.iter().map(|e| e.group_id.clone()).collect();
        assert_eq!(ids, vec![hex(&[6u8; 32]), hex(&[4u8; 32])], "the removed conversation is not a row to manage; one put back is");
        assert!(dto.db_bytes.unwrap() > 0, "a file store has a size");
    }

    #[tokio::test]
    async fn nothing_to_free_means_no_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        seed_conversation(&core, [4u8; 32], "dm", None, None);
        let db = dir.path().join("chat.db");
        let touched = || std::fs::metadata(&db).unwrap().modified().unwrap();
        // File times have one-second resolution on some file systems.
        std::thread::sleep(std::time::Duration::from_millis(1100));
        let before = touched();

        core.execute(Command::ClearHistory { group_ids: vec![[4u8; 32]] }).await.unwrap();

        assert_eq!(touched(), before, "nothing was freed: VACUUM did not run");

        seed_history(&core, [4u8; 32], 1);
        std::thread::sleep(std::time::Duration::from_millis(1100));
        let before = touched();
        core.execute(Command::ClearHistory { group_ids: vec![[4u8; 32]] }).await.unwrap();
        assert!(touched() > before, "rows went: the file was compacted");
    }

    #[test]
    fn a_failed_compaction_is_logged_and_forgotten() {
        let mut ran = false;
        compact_after(0, || {
            ran = true;
            Ok(())
        });
        assert!(!ran, "nothing to free: not even attempted");
        // The failure path: logged, not propagated, no panic.
        compact_after(3, || Err(ClientStoreError::InvalidIdentifier));
    }

    /// A service whose chat holds a live DM with a second core, set up in
    /// process: this side adds the peer's card, the peer takes the
    /// Welcome (auto policy). Answers the peer and the DM's group id.
    async fn dm_with_peer(dir: &Path) -> (ServiceCore, ChatService, [u8; 32]) {
        let mut core = ServiceCore::open_test(dir).await;
        let (mut peer, _) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.join("peer.db"),
        )
        .await
        .unwrap();
        let group_id = [3u8; 32];
        peer.core_mut().set_invite_policy(InvitePolicy::Auto);
        let card = peer.core_mut().legacy_identity_card(&[]).unwrap().encode();
        let (_event, welcome, _targets) =
            core.chat.core_mut().add_contact_from_qr(&card, now_ms(), group_id, [5u8; 32]).unwrap();
        let events = peer.core_mut().receive_envelope(&welcome).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]), "{events:?}");
        (core, peer, group_id)
    }

    /// An MP4 whose first box is `ftyp`, padded to `len` bytes.
    fn voice_bytes(len: usize) -> Vec<u8> {
        let mut data = b"\0\0\0\x18ftypM4A \0\0\0\0M4A mp42isom".to_vec();
        data.resize(len, 0x55);
        data
    }

    fn image_media() -> ChatMedia {
        ChatMedia {
            kind: media_kind::IMAGE,
            mime: "image/jpeg".into(),
            data: jpeg_header(),
            width: Some(64),
            height: Some(64),
            duration_ms: None,
        }
    }

    #[tokio::test]
    async fn a_media_send_keeps_its_bytes_reads_them_back_and_reaches_the_peer() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, mut peer, group_id) = dm_with_peer(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([0xaa; 32])]);
        let image = image_media();

        let Reply::Sent { local_seq } = core.execute(Command::SendMedia { group_id, media: image.clone() }).await.unwrap() else {
            panic!("SendMedia answers Sent");
        };
        let row = core.chat.core().store().chat_get_outbound(local_seq).unwrap().unwrap();
        // The fake relay took nothing (it has no address to dial); the
        // row waits at R0 — or is failed by the refused round — and keeps
        // its bytes either way.
        assert!(matches!(row.state, ocn_chat::state::STATE_R0 | ocn_chat::state::STATE_R3), "state {}", row.state);
        assert!(row.body.is_empty());

        let Reply::Media(Some(bytes)) = core.execute(Command::MediaData { local_seq }).await.unwrap() else {
            panic!("MediaData answers bytes");
        };
        assert_eq!(bytes, image.data);
        let Reply::Media(None) = core.execute(Command::MediaData { local_seq: local_seq + 1 }).await.unwrap() else {
            panic!("a row without media answers None");
        };

        // What a relay would push: the peer decrypts the stored envelope
        // and lands the picture.
        let envelope = ocn_proto::v1::MessageEnvelope::decode(row.envelope.as_deref().unwrap()).unwrap();
        let events = peer.core_mut().receive_envelope(&envelope).unwrap();
        assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })), "{events:?}");
        let inbound = core_inbound_seq(&peer, group_id);
        assert_eq!(peer.core().media_data(inbound).unwrap().unwrap().0, image.data);

        let Reply::Timeline(items) = core
            .execute(Command::Timeline { group_id, before_seq: None, limit: 50 })
            .await
            .unwrap()
        else {
            panic!("Timeline reply");
        };
        assert_eq!(items[0].media.as_ref().map(|m| m.kind), Some(MediaKindDto::Image));
        assert_eq!(items[0].kind, RowKindDto::Chat, "a media row is still a chat row");
    }

    /// The one inbound row on the peer's side of the DM.
    fn core_inbound_seq(peer: &ChatService, group_id: [u8; 32]) -> u64 {
        peer.core()
            .store()
            .chat_list_outbound(group_id)
            .unwrap()
            .into_iter()
            .find(|row| row.sender_device_pk.is_some())
            .expect("the landed row")
            .local_seq
    }

    /// The shape the `send_media` shim builds for a voice note (Task 4
    /// fix round): the page's `x-ocn-width/height: 0` headers map to
    /// `None`, the duration stays. `check_voice` refuses a dimensioned
    /// note, so this is the only voice shape the IPC channel can carry.
    #[tokio::test]
    async fn a_voice_note_with_no_dimensions_reaches_the_peer() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, mut peer, group_id) = dm_with_peer(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([0xaa; 32])]);
        let voice = ChatMedia {
            kind: media_kind::VOICE,
            mime: "audio/mp4".into(),
            data: voice_bytes(2048),
            width: None,
            height: None,
            duration_ms: Some(5_000),
        };

        let Reply::Sent { local_seq } = core.execute(Command::SendMedia { group_id, media: voice.clone() }).await.unwrap() else {
            panic!("SendMedia answers Sent");
        };
        let row = core.chat.core().store().chat_get_outbound(local_seq).unwrap().unwrap();

        // What a relay would push: the note lands on the peer's side with
        // its bytes and its duration facts intact.
        let envelope = ocn_proto::v1::MessageEnvelope::decode(row.envelope.as_deref().unwrap()).unwrap();
        let events = peer.core_mut().receive_envelope(&envelope).unwrap();
        assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })), "{events:?}");
        let inbound = core_inbound_seq(&peer, group_id);
        let (bytes, mime) = peer.core().media_data(inbound).unwrap().unwrap();
        assert_eq!(bytes, voice.data);
        assert_eq!(mime, "audio/mp4");

        let items = peer.core().timeline(group_id).unwrap();
        let media = items
            .iter()
            .find_map(|item| item.media.as_ref())
            .expect("the voice row carries its facts");
        assert_eq!(media.duration_ms, Some(5_000));
        assert!(media.width.is_none() && media.height.is_none(), "a voice note has no frame");
    }

    #[tokio::test]
    async fn media_is_refused_by_code_before_any_relay_work() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _peer, group_id) = dm_with_peer(dir.path()).await;

        // No relay is known: the media gate still answers first.
        let mut bad = image_media();
        bad.mime = "image/png".into();
        let err = core.execute(Command::SendMedia { group_id, media: bad }).await.unwrap_err();
        assert_eq!(err.code, "media_invalid");

        let big = ChatMedia {
            kind: media_kind::VOICE,
            mime: "audio/mp4".into(),
            data: voice_bytes(ocn_chat::media::VOICE_MAX_BYTES + 1),
            width: None,
            height: None,
            duration_ms: Some(1_000),
        };
        let err = core.execute(Command::SendMedia { group_id, media: big }).await.unwrap_err();
        assert_eq!(err.code, "media_too_large");

        // A sticker is sent from the library, never as raw bytes.
        let mut sticker = image_media();
        sticker.kind = media_kind::STICKER;
        let err = core.execute(Command::SendMedia { group_id, media: sticker }).await.unwrap_err();
        assert_eq!(err.code, "media_invalid");

        // A sticker that is not in the library is not_found, relay or no relay.
        let err = core.execute(Command::SendSticker { group_id, sticker_id: 99 }).await.unwrap_err();
        assert_eq!(err.code, "not_found");

        // Valid media with no relay: no_relays, and no row is left behind.
        let err = core.execute(Command::SendMedia { group_id, media: image_media() }).await.unwrap_err();
        assert_eq!(err.code, "no_relays");
        assert!(core.chat.core().store().chat_list_outbound(group_id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_sticker_library_works_through_the_shell() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _peer, _group_id) = dm_with_peer(dir.path()).await;
        let bytes = jpeg_header();

        let err = core
            .execute(Command::StickerAdd { mime: "image/png".into(), width: 64, height: 64, bytes: bytes.clone() })
            .await
            .unwrap_err();
        assert_eq!(err.code, "media_invalid", "a sticker passes the same gate");

        let Reply::StickerAdded { sticker_id, added } = core
            .execute(Command::StickerAdd { mime: "image/jpeg".into(), width: 64, height: 64, bytes: bytes.clone() })
            .await
            .unwrap()
        else {
            panic!("StickerAdd answers StickerAdded");
        };
        assert!(added);
        let Reply::StickerAdded { sticker_id: again, added: false } = core
            .execute(Command::StickerAdd { mime: "image/jpeg".into(), width: 64, height: 64, bytes: bytes.clone() })
            .await
            .unwrap()
        else {
            panic!("a duplicate answers the id it already had, added = false");
        };
        assert_eq!(again, sticker_id, "the digest is already there");

        let Reply::Stickers(list) = core.execute(Command::StickerList).await.unwrap() else {
            panic!("StickerList reply");
        };
        assert_eq!(list.len(), 1);
        assert_eq!((list[0].sticker_id, list[0].mime.as_str(), list[0].width), (sticker_id, "image/jpeg", 64));
        let Reply::Media(Some(found)) = core.execute(Command::StickerData { sticker_id }).await.unwrap() else {
            panic!("StickerData answers bytes");
        };
        assert_eq!(found, bytes);

        core.execute(Command::StickerRemove { sticker_id }).await.unwrap();
        let Reply::Stickers(list) = core.execute(Command::StickerList).await.unwrap() else {
            panic!("StickerList reply");
        };
        assert!(list.is_empty());
        let Reply::Media(None) = core.execute(Command::StickerData { sticker_id }).await.unwrap() else {
            panic!("a removed sticker answers None");
        };
    }

    #[tokio::test]
    async fn save_media_writes_the_bytes_to_an_absolute_path() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _peer, group_id) = dm_with_peer(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([0xaa; 32])]);
        let voice = ChatMedia {
            kind: media_kind::VOICE,
            mime: "audio/mp4".into(),
            data: voice_bytes(4096),
            width: None,
            height: None,
            duration_ms: Some(2_000),
        };
        let Reply::Sent { local_seq } = core.execute(Command::SendMedia { group_id, media: voice.clone() }).await.unwrap() else {
            panic!("SendMedia answers Sent");
        };

        let out = dir.path().join("voice-7.m4a");
        core.execute(Command::SaveMedia { local_seq, out_path: out.to_str().unwrap().into() }).await.unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), voice.data);

        let err = core
            .execute(Command::SaveMedia { local_seq, out_path: "relative/voice.m4a".into() })
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_path");

        let nowhere = dir.path().join("no-such-dir").join("voice.m4a");
        let err = core
            .execute(Command::SaveMedia { local_seq, out_path: nowhere.to_str().unwrap().into() })
            .await
            .unwrap_err();
        assert_eq!(err.code, "save_failed");

        let err = core
            .execute(Command::SaveMedia { local_seq: local_seq + 5, out_path: out.to_str().unwrap().into() })
            .await
            .unwrap_err();
        assert_eq!(err.code, "not_found");
    }

    /// `SendAttachment` for a DM, as the page sends it.
    fn file_send(group_id: [u8; 32], path: &Path, thumb: Vec<u8>) -> Command {
        Command::SendAttachment {
            group_id,
            path: path.to_str().unwrap().into(),
            name: "résumé v2.pdf".into(),
            mime: "application/pdf".into(),
            kind: ocn_chat::attachment::attachment_kind::FILE,
            thumb,
            thumb_mime: None,
        }
    }

    async fn picked_info(
        core: &mut ServiceCore,
        path: &str,
    ) -> Result<AttachmentInfoDto, CommandError> {
        match core
            .execute(Command::AttachmentInfo { path: path.into() })
            .await?
        {
            Reply::AttachmentInfo(info) => Ok(info),
            _ => panic!("AttachmentInfo answers the file"),
        }
    }

    async fn picked_preview(
        core: &mut ServiceCore,
        path: &str,
    ) -> Result<Option<Vec<u8>>, CommandError> {
        match core
            .execute(Command::AttachmentPreview { path: path.into() })
            .await?
        {
            Reply::Media(bytes) => Ok(bytes),
            _ => panic!("AttachmentPreview answers Media"),
        }
    }

    /// docs/15 §7.1: the attachment commands through the shell — the
    /// gate before any relay work, the row that lands at once, and what
    /// "save as" and the original read.
    #[tokio::test]
    async fn an_attachment_sends_from_an_absolute_path_and_saves_its_finished_file() {
        use ocn_chat::attachment::ATTACHMENT_THUMB_MAX_BYTES;
        use ocn_client::store::{ATTACHMENT_READY, ATTACHMENT_UPLOADING};
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _peer, group_id) = dm_with_peer(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([0xaa; 32])]);
        let source = dir.path().join("résumé v2.pdf");
        std::fs::write(&source, b"%PDF-1.7 kept bytes").unwrap();

        let err = core
            .execute(file_send(
                group_id,
                Path::new("relative/report.pdf"),
                Vec::new(),
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_path", "a relative path");
        let err = core
            .execute(file_send(group_id, dir.path(), Vec::new()))
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_path", "a directory is not a file");
        let err = core
            .execute(file_send(
                group_id,
                &dir.path().join("missing.pdf"),
                Vec::new(),
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_path");
        let err = core
            .execute(file_send(
                group_id,
                &source,
                vec![0u8; ATTACHMENT_THUMB_MAX_BYTES + 1],
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code, "attachment_too_large", "the thumb is over 16 KB");
        let big = dir.path().join("big.bin");
        std::fs::write(&big, vec![0u8; 20 * 1024 * 1024 + 1]).unwrap();
        let err = core
            .execute(file_send(group_id, &big, Vec::new()))
            .await
            .unwrap_err();
        assert_eq!(
            err.code, "attachment_needs_lan_direct",
            "over 20 MB with LAN direct transfer off, before any relay work"
        );
        let empty = dir.path().join("empty.pdf");
        std::fs::write(&empty, Vec::new()).unwrap();
        let err = core
            .execute(file_send(group_id, &empty, Vec::new()))
            .await
            .unwrap_err();
        assert_eq!(err.code, "attachment_invalid", "an empty file");

        let Reply::Sent { local_seq } = core
            .execute(file_send(group_id, &source, Vec::new()))
            .await
            .unwrap()
        else {
            panic!("SendAttachment answers Sent");
        };
        let item = core
            .chat
            .core()
            .timeline(group_id)
            .unwrap()
            .into_iter()
            .find(|item| item.local_seq == local_seq)
            .expect("on the timeline");
        let view = item.attachment.as_ref().expect("the timeline carries it");
        assert_eq!(
            (view.state, view.transferred_bytes, view.name.as_str()),
            (ATTACHMENT_UPLOADING, 0, "résumé v2.pdf")
        );
        // docs/15 §8.2: the conversation list words the kind and names
        // the file.
        let Reply::Conversations(list) = core.execute(Command::Conversations).await.unwrap() else {
            panic!("Conversations answers the list");
        };
        assert_eq!(
            (
                list[0].last_message_kind,
                list[0].last_message_preview.as_deref()
            ),
            (
                Some(crate::protocol::RowKindDto::File),
                Some("résumé v2.pdf")
            )
        );
        let out = dir.path().join("saved").join("résumé v2.pdf");
        let out_text = out.to_str().unwrap().to_string();
        // The save panel answers a directory that exists; `save_attachment`
        // does not create one (the "no-such-dir" case below is the proof).
        std::fs::create_dir(dir.path().join("saved")).unwrap();
        let err = core
            .execute(Command::SaveAttachment {
                local_seq,
                out_path: out_text.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "not_found", "not finished yet: nothing to save");

        // What the transfer reports once the relays have the file.
        core.chat
            .core()
            .store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_READY, 19, 0, now_ms())
            .unwrap();
        core.execute(Command::SaveAttachment {
            local_seq,
            out_path: out_text.clone(),
        })
        .await
        .unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), b"%PDF-1.7 kept bytes");

        let err = core
            .execute(Command::SaveAttachment {
                local_seq,
                out_path: "relative/report.pdf".into(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_path");
        let err = core
            .execute(Command::SaveAttachment {
                local_seq,
                out_path: dir
                    .path()
                    .join("no-such-dir")
                    .join("a.pdf")
                    .to_str()
                    .unwrap()
                    .into(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "save_failed");
        let err = core
            .execute(Command::SaveAttachment {
                local_seq: local_seq + 5,
                out_path: out_text.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "not_found");

        // `attachment_data` is for a picture sent as its original only.
        let Reply::Media(found) = core
            .execute(Command::AttachmentData { local_seq })
            .await
            .unwrap()
        else {
            panic!("AttachmentData answers Media");
        };
        assert_eq!(found, None, "a plain file has nothing to view");
    }

    /// docs/15 §7.1 `attachment_info` / `attachment_preview`: a file is
    /// named by its extension, and only an image previews.
    #[tokio::test]
    async fn a_picked_file_is_named_by_its_extension_and_only_an_image_previews() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        std::fs::write(dir.path().join("Photo.JPG"), vec![7u8; 1_000]).unwrap();
        std::fs::write(dir.path().join("notes.txt"), b"hi").unwrap();
        let at = |name: &str| dir.path().join(name).to_str().unwrap().to_string();

        assert_eq!(
            picked_info(&mut core, &at("Photo.JPG")).await.unwrap(),
            AttachmentInfoDto {
                name: "Photo.JPG".into(),
                mime: "image/jpeg".into(),
                size: 1_000
            }
        );
        assert_eq!(
            picked_info(&mut core, &at("notes.txt")).await.unwrap().mime,
            "text/plain"
        );
        assert_eq!(
            picked_info(&mut core, "relative/notes.txt")
                .await
                .unwrap_err()
                .code,
            "invalid_path"
        );
        assert_eq!(
            picked_info(&mut core, &at("missing.txt"))
                .await
                .unwrap_err()
                .code,
            "invalid_path"
        );
        assert_eq!(
            picked_info(&mut core, dir.path().to_str().unwrap())
                .await
                .unwrap_err()
                .code,
            "invalid_path"
        );

        assert_eq!(
            picked_preview(&mut core, &at("Photo.JPG")).await.unwrap(),
            Some(vec![7u8; 1_000])
        );
        assert_eq!(
            picked_preview(&mut core, &at("notes.txt")).await.unwrap(),
            None,
            "not a picture"
        );
        assert_eq!(
            picked_preview(&mut core, "relative/Photo.JPG")
                .await
                .unwrap_err()
                .code,
            "invalid_path"
        );
    }

    #[test]
    fn a_file_is_named_by_its_extension_and_an_unknown_one_is_octet_stream() {
        assert_eq!(attachment_mime("Photo.JPG"), "image/jpeg");
        assert_eq!(attachment_mime("a.b.heic"), "image/heic");
        assert_eq!(attachment_mime("report.pdf"), "application/pdf");
        assert_eq!(
            attachment_mime("notes.tar.gz"),
            "application/octet-stream",
            "the last extension decides"
        );
        assert_eq!(attachment_mime("noextension"), "application/octet-stream");
        assert_eq!(attachment_mime(".hidden"), "application/octet-stream");
        // Every answer fits the meta's 64-byte mime field (docs/15 §5).
        for name in [
            "a.jpg", "a.jpeg", "a.png", "a.webp", "a.gif", "a.bmp", "a.avif", "a.heic", "a.heif",
            "a.pdf", "a.zip", "a.mp4", "a.m4v", "a.mov", "a.mp3", "a.m4a", "a.wav", "a.txt",
            "a.md", "a.csv", "a.json", "a.?",
        ] {
            assert!(attachment_mime(name).len() <= 64, "{name}");
        }
    }

    /// Stability batch spec §6.5, the two guards: an absolute path, and
    /// one outside the log directory — an export must not write over the
    /// file it is reading.
    #[tokio::test]
    async fn export_logs_refuses_a_relative_path_and_one_inside_the_log_directory() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let logs = tempfile::tempdir().unwrap();
        std::fs::write(logs.path().join("ocn.log"), "one line\n").unwrap();
        crate::logging::set_log_dir_for_test(Some(logs.path().to_path_buf()));

        let err = core
            .execute(Command::ExportLogs {
                out_path: "relative/logs.txt".into(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_path");
        let err = core
            .execute(Command::ExportLogs {
                out_path: logs.path().join("ocn.log").to_string_lossy().into_owned(),
            })
            .await
            .unwrap_err();
        assert_eq!(
            err.code, "invalid_path",
            "the file being read is not overwritten"
        );
        assert_eq!(
            std::fs::read_to_string(logs.path().join("ocn.log")).unwrap(),
            "one line\n"
        );

        let out = dir.path().join("logs.txt");
        let reply = core
            .execute(Command::ExportLogs {
                out_path: out.to_string_lossy().into_owned(),
            })
            .await
            .unwrap();
        match reply {
            Reply::LogsExported { bytes } => {
                let text = std::fs::read_to_string(&out).unwrap();
                assert_eq!(bytes as usize, text.len());
                assert!(
                    (text.starts_with("OCN logs - ") && text.ends_with("one line\n")),
                    "{text}"
                );
            }
            other => panic!("expected the exported size, got {other:?}"),
        }
        crate::logging::set_log_dir_for_test(None);
    }

    #[tokio::test]
    async fn the_conversations_preview_words_a_media_row_by_its_kind() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [6u8; 32];
        seed_conversation(&core, group_id, "dm", Some([7u8; 32]), None);
        for (kind, mime, duration) in [(1, "image/jpeg", 0), (2, "image/webp", 0), (3, "audio/mp4", 1_500)] {
            let Reply::Conversations(list) = core.execute(Command::Conversations).await.unwrap() else {
                panic!("Conversations reply");
            };
            let before = list[0].last_message_kind;
            // Held across no `&mut core` call: the store borrows the core.
            core.chat
                .core()
                .store()
                .chat_insert_outbound_media(
                    group_id,
                    [kind as u8; 32],
                    &ocn_client::store::ChatMediaRow {
                        kind,
                        mime: mime.into(),
                        width: 0,
                        height: 0,
                        duration_ms: duration,
                        bytes: vec![1; 16],
                    },
                    ocn_chat::state::STATE_R0,
                    1_800_000_000_000 + u64::try_from(kind).unwrap(),
                )
                .unwrap();
            let Reply::Conversations(list) = core.execute(Command::Conversations).await.unwrap() else {
                panic!("Conversations reply");
            };
            let expected = match kind {
                1 => RowKindDto::Image,
                2 => RowKindDto::Sticker,
                _ => RowKindDto::Voice,
            };
            assert_ne!(before, Some(expected), "each kind becomes the newest row");
            assert_eq!(list[0].last_message_kind, Some(expected));
            assert_eq!(list[0].last_message_preview, None, "the list words the kind, not the body");
        }
    }

    #[test]
    fn media_errors_have_their_codes() {
        assert_eq!(chat_error_code(&ChatError::Media(ocn_chat::media::MediaError::TooLarge)), "media_too_large");
        assert_eq!(chat_error_code(&ChatError::Media(ocn_chat::media::MediaError::Invalid)), "media_invalid");
    }

    /// R2 in the executor: a pull unit whose conversation went away
    /// between planning and running asks nothing.
    #[tokio::test]
    async fn a_pull_whose_conversation_is_no_longer_followed_asks_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let core = ServiceCore::open_test(dir.path()).await;
        let group_id = [3u8; 32];
        seed_conversation(&core, group_id, "group", None, Some("Plans"));
        // Planned while the group was followed.
        let mut job = Job::new(JobKind::Sync, vec![relay_info([1; 32])]);
        job.push(Unit::Pull {
            group: group_id,
            relay: relay_info([1; 32]),
        });
        job.push(Unit::FinishGroup { group: group_id });
        // Removed by the owner meanwhile.
        core.chat
            .core()
            .store()
            .chat_set_removed(group_id, 1)
            .unwrap();

        assert!(job
            .next_runnable(|group| core.chat.core().route_is_followed(group))
            .is_none());
        assert!(job.is_empty(), "both units went with the conversation");
    }

    /// R3 in the executor: a relay the round could not reach is asked
    /// nothing more, and with no relay left the round sends no envelope
    /// (ruling P1: what is queued stays queued).
    #[tokio::test]
    async fn a_round_whose_relays_all_failed_sends_no_envelope() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([1; 32]), relay_info([2; 32])]);
        // Something to send: the round's drain unit finds the queue busy.
        core.chat
            .core_mut()
            .stash_envelope(ocn_proto::v1::MessageEnvelope::default());
        assert!(core.chat.has_pending_envelopes());
        let mut job = core
            .plan(JobKind::Resend)
            .expect("two relays: a round to run");
        // Nobody can dial a random peer id: both invite subscribes fail.
        for _ in 0..2 {
            let unit = job.next_runnable(|_| true).expect("a subscribe unit");
            assert!(matches!(unit, Unit::SubscribeInvite(_)), "{unit:?}");
            core.run_unit(&mut job, unit).await;
        }
        assert!(
            job.live_relays().is_empty(),
            "both relays failed in this round"
        );

        // The rest of the round runs to its end; nothing inserts a submit unit.
        while let Some(unit) = job.next_runnable(|_| true) {
            assert!(
                !matches!(unit, Unit::SubmitEnvelope),
                "no relay is left to send to: {unit:?}"
            );
            core.run_unit(&mut job, unit).await;
        }
        assert!(job.is_empty());
        assert!(
            core.chat.has_pending_envelopes(),
            "the envelope stays queued for a round that has a relay"
        );
    }

    /// R3 for the submit unit: a relay whose submit errored is asked
    /// nothing more this round, so the next envelope does not wait it out
    /// again. This harness has no relay that answers — both submits error;
    /// the mixed case is pinned in ocn-chat's relay_e2e.
    #[tokio::test]
    async fn a_relay_whose_submit_erred_is_asked_nothing_more_this_round() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        // Two things to send: the second waits for its own unit (R6).
        core.chat
            .core_mut()
            .stash_envelope(ocn_proto::v1::MessageEnvelope::default());
        core.chat
            .core_mut()
            .stash_envelope(ocn_proto::v1::MessageEnvelope::default());
        let mut job = Job::new(
            JobKind::Sync,
            vec![relay_info([1; 32]), relay_info([2; 32])],
        );
        job.push(Unit::SubmitEnvelope);
        job.push(Unit::DrainEnvelopes);

        // Nobody can dial a random peer id: both submits errored.
        let unit = job.next_runnable(|_| true).expect("the submit unit");
        core.run_unit(&mut job, unit).await;
        assert!(
            job.live_relays().is_empty(),
            "a relay whose submit errored is left out of the round"
        );
        assert_eq!(job.relays().len(), 2, "the round was planned on both");
        assert!(
            core.chat.has_pending_envelopes(),
            "the envelope stays queued for a round that has a relay"
        );

        // The drain unit behind it plans no second submit: neither relay
        // is left to send to.
        let unit = job.next_runnable(|_| true).expect("the drain unit");
        core.run_unit(&mut job, unit).await;
        assert!(
            job.is_empty(),
            "one stalled envelope per round, not one per envelope"
        );
    }

    /// Stability batch spec §5.4: "find now" answers with the panel the
    /// shell has and leaves the search to the pump — the pump takes the
    /// request once.
    #[tokio::test]
    async fn a_find_now_hands_the_search_to_the_pump_and_answers_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let now = Instant::now();
        core.search_ended(1, false, now);
        assert!(!core.search_due(1, now), "one link, nothing new: wait");

        let reply = core.execute(Command::DiscoverRelays).await.unwrap();
        assert!(
            matches!(reply, Reply::RelayPanel(rows) if rows.is_empty()),
            "the panel the shell has"
        );
        assert!(
            core.search_due(1, now),
            "the manual search cleared the wait"
        );
        assert!(
            core.relay_searching(),
            "raised with the reply: the status bar hears it after"
        );
        assert!(
            core.take_manual_search_request(),
            "the pump takes the request"
        );
        assert!(!core.take_manual_search_request(), "…once");
    }

    /// A search already out is not started twice: a second "find now"
    /// while it runs changes nothing but the back-off.
    #[tokio::test]
    async fn a_second_find_now_during_a_search_is_not_a_second_search() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.begin_relay_search();
        core.execute(Command::DiscoverRelays).await.unwrap();
        assert!(
            core.relay_searching(),
            "the flag of the search already out stays up"
        );
        assert!(
            !core.take_manual_search_request(),
            "no second search behind the first"
        );
    }

    /// The whole-round functions the command paths and the tests call run
    /// a planned round to its end: nothing stays in the queue.
    #[tokio::test]
    async fn a_whole_round_leaves_nothing_in_the_queue() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        core.set_relays_for_test(vec![relay_info([1; 32])]);
        assert!(!core.jobs_pending(), "nothing planned: nothing to take");
        core.sync_all().await;
        core.resend_due().await;
        assert!(!core.jobs_pending(), "both rounds ran to their end");
    }
}
