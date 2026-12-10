//! The pump's job queue (stability batch spec §5): a tick no longer runs
//! a whole sync or resend pass in one go. It plans a job — an ordered
//! list of units, one relay round trip at most in each — and the pump
//! loop takes one unit per wake-up, so a read command is never queued
//! behind a pass. This file is the bookkeeping; `executor.rs` plans the
//! jobs and runs their units.

use std::collections::{HashMap, HashSet, VecDeque};

use ocn_chat::chat::ChatEvent;
use ocn_client::store::{ChatContactRequestOutRow, ChatOutboundRow, ChatPendingInviteRow};
use ocn_client::RelayInfo;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobKind {
    /// Re-subscribe every route after a search changed the relay list.
    Subscribe,
    /// The 60 s tick: the invite route, every conversation's route, the
    /// resend tiers, the join requests.
    Resend,
    /// The 30 s tick: sends, tickets, pulls, the expiry notice.
    Sync,
    /// The 10 s keepalive of the invite route.
    InviteRoute,
}

impl JobKind {
    /// The name the diagnostic lines use.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Subscribe => "subscribe round",
            Self::Resend => "resend round",
            Self::Sync => "sync round",
            Self::InviteRoute => "invite route",
        }
    }
}

/// One thing a round does. Each unit either stays local or waits for
/// one relay once (R8); none is ever cancelled midway (R9: a cancelled
/// submit could lose an envelope).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Unit {
    /// Own rows nobody took for their retry window read as failed.
    ExpireSends,
    /// Ticket renewal and route maintenance.
    Maintain,
    /// The expired-ticket set recomputed; each change is one event.
    TicketExpiry,
    /// Reads which retiring routes are due and puts their units after itself.
    PlanOld,
    /// Group join requests the owner has not answered go again.
    JoinRequests,
    /// One own row at R0 goes to the relays again.
    RetryRow(ChatOutboundRow),
    /// One queued envelope goes to the relays.
    SubmitEnvelope,
    /// One conversation's pull from one relay.
    Pull {
        group: [u8; 32],
        relay: RelayInfo,
    },
    /// A conversation's last pull unit: its gap flags are re-checked.
    FinishGroup {
        group: [u8; 32],
    },
    PullOld {
        group: [u8; 32],
        route: [u8; 32],
        relay: RelayInfo,
    },
    FinishOld {
        group: [u8; 32],
        route: [u8; 32],
    },
    /// One relay is asked to push OUR invite route.
    SubscribeInvite(RelayInfo),
    /// The invite-route subscribes are done: the relay cache and the next due.
    InviteSubscribed,
    /// One conversation's route on the relays of the round, in one pass.
    SubscribeGroup([u8; 32]),
    ResendInvite(ChatPendingInviteRow),
    ResendRequest(ChatContactRequestOutRow),
    /// Makes sure every queued envelope has a submit unit behind it.
    DrainEnvelopes,
}

impl Unit {
    /// The name the diagnostic lines use.
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::ExpireSends => "expire sends",
            Self::Maintain => "ticket and route maintenance",
            Self::TicketExpiry => "ticket expiry notice",
            Self::PlanOld => "plan old-route sync",
            Self::JoinRequests => "group join requests",
            Self::RetryRow(_) => "send retry",
            Self::SubmitEnvelope => "submit envelope",
            Self::Pull { .. } => "pull",
            Self::FinishGroup { .. } => "gap recheck",
            Self::PullOld { .. } => "old-route pull",
            Self::FinishOld { .. } => "old-route gap recheck",
            Self::SubscribeInvite(_) => "subscribe invite",
            Self::InviteSubscribed => "invite route result",
            Self::SubscribeGroup(_) => "subscribe group",
            Self::ResendInvite(_) => "resend invite",
            Self::ResendRequest(_) => "resend request",
            Self::DrainEnvelopes => "queued envelopes",
        }
    }

    /// The conversation a unit is about, when it is about one (R2).
    fn group(&self) -> Option<[u8; 32]> {
        match self {
            Self::Pull { group, .. }
            | Self::FinishGroup { group }
            | Self::PullOld { group, .. }
            | Self::FinishOld { group, .. }
            | Self::SubscribeGroup(group) => Some(*group),
            _ => None,
        }
    }

    /// The one relay a unit asks, when it asks one (R3).
    fn relay(&self) -> Option<&RelayInfo> {
        match self {
            Self::Pull { relay, .. }
            | Self::PullOld { relay, .. }
            | Self::SubscribeInvite(relay) => Some(relay),
            _ => None,
        }
    }
}

/// What the pump's job arm did with one wake-up.
#[derive(Debug)]
pub enum UnitRun {
    /// Nothing may run now: nothing queued, or (tests) the unit gate is closed.
    Idle,
    /// One unit ran. `drained`: the queue went empty with it (R7).
    Ran {
        label: &'static str,
        events: Vec<ChatEvent>,
        drained: bool,
    },
}

/// What a finish unit sums, by (conversation, route, relay): the messages
/// one relay's pull merged, and whether that pull stalled.
type Tallies = HashMap<([u8; 32], [u8; 32], libp2p::PeerId), (u32, bool)>;

/// One planned round.
#[derive(Debug)]
pub(crate) struct Job {
    kind: JobKind,
    units: VecDeque<Unit>,
    relays: Vec<RelayInfo>,
    /// Relays a unit could not reach in this round (R3).
    failed_relays: HashSet<libp2p::PeerId>,
    tallies: Tallies,
    /// Relays that accepted the invite-route subscribe.
    accepted: usize,
}

impl Job {
    pub(crate) fn new(kind: JobKind, relays: Vec<RelayInfo>) -> Self {
        Self {
            kind,
            units: VecDeque::new(),
            relays,
            failed_relays: HashSet::new(),
            tallies: HashMap::new(),
            accepted: 0,
        }
    }

    pub(crate) fn kind(&self) -> JobKind {
        self.kind
    }

    /// The relays the round was planned on — failed ones included: a
    /// relay that was not reached still has a cursor, and its gap is real.
    pub(crate) fn relays(&self) -> &[RelayInfo] {
        &self.relays
    }

    pub(crate) fn push(&mut self, unit: Unit) {
        self.units.push_back(unit);
    }

    pub(crate) fn extend(&mut self, units: impl IntoIterator<Item = Unit>) {
        self.units.extend(units);
    }

    /// In front of everything still planned.
    pub(crate) fn push_front(&mut self, unit: Unit) {
        self.units.push_front(unit);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.units.is_empty()
    }

    /// R3: a relay the round could not reach is asked nothing more.
    pub(crate) fn relay_failed(&mut self, peer: libp2p::PeerId) {
        self.failed_relays.insert(peer);
    }

    /// The relays of the round minus the ones that failed in it.
    pub(crate) fn live_relays(&self) -> Vec<RelayInfo> {
        self.relays
            .iter()
            .filter(|relay| !self.failed_relays.contains(&relay.peer_id))
            .cloned()
            .collect()
    }

    /// What one relay's pull of one route merged (R6 keeps the sum per relay).
    pub(crate) fn tally(
        &mut self,
        group: [u8; 32],
        route: [u8; 32],
        relay: &RelayInfo,
        merged: u32,
        stalled: bool,
    ) {
        let entry = self
            .tallies
            .entry((group, route, relay.peer_id))
            .or_insert((0, false));
        entry.0 += merged;
        entry.1 |= stalled;
    }

    /// What the conversation's pulls merged, and whether one of them stalled.
    pub(crate) fn tally_sums(&self, group: [u8; 32], route: [u8; 32]) -> (u32, bool) {
        self.tallies
            .iter()
            .filter(|((g, r, _), _)| *g == group && *r == route)
            .fold((0, false), |(merged, stalled), (_, (m, s))| {
                (merged + m, stalled | s)
            })
    }

    pub(crate) fn add_accepted(&mut self) {
        self.accepted += 1;
    }

    pub(crate) fn accepted(&self) -> usize {
        self.accepted
    }

    /// The next unit that may run now. Units whose conversation is no
    /// longer followed, or whose relay failed in this round, are dropped
    /// on the way (R2, R3).
    pub(crate) fn next_runnable(&mut self, followed: impl Fn([u8; 32]) -> bool) -> Option<Unit> {
        while let Some(unit) = self.units.pop_front() {
            let gone = unit.group().is_some_and(|group| !followed(group));
            let failed = unit
                .relay()
                .is_some_and(|relay| self.failed_relays.contains(&relay.peer_id));
            if !gone && !failed {
                return Some(unit);
            }
        }
        None
    }
}

/// The rounds waiting to run, and the kinds asked for again while one ran.
#[derive(Debug, Default)]
pub(crate) struct JobQueue {
    queued: VecDeque<Job>,
    rerun: Vec<JobKind>,
}

impl JobQueue {
    /// R4: a job of the same kind still waiting is replaced — the new
    /// plan carries the newest relay list — and the new one goes to the
    /// back. A job of the kind that is RUNNING (the executor holds it)
    /// only leaves a mark: the round is planned afresh, with the relays
    /// of that moment, once the running one ends. A mark left for a kind
    /// that is not running goes when a fresh job of that kind is queued:
    /// the job is the plan the mark stood for.
    pub(crate) fn enqueue(&mut self, job: Job, running: Option<JobKind>) {
        if running == Some(job.kind) {
            if !self.rerun.contains(&job.kind) {
                self.rerun.push(job.kind);
            }
            return;
        }
        // The fresh job replaces the round the mark stood for.
        self.rerun.retain(|kind| *kind != job.kind());
        self.queued.retain(|waiting| waiting.kind() != job.kind());
        self.queued.push_back(job);
    }

    pub(crate) fn pop_front(&mut self) -> Option<Job> {
        self.queued.pop_front()
    }

    /// The kind to plan again once nothing is waiting, oldest ask first.
    /// Nothing while a round of another kind waits: it was asked earlier.
    pub(crate) fn pop_rerun(&mut self) -> Option<JobKind> {
        if self.queued.is_empty() && !self.rerun.is_empty() {
            Some(self.rerun.remove(0))
        } else {
            None
        }
    }

    /// Nothing waiting and nothing to plan again. (The round the executor
    /// is still running is not in the queue; the executor adds it.)
    pub(crate) fn is_idle(&self) -> bool {
        self.queued.is_empty() && self.rerun.is_empty()
    }

    /// What is waiting, for the diagnostic lines.
    pub(crate) fn labels(&self) -> Vec<&'static str> {
        self.queued.iter().map(|job| job.kind().label()).collect()
    }

    #[cfg(test)]
    pub(crate) fn queued(&self) -> &VecDeque<Job> {
        &self.queued
    }
}

/// Test seam (stability batch spec §9): while closed, the pump's job arm
/// is not ready at all (ruling P5), so reads are answered; `release(n)`
/// lets exactly `n` units through and the gate says what ran.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct UnitGate {
    permits: std::sync::atomic::AtomicUsize,
    taken: std::sync::Mutex<Vec<&'static str>>,
}

#[cfg(test)]
impl UnitGate {
    pub(crate) fn is_open(&self) -> bool {
        self.permits.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// One permit for a unit about to run; false when the gate is closed.
    /// A compare-and-swap loop, not `fetch_update`: that is deprecated on
    /// newer toolchains and its replacement is younger than the MSRV.
    pub(crate) fn take_permit(&self) -> bool {
        let mut left = self.permits.load(std::sync::atomic::Ordering::SeqCst);
        loop {
            let Some(next) = left.checked_sub(1) else {
                return false;
            };
            match self.permits.compare_exchange(
                left,
                next,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(now) => left = now,
            }
        }
    }

    pub(crate) fn release(&self, units: usize) {
        self.permits
            .store(units, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn passed(&self, label: &'static str) {
        self.taken.lock().unwrap().push(label);
    }

    pub(crate) fn taken(&self) -> Vec<&'static str> {
        self.taken.lock().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn relay(key: u8) -> RelayInfo {
        RelayInfo {
            peer_id: libp2p::PeerId::random(),
            public_key: [key; 32],
            lan: false,
        }
    }

    /// R4: a waiting round of the same kind gives way to the newer plan,
    /// and the new one goes to the back; a running one only asks for
    /// another round, planned afresh when it ends.
    #[test]
    fn a_waiting_round_is_replaced_and_a_running_one_asks_for_another() {
        let mut queue = JobQueue::default();
        let mut stale = Job::new(JobKind::Sync, vec![relay(1)]);
        stale.push(Unit::ExpireSends);
        queue.enqueue(stale, None);
        queue.enqueue(Job::new(JobKind::Subscribe, vec![relay(1)]), None);
        queue.enqueue(Job::new(JobKind::Sync, vec![relay(2), relay(3)]), None);

        let waiting: Vec<JobKind> = queue.queued().iter().map(|job| job.kind()).collect();
        assert_eq!(
            waiting,
            vec![JobKind::Subscribe, JobKind::Sync],
            "the older sync round gave way; the newer one is behind the subscribe round"
        );
        assert_eq!(queue.pop_front().unwrap().kind(), JobKind::Subscribe);
        let running = queue.pop_front().unwrap();
        assert_eq!(
            (running.kind(), running.relays().len()),
            (JobKind::Sync, 2),
            "the newest relay list"
        );

        // A search ends while that round runs, twice.
        queue.enqueue(Job::new(JobKind::Sync, vec![relay(9)]), Some(JobKind::Sync));
        queue.enqueue(Job::new(JobKind::Sync, vec![relay(8)]), Some(JobKind::Sync));
        assert!(
            queue.queued().is_empty(),
            "nothing waits behind the running round"
        );
        assert_eq!(
            queue.labels(),
            Vec::<&str>::new(),
            "nothing to name in a diagnostic line"
        );
        assert!(!queue.is_idle(), "one 'again' is pending");

        // Another kind asked for meanwhile goes to the back and waits its
        // turn: the running round's fresh plan comes first.
        queue.enqueue(
            Job::new(JobKind::Subscribe, vec![relay(7)]),
            Some(JobKind::Sync),
        );
        assert_eq!(
            queue.pop_rerun(),
            None,
            "nothing is planned again while a round waits"
        );
        assert_eq!(queue.pop_front().unwrap().kind(), JobKind::Subscribe);
        assert_eq!(
            queue.pop_rerun(),
            Some(JobKind::Sync),
            "one 'again', however many asks"
        );
        assert_eq!(queue.pop_rerun(), None);
        assert!(queue.is_idle(), "nothing runs twice");
    }

    /// A rerun mark asks for the newest plan once the running round ends.
    /// A fresh job of that kind enqueued meanwhile IS that plan: the mark
    /// goes, or the round would run twice back to back.
    #[test]
    fn a_fresh_round_of_a_marked_kind_takes_the_mark_with_it() {
        let mut queue = JobQueue::default();
        // A search ends while a sync round runs, twice: one mark.
        queue.enqueue(Job::new(JobKind::Sync, vec![relay(1)]), Some(JobKind::Sync));
        queue.enqueue(Job::new(JobKind::Sync, vec![relay(2)]), Some(JobKind::Sync));
        // That round ends; before the mark is read, a later search answer
        // queues a subscribe round and a sync round.
        queue.enqueue(Job::new(JobKind::Subscribe, vec![relay(3)]), None);
        queue.enqueue(Job::new(JobKind::Sync, vec![relay(4), relay(5)]), None);

        assert_eq!(
            queue
                .pop_front()
                .map(|job| (job.kind(), job.relays().len())),
            Some((JobKind::Subscribe, 1)),
            "the subscribe round waits in front of the sync round"
        );
        let sync = queue.pop_front().expect("the fresh sync round waits");
        assert_eq!((sync.kind(), sync.relays().len()), (JobKind::Sync, 2));
        assert_eq!(
            queue.pop_rerun(),
            None,
            "the fresh round replaced the one the mark stood for"
        );
        assert!(queue.is_idle(), "no second sync round back to back");
    }

    /// R2 and R3: a relay the round could not reach, and a conversation
    /// it no longer follows, are dropped on the way to the next unit.
    #[test]
    fn a_relay_that_failed_this_round_is_asked_nothing_more() {
        let (a, b) = (relay(1), relay(2));
        let mut job = Job::new(JobKind::Resend, vec![a.clone(), b.clone()]);
        job.push(Unit::SubscribeInvite(a.clone()));
        job.push(Unit::SubscribeGroup([7; 32]));
        job.push(Unit::Pull {
            group: [7; 32],
            relay: a.clone(),
        });
        job.push(Unit::Pull {
            group: [7; 32],
            relay: b.clone(),
        });
        job.relay_failed(a.peer_id);

        assert_eq!(
            job.next_runnable(|_| true),
            Some(Unit::SubscribeGroup([7; 32])),
            "the failed relay's unit is dropped"
        );
        assert_eq!(
            job.next_runnable(|_| true),
            Some(Unit::Pull {
                group: [7; 32],
                relay: b.clone()
            }),
            "the relay that failed this round is asked nothing more"
        );
        assert_eq!(job.live_relays(), vec![b.clone()]);

        // The conversation went away between planning and running.
        job.push(Unit::FinishGroup { group: [7; 32] });
        job.push(Unit::PullOld {
            group: [7; 32],
            route: [8; 32],
            relay: b.clone(),
        });
        job.push(Unit::TicketExpiry);
        assert_eq!(
            job.next_runnable(|group| group != [7; 32]),
            Some(Unit::TicketExpiry),
            "both units of the conversation went with it"
        );
        assert!(job.is_empty());
    }

    /// What a finish unit sums: per conversation, route and relay.
    #[test]
    fn tallies_are_kept_per_conversation_route_and_relay() {
        let (a, b) = (relay(1), relay(2));
        let mut job = Job::new(JobKind::Sync, vec![a.clone(), b.clone()]);
        job.tally([7; 32], [8; 32], &a, 3, false);
        job.tally([7; 32], [8; 32], &b, 0, true);
        job.tally([7; 32], [9; 32], &a, 5, false);
        assert_eq!(job.tally_sums([7; 32], [8; 32]), (3, true));
        assert_eq!(job.tally_sums([7; 32], [9; 32]), (5, false));
        assert_eq!(
            job.tally_sums([7; 32], [1; 32]),
            (0, false),
            "nothing pulled: nothing to report"
        );
    }

    /// Ruling P5: the gate lets exactly as many units through as it was
    /// told, closes again behind them, and says what ran.
    #[test]
    fn the_unit_gate_lets_through_what_it_was_told() {
        let gate = UnitGate::default();
        assert!(!gate.is_open());
        assert!(!gate.take_permit());
        gate.release(2);
        assert!(gate.is_open());
        assert!(gate.take_permit());
        assert!(gate.take_permit());
        assert!(
            !gate.is_open(),
            "closed again behind the units it let through"
        );
        assert!(!gate.take_permit());
        gate.passed("pull");
        assert_eq!(gate.taken(), vec!["pull"]);
        gate.release(1);
        assert!(gate.take_permit(), "a later release opens it again");
        assert!(!gate.is_open());
    }
}
