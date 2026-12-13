//! The pump loop (V1.1-A §4.1, §4.4): extracted from `service.rs` so it
//! runs in tests without Tauri. It takes a clock, an event sink, and its
//! tick intervals; behavior is the old loop plus the lock gate.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use ocn_chat::chat::{ChatEvent, ChatService};
use serde::Serialize;
use tauri::Emitter;
use tokio::sync::mpsc;

use crate::executor::{chat_error_code, Sweep, ServiceCore, MDNS_FALLBACK_AFTER};
use crate::jobs::{JobKind, UnitRun};
use crate::keychain::Keychain;
use crate::lock::{Clock, Now};
use crate::presence::UserPresence;
use crate::protocol::{ChatEventDto, Command, ConcealedDto, Envelope, LockedDto, Reply, StatusDto};
use crate::protection::ContentProtection;
use crate::service::{Lifecycle, RESEND_TICK, SYNC_TICK};
use crate::session::{Notice, Session};
use crate::settings::Settings;

/// Where the pump's events go. Production is `AppHandle::emit`; tests
/// record them.
pub trait PumpSink {
    fn emit<T: Serialize + ?Sized>(&self, event: &str, payload: &T);
}

pub struct TauriSink(pub tauri::AppHandle);

impl PumpSink for TauriSink {
    fn emit<T: Serialize + ?Sized>(&self, event: &str, payload: &T) {
        let _ = self.0.emit(event, payload);
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PumpTiming {
    pub invite: Duration,
    pub sync: Duration,
    pub resend: Duration,
    /// How long a start may go without a relay link before LAN discovery
    /// is turned on (docs/13 section 9.2).
    pub mdns_fallback: Duration,
}

pub const PRODUCTION_TIMING: PumpTiming = PumpTiming {
    invite: Duration::from_secs(10),
    sync: SYNC_TICK,
    resend: RESEND_TICK,
    mdns_fallback: MDNS_FALLBACK_AFTER,
};

/// What the pump needs besides the opened service.
#[derive(Clone)]
pub struct PumpDeps {
    pub keychain: Arc<dyn Keychain + Send + Sync>,
    pub settings_path: PathBuf,
    pub presence: Arc<dyn UserPresence>,
    pub protection: Arc<dyn ContentProtection>,
}

impl PumpDeps {
    pub fn from_lifecycle(
        lifecycle: &Lifecycle,
        presence: Arc<dyn UserPresence>,
        protection: Arc<dyn ContentProtection>,
    ) -> Self {
        Self {
            keychain: Arc::clone(&lifecycle.keychain),
            settings_path: lifecycle.settings_path.clone(),
            presence,
            protection,
        }
    }
}

/// §4.1: the pump starts from the settings file. With the app lock on it
/// starts locked; networking still comes up below.
pub fn open_session(chat: ChatService, deps: &PumpDeps, now: Now) -> Session {
    let settings = Settings::load(&deps.settings_path);
    Session::new(
        ServiceCore::new(chat),
        settings,
        deps.settings_path.clone(),
        Arc::clone(&deps.keychain),
        Arc::clone(&deps.presence),
        Arc::clone(&deps.protection),
        now,
    )
}

/// The pump's relay search while it runs. The discovery sweeps go out
/// on a task of their own (`ServiceCore::start_discovery_sweep`) and
/// answer on a channel this loop merges; one sweep is in flight at a
/// time, the next leaves as the previous one answers.
struct RelaySearch {
    tx: mpsc::UnboundedSender<Sweep>,
    sweeps: mpsc::UnboundedReceiver<Sweep>,
    /// The delay before each sweep of this search (cold start: a few
    /// tries with back-off; otherwise one).
    delays: &'static [u64],
    /// Sweeps started so far: indexes `delays`.
    attempt: usize,
    /// A sweep is out (started, not answered).
    in_flight: bool,
    /// Whether any sweep changed the cached relay list.
    changed: bool,
    /// When this search began: how long it took goes into its end line.
    started: std::time::Instant,
    /// Relays the last sweep brought.
    found: usize,
    /// Whether the last sweep was a complete listing.
    complete: bool,
}

impl RelaySearch {
    fn new() -> Self {
        let (tx, sweeps) = mpsc::unbounded_channel();
        Self {
            tx,
            sweeps,
            delays: &[0],
            attempt: 0,
            in_flight: false,
            changed: false,
            started: std::time::Instant::now(),
            found: 0,
            complete: false,
        }
    }

    /// Announce the search and send its first sweep. Returns the live
    /// link count as announced, so the tick's own link report does not
    /// say the same twice.
    async fn begin(&mut self, session: &mut Session, sink: &impl PumpSink, manual: bool) -> u32 {
        let core = session.core_mut();
        self.delays = core.discovery_delays();
        self.attempt = 0;
        self.changed = false;
        // A cold start spreads four sweeps, a warm one sends a single ask.
        let cold = self.delays.len() > 1;
        tracing::info!(cold, manual, "relay search began");
        self.started = std::time::Instant::now();
        core.begin_relay_search();
        self.start_sweep(core);
        emit_status(session, sink, None).await;
        session.core_mut().live_relay_count().await
    }

    fn start_sweep(&mut self, core: &mut ServiceCore) {
        let delay = self.delays[self.attempt.min(self.delays.len() - 1)];
        core.start_discovery_sweep(Duration::from_millis(delay), &self.tx);
        self.in_flight = true;
        self.attempt += 1;
    }

    /// One sweep answered: the relays it found, or `None` when it failed
    /// (a failed sweep is not a change). Starts the next sweep while the
    /// plan has one left and fewer than two relays answered; returns
    /// whether the search is over.
    fn answered(&mut self, core: &mut ServiceCore, sweep: Sweep) -> bool {
        self.in_flight = false;
        let enough = sweep.as_ref().is_some_and(|(found, _)| found.len() >= 2);
        if let Some((found, complete)) = sweep {
            self.found = found.len();
            self.complete = complete;
            self.changed |= core.merge_discovered(&found, complete);
        }
        if enough || self.attempt >= self.delays.len() {
            return true;
        }
        self.start_sweep(core);
        false
    }

    /// The last sweep answered: say the search is over and plan the
    /// rounds its result calls for — when the relay list moved, as it
    /// does on a cold start, the routes are subscribed again and the
    /// sync pass the tick ran without those relays goes again. The pump
    /// takes their units one at a time; nothing here waits on the
    /// network. Returns the live link count, so the next tick's link
    /// report does not repeat what the status just said.
    async fn finish(&mut self, session: &mut Session, sink: &impl PumpSink) -> u32 {
        let changed = self.changed;
        session.core_mut().end_relay_search(changed).await;
        let live = session.core_mut().live_relay_count().await;
        tracing::info!(
            found = self.found,
            complete = self.complete,
            live,
            changed,
            elapsed_ms = self.started.elapsed().as_millis() as u64,
            "relay search finished"
        );
        if changed {
            // Subscribe before sync (R6). A sync round still running only
            // gets a mark: it is planned afresh, on the relay this search
            // brought, once it ends (R4).
            session.core_mut().enqueue_job(JobKind::Subscribe);
            session.core_mut().enqueue_job(JobKind::Sync);
        }
        emit_status(session, sink, None).await;
        live
    }
}

/// The sequential pump loop. Must run on a `LocalSet`: the session owns
/// a rusqlite connection and is `!Send`.
///
/// The periodic relay search does not hold the loop: it runs on a task
/// of its own and answers on a channel (`RelaySearch`), so a command —
/// the unlock, the reads behind it — is answered while a DHT query is
/// still out. Neither does a tick (stability batch spec §5): a tick
/// plans a round of units and the loop takes one unit per wake-up, each
/// one relay round trip at most. The user's "find now" is answered at
/// once and its search starts on this loop right behind the reply; the
/// send path's `ensure_relays` still runs a search of its own inline.
pub async fn run_pump<S: PumpSink>(
    mut session: Session,
    mut rx: mpsc::Receiver<Envelope>,
    sink: &S,
    clock: &dyn Clock,
    timing: PumpTiming,
) {
    {
        // The LAN discovery switch the user left on is applied before the
        // first relay search (docs/13 section 9.2), and the fallback is
        // armed from this moment: it turns the switch on by itself if no
        // relay links within the grace period.
        session.restore_lan_discovery().await;
        session.restore_lan_direct().await;
        // The switch is logged after the restore: the core starts OFF, and
        // this is the only moment the user's persisted setting arrives.
        tracing::info!(
            bootstrap = session.core_mut().bootstrap_count(),
            lan_discovery = ?session.core_mut().lan_discovery_state(),
            lan_direct = session.core_mut().lan_direct_on(),
            log = ?crate::logging::log_path(),
            "service started"
        );
        let now = tokio::time::Instant::now();
        session
            .core_mut()
            .arm_mdns_fallback(now.into(), timing.mdns_fallback);
        // The relay cache is empty until a search fills it, and the
        // first loop iteration starts that search in the background
        // (below): the routes are subscribed when it answers. Nothing
        // here waits on the network.
    }
    let mut reported_links: Option<u32> = None;
    // Next-due deadlines instead of tokio::time::Interval: the locked
    // tokio has no try_tick, and the ruling's goal is "poll whether
    // due, never await". Both start in the past so the first loop iteration
    // runs an initial sync/resend pass, mirroring Interval semantics.
    let mut sync_next = tokio::time::Instant::now();
    let mut resend_next = tokio::time::Instant::now();
    let mut invite_next = tokio::time::Instant::now();
    let mut search = RelaySearch::new();
    // Woken by a transfer job that has something to report (docs/15 §6.5).
    let transfer_notify = session.core().transfer_notify();
    loop {
        // Loop top (§4.4), in this order inside `expire`: idle lock,
        // reveal deadline, creation-page deadline. Then the state changes
        // it caused reach the UI before anything else happens.
        session.expire(clock.now());
        flush_notices(&mut session, sink);
        // The transfers' report round (docs/15 §6.5): at the loop top of
        // every iteration, before the wake-up is served, never on a timer
        // of its own. A report that could not land is logged where it
        // happens, in the service.
        for event in session.core_mut().poll_transfers().await {
            emit_chat(&mut session, sink, event);
        }
        // The mDNS fallback (docs/13 section 9.2): decided once its
        // deadline passed, and a changed switch is news for the status bar.
        // A connected bootstrap relay counts as linked even before the
        // discovery cache names it.
        let now = tokio::time::Instant::now();
        if session
            .core_mut()
            .mdns_fallback_deadline()
            .is_some_and(|deadline| now >= deadline.into())
        {
            let linked = session.core_mut().any_relay_linked().await;
            if session.core_mut().decide_mdns_fallback(now.into(), linked).await {
                emit_status(&mut session, sink, None).await;
            }
        }
        let mut next_tick = sync_next.min(resend_next).min(invite_next);
        // Sleep no later than the nearest lock deadline and the fallback's
        // deadline, so a passed one is judged on this thread's own timer.
        if let Some(deadline) = session.core_mut().mdns_fallback_deadline() {
            next_tick = next_tick.min(tokio::time::Instant::from_std(deadline));
        }
        let next_tick = match session.next_wake(clock.now()) {
            Some(left) => next_tick.min(tokio::time::Instant::now() + left),
            None => next_tick,
        };
        // Read before the select!: the job arm's guard borrows nothing
        // the other arms' futures hold, and nothing changes it between
        // here and the poll (no await in between). Ruling P5: with the
        // unit gate closed (tests) the arm is simply not ready.
        let jobs_pending = session.core_mut().jobs_pending();
        // Cancel-safe select!: UI commands never wait behind a 5s
        // idle push timeout, a relay search, or each other; `recv_push`
        // and the sweep channel are pure mpsc::Receiver::recv.
        tokio::select! {
            biased;
            msg = rx.recv() => {
                let Some(Envelope { command, reply_to }) = msg else {
                    break;
                };
                let lan_switch = matches!(
                    command,
                    Command::SetLanDiscovery { .. } | Command::SetLanDirect { .. }
                );
                let result = session.execute(command, clock.now()).await;
                // The switch moved (or its "automatic" mark went): the
                // status bar hears it with the reply, not at the next tick.
                if lan_switch && matches!(result, Ok(Reply::Unit)) {
                    emit_status(&mut session, sink, None).await;
                }
                let _ = reply_to.send(result);
                // What a command changed (a removed invite) reaches the
                // UI as an event, like a pushed message does.
                for event in session.core_mut().take_events() {
                    emit_chat(&mut session, sink, event);
                }
                flush_notices(&mut session, sink);
                // "Find now" (stability batch spec §5.4): the reply is
                // out; the search starts here, on the loop's own thread,
                // right behind it. The status bar hears it at once. The
                // guard comes first: a search already out leaves the
                // request standing for the command after it.
                if !search.in_flight && session.core_mut().take_manual_search_request() {
                    reported_links = Some(search.begin(&mut session, sink, true).await);
                }
            }
            pushed = session.recv_push() => {
                let Some(envelope) = pushed else {
                    break;
                };
                // Processed and stored while locked too; only the
                // reporting is gated (§4.4).
                match session.core_mut().process_pushed_envelope(envelope).await {
                    Ok(events) => {
                        session.core_mut().record_pump_success(); // R13: success clears the counter
                        for event in events {
                            emit_chat(&mut session, sink, event);
                        }
                    }
                    Err(err) => {
                        let code = chat_error_code(&err);
                        session.core_mut().record_pump_failure(code);
                        emit_status(&mut session, sink, Some(code.to_string())).await;
                    }
                }
            }
            found = search.sweeps.recv(), if search.in_flight => {
                // The sender lives in `search`, so the channel never
                // closes; a closed one would read as a failed sweep.
                if search.answered(session.core_mut(), found.unwrap_or(None)) {
                    reported_links = Some(search.finish(&mut session, sink).await);
                }
            }
            _ = std::future::ready(()), if jobs_pending => {
                // One unit per wake-up (R1): at most one relay round
                // trip, then the loop top runs again — the lock, the
                // notices, the commands that queued meanwhile.
                match session.core_mut().run_next_unit().await {
                    UnitRun::Ran { label, events, drained } => {
                        // No message content: which unit ran, for a debug log.
                        tracing::debug!(unit = %label, "a job unit ran");
                        for event in events {
                            emit_chat(&mut session, sink, event);
                        }
                        // R7: the queue went empty with this unit — where
                        // a tick used to re-report the links.
                        if drained {
                            emit_link_change(&mut session, sink, &mut reported_links).await;
                        }
                    }
                    UnitRun::Idle => {}
                }
            }
            // A transfer job has something to say (docs/15 §6.5): the loop
            // top takes it. `notified()` keeps the permit of a notify that
            // came before the poll, so a report between two loop tops
            // wakes the loop once more; the reports themselves are drained
            // at the loop top.
            _ = transfer_notify.notified() => {}
            _ = tokio::time::sleep_until(next_tick) => {
                let now = tokio::time::Instant::now();
                if now >= invite_next {
                    invite_next = now + timing.invite;
                    session.core_mut().enqueue_job(JobKind::InviteRoute);
                }
                if now >= sync_next {
                    sync_next = now + timing.sync;
                    // A search already out is not started twice; the sync
                    // round runs on the relays the cache names meanwhile.
                    if !search.in_flight && session.core_mut().relay_search_due().await {
                        reported_links = Some(search.begin(&mut session, sink, false).await);
                    }
                    session.core_mut().enqueue_job(JobKind::Sync);
                }
                if now >= resend_next {
                    resend_next = now + timing.resend;
                    // Periodically re-subscribe all group & invite routes
                    // so relay restarts or connection drops self-heal.
                    session.core_mut().enqueue_job(JobKind::Resend);
                }
                // A link can come back or drop with no search to show it.
                emit_link_change(&mut session, sink, &mut reported_links).await;
            }
        }
    }
}

/// Re-report the status once a tick's work changed the live link count.
async fn emit_link_change(session: &mut Session, sink: &impl PumpSink, reported: &mut Option<u32>) {
    if session.is_locked() {
        return;
    }
    let linked = session.core_mut().live_relay_count().await;
    if *reported != Some(linked) {
        emit_status(session, sink, None).await;
        *reported = Some(linked);
    }
}

/// Nothing about chats or relays leaves the pump while locked (§4.4).
/// `service://fatal` is emitted by the thread wrapper in `service.rs`
/// and is not gated.
async fn emit_status(session: &mut Session, sink: &impl PumpSink, last_error: Option<String>) {
    if session.is_locked() {
        return;
    }
    let core = session.core_mut();
    let connected_relays = core.live_relay_count().await;
    let lan = core.lan_discovery_state();
    sink.emit(
        "service://status",
        &StatusDto {
            connected_relays,
            searching_relays: core.relay_searching(),
            consecutive_failures: core.consecutive_failures(),
            last_error,
            lan_discovery: lan.enabled,
            lan_discovery_auto: lan.auto,
            lan_direct: core.lan_direct_on(),
            // Off keeps no direct connection, so the count is 0 without a
            // round trip to the chat client.
            lan_direct_peers: if core.lan_direct_on() {
                core.lan_direct_peers().await.unwrap_or(0)
            } else {
                0
            },
        },
    );
}

fn emit_chat(session: &mut Session, sink: &impl PumpSink, event: ChatEvent) {
    // A transfer's progress is not chat content (docs/15 §7.2): it goes
    // out while locked too, so the card is current when the vault opens.
    if session.is_locked()
        && !matches!(
            event,
            ChatEvent::AttachmentState { .. } | ChatEvent::DirectState { .. }
        )
    {
        return;
    }
    sink.emit("chat://event", &ChatEventDto::from(event));
}

/// Lock-state and conceal events are never gated: the UI must hear them.
fn flush_notices(session: &mut Session, sink: &impl PumpSink) {
    for notice in session.take_notices() {
        match notice {
            Notice::Locked { reason } => sink.emit("app://locked", &LockedDto { reason }),
            Notice::Unlocked => sink.emit("app://unlocked", &()),
            Notice::MnemonicConcealed { cause } => {
                sink.emit("app://mnemonic-concealed", &ConcealedDto { cause })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keychain::InMemKeychain;
    use crate::lock::{FakeClock, IdleLock};
    use crate::presence::{AuthOutcome, AuthPorts, FakePresence, Grant, Step};
    use crate::protection::{platform_supported, FakeProtection};
    use crate::protocol::{AppStateDto, CommandError};
    use crate::settings::Settings;
    use ocn_proto::v1::MessageEnvelope;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// No tick fires during a test: only commands, injected pushes, and
    /// the lock deadlines move the loop. The startup relay search runs in
    /// the background (its sweeps back off about 1.4 s over an empty
    /// cache) and holds no test up: a test that cares waits for it.
    const HOUR: Duration = Duration::from_secs(3600);
    const TEST_TIMING: PumpTiming = PumpTiming {
        invite: HOUR,
        sync: HOUR,
        resend: HOUR,
        // The mDNS fallback never fires in a test that does not shorten it.
        mdns_fallback: HOUR,
    };

    const PHRASE: &str = "abandon ability able about above absent absorb abstract absurd abuse \
         access accident account accuse acid acoustic acrylic across act action active actor \
         actual address";

    #[derive(Default)]
    struct RecordingSink(Mutex<Vec<(String, serde_json::Value)>>);

    impl PumpSink for RecordingSink {
        fn emit<T: Serialize + ?Sized>(&self, event: &str, payload: &T) {
            let value = serde_json::to_value(payload).unwrap_or(serde_json::Value::Null);
            self.0.lock().unwrap().push((event.to_string(), value));
        }
    }

    impl RecordingSink {
        fn names(&self) -> Vec<String> {
            self.0.lock().unwrap().iter().map(|(name, _)| name.clone()).collect()
        }

        fn last_payload(&self, event: &str) -> serde_json::Value {
            self.0
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find(|(name, _)| name == event)
                .map(|(_, value)| value.clone())
                .expect("event was emitted")
        }
    }

    struct Pump {
        /// Kept alive: the chat store lives here.
        dir: tempfile::TempDir,
        tx: mpsc::Sender<Envelope>,
        injector: mpsc::UnboundedSender<MessageEnvelope>,
        sink: Arc<RecordingSink>,
        clock: FakeClock,
        protection: Arc<FakeProtection>,
        /// What the service was asked about LAN discovery (test builds
        /// record instead of opening mDNS).
        lan_discovery: Arc<Mutex<Vec<bool>>>,
        /// What the service was asked about LAN direct file transfer.
        lan_direct: Arc<Mutex<Vec<bool>>>,
    }

    impl Pump {
        async fn call(&self, command: Command) -> Result<Reply, CommandError> {
            send_command(self.tx.clone(), command).await
        }

        fn protected(&self) -> bool {
            self.protection.enabled.load(Ordering::SeqCst)
        }
    }

    async fn send_command(
        tx: mpsc::Sender<Envelope>,
        command: Command,
    ) -> Result<Reply, CommandError> {
        let (reply_to, rx) = tokio::sync::oneshot::channel();
        tx.send(Envelope { command, reply_to }).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), rx)
            .await
            .expect("the pump did not answer in time")
            .expect("the pump dropped the command")
    }

    /// `stale_failure` puts one failure on the pump's counter. A push it
    /// processes clears it (R13); one it never takes does not. That is the
    /// only trace a silent push leaves while locked.
    async fn start_full(
        idle: IdleLock,
        presence: Arc<FakePresence>,
        stale_failure: Option<&'static str>,
        setup: impl FnOnce(&mut ServiceCore),
        timing: PumpTiming,
    ) -> Pump {
        let dir = tempfile::tempdir().unwrap();
        let keychain = InMemKeychain::default();
        keychain.store(PHRASE).unwrap();
        let protection = Arc::new(FakeProtection::default());
        let clock = FakeClock::start();
        let mut session = Session::new(
            ServiceCore::open_test(dir.path()).await,
            Settings {
                idle_lock: idle,
                ..Settings::DEFAULT
            },
            dir.path().join("settings.json"),
            Arc::new(keychain),
            presence,
            protection.clone(),
            clock.now(),
        );
        let lan_discovery = Arc::new(Mutex::new(Vec::new()));
        session
            .core_mut()
            .record_lan_discovery_for_test(Arc::clone(&lan_discovery));
        let lan_direct = Arc::new(Mutex::new(Vec::new()));
        session
            .core_mut()
            .record_lan_direct_for_test(Arc::clone(&lan_direct));
        if let Some(code) = stale_failure {
            session.core_mut().record_pump_failure(code);
        }
        setup(session.core_mut());
        let (injector, injected) = mpsc::unbounded_channel();
        session.set_push_queue_for_test(injected);
        let (tx, rx) = mpsc::channel(16);
        let sink = Arc::new(RecordingSink::default());
        let task_sink = Arc::clone(&sink);
        let task_clock = clock.clone();
        tokio::task::spawn_local(async move {
            run_pump(session, rx, task_sink.as_ref(), &task_clock, timing).await;
        });
        Pump {
            dir,
            tx,
            injector,
            sink,
            clock,
            protection,
            lan_discovery,
            lan_direct,
        }
    }

    async fn start_with_setup(
        idle: IdleLock,
        presence: Arc<FakePresence>,
        stale_failure: Option<&'static str>,
        setup: impl FnOnce(&mut ServiceCore),
    ) -> Pump {
        start_full(idle, presence, stale_failure, setup, TEST_TIMING).await
    }

    async fn start_with(
        idle: IdleLock,
        presence: Arc<FakePresence>,
        stale_failure: Option<&'static str>,
    ) -> Pump {
        start_with_setup(idle, presence, stale_failure, |_| {}).await
    }

    async fn start(idle: IdleLock) -> Pump {
        start_with(idle, Arc::new(FakePresence::available()), None).await
    }

    /// `start`, with the pump's timing: the mDNS fallback's grace period
    /// is the field a test shortens.
    async fn start_with_timing(idle: IdleLock, timing: PumpTiming) -> Pump {
        start_full(idle, Arc::new(FakePresence::available()), None, |_| {}, timing).await
    }

    /// A session with no pump behind it, for the emit helpers directly.
    async fn bare_session(dir: &std::path::Path, idle: IdleLock) -> Session {
        let keychain = InMemKeychain::default();
        keychain.store(PHRASE).unwrap();
        Session::new(
            ServiceCore::open_test(dir).await,
            Settings {
                idle_lock: idle,
                ..Settings::DEFAULT
            },
            dir.join("settings.json"),
            Arc::new(keychain),
            Arc::new(FakePresence::available()),
            Arc::new(FakeProtection::default()),
            FakeClock::start().now(),
        )
    }

    fn grant() -> Grant {
        crate::presence::finish(AuthOutcome::Granted).unwrap()
    }

    // Ordering, relied on by every test below: this is a current-thread
    // runtime, so the test task only resumes once the pump yields. The
    // pump starts only at the test's first yield (`spawn_local`). The
    // first loop iteration finds the ticks due at once: it starts the
    // relay search in the background and plans a sync round (an empty
    // store: two units, nothing to report); each further iteration takes
    // one unit of it before the loop sleeps. The search takes no
    // `select!` arm until a sweep answers. A command queued before the
    // pump runs is answered ahead of that first tick — never behind the
    // search or a unit — and nothing can be asserted about events before
    // a command has been answered: a reply is sent from the `select!`,
    // which runs only after the loop-top `expire` and notice flush.
    //
    /// Every status the pump emitted, as its `searchingRelays` flag.
    fn searching_flags(pump: &Pump) -> Vec<bool> {
        pump.sink
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name == "service://status")
            .map(|(_, value)| value["searchingRelays"].as_bool().unwrap())
            .collect()
    }

    /// Waits until the pump emitted the n-th status that says a search is over.
    async fn wait_for_search_end_with(pump: &Pump, n: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while searching_flags(pump).iter().filter(|flag| !**flag).count() < n {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the pump did not report the end of its relay search");
    }

    async fn wait_for_search_end(pump: &Pump) {
        wait_for_search_end_with(pump, 1).await;
    }

    /// Waits until the pump parked a discovery sweep (the first tick ran).
    async fn wait_for_parked(gate: &crate::executor::DiscoveryGate) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while gate.parked() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the pump never started a sweep");
    }

    /// Lets exactly `units` job units through the unit gate and waits
    /// until the pump took them. The gate closes again behind them, so
    /// the loop parks after the last one.
    async fn release(pump: &Pump, gate: &Arc<crate::jobs::UnitGate>, units: usize) {
        let before = gate.taken().len();
        gate.release(units);
        tokio::time::timeout(Duration::from_secs(10), async {
            while gate.taken().len() < before + units {
                // A wake for the loop: the job arm is not polled while
                // the loop sleeps, and the gate was closed when it went
                // to sleep. The command itself changes nothing.
                pump.call(Command::TouchActivity).await.unwrap();
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the pump did not take the units it was given");
        assert!(
            !gate.is_open(),
            "closed again behind the units it let through"
        );
    }

    /// How many chat events left the pump.
    fn chat_events(pump: &Pump) -> usize {
        pump.sink
            .names()
            .iter()
            .filter(|name| name.as_str() == "chat://event")
            .count()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn startup_announces_the_relay_search_and_its_end() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let pump =
                    start_with(IdleLock::Off, Arc::new(FakePresence::available()), None).await;
                // Answered inside the first second, while the first sweep
                // is still out: the pump never waits for its own startup
                // search (the sweeps alone back off for about 1.4 s).
                let reply = tokio::time::timeout(Duration::from_secs(1), pump.call(Command::ServiceStatus))
                    .await
                    .expect("a command waited behind the startup relay search")
                    .unwrap();
                assert!(matches!(reply, Reply::Status(_)));
                // The search the first tick starts is announced, and is
                // not over before its sweeps answered (the reply may come
                // ahead of the tick itself: commands are never held for it).
                assert!(!searching_flags(&pump).contains(&false), "{:?}", searching_flags(&pump));
                wait_for_search_end(&pump).await;
                assert_eq!(searching_flags(&pump), vec![true, false]);
            })
            .await;
    }

    /// The fix of 2026-12-05 (unlock latency): a relay search that hangs
    /// — a DHT query with no answer, an advertisement RPC to a relay that
    /// went away — used to hold the whole loop, and with it the unlock
    /// and every read behind it. The discovery gate parks each sweep
    /// until this test answers it, so the search stays open as long as
    /// the test wants.
    #[tokio::test(flavor = "current_thread")]
    async fn commands_are_answered_while_a_relay_search_hangs() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let gate = Mutex::new(None);
                let pump = start_with_setup(
                    IdleLock::Minutes(15),
                    Arc::new(FakePresence::available()),
                    None,
                    |core| {
                        *gate.lock().unwrap() = Some(core.hold_discovery_sweeps());
                    },
                )
                .await;
                let gate = gate.into_inner().unwrap().unwrap();
                // The first tick put a sweep out; it stays out.
                async fn wait_for_parked(gate: &crate::executor::DiscoveryGate) {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        while gate.parked() == 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("the pump never started a sweep");
                }
                wait_for_parked(&gate).await;
                assert_eq!(gate.parked(), 1);
                assert!(pump.sink.names().is_empty(), "locked: the search start is not reported");

                // Unlock and the reads the open app does right after it,
                // all while the sweep is still out.
                let reply = tokio::time::timeout(
                    Duration::from_secs(5),
                    pump.call(Command::Unlock { grant: grant() }),
                )
                .await
                .expect("the unlock waited behind the relay search")
                .unwrap();
                assert!(matches!(reply, Reply::Unlocked));
                let reply = tokio::time::timeout(Duration::from_secs(5), pump.call(Command::AppState))
                    .await
                    .expect("app_state waited behind the relay search")
                    .unwrap();
                assert!(matches!(reply, Reply::AppState(AppStateDto { locked: false, .. })));
                let reply = tokio::time::timeout(Duration::from_secs(5), pump.call(Command::ServiceStatus))
                    .await
                    .expect("a status read waited behind the relay search")
                    .unwrap();
                match reply {
                    Reply::Status(status) => assert!(status.searching_relays, "the search is still out"),
                    other => panic!("expected the status reply, got {other:?}"),
                }
                assert_eq!(pump.sink.names(), vec!["app://unlocked"], "nothing else to report yet");
                assert_eq!(gate.parked(), 1, "no sweep answers on its own");

                // A cold start's plan is four sweeps: each answer starts
                // the next, and the fourth ends the search.
                for _ in 0..3 {
                    assert!(gate.answer(None));
                    wait_for_parked(&gate).await;
                }
                assert!(gate.answer(None));
                wait_for_search_end(&pump).await;
                let names = pump.sink.names();
                assert_eq!(names[0], "app://unlocked", "{names:?}");
                assert_eq!(names[1..], vec!["service://status"; 1], "the end of the search, once: {names:?}");
                assert_eq!(searching_flags(&pump), vec![false]);
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn startup_without_a_relay_link_turns_lan_discovery_on_and_says_so() {
        tokio::task::LocalSet::new()
            .run_until(async {
                // A short grace period: no relay is discoverable here, so
                // the fallback is the only way the switch can go on.
                let pump = start_with_timing(
                    IdleLock::Off,
                    PumpTiming {
                        mdns_fallback: Duration::from_millis(300),
                        ..TEST_TIMING
                    },
                )
                .await;
                let status = tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        let Ok(Reply::Status(status)) =
                            pump.call(Command::ServiceStatus).await
                        else {
                            panic!("expected the status reply");
                        };
                        if status.lan_discovery {
                            break status;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .expect("the fallback fired inside the grace period");
                assert!(status.lan_discovery_auto, "the pump turned it on, not the user");
                assert_eq!(*pump.lan_discovery.lock().unwrap(), vec![true], "once");
                // The status bar heard it without being asked.
                let last = pump.sink.last_payload("service://status");
                assert_eq!(last["lanDiscovery"], serde_json::Value::Bool(true));
                assert_eq!(last["lanDiscoveryAuto"], serde_json::Value::Bool(true));
                // Not persisted: the next start tries the public network first.
                let written =
                    std::fs::read_to_string(pump.dir.path().join("settings.json")).unwrap_or_default();
                assert!(!written.contains("lanDiscovery"));
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_direct_switch_reaches_the_service_and_the_file_and_the_bar_hears_of_it() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let pump = start(IdleLock::Off).await;
                let Ok(Reply::Status(before)) = pump.call(Command::ServiceStatus).await else {
                    panic!("expected the status reply");
                };
                assert!(!before.lan_direct && !before.lan_discovery);
                assert_eq!(before.lan_direct_peers, 0);

                assert!(matches!(
                    pump.call(Command::SetLanDirect { enabled: true }).await,
                    Ok(Reply::Unit)
                ));
                assert_eq!(*pump.lan_direct.lock().unwrap(), vec![true]);
                let written =
                    std::fs::read_to_string(pump.dir.path().join("settings.json")).unwrap();
                assert!(written.contains("\"lanDirect\": true"), "{written}");
                // The status bar hears it with the reply, not at the next
                // tick (an hour away); LAN discovery reads on with it.
                let last = pump.sink.last_payload("service://status");
                assert_eq!(last["lanDirect"], serde_json::Value::Bool(true), "{last}");
                assert_eq!(last["lanDiscovery"], serde_json::Value::Bool(true), "{last}");
                assert_eq!(last["lanDiscoveryAuto"], serde_json::Value::Bool(false), "{last}");

                pump.call(Command::SetLanDirect { enabled: false }).await.unwrap();
                assert_eq!(*pump.lan_direct.lock().unwrap(), vec![true, false]);
                let written =
                    std::fs::read_to_string(pump.dir.path().join("settings.json")).unwrap();
                assert!(!written.contains("lanDirect"), "{written}");
                let last = pump.sink.last_payload("service://status");
                assert_eq!(last["lanDirect"], serde_json::Value::Bool(false), "{last}");
                assert_eq!(last["lanDiscovery"], serde_json::Value::Bool(false), "{last}");
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_grace_period_stays_pending_and_the_manual_switch_reaches_the_file() {
        tokio::task::LocalSet::new()
            .run_until(async {
                // The fixture's grace period is an hour: the fallback never
                // fires here, relay-less network or not.
                let pump = start(IdleLock::Off).await;
                let Ok(Reply::Status(before)) = pump.call(Command::ServiceStatus).await else {
                    panic!("expected the status reply");
                };
                assert!(!before.lan_discovery && !before.lan_discovery_auto);
                assert!(pump.lan_discovery.lock().unwrap().is_empty());

                // The user's switch goes through the pump to the service and
                // the settings file, and shows as theirs (not automatic).
                assert!(matches!(
                    pump.call(Command::SetLanDiscovery { enabled: true }).await,
                    Ok(Reply::Unit)
                ));
                let Ok(Reply::Status(after)) = pump.call(Command::ServiceStatus).await else {
                    panic!("expected the status reply");
                };
                assert!(after.lan_discovery && !after.lan_discovery_auto);
                assert_eq!(*pump.lan_discovery.lock().unwrap(), vec![true]);
                let written =
                    std::fs::read_to_string(pump.dir.path().join("settings.json")).unwrap();
                assert!(written.contains("\"lanDiscovery\": true"), "{written}");

                pump.call(Command::SetLanDiscovery { enabled: false }).await.unwrap();
                assert_eq!(*pump.lan_discovery.lock().unwrap(), vec![true, false]);
                let written =
                    std::fs::read_to_string(pump.dir.path().join("settings.json")).unwrap();
                assert!(!written.contains("lanDiscovery"), "{written}");
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_switch_command_is_followed_by_a_status_with_the_switch_as_it_is_now() {
        tokio::task::LocalSet::new()
            .run_until(async {
                // The fallback fired: on, marked automatic. The user's "on"
                // clears the mark, and the status bar must hear that right
                // after the command, not at the next tick (an hour away).
                let pump = start_with_timing(
                    IdleLock::Off,
                    PumpTiming {
                        mdns_fallback: Duration::from_millis(300),
                        ..TEST_TIMING
                    },
                )
                .await;
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        let Ok(Reply::Status(status)) = pump.call(Command::ServiceStatus).await
                        else {
                            panic!("expected the status reply");
                        };
                        if status.lan_discovery {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .expect("the fallback fired inside the grace period");
                assert_eq!(pump.sink.last_payload("service://status")["lanDiscoveryAuto"], true);

                assert!(matches!(
                    pump.call(Command::SetLanDiscovery { enabled: true }).await,
                    Ok(Reply::Unit)
                ));
                // Emitted before the reply: visible as soon as the command
                // has been answered.
                let last = pump.sink.last_payload("service://status");
                assert_eq!(last["lanDiscovery"], serde_json::Value::Bool(true), "{last}");
                assert_eq!(
                    last["lanDiscoveryAuto"],
                    serde_json::Value::Bool(false),
                    "the automatic wording is gone without a tick: {last}"
                );

                // The other direction: off is news the same way.
                assert!(matches!(
                    pump.call(Command::SetLanDiscovery { enabled: false }).await,
                    Ok(Reply::Unit)
                ));
                let last = pump.sink.last_payload("service://status");
                assert_eq!(last["lanDiscovery"], serde_json::Value::Bool(false), "{last}");
                assert_eq!(last["lanDiscoveryAuto"], serde_json::Value::Bool(false), "{last}");
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_removed_invite_is_reported_to_the_ui() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let group_id = [4u8; 32];
                let pump = start_with_setup(
                    IdleLock::Off,
                    Arc::new(FakePresence::available()),
                    None,
                    |core| {
                        let store = core.chat.core().store();
                        store
                            .chat_upsert_pending_invite(&ocn_client::store::ChatPendingInviteRow {
                                group_id,
                                invite_route_id: [9u8; 32],
                                peer_user_id: [1u8; 32],
                                mls_payload: vec![7u8; 48],
                                invite_ticket: Vec::new(),
                                created_at_ms: 1,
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
                                created_at_ms: 1,
                                peer_user_id: None,
                                local_avatar: None,
                                local_avatar_mime: None,
                                local_avatar_updated_at_ms: None,
                                hidden: false,
                            })
                            .unwrap();
                    },
                )
                .await;
                // Answered only once startup is over.
                pump.call(Command::ServiceStatus).await.unwrap();

                assert!(matches!(
                    pump.call(Command::RemovePendingInvite { group_id }).await,
                    Ok(Reply::Unit)
                ));

                // Ruling B9: the pump, not the page, tells the UI.
                let payload = pump.sink.last_payload("chat://event");
                assert_eq!(payload["type"], "conversation_updated");
                assert_eq!(payload["groupId"], "04".repeat(32));
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn locked_pump_emits_no_chat_or_status_events() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let pump =
                    start_with(IdleLock::Minutes(15), Arc::new(FakePresence::available()), Some("stale"))
                        .await;

                // A relay push is processed (stored) and reports nothing;
                // a refused command reports nothing either.
                pump.injector.send(MessageEnvelope::default()).unwrap();
                let err = pump.call(Command::ServiceStatus).await.unwrap_err();
                assert_eq!(err.code, "locked");
                pump.injector.send(MessageEnvelope::default()).unwrap();
                let err = pump
                    .call(Command::RevealMnemonic { grant: grant() })
                    .await
                    .unwrap_err();
                assert_eq!(err.code, "locked");
                // Both answers came after startup, so the startup status
                // went out only when unlocked (positive control below).
                assert!(pump.sink.names().is_empty(), "{:?}", pump.sink.names());

                // From the unlock on, events leave the pump again. The
                // sync tick's relay search is announced with a status
                // (§9.1.1); when the tick falls right after the unlock,
                // that announcement trails `app://unlocked`. It must be a
                // status, never a chat event, and nothing precedes the
                // unlock.
                pump.call(Command::Unlock { grant: grant() }).await.unwrap();
                let names = pump.sink.names();
                assert_eq!(names[0], "app://unlocked", "{names:?}");
                assert!(names[1..].iter().all(|name| name == "service://status"), "{names:?}");
                // The pushes were processed while locked, not skipped: a
                // processed push clears the counter (R13), so the stale
                // failure is gone. An untaken push would have left it.
                let status = match pump.call(Command::ServiceStatus).await.unwrap() {
                    Reply::Status(status) => status,
                    other => panic!("expected the status reply, got {other:?}"),
                };
                assert_eq!(status.consecutive_failures, 0, "{status:?}");
                assert_eq!(status.last_error, None, "{status:?}");
            })
            .await;

        // Positive control for the same sink and the same startup path.
        tokio::task::LocalSet::new()
            .run_until(async {
                let pump = start(IdleLock::Off).await;
                // `spawn_local` does not run the pump until this task
                // yields, and startup (relay discovery) yields on its own
                // timers: wait for the event, never for a fixed time.
                tokio::time::timeout(Duration::from_secs(10), async {
                    while pump.sink.names().len() < 2 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the pump did not report its startup status");
                // The startup search reports itself before and after.
                assert_eq!(pump.sink.names(), vec!["service://status", "service://status"]);
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn idle_lock_emits_locked_and_refuses_commands() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let pump = start(IdleLock::Off).await;
                pump.call(Command::SetIdleLock {
                    minutes: 5,
                    grant: grant(),
                })
                .await
                .unwrap();

                // Five minutes without input; the next wake locks first.
                // The lock landed before the pump's first tick reported
                // anything (a command queued ahead of it is answered
                // first, and a status is not reported while locked).
                pump.clock.advance(5 * 60 * 1000 + 1000);
                pump.call(Command::TouchActivity).await.unwrap();
                assert_eq!(pump.sink.names(), vec!["app://locked"]);
                assert_eq!(pump.sink.last_payload("app://locked")["reason"], "idle");

                // Activity that arrives late does not unlock anything.
                let err = pump.call(Command::ServiceStatus).await.unwrap_err();
                assert_eq!(err.code, "locked");
            })
            .await;
    }

    // A chat event comes out of a real MLS message, which no pump test
    // can build (an empty envelope is dropped as a successful no-op), so
    // the `emit_chat` gate is pinned on the helper with a hand-built event.
    #[tokio::test]
    async fn chat_events_stay_in_while_locked() {
        let sink = RecordingSink::default();

        let locked_dir = tempfile::tempdir().unwrap();
        let mut locked = bare_session(locked_dir.path(), IdleLock::Minutes(15)).await;
        assert!(locked.is_locked());
        emit_chat(
            &mut locked,
            &sink,
            ChatEvent::ConversationUpdated { group_id: [7; 32] },
        );
        assert!(sink.names().is_empty(), "{:?}", sink.names());

        // Positive control: the same event on the same sink, unlocked.
        let open_dir = tempfile::tempdir().unwrap();
        let mut open = bare_session(open_dir.path(), IdleLock::Off).await;
        assert!(!open.is_locked());
        emit_chat(&mut open, &sink, ChatEvent::ConversationUpdated { group_id: [7; 32] });
        assert_eq!(sink.names(), vec!["chat://event"]);
        assert_eq!(
            sink.last_payload("chat://event"),
            serde_json::json!({ "type": "conversation_updated", "groupId": "07".repeat(32) })
        );
    }

    /// docs/15 §7.2 (P9): a transfer's progress is not chat content — it
    /// is the one chat event that leaves a locked session.
    #[tokio::test]
    async fn a_transfer_event_leaves_a_locked_session_and_chat_stays_in() {
        let sink = RecordingSink::default();
        let dir = tempfile::tempdir().unwrap();
        let mut locked = bare_session(dir.path(), IdleLock::Minutes(15)).await;
        assert!(locked.is_locked());
        emit_chat(
            &mut locked,
            &sink,
            ChatEvent::ConversationUpdated { group_id: [7; 32] },
        );
        assert!(sink.names().is_empty(), "{:?}", sink.names());

        emit_chat(
            &mut locked,
            &sink,
            ChatEvent::AttachmentState {
                group_id: [7; 32],
                local_seq: 4,
                state: 1,
                transferred_bytes: 262_144,
                fail_code: 0,
            },
        );
        assert_eq!(sink.names(), vec!["chat://event"]);
        assert_eq!(
            sink.last_payload("chat://event"),
            serde_json::json!({
                "type": "attachment_state",
                "groupId": "07".repeat(32),
                "localSeq": 4,
                "state": 1,
                "transferredBytes": 262_144,
                "failCode": 0,
            })
        );
    }

    /// docs/15 §6.5, §7.2 (P8, P9): the transfers are polled at the loop
    /// top of every iteration — before the command that woke the loop is
    /// answered — and their event is emitted even while the vault is
    /// locked.
    #[tokio::test(flavor = "current_thread")]
    async fn a_transfer_report_is_polled_at_the_loop_top_and_leaves_while_locked() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let event = ChatEvent::AttachmentState {
                    group_id: [7; 32],
                    local_seq: 4,
                    state: 1,
                    transferred_bytes: 262_144,
                    fail_code: 0,
                };
                let pump = start_with_setup(
                    IdleLock::Minutes(15),
                    Arc::new(FakePresence::available()),
                    None,
                    |core| core.queue_attachment_event_for_test(event),
                )
                .await;

                // One command wakes the loop. The loop top runs first, so
                // the report is already out when the refusal comes back.
                let err = pump.call(Command::Conversations).await.unwrap_err();
                assert_eq!(err.code, "locked");
                assert_eq!(
                    pump.sink.names(),
                    vec!["chat://event"],
                    "nothing else leaves while locked"
                );
                assert_eq!(
                    pump.sink.last_payload("chat://event"),
                    serde_json::json!({
                        "type": "attachment_state",
                        "groupId": "07".repeat(32),
                        "localSeq": 4,
                        "state": 1,
                        "transferredBytes": 262_144,
                        "failCode": 0,
                    })
                );
            })
            .await;
    }

    // Added beyond the brief: the two tests above wake the pump with a
    // command, and `execute` judges the deadlines itself, so both pass
    // with the loop-top `expire` deleted. A relay push is the other wake:
    // it reports nothing to the user, so only the loop top can hide the
    // phrase (§5.2). The pump's own timer (`next_wake`) is not covered
    // here: the shortest deadline is 60 s and tokio's paused clock would
    // need the `test-util` feature.
    #[tokio::test(flavor = "current_thread")]
    async fn reveal_deadline_is_judged_on_a_wake_that_is_not_a_command() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let pump = start(IdleLock::Off).await;
                assert!(matches!(
                    pump.call(Command::RevealMnemonic { grant: grant() }).await,
                    Ok(Reply::Mnemonic(_))
                ));
                // On only as far as the platform allows (§5.2).
                assert_eq!(pump.protected(), platform_supported());

                // The minute passes, then a push arrives. No command
                // follows, so the conceal below is the loop top's work.
                pump.clock.advance(60_000);
                pump.injector.send(MessageEnvelope::default()).unwrap();
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !pump
                        .sink
                        .names()
                        .contains(&"app://mnemonic-concealed".to_string())
                    {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("a push wake never judged the deadline");
                assert!(!pump.protected());
                // Judged before the wake's own work: nothing but status
                // reports (the relay search the first tick started)
                // precedes it, whatever the push then reports.
                let names = pump.sink.names();
                let concealed = names
                    .iter()
                    .position(|name| name == "app://mnemonic-concealed")
                    .expect("the conceal was reported");
                assert!(names[..concealed].iter().all(|name| name == "service://status"), "{names:?}");
                assert_eq!(
                    pump.sink.last_payload("app://mnemonic-concealed")["cause"],
                    "deadline"
                );
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reveal_deadline_is_checked_on_the_next_wake() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let pump = start(IdleLock::Off).await;
                assert!(matches!(
                    pump.call(Command::RevealMnemonic { grant: grant() }).await,
                    Ok(Reply::Mnemonic(_))
                ));
                // On only as far as the platform allows (§5.2).
                assert_eq!(pump.protected(), platform_supported());

                // The reveal deadline passes between two wakes.
                pump.clock.advance(60_000);
                pump.call(Command::TouchActivity).await.unwrap();
                assert!(!pump.protected());
                // Only the app events: whether the startup sync pass
                // (a timer arm that is due at once) ran before or after
                // this wake adds a status event or two, under load.
                assert_eq!(
                    pump.sink
                        .names()
                        .iter()
                        .filter(|name| name.starts_with("app://"))
                        .collect::<Vec<_>>(),
                    vec!["app://mnemonic-concealed"]
                );
                assert_eq!(
                    pump.sink.last_payload("app://mnemonic-concealed")["cause"],
                    "deadline"
                );
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn authorization_pending_on_another_thread_does_not_stall_the_pump() {
        tokio::task::LocalSet::new()
            .run_until(async {
                // Spec §11.1: a prompt that never returns. The pump must
                // still take a push and answer a command meanwhile.
                let presence = Arc::new(FakePresence::available());
                let (release, release_rx) = std::sync::mpsc::channel::<()>();
                let (answered, answered_rx) = std::sync::mpsc::channel::<()>();
                presence.push(Step::Block {
                    release: release_rx,
                    answered,
                });
                let pump = start_with(IdleLock::Minutes(15), Arc::clone(&presence), None).await;

                let auth = AuthPorts::new(presence.clone());
                let tx = pump.tx.clone();
                let unlocking = tokio::task::spawn_local(async move {
                    auth.authorize("unlock the app", move |grant| {
                        send_command(tx, Command::Unlock { grant })
                    })
                    .await
                });
                while presence.calls() == 0 {
                    tokio::task::yield_now().await;
                }
                answered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

                pump.injector.send(MessageEnvelope::default()).unwrap();
                let reply = pump.call(Command::AppState).await.unwrap();
                assert!(matches!(
                    reply,
                    Reply::AppState(AppStateDto {
                        locked: true,
                        ..
                    })
                ));
                assert!(pump.sink.names().is_empty());

                // The prompt returns: exactly one unlock reaches the pump.
                release.send(()).unwrap();
                assert!(matches!(unlocking.await.unwrap(), Ok(Reply::Unlocked)));
                assert_eq!(pump.sink.names(), vec!["app://unlocked"]);
            })
            .await;
    }

    /// Stability batch spec §5.3 R1: a tick plans its round, and each
    /// wake-up takes ONE unit. A read that arrives mid-round is answered
    /// before the next unit, not behind the rest of the round.
    #[tokio::test(flavor = "current_thread")]
    async fn a_sync_round_runs_one_unit_per_wakeup_and_reads_do_not_wait_for_it() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let gate = Mutex::new(None);
                let pump = start_with_setup(
                    IdleLock::Off,
                    Arc::new(FakePresence::available()),
                    None,
                    |core| {
                        core.seed_expired_conversation([3u8; 32]);
                        *gate.lock().unwrap() = Some(core.hold_units());
                    },
                )
                .await;
                let gate = gate.into_inner().unwrap().unwrap();
                // The first tick planned the sync round (and announced
                // its search); the gate holds every unit of it.
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !searching_flags(&pump).contains(&true) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the first tick never planned its round");
                assert!(gate.taken().is_empty(), "the gate holds the round");

                // A read while the round waits: answered, and no unit ran.
                let reply =
                    tokio::time::timeout(Duration::from_secs(1), pump.call(Command::ServiceStatus))
                        .await
                        .expect("a read waited behind a job unit")
                        .unwrap();
                assert!(matches!(reply, Reply::Status(_)));
                assert!(
                    gate.taken().is_empty(),
                    "the read did not let a unit run: {:?}",
                    gate.taken()
                );

                // One permit, one unit: nothing to report from it.
                release(&pump, &gate, 1).await;
                assert_eq!(gate.taken(), vec!["expire sends"]);
                assert_eq!(chat_events(&pump), 0);

                // The round's last unit carries the one event.
                release(&pump, &gate, 1).await;
                assert_eq!(gate.taken(), vec!["expire sends", "ticket expiry notice"]);
                assert_eq!(
                    chat_events(&pump),
                    1,
                    "one unit, one event: {:?}",
                    pump.sink.names()
                );
                let payload = pump.sink.last_payload("chat://event");
                assert_eq!(payload["type"], "conversation_updated");
                assert_eq!(payload["groupId"], "03".repeat(32));
                assert!(
                    !gate.is_open(),
                    "the round is over: the gate is closed again"
                );
            })
            .await;
    }

    /// The loop top runs between two units, not only between two rounds:
    /// the idle lock lands after the first unit of a held round, and the
    /// event of the unit behind it is gated like every chat event.
    #[tokio::test(flavor = "current_thread")]
    async fn the_idle_lock_lands_between_two_units_of_a_round() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let gate = Mutex::new(None);
                let pump = start_with_setup(
                    IdleLock::Minutes(15),
                    Arc::new(FakePresence::available()),
                    None,
                    |core| {
                        core.seed_expired_conversation([3u8; 32]);
                        *gate.lock().unwrap() = Some(core.hold_units());
                    },
                )
                .await;
                let gate = gate.into_inner().unwrap().unwrap();
                assert!(matches!(
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        pump.call(Command::Unlock { grant: grant() })
                    )
                    .await
                    .expect("the unlock waited behind a job unit")
                    .unwrap(),
                    Reply::Unlocked
                ));
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !searching_flags(&pump).contains(&true) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the first tick never planned its round");

                release(&pump, &gate, 1).await;
                assert_eq!(gate.taken(), vec!["expire sends"]);
                assert_eq!(chat_events(&pump), 0);

                // Fifteen idle minutes pass between the two units. The
                // wake that lets the second through runs the loop top
                // first: the lock lands, then the unit runs behind it.
                pump.clock.advance(15 * 60 * 1000 + 1000);
                release(&pump, &gate, 1).await;
                assert_eq!(gate.taken(), vec!["expire sends", "ticket expiry notice"]);
                let app_events: Vec<String> = pump
                    .sink
                    .names()
                    .into_iter()
                    .filter(|name| name.starts_with("app://"))
                    .collect();
                assert_eq!(
                    app_events,
                    vec!["app://unlocked", "app://locked"],
                    "{:?}",
                    pump.sink.names()
                );
                assert_eq!(pump.sink.last_payload("app://locked")["reason"], "idle");
                assert_eq!(
                    chat_events(&pump),
                    0,
                    "the unit's event stayed in while locked"
                );

                // Unlocking later does not replay it.
                pump.call(Command::Unlock { grant: grant() }).await.unwrap();
                assert_eq!(chat_events(&pump), 0);
            })
            .await;
    }

    /// The end of a search that changed the relay list used to run the
    /// subscribe pass and a sync pass inline. It now plans both: the
    /// subscribe round goes behind the running round's last unit, and a
    /// sync round asked for while one runs is planned afresh when that one
    /// ends (R4) — on the relay the search just brought.
    // One unit is released first: R4 replaces a waiting round, never a running one.
    #[tokio::test(flavor = "current_thread")]
    async fn a_search_that_ends_during_a_held_round_puts_the_subscribe_round_first() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (discovery, units) = (Mutex::new(None), Mutex::new(None));
                let pump = start_with_setup(
                    IdleLock::Off,
                    Arc::new(FakePresence::available()),
                    None,
                    |core| {
                        *discovery.lock().unwrap() = Some(core.hold_discovery_sweeps());
                        *units.lock().unwrap() = Some(core.hold_units());
                    },
                )
                .await;
                let discovery = discovery.into_inner().unwrap().unwrap();
                let units = units.into_inner().unwrap().unwrap();
                wait_for_parked(&discovery).await;
                assert!(units.taken().is_empty(), "the startup sync round is held");
                // The round's first unit runs before the search ends: the
                // round is the RUNNING one then (R4 marks it, a waiting
                // one would be replaced by the newer plan).
                release(&pump, &units, 1).await;
                assert_eq!(units.taken(), vec!["expire sends"]);

                // Four sweeps, each naming one relay: a change.
                let relay = ocn_client::RelayInfo {
                    peer_id: libp2p::PeerId::random(),
                    public_key: [1u8; 32],
                    lan: false,
                };
                for _ in 0..3 {
                    assert!(discovery.answer(Some(vec![relay.clone()])));
                    wait_for_parked(&discovery).await;
                }
                assert!(discovery.answer(Some(vec![relay.clone()])));
                wait_for_search_end(&pump).await;
                assert_eq!(
                    units.taken(),
                    vec!["expire sends"],
                    "the search's end planned its rounds and ran none of them"
                );

                // The held sync round ends, the subscribe round runs, then
                // the fresh sync round on the relay the search brought.
                release(&pump, &units, 7).await;
                assert_eq!(
                    units.taken(),
                    vec![
                        "expire sends",
                        "ticket expiry notice",
                        "subscribe invite",
                        "invite route result",
                        "expire sends",
                        "ticket and route maintenance",
                        "plan old-route sync",
                        "ticket expiry notice",
                    ]
                );
                assert_eq!(
                    chat_events(&pump),
                    0,
                    "an empty store has nothing to report"
                );
            })
            .await;
    }

    /// Stability batch spec §5.4: "find now" is answered with the panel
    /// the shell has, at once; the search starts right behind the reply
    /// and reports itself and its end as status events.
    #[tokio::test(flavor = "current_thread")]
    async fn a_manual_search_answers_at_once_and_runs_behind_the_reply() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let gate = Mutex::new(None);
                let pump = start_with_setup(
                    IdleLock::Off,
                    Arc::new(FakePresence::available()),
                    None,
                    |core| {
                        *gate.lock().unwrap() = Some(core.hold_discovery_sweeps());
                    },
                )
                .await;
                let gate = gate.into_inner().unwrap().unwrap();
                wait_for_parked(&gate).await;

                // While the startup search is out: answered, no second search.
                let reply = tokio::time::timeout(
                    Duration::from_secs(1),
                    pump.call(Command::DiscoverRelays),
                )
                .await
                .expect("find now waited behind the search already out")
                .unwrap();
                assert!(matches!(reply, Reply::RelayPanel(_)), "{reply:?}");
                assert_eq!(gate.parked(), 1, "no second search behind the one out");
                assert_eq!(searching_flags(&pump), vec![true]);

                // The startup search ends having found nothing.
                for _ in 0..3 {
                    assert!(gate.answer(None));
                    wait_for_parked(&gate).await;
                }
                assert!(gate.answer(None));
                wait_for_search_end(&pump).await;
                assert_eq!(searching_flags(&pump), vec![true, false]);
                assert_eq!(gate.parked(), 0);

                // "Find now": the reply comes first, then the search.
                let reply = tokio::time::timeout(
                    Duration::from_secs(1),
                    pump.call(Command::DiscoverRelays),
                )
                .await
                .expect("find now waited for its own search")
                .unwrap();
                assert!(
                    matches!(&reply, Reply::RelayPanel(rows) if rows.is_empty()),
                    "{reply:?}"
                );
                assert_eq!(gate.parked(), 1, "the search started behind the reply");
                assert_eq!(searching_flags(&pump), vec![true, false, true]);

                // And it ends the way the startup one did.
                for _ in 0..3 {
                    assert!(gate.answer(None));
                    wait_for_parked(&gate).await;
                }
                assert!(gate.answer(None));
                wait_for_search_end_with(&pump, 2).await;
                assert_eq!(searching_flags(&pump), vec![true, false, true, false]);
            })
            .await;
    }
}
