//! Lock state machine and the two clocks it is judged on (V1.1-A §4).
//! Pure logic: no I/O, no async. The pump owns the one live instance.

use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime};

/// One reading of both clocks. The monotonic clock stops while a Mac
/// sleeps; the wall clock does not. Deadlines are judged on whichever
/// advanced more (§4.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Now {
    pub mono_ms: u128,
    pub wall: SystemTime,
}

pub trait Clock: Send + Sync {
    fn now(&self) -> Now;
}

// Wired up by the pump task that adopts this module; unused until then.
#[allow(dead_code)]
static PROCESS_START: OnceLock<Instant> = OnceLock::new();

/// The real clock, used by the pump once it owns the lock state.
#[allow(dead_code)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Now {
        Now {
            mono_ms: PROCESS_START.get_or_init(Instant::now).elapsed().as_millis(),
            wall: SystemTime::now(),
        }
    }
}

/// Milliseconds since `since` on whichever clock advanced more. A wall
/// clock that moved backwards counts as zero on that clock.
pub fn elapsed_ms(now: Now, since: Now) -> u64 {
    let mono = now.mono_ms.saturating_sub(since.mono_ms);
    let wall = now
        .wall
        .duration_since(since.wall)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    mono.max(wall) as u64
}

/// A start time plus how long it may run, judged on both clocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    at: Now,
    limit_ms: u64,
}

impl Window {
    pub fn starting(at: Now, limit: Duration) -> Self {
        Self { at, limit_ms: limit.as_millis() as u64 }
    }

    pub fn reached(&self, now: Now) -> bool {
        elapsed_ms(now, self.at) >= self.limit_ms
    }

    /// Time left before `reached`; zero once it has passed.
    pub fn remaining(&self, now: Now) -> Duration {
        Duration::from_millis(self.limit_ms.saturating_sub(elapsed_ms(now, self.at)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleLock {
    Off,
    Minutes(u64),
}

impl IdleLock {
    /// The only three values `settings.json` may hold (§8.1).
    pub fn from_minutes(minutes: u8) -> Self {
        match minutes {
            5 => Self::Minutes(5),
            15 => Self::Minutes(15),
            _ => Self::Off,
        }
    }

    pub fn minutes(self) -> u8 {
        match self {
            Self::Off => 0,
            Self::Minutes(m) => m as u8,
        }
    }

    fn limit(self) -> Duration {
        match self {
            Self::Off => Duration::ZERO,
            Self::Minutes(m) => Duration::from_secs(m * 60),
        }
    }
}

/// Wrong spot-check answers in a row after which each check needs a fresh
/// authentication (§7.4).
pub const SPOT_FAILURES_BEFORE_AUTH: u32 = 3;

/// The one lock state, owned by the pump (§4.1).
pub struct LockState {
    idle: IdleLock,
    locked: bool,
    activity: Option<Window>,
    spot_failures: u32,
}

impl LockState {
    /// A pump that starts with the app lock on starts locked (§4.1), and
    /// no idle window runs while locked; with the lock off there is no
    /// idle deadline at all. Either way the first window starts at the
    /// unlock (or `set_idle_lock`), never here.
    pub fn new(idle: IdleLock, _now: Now) -> Self {
        let locked = idle != IdleLock::Off;
        Self { idle, locked, activity: None, spot_failures: 0 }
    }

    pub fn is_locked(&self) -> bool {
        self.locked
    }

    pub fn idle_lock(&self) -> IdleLock {
        self.idle
    }

    /// The running idle window, `None` when it cannot expire.
    pub fn idle_window(&self) -> Option<Window> {
        self.activity
    }

    /// Refreshes the activity time; ignored while locked (§4.3).
    pub fn touch(&mut self, now: Now) {
        if let Some(window) = self.activity.as_mut() {
            *window = Window::starting(now, self.idle.limit());
        }
    }

    pub fn idle_expired(&self, now: Now) -> bool {
        self.activity.is_some_and(|w| w.reached(now))
    }

    /// Locks; `true` when the state changed.
    pub fn lock(&mut self) -> bool {
        if self.locked {
            return false;
        }
        self.locked = true;
        self.activity = None;
        true
    }

    /// Unlocks; `true` when the state changed. Activity and the spot-check
    /// counter both restart (§4.3). With the lock off there is no idle
    /// deadline, so unlocking into that setting starts no window.
    pub fn unlock(&mut self, now: Now) -> bool {
        if !self.locked {
            return false;
        }
        self.locked = false;
        self.activity = (self.idle != IdleLock::Off)
            .then(|| Window::starting(now, self.idle.limit()));
        self.spot_failures = 0;
        true
    }

    /// Applies a new idle limit. The caller has just authenticated, so the
    /// lock state itself is kept as it is (§8.3).
    pub fn set_idle_lock(&mut self, idle: IdleLock, now: Now) {
        self.idle = idle;
        self.activity = (!self.locked && idle != IdleLock::Off)
            .then(|| Window::starting(now, idle.limit()));
    }

    pub fn register_spot_failure(&mut self) {
        self.spot_failures = self.spot_failures.saturating_add(1);
    }

    pub fn reset_spot_failures(&mut self) {
        self.spot_failures = 0;
    }

    pub fn spot_check_needs_auth(&self) -> bool {
        self.spot_failures >= SPOT_FAILURES_BEFORE_AUTH
    }
}

/// Test clock: starts at zero on both clocks and moves only when told.
#[cfg(test)]
use std::sync::{Arc, Mutex};

#[cfg(test)]
#[derive(Clone)]
pub struct FakeClock(Arc<Mutex<Now>>);

#[cfg(test)]
impl FakeClock {
    pub fn start() -> Self {
        Self(Arc::new(Mutex::new(Now { mono_ms: 0, wall: SystemTime::UNIX_EPOCH })))
    }

    pub fn advance(&self, ms: u128) {
        let mut now = self.0.lock().unwrap();
        now.mono_ms += ms;
        now.wall += Duration::from_millis(ms as u64);
    }

    /// The lid closed: the wall clock moved, the monotonic one barely did.
    pub fn advance_wall_only(&self, ms: u128) {
        self.0.lock().unwrap().wall += Duration::from_millis(ms as u64);
    }
}

#[cfg(test)]
impl Clock for FakeClock {
    fn now(&self) -> Now {
        *self.0.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: u128 = 60_000;

    #[test]
    fn starts_locked_only_when_the_lock_is_on() {
        let clock = FakeClock::start();
        assert!(!LockState::new(IdleLock::Off, clock.now()).is_locked());
        // §4.1: with the lock on, the pump starts locked.
        assert!(LockState::new(IdleLock::Minutes(5), clock.now()).is_locked());
        assert_eq!(IdleLock::from_minutes(15).minutes(), 15);
        assert_eq!(IdleLock::from_minutes(7), IdleLock::Off, "only 0/5/15 are settings");
    }

    #[test]
    fn touches_move_the_idle_deadline_and_are_ignored_while_locked() {
        let clock = FakeClock::start();
        let mut state = LockState::new(IdleLock::Minutes(5), clock.now());
        // §4.1: with the lock on the pump starts locked; the user unlocks
        // before any idle window can run.
        assert!(state.unlock(clock.now()));
        clock.advance(4 * MINUTE);
        state.touch(clock.now());
        clock.advance(2 * MINUTE);
        assert!(!state.idle_expired(clock.now()), "the touch restarted the window");

        state.lock();
        state.touch(clock.now());
        assert!(state.is_locked(), "a touch never unlocks");
        assert_eq!(state.idle_window(), None, "no idle deadline runs while locked");
    }

    #[test]
    fn idle_locks_when_either_clock_passes_the_limit() {
        // Monotonic only (normal passage of time).
        let clock = FakeClock::start();
        let mut state = LockState::new(IdleLock::Minutes(5), clock.now());
        assert!(state.unlock(clock.now()));
        clock.advance(5 * MINUTE);
        assert!(state.idle_expired(clock.now()));

        // Wall clock only: a laptop slept through the night (§4.4).
        let clock = FakeClock::start();
        let mut state = LockState::new(IdleLock::Minutes(5), clock.now());
        assert!(state.unlock(clock.now()));
        clock.advance_wall_only(9 * 60 * MINUTE);
        assert!(state.idle_expired(clock.now()));

        // The lock being off means no idle deadline at all.
        let clock = FakeClock::start();
        let state = LockState::new(IdleLock::Off, clock.now());
        clock.advance(24 * 60 * MINUTE);
        assert!(!state.idle_expired(clock.now()));
    }

    #[test]
    fn unlock_restarts_activity_and_the_spot_check_counter() {
        let clock = FakeClock::start();
        let mut state = LockState::new(IdleLock::Minutes(15), clock.now());
        assert!(state.unlock(clock.now()));
        state.register_spot_failure();
        assert!(state.lock());
        assert!(!state.lock(), "already locked: no change");

        assert!(state.unlock(clock.now()));
        assert!(!state.unlock(clock.now()), "already unlocked: no change");
        assert!(!state.spot_check_needs_auth(), "a fresh session counts from zero");
        clock.advance(14 * MINUTE);
        assert!(!state.idle_expired(clock.now()), "activity restarts at unlock time");
    }

    #[test]
    fn changing_the_idle_limit_keeps_the_current_state() {
        let clock = FakeClock::start();
        let mut state = LockState::new(IdleLock::Off, clock.now());
        state.set_idle_lock(IdleLock::Minutes(5), clock.now());
        assert!(!state.is_locked(), "the user just authenticated to turn it on");
        assert_eq!(state.idle_lock(), IdleLock::Minutes(5));
        clock.advance(3 * MINUTE);
        state.set_idle_lock(IdleLock::Minutes(15), clock.now());
        clock.advance(10 * MINUTE);
        assert!(!state.idle_expired(clock.now()), "the new limit counts from the change");

        // Dropping the setting while unlocked removes the deadline entirely.
        state.set_idle_lock(IdleLock::Off, clock.now());
        assert_eq!(state.idle_window(), None);
        clock.advance(24 * 60 * MINUTE);
        assert!(!state.idle_expired(clock.now()));
        assert!(!state.is_locked());

        state.lock();
        state.set_idle_lock(IdleLock::Off, clock.now());
        assert!(state.is_locked(), "turning the lock off never unlocks by itself");
        assert_eq!(state.idle_window(), None);

        // Unlocking a session whose setting is off starts no deadline:
        // the user authenticates and stays unlocked (§4.1).
        assert!(state.unlock(clock.now()));
        assert_eq!(state.idle_window(), None);
        clock.advance(24 * 60 * MINUTE);
        assert!(!state.idle_expired(clock.now()));
        assert!(!state.is_locked());
    }

    #[test]
    fn spot_check_demands_auth_after_three_consecutive_failures() {
        let clock = FakeClock::start();
        let mut state = LockState::new(IdleLock::Off, clock.now());
        for _ in 0..2 {
            state.register_spot_failure();
            assert!(!state.spot_check_needs_auth());
        }
        state.register_spot_failure();
        assert!(state.spot_check_needs_auth());
        state.reset_spot_failures();
        assert!(!state.spot_check_needs_auth(), "one correct answer restarts the count");
    }

    #[test]
    fn a_backwards_wall_clock_counts_as_zero() {
        let base = Now { mono_ms: 0, wall: SystemTime::UNIX_EPOCH };
        // Only the wall clock moved (backwards): it contributes nothing.
        let moved_back =
            Now { mono_ms: 0, wall: SystemTime::UNIX_EPOCH - Duration::from_secs(3600) };
        assert_eq!(elapsed_ms(moved_back, base), 0);
        // The monotonic clock keeps counting while the wall clock lags.
        let mono_advanced =
            Now { mono_ms: 5_000, wall: SystemTime::UNIX_EPOCH - Duration::from_secs(3600) };
        assert_eq!(elapsed_ms(mono_advanced, base), 5_000);
    }

    #[test]
    fn window_remaining_saturates_at_zero() {
        let clock = FakeClock::start();
        let window = Window::starting(clock.now(), Duration::from_secs(60));
        clock.advance(20_000);
        assert_eq!(window.remaining(clock.now()), Duration::from_secs(40));
        assert!(!window.reached(clock.now()));
        clock.advance(60_000);
        assert!(window.reached(clock.now()));
        assert_eq!(window.remaining(clock.now()), Duration::ZERO);
    }
}
