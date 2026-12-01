//! User-presence authentication (V1.1-A §3): one trait, one re-entrancy
//! gate, and the only place a `Grant` is minted.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::task::spawn_blocking;

use crate::protocol::CommandError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    Available,
    /// This platform has no implementation yet (§3.3).
    Unsupported,
    /// The Mac has no login password, so nothing can be evaluated.
    NoPasscode,
    /// Too many failed attempts; clears by itself after a while.
    LockedOut,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthOutcome {
    Granted,
    Cancelled,
    Failed,
}

pub trait UserPresence: Send + Sync {
    /// Non-blocking; may be called on the pump thread (§3.1).
    fn availability(&self) -> Availability;
    /// Blocks until the user answers, cancels, or the system fails.
    /// Worker threads only.
    fn authenticate(&self, reason: &str) -> AuthOutcome;
}

/// Proof that a system authentication just succeeded (§4.2). It moves
/// into one pump command and cannot be cloned, logged, stored, or built
/// from JSON.
pub struct Grant {
    _private: (),
}

/// The one mint (§4.2), private to this module: in a production build a
/// grant can only leave through `AuthPorts::authorize`.
fn mint(outcome: AuthOutcome) -> Result<Grant, CommandError> {
    match outcome {
        AuthOutcome::Granted => Ok(Grant { _private: () }),
        AuthOutcome::Cancelled => {
            Err(CommandError::new("auth_cancelled", "authentication was cancelled"))
        }
        AuthOutcome::Failed => {
            Err(CommandError::new("auth_failed", "system authentication failed"))
        }
    }
}

/// Test seam, compiled only into test builds: other modules' tests mint
/// a grant without opening a prompt.
#[cfg(test)]
pub(crate) fn finish(outcome: AuthOutcome) -> Result<Grant, CommandError> {
    mint(outcome)
}

pub fn check_available(availability: Availability) -> Result<(), CommandError> {
    match availability {
        Availability::Available => Ok(()),
        Availability::Unsupported => Err(CommandError::new(
            "auth_unsupported",
            "authentication is not supported on this platform",
        )),
        _ => Err(CommandError::new(
            "auth_unavailable",
            "authentication is unavailable on this device",
        )),
    }
}

/// One authentication prompt at a time, shared by every caller (§3.5).
#[derive(Default)]
pub struct AuthGate {
    busy: AtomicBool,
}

impl AuthGate {
    fn enter(&self) -> bool {
        !self.busy.swap(true, Ordering::SeqCst)
    }

    fn leave(&self) {
        self.busy.store(false, Ordering::SeqCst);
    }
}

/// Holds the gate for one `authorize` call and releases it when dropped,
/// so a future cancelled while its prompt is open cannot wedge the app.
struct HeldGate<'a> {
    gate: &'a AuthGate,
}

impl Drop for HeldGate<'_> {
    fn drop(&mut self) {
        self.gate.leave();
    }
}

/// What the command layer holds: the platform presence plus the gate.
#[derive(Clone)]
pub struct AuthPorts {
    presence: Arc<dyn UserPresence>,
    gate: Arc<AuthGate>,
}

impl AuthPorts {
    pub fn new(presence: Arc<dyn UserPresence>) -> Self {
        Self { presence, gate: Arc::new(AuthGate::default()) }
    }

    pub fn availability(&self) -> Availability {
        self.presence.availability()
    }

    /// The fixed order of every sensitive command (§4.2): availability →
    /// gate → system authentication on a worker thread → grant → `send`.
    /// `send` runs only after a granted authentication, so a cancel or a
    /// failure puts nothing into the pump.
    pub async fn authorize<T, F, Fut>(&self, reason: &str, send: F) -> Result<T, CommandError>
    where
        F: FnOnce(Grant) -> Fut,
        Fut: Future<Output = Result<T, CommandError>>,
    {
        check_available(self.availability())?;
        if !self.gate.enter() {
            return Err(CommandError::new(
                "auth_busy",
                "an authentication prompt is already open",
            ));
        }
        // From here on every exit, including a drop at the wait below,
        // releases the gate.
        let held = HeldGate { gate: &self.gate };
        let presence = Arc::clone(&self.presence);
        let reason = reason.to_string();
        // A prompt worker that panics comes back as a JoinError: a failed
        // authentication, and the gate is still released by `held`.
        let outcome = spawn_blocking(move || presence.authenticate(&reason))
            .await
            .unwrap_or(AuthOutcome::Failed);
        let grant = mint(outcome)?;
        // The prompt is over; `send` must not run with the gate held.
        drop(held);
        send(grant).await
    }
}

/// The platform presence: LocalAuthentication on macOS, unsupported elsewhere.
pub fn system() -> Arc<dyn UserPresence> {
    Arc::new(platform::OsPresence)
}

#[cfg(target_os = "macos")]
mod platform {
    use super::{AuthOutcome, Availability, UserPresence};
    use std::sync::mpsc;
    use std::time::Duration;

    use block2::RcBlock;
    use objc2::runtime::Bool;
    use objc2_foundation::{NSError, NSString};
    // The C enum is `LAErrorCode`; the binding names the type `LAError`
    // and hangs its constants off it as associated consts.
    use objc2_local_authentication::{LAContext, LAError, LAPolicy};

    /// Never waits forever on the system dialog. Long enough that a user
    /// who walks away mid-prompt can still come back and answer it; the
    /// dialog stays usable and a password typed after the timeout is
    /// ignored (the worker has already reported a failure).
    const PROMPT_TIMEOUT: Duration = Duration::from_secs(30 * 60);

    pub struct OsPresence;

    /// `LAError` code → availability (§3.2).
    fn availability_for(code: isize) -> Availability {
        match code {
            code if code == LAError::PasscodeNotSet.0 => Availability::NoPasscode,
            code if code == LAError::BiometryLockout.0 => Availability::LockedOut,
            _ => Availability::Unknown,
        }
    }

    /// `evaluatePolicy` raises `NSInvalidArgumentException` on an empty
    /// reason, which aborts the worker thread; a blank reason must never
    /// reach it.
    fn reason_accepted(reason: &str) -> bool {
        !reason.trim().is_empty()
    }

    /// Only the user's own cancels are `Cancelled`; a wrong password, a
    /// lockout, or system trouble is `Failed` (§3.5).
    fn outcome_for(success: bool, code: isize) -> AuthOutcome {
        if success {
            return AuthOutcome::Granted;
        }
        match code {
            code if code == LAError::UserCancel.0 => AuthOutcome::Cancelled,
            code if code == LAError::SystemCancel.0 => AuthOutcome::Cancelled,
            code if code == LAError::AppCancel.0 => AuthOutcome::Cancelled,
            _ => AuthOutcome::Failed,
        }
    }

    impl UserPresence for OsPresence {
        fn availability(&self) -> Availability {
            // SAFETY: plain LAContext construction; canEvaluatePolicy has
            // no side effects and shows no UI.
            let ctx = unsafe { LAContext::new() };
            match unsafe { ctx.canEvaluatePolicy_error(LAPolicy::DeviceOwnerAuthentication) } {
                Ok(()) => Availability::Available,
                Err(err) => availability_for(err.code()),
            }
        }

        fn authenticate(&self, reason: &str) -> AuthOutcome {
            // Fail closed before touching LAContext (see `reason_accepted`).
            if !reason_accepted(reason) {
                return AuthOutcome::Failed;
            }
            // SAFETY: plain LAContext construction.
            let ctx = unsafe { LAContext::new() };
            let (tx, rx) = mpsc::channel::<(bool, isize)>();
            let reason = NSString::from_str(reason);
            // SAFETY: the block captures only a std Sender and sends owned
            // data; the framework passes a valid NSError or null, valid for
            // the duration of the callback. `ctx` outlives the wait below.
            let block = RcBlock::new(move |success: Bool, error: *mut NSError| {
                let code = if error.is_null() {
                    0
                } else {
                    unsafe { &*error }.code()
                };
                let _ = tx.send((success.as_bool(), code));
            });
            unsafe {
                ctx.evaluatePolicy_localizedReason_reply(
                    LAPolicy::DeviceOwnerAuthentication,
                    &reason,
                    &block,
                )
            };
            // The reply arrives on a private queue; this thread is a
            // blocking worker, so waiting here is the point.
            match rx.recv_timeout(PROMPT_TIMEOUT) {
                Ok((success, code)) => outcome_for(success, code),
                Err(_) => AuthOutcome::Failed,
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn only_user_and_system_cancels_are_cancellations() {
            assert_eq!(outcome_for(true, 0), AuthOutcome::Granted);
            for code in [LAError::UserCancel, LAError::SystemCancel, LAError::AppCancel] {
                assert_eq!(outcome_for(false, code.0), AuthOutcome::Cancelled);
            }
            for code in [LAError::AuthenticationFailed, LAError::PasscodeNotSet, LAError::BiometryLockout] {
                assert_eq!(outcome_for(false, code.0), AuthOutcome::Failed);
            }
        }

        #[test]
        fn missing_passcode_and_lockout_are_named() {
            assert_eq!(availability_for(LAError::PasscodeNotSet.0), Availability::NoPasscode);
            assert_eq!(availability_for(LAError::BiometryLockout.0), Availability::LockedOut);
            assert_eq!(availability_for(LAError::AuthenticationFailed.0), Availability::Unknown);
        }

        // `OsPresence::authenticate` itself is not called here: with the
        // guard broken that would raise an ObjC exception on a worker
        // thread, i.e. abort the test process rather than fail a test.
        #[test]
        fn only_a_non_blank_reason_reaches_the_system_prompt() {
            assert!(!reason_accepted(""));
            assert!(!reason_accepted(" \t\n"));
            assert!(reason_accepted("unlock"));
        }
    }
}

/// Windows (ruling 2026-12-01, Windows public beta): no system prompt.
/// Every request is granted on the spot. The phrase itself sits in
/// Credential Manager under the user's session; the lock still engages
/// on idle, but unlocking and revealing are a click. Windows Hello is
/// the planned replacement.
#[cfg(target_os = "windows")]
mod platform {
    use super::{AuthOutcome, Availability, UserPresence};

    pub struct OsPresence;

    impl UserPresence for OsPresence {
        fn availability(&self) -> Availability {
            Availability::Available
        }
        fn authenticate(&self, _: &str) -> AuthOutcome {
            AuthOutcome::Granted
        }
    }
}

/// Every other platform keeps §3.3: no implementation, and no path that
/// lets a request through.
#[cfg(not(any(target_os = "macos", target_os = "windows")))]
mod platform {
    use super::{AuthOutcome, Availability, UserPresence};

    pub struct OsPresence;

    impl UserPresence for OsPresence {
        fn availability(&self) -> Availability {
            Availability::Unsupported
        }
        fn authenticate(&self, _: &str) -> AuthOutcome {
            AuthOutcome::Failed
        }
    }
}

/// Scripted presence for tests.
#[cfg(test)]
pub enum Step {
    /// Answer immediately.
    Outcome(AuthOutcome),
    /// Signal `answered`, then block until `release` fires; grants.
    Block {
        release: std::sync::mpsc::Receiver<()>,
        answered: std::sync::mpsc::Sender<()>,
    },
}

#[cfg(test)]
pub struct FakePresence {
    availability: std::sync::Mutex<Availability>,
    steps: std::sync::Mutex<std::collections::VecDeque<Step>>,
    calls: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl FakePresence {
    pub fn available() -> Self {
        Self::with_availability(Availability::Available)
    }

    pub fn with_availability(availability: Availability) -> Self {
        Self {
            availability: std::sync::Mutex::new(availability),
            steps: std::sync::Mutex::new(Default::default()),
            calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub fn push(&self, step: Step) {
        self.steps.lock().unwrap().push_back(step);
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
impl UserPresence for FakePresence {
    fn availability(&self) -> Availability {
        *self.availability.lock().unwrap()
    }

    fn authenticate(&self, _: &str) -> AuthOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Step::Outcome(AuthOutcome::Granted));
        match step {
            Step::Outcome(outcome) => outcome,
            Step::Block { release, answered } => {
                let _ = answered.send(());
                let _ = release.recv();
                AuthOutcome::Granted
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn cancelled_or_failed_authentication_mints_no_grant() {
        assert!(finish(AuthOutcome::Granted).is_ok());
        // `.err()` rather than `unwrap_err()`: the latter needs `Grant` to
        // be Debug, and a grant stays free of every derive (§4.2).
        assert_eq!(finish(AuthOutcome::Cancelled).err().unwrap().code, "auth_cancelled");
        assert_eq!(finish(AuthOutcome::Failed).err().unwrap().code, "auth_failed");
    }

    #[test]
    fn unavailable_authentication_names_its_reason() {
        assert!(check_available(Availability::Available).is_ok());
        assert_eq!(
            check_available(Availability::Unsupported).unwrap_err().code,
            "auth_unsupported"
        );
        for availability in [Availability::NoPasscode, Availability::LockedOut, Availability::Unknown] {
            assert_eq!(
                check_available(availability).unwrap_err().code,
                "auth_unavailable"
            );
        }
    }

    // Multi-thread flavor: the test thread blocks on a std channel below,
    // which would starve the spawned first request on a current-thread
    // runtime and the prompt would never open.
    #[tokio::test(flavor = "multi_thread")]
    async fn second_request_while_a_prompt_is_open_is_busy() {
        let presence = Arc::new(FakePresence::available());
        let (release_tx, release_rx) = mpsc::channel();
        let (answered_tx, answered_rx) = mpsc::channel();
        presence.push(Step::Block { release: release_rx, answered: answered_tx });
        let auth = AuthPorts::new(presence.clone());

        let first = tokio::spawn({
            let auth = auth.clone();
            async move { auth.authorize("unlock", |_| async { Ok::<_, CommandError>(1) }).await }
        });
        answered_rx.recv_timeout(Duration::from_secs(10)).expect("the prompt opened");

        let second = auth.authorize("unlock", |_| async { Ok(2) }).await;
        assert_eq!(second.unwrap_err().code, "auth_busy");

        release_tx.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap(), 1);
        assert_eq!(presence.calls(), 1, "the second request never reached a prompt");
    }

    // Regression (review): a request dropped while its prompt was open
    // used to skip the gate release, so every later request answered
    // `auth_busy` until restart. Multi-thread flavor for the same reason
    // as above: the test thread blocks on a std channel.
    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_a_request_with_the_prompt_open_releases_the_gate() {
        let presence = Arc::new(FakePresence::available());
        let (release_tx, release_rx) = mpsc::channel();
        let (answered_tx, answered_rx) = mpsc::channel();
        presence.push(Step::Block { release: release_rx, answered: answered_tx });
        let auth = AuthPorts::new(presence.clone());

        let first = tokio::spawn({
            let auth = auth.clone();
            async move { auth.authorize("unlock", |_| async { Ok::<_, CommandError>(()) }).await }
        });
        answered_rx.recv_timeout(Duration::from_secs(10)).expect("the prompt opened");

        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        // The blocking worker cannot be aborted; let it finish. Its answer
        // goes to a future that no longer exists.
        release_tx.send(()).unwrap();

        let second = auth.authorize("unlock", |_| async { Ok(2) }).await;
        assert_eq!(second.unwrap(), 2, "not `auth_busy`: the drop released the gate");
        assert_eq!(presence.calls(), 2, "the next request reached a prompt");
    }

    #[tokio::test]
    async fn a_cancelled_prompt_never_reaches_the_pump() {
        let presence = Arc::new(FakePresence::available());
        presence.push(Step::Outcome(AuthOutcome::Cancelled));
        let auth = AuthPorts::new(presence);
        let reached = Arc::new(AtomicBool::new(false));

        let result = auth
            .authorize("view", {
                let reached = Arc::clone(&reached);
                move |_: Grant| {
                    let reached = Arc::clone(&reached);
                    async move {
                        reached.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                }
            })
            .await;

        assert_eq!(result.unwrap_err().code, "auth_cancelled");
        assert!(!reached.load(Ordering::SeqCst), "no grant, nothing sent");
    }

    #[tokio::test]
    async fn unavailable_authentication_never_opens_a_prompt() {
        let presence = Arc::new(FakePresence::with_availability(Availability::NoPasscode));
        let auth = AuthPorts::new(presence.clone());
        let result = auth.authorize("view", |_| async { Ok(()) }).await;
        assert_eq!(result.unwrap_err().code, "auth_unavailable");
        assert_eq!(presence.calls(), 0);
    }

    #[tokio::test]
    async fn the_gate_reopens_after_a_panicking_prompt() {
        struct Panicking;
        impl UserPresence for Panicking {
            fn availability(&self) -> Availability {
                Availability::Available
            }
            fn authenticate(&self, _: &str) -> AuthOutcome {
                panic!("the prompt crashed")
            }
        }
        let auth = AuthPorts::new(Arc::new(Panicking));
        assert_eq!(auth.authorize("x", |_| async { Ok(()) }).await.unwrap_err().code, "auth_failed");
        // Not `auth_busy`: a crashed prompt must not wedge the app shut.
        assert_eq!(auth.authorize("x", |_| async { Ok(()) }).await.unwrap_err().code, "auth_failed");
    }
}
