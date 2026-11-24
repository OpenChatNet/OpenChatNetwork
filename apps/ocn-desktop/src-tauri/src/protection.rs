//! Window content protection ("anti-screenshot", V1.1-A §5.2): one shared
//! switch behind a trait so the pump and the tests agree on it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use tauri::Manager;

pub trait ContentProtection: Send + Sync {
    /// `Err` carries a code-like reason only.
    fn set(&self, enabled: bool) -> Result<(), &'static str>;
}

/// macOS only (spec A2 "macOS first, the rest fail closed", §5.2): tauri
/// reports success even where the webview ignores the flag, and on Windows
/// tao discards the result of `SetWindowDisplayAffinity`, so any other
/// platform stays fail-closed until verified on real hardware.
pub fn platform_supported() -> bool {
    cfg!(target_os = "macos")
}

/// The real switch, used by the pump once it owns the session; unused
/// until then.
#[allow(dead_code)]
pub struct WindowProtection {
    pub app: tauri::AppHandle,
}

impl ContentProtection for WindowProtection {
    fn set(&self, enabled: bool) -> Result<(), &'static str> {
        ensure_supported()?;
        // `set_content_protected` posts to the main thread and returns once
        // the event loop has accepted the request; it does not wait for the
        // window to change and cannot report a rejected OS call. `Ok`
        // therefore means "requested", which is sound only because the
        // supported set is macOS, where the tao call cannot fail.
        let Some(window) = self.app.get_webview_window("main") else {
            return Err("main_window_missing");
        };
        window
            .set_content_protected(enabled)
            .map_err(|_| "set_content_protected_failed")
    }
}

/// Fail closed before a window is touched, so the switch can never report
/// protection it did not at least request.
// Called only from `set`, which is itself unused until the pump adopts
// this module (and, on macOS, from the test pinned to non-macOS builds).
#[allow(dead_code)]
fn ensure_supported() -> Result<(), &'static str> {
    if platform_supported() {
        Ok(())
    } else {
        Err("unsupported_platform")
    }
}

/// Test switch that can be told to refuse.
#[cfg(test)]
#[derive(Default)]
pub struct FakeProtection {
    pub enabled: AtomicBool,
    pub refuse_enable: bool,
    pub calls: Mutex<Vec<bool>>,
}

#[cfg(test)]
impl ContentProtection for FakeProtection {
    fn set(&self, enabled: bool) -> Result<(), &'static str> {
        self.calls.lock().unwrap().push(enabled);
        if enabled && self.refuse_enable {
            return Err("refused");
        }
        self.enabled.store(enabled, Ordering::SeqCst);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_supported_set_is_macos_only_and_the_rest_fail_closed() {
        assert_eq!(
            platform_supported(),
            cfg!(target_os = "macos"),
            "Windows is excluded (fail closed) until the discarded \
             SetWindowDisplayAffinity result is verified on real hardware; \
             tauri's Ok elsewhere proves nothing (§5.2)"
        );
        // Outside the supported set the switch refuses before any window is
        // touched, so `WindowProtection::set(true)` can never report
        // protection it did not at least request. The gate is asserted
        // directly because an `AppHandle` cannot be built in a unit test;
        // `set` calls nothing else before it.
        #[cfg(not(target_os = "macos"))]
        assert_eq!(ensure_supported(), Err("unsupported_platform"));
    }

    #[test]
    fn a_refusing_switch_fails_to_enable_but_always_allows_disabling() {
        let protection = FakeProtection { refuse_enable: true, ..Default::default() };
        assert_eq!(protection.set(true).unwrap_err(), "refused");
        assert!(!protection.enabled.load(Ordering::SeqCst));
        assert_eq!(protection.set(false), Ok(()), "off is idempotent glue");

        let protection = FakeProtection::default();
        protection.set(true).unwrap();
        assert!(protection.enabled.load(Ordering::SeqCst));
        protection.set(false).unwrap();
        protection.set(false).unwrap();
        assert_eq!(protection.calls.lock().unwrap().as_slice(), &[true, false, false]);
    }
}
