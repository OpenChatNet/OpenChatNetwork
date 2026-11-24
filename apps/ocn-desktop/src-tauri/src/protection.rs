//! Window content protection ("anti-screenshot", V1.1-A §5.2): one shared
//! switch behind a trait so the pump and the tests agree on it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use tauri::Manager;

pub trait ContentProtection: Send + Sync {
    /// `Err` carries a code-like reason only.
    fn set(&self, enabled: bool) -> Result<(), &'static str>;
}

/// Tauri 2.12.7 reports success on platforms whose webview ignores the
/// flag, so support is decided here and never inferred from the call.
pub fn platform_supported() -> bool {
    cfg!(any(target_os = "macos", windows))
}

/// The real switch, used by the pump once it owns the session; unused
/// until then.
#[allow(dead_code)]
pub struct WindowProtection {
    pub app: tauri::AppHandle,
}

impl ContentProtection for WindowProtection {
    fn set(&self, enabled: bool) -> Result<(), &'static str> {
        if !platform_supported() {
            return Err("unsupported_platform");
        }
        // `set_content_protected` is synchronous (it dispatches to the UI
        // thread and waits), so the pump can call it inline.
        let Some(window) = self.app.get_webview_window("main") else {
            return Err("main_window_missing");
        };
        window
            .set_content_protected(enabled)
            .map_err(|_| "set_content_protected_failed")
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
    fn support_is_decided_by_the_platform_not_by_the_call_result() {
        // §5.2: Tauri reports success where the webview ignores the flag.
        assert_eq!(
            platform_supported(),
            cfg!(any(target_os = "macos", windows)),
            "the supported set is tauri 2.12.7's macOS + Windows"
        );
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
