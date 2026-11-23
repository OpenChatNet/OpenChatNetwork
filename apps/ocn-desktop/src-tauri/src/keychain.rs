//! Mnemonic storage in the OS credential store (macOS Keychain /
//! Windows Credential Manager / Linux secret service).

/// Keychain failures the UI can distinguish: a locked store (retry after
/// unlock), a missing entry (first run), and platform I/O trouble.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeychainError {
    /// The platform credential store is locked or access was denied.
    Locked,
    /// No entry exists under the service/user pair.
    NotFound,
    /// Platform failure with detail text.
    Io(String),
}

impl std::fmt::Display for KeychainError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KeychainError::Locked => write!(f, "credential store is locked"),
            KeychainError::NotFound => write!(f, "no stored entry"),
            KeychainError::Io(detail) => write!(f, "keychain io: {detail}"),
        }
    }
}

impl std::error::Error for KeychainError {}

pub trait Keychain {
    fn store(&self, phrase: &str) -> Result<(), KeychainError>;
    fn load(&self) -> Result<Option<String>, KeychainError>;
}

const SERVICE: &str = "network.ocn.desktop";
const USER: &str = "mnemonic";

#[cfg(not(target_os = "macos"))]
fn from_keyring(err: keyring::Error) -> KeychainError {
    match err {
        keyring::Error::NoEntry => KeychainError::NotFound,
        // keyring 3 documents NoStorageAccess as "credential store could
        // not be accessed... might be locked" — the retry-after-unlock case.
        keyring::Error::NoStorageAccess(_) => KeychainError::Locked,
        other => KeychainError::Io(other.to_string()),
    }
}

/// Production keychain: one entry under (network.ocn.desktop, mnemonic).
#[derive(Debug, Clone, Copy, Default)]
pub struct OsKeychain;

// macOS: keyring 3.6.3 resolves its keychain via SecPreferencesDomain,
// which lands in the iCloud sync proxy on some machines — set_password
// reports success there while every subsequent attribute search misses
// (acceptance 2026-11-23: "no stored phrase" right after create). We
// therefore talk to security-framework directly against the login
// keychain FILE, bypassing the domain default entirely.
#[cfg(target_os = "macos")]
mod os {
    use super::{KeychainError, SERVICE, USER};
    use security_framework::base::Error as SfError;
    use security_framework::os::macos::keychain::SecKeychain;
    use security_framework::os::macos::passwords::find_generic_password;

    /// Map a security-framework status code to a KeychainError.
    pub(super) fn sf_error(err: SfError) -> KeychainError {
        match err.code() {
            // errSecItemNotFound: absent entry, first run.
            -25300 => KeychainError::NotFound,
            // errSecAuthFailed / errSecInteractionNotAllowed: locked or
            // prompting denied — retry-after-unlock semantics.
            -25224 | -25208 => KeychainError::Locked,
            code => KeychainError::Io(format!("security-framework status {code}")),
        }
    }

    /// Open the user's login keychain by explicit path. The domain
    /// default (what keyring uses) is exactly what we must NOT use.
    pub(super) fn login_keychain() -> Result<SecKeychain, KeychainError> {
        let home = std::env::var_os("HOME").map(std::path::PathBuf::from).ok_or_else(|| {
            KeychainError::Io("HOME is not set; cannot locate the login keychain".into())
        })?;
        SecKeychain::open(home.join("Library/Keychains/login.keychain-db"))
            .map_err(sf_error)
    }

    pub(super) fn store(phrase: &str) -> Result<(), KeychainError> {
        login_keychain()?
            .set_generic_password(SERVICE, USER, phrase.as_bytes())
            .map_err(sf_error)
    }

    pub(super) fn load() -> Result<Option<String>, KeychainError> {
        let kc = login_keychain()?;
        match find_generic_password(Some(&[kc]), SERVICE, USER) {
            Ok((bytes, _item)) => String::from_utf8(bytes.to_vec())
                .map(Some)
                .map_err(|e| KeychainError::Io(e.to_string())),
            Err(e) => match sf_error(e) {
                // No entry yet = first run, not an error.
                KeychainError::NotFound => Ok(None),
                other => Err(other),
            },
        }
    }

    /// Remove the entry (test cleanup today; the natural seam for a
    /// future in-app identity reset, so kept un-gated).
    #[allow(dead_code)]
    pub(super) fn delete_entry() -> Result<(), KeychainError> {
        let kc = login_keychain()?;
        match find_generic_password(Some(&[kc]), SERVICE, USER) {
            Ok((_bytes, item)) => {
                item.delete();
                Ok(())
            }
            Err(e) => match sf_error(e) {
                KeychainError::NotFound => Ok(()),
                other => Err(other),
            },
        }
    }
}

#[cfg(target_os = "macos")]
impl Keychain for OsKeychain {
    fn store(&self, phrase: &str) -> Result<(), KeychainError> {
        os::store(phrase)
    }

    fn load(&self) -> Result<Option<String>, KeychainError> {
        os::load()
    }
}

/// Test-only cleanup seam (implemented with the macOS login-keychain path).
#[cfg(target_os = "macos")]
#[cfg(test)]
fn delete_os_entry() -> Result<(), KeychainError> {
    os::delete_entry()
}

// Non-macOS platforms keep keyring (untested on this acceptance machine).
#[cfg(not(target_os = "macos"))]
impl Keychain for OsKeychain {
    fn store(&self, phrase: &str) -> Result<(), KeychainError> {
        let entry = keyring::Entry::new(SERVICE, USER).map_err(from_keyring)?;
        entry.set_password(phrase).map_err(from_keyring)
    }

    fn load(&self) -> Result<Option<String>, KeychainError> {
        let entry = keyring::Entry::new(SERVICE, USER).map_err(from_keyring)?;
        match entry.get_password() {
            Ok(phrase) => Ok(Some(phrase)),
            Err(e) => match from_keyring(e) {
                // No entry yet = first run, not an error.
                KeychainError::NotFound => Ok(None),
                other => Err(other),
            },
        }
    }
}

/// In-memory fake for tests (never touches the real OS keychain).
#[cfg(test)]
#[derive(Default)]
pub struct InMemKeychain(std::sync::Mutex<Option<String>>);

#[cfg(test)]
impl Keychain for InMemKeychain {
    fn store(&self, phrase: &str) -> Result<(), KeychainError> {
        let mut slot = self
            .0
            .lock()
            .map_err(|_| KeychainError::Io("in-mem lock poisoned".into()))?;
        *slot = Some(phrase.to_string());
        Ok(())
    }

    fn load(&self) -> Result<Option<String>, KeychainError> {
        let slot = self
            .0
            .lock()
            .map_err(|_| KeychainError::Io("in-mem lock poisoned".into()))?;
        Ok(slot.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keychain_roundtrip_and_overwrite() {
        let kc = InMemKeychain::default();
        // Standard BIP-39 24-word all-abandon test vector.
        kc.store(
            "abandon abandon abandon abandon abandon abandon abandon abandon \
             abandon abandon abandon abandon abandon abandon abandon abandon \
             abandon abandon abandon abandon abandon abandon abandon art",
        )
        .unwrap();
        assert_eq!(kc.load().unwrap().unwrap().split_whitespace().count(), 24);
        kc.store("word ".repeat(24).trim()).unwrap();
        assert_eq!(kc.load().unwrap().unwrap().split_whitespace().count(), 24);
    }

    #[test]
    fn keychain_locked_returns_error_not_panic() {
        struct DeniedKeychain;
        impl Keychain for DeniedKeychain {
            fn store(&self, _: &str) -> Result<(), KeychainError> {
                Err(KeychainError::Locked)
            }
            fn load(&self) -> Result<Option<String>, KeychainError> {
                Err(KeychainError::Locked)
            }
        }
        assert!(matches!(DeniedKeychain.load(), Err(KeychainError::Locked)));
    }

    #[test]
    fn in_mem_keychain_load_before_store_is_none() {
        let kc = InMemKeychain::default();
        assert!(kc.load().unwrap().is_none());
    }

    // Regression (acceptance 2026-11-23): keyring 3.6.3's macOS backend
    // resolves its keychain through SecPreferencesDomain, which on this
    // machine points at the iCloud sync proxy — set_password returns Ok
    // but every subsequent attribute search misses, so load() answered
    // Ok(None) right after a successful store() and create_identity died
    // with "no stored phrase". The macOS impl now opens login.keychain-db
    // by explicit path; this test pins the round-trip against the real
    // keychain (it writes and deletes one entry).
    #[test]
    #[cfg(target_os = "macos")]
    #[ignore = "touches the real login keychain; run explicitly during acceptance"]
    fn os_keychain_store_then_load_roundtrips_on_this_machine() {
        let phrase = "abandon abandon abandon abandon abandon abandon \
                      abandon abandon abandon abandon abandon abandon \
                      abandon abandon abandon abandon abandon abandon \
                      abandon abandon abandon abandon abandon art";
        let kc = OsKeychain;
        kc.store(phrase).unwrap();
        assert_eq!(kc.load().unwrap().as_deref(), Some(phrase));
        // Cleanup so the test is repeatable and leaves no test entry.
        assert!(delete_os_entry().is_ok(), "cleanup must succeed");
        assert!(kc.load().unwrap().is_none(), "entry must be gone after cleanup");
    }
}
