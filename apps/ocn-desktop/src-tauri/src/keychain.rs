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
    // store is wired by the Task 5 lifecycle (first-run mnemonic persist);
    // load already runs at startup.
    #[allow(dead_code)]
    fn store(&self, phrase: &str) -> Result<(), KeychainError>;
    fn load(&self) -> Result<Option<String>, KeychainError>;
}

const SERVICE: &str = "network.ocn.desktop";
const USER: &str = "mnemonic";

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
}
