//! Device-local settings (V1.1-A §8): `settings.json` beside the store.
//! Plain text, owner-only, never holds the phrase. Not a security
//! boundary (§8.5): a damaged file simply means "lock off, not confirmed".

use std::fs;
use std::io::{self, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::lock::IdleLock;

pub const SETTINGS_FILE: &str = "settings.json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub idle_lock: IdleLock,
    /// User fingerprint (64 hex chars) whose backup was confirmed.
    pub backup_confirmed_for: Option<String>,
    /// The relays page's LAN discovery switch (docs/13 section 9.2). Off
    /// unless the user turned it on; the pump's automatic start is not
    /// stored here.
    pub lan_discovery: bool,
    /// The relays page's LAN direct file transfer switch (LAN direct
    /// transfer spec §8): off unless the user turned it on.
    pub lan_direct: bool,
}

impl Settings {
    pub const DEFAULT: Settings = Settings {
        idle_lock: IdleLock::Off,
        backup_confirmed_for: None,
        lan_discovery: false,
        lan_direct: false,
    };

    pub fn load(path: &Path) -> Settings {
        let text = match fs::read_to_string(path) {
            Ok(text) => text,
            // First run: there is nothing to warn about.
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Self::DEFAULT,
            Err(err) => {
                tracing::warn!(error = %err, "settings file is unreadable; using defaults");
                return Self::DEFAULT;
            }
        };
        let (settings, issue) = Self::parse(&text);
        if let Some(issue) = issue {
            tracing::warn!(issue, "settings file partly ignored");
        }
        settings
    }

    /// Pure decode. The second item names what was dropped, for the log.
    pub fn parse(text: &str) -> (Settings, Option<&'static str>) {
        let file: SettingsFile = match serde_json::from_str(text) {
            Ok(file) => file,
            Err(_) => {
                return (
                    Self::DEFAULT,
                    Some("not valid JSON, or a field has the wrong type"),
                )
            }
        };
        let issue = match file.idle_lock_minutes {
            None | Some(0) | Some(5) | Some(15) => None,
            Some(_) => Some("idleLockMinutes is not one of 0, 5, 15"),
        };
        (
            Settings {
                idle_lock: IdleLock::from_minutes(file.idle_lock_minutes.unwrap_or(0)),
                backup_confirmed_for: file.backup_confirmed_for.filter(|s| is_fingerprint(s)),
                lan_discovery: file.lan_discovery.unwrap_or(false),
                lan_direct: file.lan_direct.unwrap_or(false),
            },
            issue,
        )
    }

    /// Temp file in the same directory, then rename: a crash leaves either
    /// the old file or the new one, never half of one (§8.2).
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let file = SettingsFile {
            idle_lock_minutes: Some(self.idle_lock.minutes()),
            backup_confirmed_for: self.backup_confirmed_for.clone(),
            lan_discovery: self.lan_discovery.then_some(true),
            lan_direct: self.lan_direct.then_some(true),
        };
        let text = serde_json::to_string_pretty(&file).map_err(io::Error::other)?;
        let mut tmp = path.to_path_buf();
        tmp.set_extension("json.tmp");
        write_private(&tmp, text.as_bytes())?;
        if let Err(err) = fs::rename(&tmp, path) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        Ok(())
    }

    pub fn confirms_backup_for(&self, user_id_hex: &str) -> bool {
        self.backup_confirmed_for.as_deref() == Some(user_id_hex)
    }

    pub fn mark_backup_confirmed(&mut self, user_id_hex: &str) {
        self.backup_confirmed_for = Some(user_id_hex.to_string());
    }
}

fn is_fingerprint(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SettingsFile {
    idle_lock_minutes: Option<u8>,
    backup_confirmed_for: Option<String>,
    /// Written only while on: a file from before the switch existed means off.
    #[serde(skip_serializing_if = "Option::is_none")]
    lan_discovery: Option<bool>,
    /// Written only while on, like `lan_discovery`.
    #[serde(skip_serializing_if = "Option::is_none")]
    lan_direct: Option<bool>,
}

#[cfg(unix)]
fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)
}

#[cfg(not(unix))]
fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    fs::write(path, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_file_is_the_default() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(Settings::load(&dir.path().join(SETTINGS_FILE)), Settings::DEFAULT);
    }

    #[test]
    fn partial_file_fills_the_rest_with_defaults() {
        let (settings, issue) = Settings::parse("{}");
        assert_eq!(settings, Settings::DEFAULT);
        assert_eq!(issue, None);

        let (settings, issue) = Settings::parse(r#"{"idleLockMinutes":5}"#);
        assert_eq!(settings.idle_lock, IdleLock::Minutes(5));
        assert_eq!(settings.backup_confirmed_for, None);
        assert_eq!(issue, None);

        let fingerprint = "ab".repeat(32);
        let (settings, _) = Settings::parse(&format!(
            r#"{{"idleLockMinutes":15,"backupConfirmedFor":"{fingerprint}"}}"#
        ));
        assert_eq!(settings.idle_lock, IdleLock::Minutes(15));
        assert!(settings.confirms_backup_for(&fingerprint));

        // A value that is not a 64-hex fingerprint means "not confirmed".
        let (settings, _) = Settings::parse(r#"{"backupConfirmedFor":"ab"}"#);
        assert_eq!(settings.backup_confirmed_for, None);
    }

    #[test]
    fn corrupt_or_out_of_range_file_is_the_default_with_a_logged_reason() {
        for text in ["not json", r#"{"idleLockMinutes":-1}"#, r#"{"idleLockMinutes":"5"}"#] {
            let (settings, issue) = Settings::parse(text);
            assert_eq!(settings, Settings::DEFAULT, "{text}");
            assert!(issue.is_some(), "{text} must say why it was dropped");
        }
        let (settings, issue) =
            Settings::parse(r#"{"idleLockMinutes":7,"backupConfirmedFor":null}"#);
        assert_eq!(settings, Settings::DEFAULT);
        assert!(issue.is_some(), "7 is not one of 0/5/15");
    }

    #[test]
    fn save_round_trips_owner_only_and_leaves_no_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SETTINGS_FILE);
        let mut settings = Settings::DEFAULT;
        settings.idle_lock = IdleLock::Minutes(5);
        settings.mark_backup_confirmed(&"cd".repeat(32));
        settings.save(&path).unwrap();

        assert_eq!(Settings::load(&path), settings);
        let names: Vec<_> = dir
            .path()
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from(SETTINGS_FILE)], "no temp file left");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "owner read/write only (§8.1)");
        }

        // A second save replaces the content.
        Settings::DEFAULT.save(&path).unwrap();
        assert_eq!(Settings::load(&path), Settings::DEFAULT);
    }

    #[test]
    fn lan_discovery_round_trips_and_an_old_file_keeps_it_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SETTINGS_FILE);
        // A file written before the switch existed: off, nothing to warn about.
        let (settings, issue) = Settings::parse(r#"{"idleLockMinutes":5}"#);
        assert!(!settings.lan_discovery);
        assert_eq!(issue, None);

        let mut settings = Settings::DEFAULT;
        settings.lan_discovery = true;
        settings.save(&path).unwrap();
        assert!(Settings::load(&path).lan_discovery);
        // Turning it off again leaves no `lanDiscovery` key behind.
        settings.lan_discovery = false;
        settings.save(&path).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(!text.contains("lanDiscovery"));
        assert!(!Settings::load(&path).lan_discovery);
    }

    #[test]
    fn lan_direct_round_trips_and_an_old_file_keeps_it_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SETTINGS_FILE);
        // A file from before the switch existed, with LAN discovery on:
        // the direct transfer is its own switch, and stays off.
        let (settings, issue) = Settings::parse(r#"{"idleLockMinutes":5,"lanDiscovery":true}"#);
        assert!(!settings.lan_direct);
        assert_eq!(issue, None);

        let mut settings = Settings::DEFAULT;
        settings.lan_direct = true;
        settings.save(&path).unwrap();
        let loaded = Settings::load(&path);
        assert!(loaded.lan_direct && !loaded.lan_discovery);
        settings.lan_direct = false;
        settings.save(&path).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(!text.contains("lanDirect"), "no key is left behind");
        assert!(!Settings::load(&path).lan_direct);
    }
}
