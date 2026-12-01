//! Bootstrap relay resolution (final-review C1): where the shell learns
//! the relay multiaddrs every opened service dials at spawn. Resolution
//! order (ruling):
//!
//! 1. the `OCN_BOOTSTRAP` env var — comma-separated multiaddrs, takes
//!    precedence over the file when set (even if every entry is invalid);
//! 2. a `relays.txt` file in the app config dir passed in by the caller
//!    (never resolved via Tauri APIs here — the dir is injected, tests
//!    use a temp dir): one multiaddr per line, blank lines and `#`
//!    comments allowed, invalid lines are skipped. Its addresses are
//!    ADDED to the built-in seed (ruling 2026-12-01: the user adds more
//!    relays, never replaces the seed), duplicates dropped;
//! 3. the built-in seed relay ([`DEFAULT_BOOTSTRAP`]) is always dialled,
//!    so a fresh install is never an island and a half-typed file cannot
//!    cut the node off. Only the seed needs to be listed: every further
//!    relay is discovered through it. `OCN_BOOTSTRAP` set to empty stays
//!    the one way to run with no bootstrap at all.

use std::path::Path;

use libp2p::Multiaddr;

/// Env var holding a comma-separated bootstrap list (precedence tier 1).
pub const BOOTSTRAP_ENV: &str = "OCN_BOOTSTRAP";
/// File name resolved inside the injected app config dir (tier 2).
pub const RELAYS_FILE: &str = "relays.txt";
/// The seed relay shipped with the app (precedence tier 3). Its peer id
/// is derived from the relay's identity key: if that key is ever
/// replaced, this entry changes and needs a new release, which is why
/// the relay operator must back the key up.
pub const DEFAULT_BOOTSTRAP: &[&str] = &[
    "/ip4/104.129.182.79/udp/4001/quic-v1/p2p/12D3KooWAqws1yPKLKUaezVGLjtW7X152158xUJzvgc1GWrySDQt",
];

/// Resolve the bootstrap set for this process. Pure except for the env
/// read and the one file read; the caller owns directory resolution.
pub fn bootstrap_relays(config_dir: &Path) -> Vec<Multiaddr> {
    resolve(std::env::var(BOOTSTRAP_ENV).ok().as_deref(), config_dir)
}

/// Testable core of [`bootstrap_relays`]: the env value is passed in so
/// tests never mutate process-global state.
pub(crate) fn resolve(env_value: Option<&str>, config_dir: &Path) -> Vec<Multiaddr> {
    if let Some(raw) = env_value {
        return parse_env_list(raw);
    }
    let from_file = std::fs::read_to_string(config_dir.join(RELAYS_FILE))
        .map(|content| parse_relays_file(&content))
        .unwrap_or_default();
    // The seed first, then the file's addresses in file order; an address
    // the file repeats is dialled once.
    let mut relays = built_in();
    for addr in from_file {
        if !relays.contains(&addr) {
            relays.push(addr);
        }
    }
    relays
}

/// [`DEFAULT_BOOTSTRAP`] parsed; invalid entries are skipped like any
/// other source, so a typo in the constant cannot break startup.
fn built_in() -> Vec<Multiaddr> {
    DEFAULT_BOOTSTRAP
        .iter()
        .filter_map(|s| parse_multiaddr(s))
        .collect()
}

/// Comma-separated multiaddrs; invalid entries are skipped.
pub(crate) fn parse_env_list(raw: &str) -> Vec<Multiaddr> {
    raw.split(',').filter_map(parse_multiaddr).collect()
}

/// One multiaddr per line; blank lines and `#`-prefixed comments are
/// allowed, invalid lines are skipped.
pub(crate) fn parse_relays_file(content: &str) -> Vec<Multiaddr> {
    content.lines().filter_map(parse_file_line).collect()
}

fn parse_file_line(line: &str) -> Option<Multiaddr> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    parse_multiaddr(trimmed)
}

fn parse_multiaddr(item: &str) -> Option<Multiaddr> {
    let trimmed = item.trim();
    if trimmed.is_empty() {
        return None;
    }
    // The empty STRING parses into an empty multiaddr (zero protocols) —
    // a useless dial target, so treat it as invalid like any other junk.
    let parsed = trimmed.parse::<Multiaddr>().ok()?;
    (!parsed.is_empty()).then_some(parsed)
}

// --- The editor on the relays page ------------------------------------------

/// Which tier the editor is showing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapSource {
    /// `OCN_BOOTSTRAP` is set: the editor is read-only, the file is moot.
    Env,
    /// `relays.txt` exists: this is what the next start dials.
    File,
    /// No file: only the shipped seed relay is dialled; the editor is empty.
    BuiltIn,
}

/// What the editor shows: the text of the tier in force, verbatim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapView {
    pub source: BootstrapSource,
    pub text: String,
}

/// Testable core of what the editor loads; the env value is passed in
/// like in [`resolve`]. With no file the text is empty: the seed is
/// dialled regardless and is not shown as something to keep.
pub(crate) fn view(env_value: Option<&str>, config_dir: &Path) -> BootstrapView {
    if let Some(raw) = env_value {
        return BootstrapView {
            source: BootstrapSource::Env,
            text: raw.to_string(),
        };
    }
    match std::fs::read_to_string(config_dir.join(RELAYS_FILE)) {
        Ok(text) => BootstrapView {
            source: BootstrapSource::File,
            text,
        },
        Err(_) => BootstrapView {
            source: BootstrapSource::BuiltIn,
            text: String::new(),
        },
    }
}

/// Why a save did not happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveError {
    /// 1-based numbers of the lines that are neither blank, nor a
    /// comment, nor a multiaddr. The file is left as it was.
    InvalidLines(Vec<usize>),
    /// Nothing to dial in the text; the way back to the built-in list is
    /// [`reset`], so the file is left as it was.
    NoAddress,
    /// Code-like reason from the write itself.
    Write(&'static str),
}

/// Write the editor's text as `relays.txt`, verbatim apart from trailing
/// whitespace-only lines. Every non-blank, non-comment line must be a
/// multiaddr: the loader skips bad lines silently, which is fine at
/// startup but would hide a typo from someone who just typed it.
pub fn save(config_dir: &Path, text: &str) -> Result<(), SaveError> {
    let invalid: Vec<usize> = text
        .lines()
        .enumerate()
        .filter(|(_, line)| {
            let trimmed = line.trim();
            !(trimmed.is_empty() || trimmed.starts_with('#')) && parse_multiaddr(trimmed).is_none()
        })
        .map(|(index, _)| index + 1)
        .collect();
    if !invalid.is_empty() {
        return Err(SaveError::InvalidLines(invalid));
    }
    if parse_relays_file(text).is_empty() {
        return Err(SaveError::NoAddress);
    }
    // Trailing whitespace-only lines go; a final newline stays.
    let mut body = text.trim_end().to_string();
    if text.ends_with('\n') {
        body.push('\n');
    }
    std::fs::write(config_dir.join(RELAYS_FILE), body).map_err(|e| SaveError::Write(reason(e)))
}

/// Delete `relays.txt`, which puts the built-in seed relay back in
/// charge. A missing file is not an error.
pub fn reset(config_dir: &Path) -> Result<(), &'static str> {
    match std::fs::remove_file(config_dir.join(RELAYS_FILE)) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(reason(err)),
        _ => Ok(()),
    }
}

fn reason(err: std::io::Error) -> &'static str {
    if err.kind() == std::io::ErrorKind::PermissionDenied {
        "permission_denied"
    } else {
        "io_error"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::multiaddr::Protocol;

    const ADDR_A: &str = "/ip4/127.0.0.1/udp/41001/quic-v1";
    const ADDR_B: &str = "/ip4/127.0.0.1/udp/41002/quic-v1";

    fn addr(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    #[test]
    fn env_list_parses_comma_separated_and_skips_invalid() {
        let parsed = parse_env_list(&format!("{ADDR_A}, not-a-multiaddr , {ADDR_B}"));
        assert_eq!(parsed, vec![addr(ADDR_A), addr(ADDR_B)]);
        // All-invalid input yields an empty set, not an error.
        assert!(parse_env_list("no-slash-here, ://bad").is_empty());
        // Empty string: set but empty.
        assert!(parse_env_list("").is_empty());
    }

    #[test]
    fn file_parses_one_per_line_with_comments_and_blanks() {
        let content = format!(
            "# relay list (one multiaddr per line)\n\
             {ADDR_A}\n\
             \n\
             \t{ADDR_B}\t\n\
             not-a-multiaddr\n\
             #  indented comment\n"
        );
        let parsed = parse_relays_file(&content);
        assert_eq!(parsed, vec![addr(ADDR_A), addr(ADDR_B)]);
    }

    #[test]
    fn env_takes_precedence_over_the_file_when_set() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(RELAYS_FILE), ADDR_B).unwrap();
        // Env set: the file is never consulted, even for an all-invalid env.
        assert_eq!(
            resolve(Some(ADDR_A), dir.path()),
            vec![addr(ADDR_A)],
            "env wins over an existing relays.txt"
        );
        assert!(resolve(Some("garbage"), dir.path()).is_empty());
    }

    #[test]
    fn built_in_entries_are_dialable_relay_addresses() {
        assert!(!DEFAULT_BOOTSTRAP.is_empty());
        for entry in DEFAULT_BOOTSTRAP {
            let parsed = addr(entry);
            // The node only adds an entry to the Kademlia routing table
            // when it carries a peer id, and that is what makes relay
            // discovery work at all.
            assert!(
                parsed.iter().any(|p| matches!(p, Protocol::P2p(_))),
                "{entry}"
            );
        }
    }

    #[test]
    fn file_adds_to_the_built_in_list_when_env_is_unset() {
        let dir = tempfile::tempdir().unwrap();
        // No file yet: the built-in seed relay alone.
        assert_eq!(resolve(None, dir.path()), built_in());
        std::fs::write(
            dir.path().join(RELAYS_FILE),
            format!("{ADDR_A}\n{ADDR_B}\n"),
        )
        .unwrap();
        // The file adds relays: the seed stays first, the file's follow
        // in file order (ruling 2026-12-01).
        let mut expected = built_in();
        expected.extend([addr(ADDR_A), addr(ADDR_B)]);
        assert_eq!(resolve(None, dir.path()), expected);
        // An address the file repeats is dialled once.
        std::fs::write(
            dir.path().join(RELAYS_FILE),
            format!("{ADDR_A}\n{}\n", DEFAULT_BOOTSTRAP[0]),
        )
        .unwrap();
        assert_eq!(
            resolve(None, dir.path()),
            vec![built_in()[0].clone(), addr(ADDR_A)]
        );
        // Nothing usable in the file: the built-in list alone.
        std::fs::write(dir.path().join(RELAYS_FILE), "# only a comment\njunk\n").unwrap();
        assert_eq!(resolve(None, dir.path()), built_in());
        // A directory injected by the caller that does not exist — never
        // a Tauri API in here.
        assert_eq!(resolve(None, &dir.path().join("nonexistent")), built_in());
    }

    #[test]
    fn env_set_to_empty_opts_out_of_every_bootstrap() {
        let dir = tempfile::tempdir().unwrap();
        // Set-but-empty is still tier 1: the only way to run with no
        // bootstrap at all once a default is shipped.
        assert!(resolve(Some(""), dir.path()).is_empty());
    }

    // --- The editor (relays page): what to show, what a save accepts ---

    #[test]
    fn view_shows_the_env_value_when_set_the_file_otherwise_then_the_built_in() {
        let dir = tempfile::tempdir().unwrap();
        // Env set: the editor shows it read-only, whatever the file says.
        let v = view(Some(ADDR_A), dir.path());
        assert_eq!(v.source, BootstrapSource::Env);
        assert_eq!(v.text, ADDR_A);
        // No env, no file: an empty editor. The seed is dialled whatever
        // is written here, so it is not put in the user's mouth.
        assert_eq!(
            view(None, dir.path()),
            BootstrapView {
                source: BootstrapSource::BuiltIn,
                text: String::new()
            }
        );
        // A file: its text verbatim, comments included, so an edit round-trips.
        let content = format!("# mine\n{ADDR_B}\n");
        std::fs::write(dir.path().join(RELAYS_FILE), &content).unwrap();
        assert_eq!(
            view(None, dir.path()),
            BootstrapView {
                source: BootstrapSource::File,
                text: content
            }
        );
    }

    #[test]
    fn save_writes_the_text_and_resolve_dials_it_next_time() {
        let dir = tempfile::tempdir().unwrap();
        let text = format!("# my relays\n{ADDR_A}\n\n{ADDR_B}\n");
        assert_eq!(save(dir.path(), &text), Ok(()));
        assert_eq!(
            std::fs::read_to_string(dir.path().join(RELAYS_FILE)).unwrap(),
            text
        );
        // Dialled at the next start: the seed, then the file's addresses.
        let mut expected = built_in();
        expected.extend([addr(ADDR_A), addr(ADDR_B)]);
        assert_eq!(resolve(None, dir.path()), expected);
        // Trailing whitespace-only lines are dropped; nothing else changes.
        assert_eq!(save(dir.path(), &format!("{ADDR_A}\n   \n")), Ok(()));
        assert_eq!(
            std::fs::read_to_string(dir.path().join(RELAYS_FILE)).unwrap(),
            format!("{ADDR_A}\n")
        );
    }

    #[test]
    fn save_rejects_invalid_lines_by_number_and_leaves_the_file_alone() {
        let dir = tempfile::tempdir().unwrap();
        let before = format!("{ADDR_A}\n");
        std::fs::write(dir.path().join(RELAYS_FILE), &before).unwrap();
        // 1-based numbers of the offending lines only; blank lines and
        // comments never count.
        let text = format!("{ADDR_A}\n\n# fine\nnot-a-multiaddr\n{ADDR_B}\n://bad\n");
        assert_eq!(
            save(dir.path(), &text),
            Err(SaveError::InvalidLines(vec![4, 6]))
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join(RELAYS_FILE)).unwrap(),
            before
        );
    }

    #[test]
    fn save_with_no_address_at_all_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        // The empty STRING is a multiaddr with zero protocols: junk, like
        // everywhere else. The way back to the built-in list is `reset`.
        assert_eq!(
            save(dir.path(), "# nothing here\n\n"),
            Err(SaveError::NoAddress)
        );
        assert!(!dir.path().join(RELAYS_FILE).exists());
    }

    #[test]
    fn reset_removes_the_file_so_the_built_in_list_is_back() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(RELAYS_FILE), ADDR_A).unwrap();
        assert_eq!(reset(dir.path()), Ok(()));
        assert!(!dir.path().join(RELAYS_FILE).exists());
        assert_eq!(resolve(None, dir.path()), built_in());
        // Reset with no file is not an error.
        assert_eq!(reset(dir.path()), Ok(()));
    }
}
