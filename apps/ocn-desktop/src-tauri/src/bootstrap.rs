//! Bootstrap relay resolution (final-review C1): where the shell learns
//! the relay multiaddrs every opened service dials at spawn. Resolution
//! order (ruling):
//!
//! 1. the `OCN_BOOTSTRAP` env var — comma-separated multiaddrs, takes
//!    precedence over the file when set (even if every entry is invalid);
//! 2. a `relays.txt` file in the app config dir passed in by the caller
//!    (never resolved via Tauri APIs here — the dir is injected, tests
//!    use a temp dir): one multiaddr per line, blank lines and `#`
//!    comments allowed, invalid lines are skipped;
//! 3. otherwise the built-in seed relay ([`DEFAULT_BOOTSTRAP`]) — a file
//!    with nothing usable falls through to it too, so a fresh install
//!    is never an island. Only the seed needs to be listed: every further
//!    relay is discovered through it.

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
pub const DEFAULT_BOOTSTRAP: &[&str] =
    &["/ip4/104.129.182.79/udp/4001/quic-v1/p2p/12D3KooWAqws1yPKLKUaezVGLjtW7X152158xUJzvgc1GWrySDQt"];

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
    // A file with at least one valid line is the whole list; the built-in
    // entry is never merged in behind the user's back.
    if !from_file.is_empty() {
        return from_file;
    }
    built_in()
}

/// [`DEFAULT_BOOTSTRAP`] parsed; invalid entries are skipped like any
/// other source, so a typo in the constant cannot break startup.
fn built_in() -> Vec<Multiaddr> {
    DEFAULT_BOOTSTRAP.iter().filter_map(|s| parse_multiaddr(s)).collect()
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
            assert!(parsed.iter().any(|p| matches!(p, Protocol::P2p(_))), "{entry}");
        }
    }

    #[test]
    fn file_replaces_the_built_in_list_when_env_is_unset() {
        let dir = tempfile::tempdir().unwrap();
        // No file yet: the built-in seed relay (tier 3).
        assert_eq!(resolve(None, dir.path()), built_in());
        std::fs::write(dir.path().join(RELAYS_FILE), format!("{ADDR_A}\n{ADDR_B}\n")).unwrap();
        // A file with at least one valid line is the whole list: the
        // built-in entry is not merged in behind the user's back.
        assert_eq!(resolve(None, dir.path()), vec![addr(ADDR_A), addr(ADDR_B)]);
        // Nothing usable in the file: back to the built-in list.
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
}
