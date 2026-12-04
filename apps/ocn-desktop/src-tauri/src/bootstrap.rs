//! Bootstrap relay resolution (final-review C1): where the shell learns
//! the relay multiaddrs every opened service dials at spawn. Resolution
//! order (ruling):
//!
//! 1. the `OCN_BOOTSTRAP` env var — comma-separated multiaddrs, takes
//!    precedence over the file when set (even if every entry is invalid);
//! 2. a `relays.txt` file in the app config dir passed in by the caller
//!    (never resolved via Tauri APIs here — the dir is injected, tests
//!    use a temp dir): one multiaddr per line, blank lines and `#`
//!    comments allowed, invalid lines are skipped with a warn in the
//!    log ([`skipped_line_warnings`]). Its addresses are
//!    ADDED to the built-in seed (ruling 2026-12-01: the user adds more
//!    relays, never replaces the seed), duplicates dropped; UNLESS the
//!    file's first effective line is `replace` ([`REPLACE_DIRECTIVE`],
//!    intranet deployments): then the file is the whole list;
//! 3. the built-in seed relay ([`DEFAULT_BOOTSTRAP`]) is dialled unless
//!    the file says `replace`, so a fresh install is never an island and
//!    a half-typed file cannot cut the node off. Only the seed needs to
//!    be listed: every further relay is discovered through it.
//!    `OCN_BOOTSTRAP` set to empty stays the one way to run with no
//!    bootstrap at all without a file.

use std::path::Path;

use libp2p::Multiaddr;

/// Env var holding a comma-separated bootstrap list (precedence tier 1).
pub const BOOTSTRAP_ENV: &str = "OCN_BOOTSTRAP";
/// File name resolved inside the injected app config dir (tier 2).
pub const RELAYS_FILE: &str = "relays.txt";
/// The line that turns `relays.txt` from "add to the seed" into "this is
/// the whole list" (intranet deployments, docs/13 section 9.3): a company
/// that runs its own relay and must not dial the public network. It only
/// counts on the file's first effective line; anywhere else it is a bad
/// line like any other.
pub const REPLACE_DIRECTIVE: &str = "replace";
/// The seed relay shipped with the app (precedence tier 3). Its peer id
/// is derived from the relay's identity key: if that key is ever
/// replaced, this entry changes and needs a new release, which is why
/// the relay operator must back the key up.
pub const DEFAULT_BOOTSTRAP: &[&str] = &[
    "/ip4/104.129.182.79/udp/4001/quic-v1/p2p/12D3KooWAqws1yPKLKUaezVGLjtW7X152158xUJzvgc1GWrySDQt",
];

/// Resolve the bootstrap set for this process. Pure except for the env
/// read and the file reads; the caller owns directory resolution.
pub fn bootstrap_relays(config_dir: &Path) -> Vec<Multiaddr> {
    let env_value = std::env::var(BOOTSTRAP_ENV).ok();
    let relays = resolve(env_value.as_deref(), config_dir);
    for warning in skipped_line_warnings(env_value.as_deref(), config_dir) {
        tracing::warn!("{warning}");
    }
    if let Some(warning) = replace_warning(env_value.as_deref(), config_dir) {
        tracing::warn!("{warning}");
    }
    relays
}

/// One log line per line of `relays.txt` the loader skips. A mistyped
/// file must not fall back to the seed in silence: an intranet node that
/// still dials the public network, or one that lists no relay, shows up
/// here. The env var in force makes the file moot: nothing to warn about.
pub(crate) fn skipped_line_warnings(env_value: Option<&str>, config_dir: &Path) -> Vec<String> {
    if env_value.is_some() {
        return Vec::new();
    }
    let text = std::fs::read_to_string(config_dir.join(RELAYS_FILE)).unwrap_or_default();
    skipped_lines(&text)
        .iter()
        .map(|skipped| match skipped {
            SkippedLine::MisplacedReplace(number) => format!(
                "relays.txt line {}: `replace` counts only on the first effective line \
                 (lowercase, alone on that line); this line is skipped",
                number + 1
            ),
            SkippedLine::NotAnAddress(number, text) => format!(
                "relays.txt line {} is not a relay address and is skipped: {}; \
                 one multiaddr per line, and `replace` must be lowercase and \
                 alone on the first effective line",
                number + 1,
                text
            ),
        })
        .collect()
}

/// Why the loader skips a line of `relays.txt`; the number is 0-based.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SkippedLine {
    /// `replace` anywhere but the first effective line: there the word is
    /// a bad line like any other.
    MisplacedReplace(usize),
    /// Neither blank, nor a comment, nor a multiaddr: the trimmed text.
    NotAnAddress(usize, String),
}

/// Every line the loader skips, in file order. [`save`] refuses the same
/// lines, so a typo is caught by the editor and named in the log when it
/// reached the file some other way.
pub(crate) fn skipped_lines(text: &str) -> Vec<SkippedLine> {
    let first = first_effective_index(text);
    text.lines()
        .enumerate()
        .filter_map(|(index, line)| {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                return None;
            }
            if is_replace_line(trimmed) {
                // A directive only where the loader honours it.
                return (Some(index) != first).then_some(SkippedLine::MisplacedReplace(index));
            }
            parse_multiaddr(trimmed)
                .is_none()
                .then(|| SkippedLine::NotAnAddress(index, trimmed.to_string()))
        })
        .collect()
}

/// Testable core of [`bootstrap_relays`]: the env value is passed in so
/// tests never mutate process-global state.
pub(crate) fn resolve(env_value: Option<&str>, config_dir: &Path) -> Vec<Multiaddr> {
    if let Some(raw) = env_value {
        return parse_env_list(raw);
    }
    let text = std::fs::read_to_string(config_dir.join(RELAYS_FILE)).unwrap_or_default();
    let from_file = parse_relays_file(&text);
    // `replace` on the file's first effective line: the file is the list.
    // Otherwise the seed first, then the file's addresses in file order;
    // an address the file repeats is dialled once.
    let mut relays = if file_replaces_seed(&text) {
        Vec::new()
    } else {
        built_in()
    };
    for addr in from_file {
        if !relays.contains(&addr) {
            relays.push(addr);
        }
    }
    relays
}

/// The log line for a replacing file that lists no address: the node
/// starts with nothing to dial and no seed to fall back on.
pub(crate) fn replace_warning(env_value: Option<&str>, config_dir: &Path) -> Option<&'static str> {
    if env_value.is_some() {
        return None;
    }
    let text = std::fs::read_to_string(config_dir.join(RELAYS_FILE)).ok()?;
    (file_replaces_seed(&text) && parse_relays_file(&text).is_empty()).then_some(
        "relays.txt starts with `replace` but lists no relay address; nothing will be dialled",
    )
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
/// allowed, invalid lines are skipped. A `replace` line yields no address
/// wherever it stands: whether it counts is [`file_replaces_seed`]'s call.
pub(crate) fn parse_relays_file(content: &str) -> Vec<Multiaddr> {
    content.lines().filter_map(parse_file_line).collect()
}

fn parse_file_line(line: &str) -> Option<Multiaddr> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') || is_replace_line(trimmed) {
        return None;
    }
    parse_multiaddr(trimmed)
}

fn is_replace_line(line: &str) -> bool {
    line.trim() == REPLACE_DIRECTIVE
}

/// 0-based number of the first line that is neither blank nor a comment.
fn first_effective_index(text: &str) -> Option<usize> {
    text.lines()
        .enumerate()
        .find(|(_, line)| {
            let trimmed = line.trim();
            !(trimmed.is_empty() || trimmed.starts_with('#'))
        })
        .map(|(index, _)| index)
}

/// Whether the file text replaces the built-in seed: `replace` is its
/// first effective line.
pub(crate) fn file_replaces_seed(text: &str) -> bool {
    match first_effective_index(text) {
        Some(index) => text.lines().nth(index).is_some_and(is_replace_line),
        None => false,
    }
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
    /// The file's first effective line is `replace`: the built-in seed
    /// relay is not dialled (docs/13 section 9.3).
    pub replaces_seed: bool,
}

/// Testable core of what the editor loads; the env value is passed in
/// like in [`resolve`]. With no file the text is empty: the seed is
/// dialled regardless and is not shown as something to keep.
pub(crate) fn view(env_value: Option<&str>, config_dir: &Path) -> BootstrapView {
    if let Some(raw) = env_value {
        return BootstrapView {
            source: BootstrapSource::Env,
            text: raw.to_string(),
            replaces_seed: false,
        };
    }
    match std::fs::read_to_string(config_dir.join(RELAYS_FILE)) {
        Ok(text) => BootstrapView {
            replaces_seed: file_replaces_seed(&text),
            source: BootstrapSource::File,
            text,
        },
        Err(_) => BootstrapView {
            source: BootstrapSource::BuiltIn,
            text: String::new(),
            replaces_seed: false,
        },
    }
}

/// Why a save did not happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveError {
    /// 1-based numbers of the lines that are neither blank, nor a
    /// comment, nor a multiaddr, nor a `replace` on the first effective
    /// line. The file is left as it was.
    InvalidLines(Vec<usize>),
    /// Nothing to dial in the text while the seed is being added to; the
    /// way back to the built-in list is [`reset`], so the file is left as
    /// it was. A replacing file may be empty on purpose.
    NoAddress,
    /// Code-like reason from the write itself.
    Write(&'static str),
}

/// Write the editor's text as `relays.txt`, verbatim apart from trailing
/// whitespace-only lines. Every non-blank, non-comment line must be a
/// multiaddr, except a `replace` on the first effective line: the loader
/// skips bad lines (with a warn in the log), which is fine at startup but
/// would hide a typo from someone who just typed it.
pub fn save(config_dir: &Path, text: &str) -> Result<(), SaveError> {
    let invalid: Vec<usize> = skipped_lines(text)
        .iter()
        .map(|skipped| match skipped {
            SkippedLine::MisplacedReplace(number) | SkippedLine::NotAnAddress(number, _) => {
                number + 1
            }
        })
        .collect();
    if !invalid.is_empty() {
        return Err(SaveError::InvalidLines(invalid));
    }
    if !file_replaces_seed(text) && parse_relays_file(text).is_empty() {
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
        assert!(!v.replaces_seed, "the env var never goes through the file");
        // No env, no file: an empty editor. The seed is dialled whatever
        // is written here, so it is not put in the user's mouth.
        assert_eq!(
            view(None, dir.path()),
            BootstrapView {
                source: BootstrapSource::BuiltIn,
                text: String::new(),
                replaces_seed: false,
            }
        );
        // A file: its text verbatim, comments included, so an edit round-trips.
        let content = format!("# mine\n{ADDR_B}\n");
        std::fs::write(dir.path().join(RELAYS_FILE), &content).unwrap();
        assert_eq!(
            view(None, dir.path()),
            BootstrapView {
                source: BootstrapSource::File,
                text: content,
                replaces_seed: false,
            }
        );
        // A replacing file (docs/13 section 9.3): still its text verbatim,
        // the directive included, and the editor is told what it means.
        let content = format!("replace\n{ADDR_A}\n");
        std::fs::write(dir.path().join(RELAYS_FILE), &content).unwrap();
        let v = view(None, dir.path());
        assert_eq!(v.source, BootstrapSource::File);
        assert_eq!(v.text, content);
        assert!(v.replaces_seed);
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

    // --- Intranet mode (docs/13 section 9.3): the `replace` directive ---

    #[test]
    fn replace_file_replaces_the_seed_and_the_env_still_wins() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(RELAYS_FILE),
            format!("# intranet only\nreplace\n{ADDR_A}\n{ADDR_B}\n"),
        )
        .unwrap();
        // The file IS the list: the built-in seed is not dialled.
        assert_eq!(resolve(None, dir.path()), vec![addr(ADDR_A), addr(ADDR_B)]);
        assert!(replace_warning(None, dir.path()).is_none());
        // The env var stays tier 1, whatever the file says.
        assert_eq!(resolve(Some(ADDR_B), dir.path()), vec![addr(ADDR_B)]);
        // A file that merely adds to the seed is unchanged by all this.
        std::fs::write(dir.path().join(RELAYS_FILE), ADDR_A).unwrap();
        let mut expected = built_in();
        expected.push(addr(ADDR_A));
        assert_eq!(resolve(None, dir.path()), expected);
    }

    #[test]
    fn replace_with_no_address_dials_nothing_and_says_so() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(RELAYS_FILE),
            "replace\n# the relay is found on the local network\n",
        )
        .unwrap();
        // Same as `OCN_BOOTSTRAP=""`: no bootstrap at all, and a log line
        // says so.
        assert!(resolve(None, dir.path()).is_empty());
        let warning =
            replace_warning(None, dir.path()).expect("an empty replacing file is pointed out");
        assert!(warning.contains("replace"), "{warning}");
        // The env var in force: the file is moot, nothing to warn about.
        assert!(replace_warning(Some(""), dir.path()).is_none());
        // A file that adds to the seed is never warned about, even empty.
        std::fs::write(dir.path().join(RELAYS_FILE), "# nothing\n").unwrap();
        assert!(replace_warning(None, dir.path()).is_none());
    }

    #[test]
    fn a_replace_anywhere_but_the_first_effective_line_is_rejected_by_number() {
        let dir = tempfile::tempdir().unwrap();
        // Comments and blank lines may precede the directive...
        let text = format!("# mine\n\nreplace\n{ADDR_A}\n");
        assert_eq!(save(dir.path(), &text), Ok(()));
        assert_eq!(
            std::fs::read_to_string(dir.path().join(RELAYS_FILE)).unwrap(),
            text,
            "the directive line survives the round trip"
        );
        assert!(view(None, dir.path()).replaces_seed);
        // ...an address may not: there the word is just a bad line.
        assert_eq!(
            save(dir.path(), &format!("{ADDR_A}\nreplace\n")),
            Err(SaveError::InvalidLines(vec![2]))
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join(RELAYS_FILE)).unwrap(),
            text,
            "a rejected save leaves the file as it was"
        );
    }

    #[test]
    fn replace_alone_can_be_saved() {
        let dir = tempfile::tempdir().unwrap();
        // "No address" is refused only while the seed is being added to.
        assert_eq!(save(dir.path(), "replace\n"), Ok(()));
        assert!(resolve(None, dir.path()).is_empty());
    }

    // --- Startup: a line the loader skips is named in the log ---

    #[test]
    fn a_mistyped_replace_is_skipped_seed_stays_and_the_log_names_the_line() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(RELAYS_FILE), format!("Replace\n{ADDR_A}\n")).unwrap();
        // The directive is case-sensitive: the file still adds to the seed
        // and the intranet node is not cut off by a typo...
        let mut expected = built_in();
        expected.push(addr(ADDR_A));
        assert_eq!(resolve(None, dir.path()), expected);
        // ...and the skipped line is not silent: one warn, with its number.
        let warnings = skipped_line_warnings(None, dir.path());
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("line 1"), "{}", warnings[0]);
        assert!(warnings[0].contains("Replace"), "{}", warnings[0]);
        assert!(warnings[0].contains("lowercase"), "{}", warnings[0]);
    }

    #[test]
    fn every_skipped_line_is_reported_once_and_only_skipped_lines_are() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(RELAYS_FILE),
            format!("# comment\n\n{ADDR_A}\nreplace\nnot-a-multiaddr\n{ADDR_B}\n"),
        )
        .unwrap();
        // Line 4: `replace` after an address is just a bad line; line 5:
        // junk. Comments, blanks and addresses never count.
        let warnings = skipped_line_warnings(None, dir.path());
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert!(
            warnings[0].contains("line 4") && warnings[0].contains("first effective line"),
            "{}",
            warnings[0]
        );
        assert!(
            warnings[1].contains("line 5") && warnings[1].contains("not-a-multiaddr"),
            "{}",
            warnings[1]
        );
        // The env var in force: the file is moot, nothing to warn about.
        assert!(skipped_line_warnings(Some(ADDR_A), dir.path()).is_empty());
        assert!(skipped_line_warnings(Some(""), dir.path()).is_empty());
        // A clean file and no file at all are both silent.
        std::fs::write(dir.path().join(RELAYS_FILE), format!("# fine\n{ADDR_A}\n")).unwrap();
        assert!(skipped_line_warnings(None, dir.path()).is_empty());
        let empty = tempfile::tempdir().unwrap();
        assert!(skipped_line_warnings(None, empty.path()).is_empty());
        assert!(skipped_line_warnings(None, &empty.path().join("missing")).is_empty());
    }
}
