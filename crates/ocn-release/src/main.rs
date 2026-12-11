//! Release signing tool for the desktop updater (secure auto-update V1
//! spec §7). `gen-keys` writes a signing seed outside the repository,
//! `sign` hashes the built installers and writes `latest.json`, `verify`
//! runs the client's own check over a finished manifest. The signing key
//! never enters git or CI.

use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
};

use ed25519_dalek::SigningKey;
use ocn_update::{Build, Installer, PLATFORMS, RELEASE_KEY_ID};
use rand::{rngs::OsRng, RngCore};
use time::{Duration, OffsetDateTime};

const DEFAULT_EXPIRES_DAYS: i64 = 90;
const REPO: &str = "https://github.com/OpenChatNet/OpenChatNetwork/releases/download";

#[derive(Debug)]
struct SignArgs {
    version: String,
    seq: u64,
    expires_days: i64,
    notes_zh: String,
    notes_en: String,
    key: PathBuf,
    out: PathBuf,
    /// Platform key → the installer built for it.
    files: BTreeMap<String, PathBuf>,
    /// Platform key → addresses listed after the GitHub one.
    extra_urls: BTreeMap<String, Vec<String>>,
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("gen-keys") if args.len() == 2 => {
            // The public half goes to stdout and nowhere else (spec §7).
            gen_keys(Path::new(&args[1]), &repo_root()).map(|public| println!("{}", hex::encode(public)))
        }
        Some("sign") => parse_sign(&args[1..]).and_then(|parsed| sign(&parsed)),
        Some("verify") if args.len() == 2 => verify(Path::new(&args[1])),
        _ => Err(usage()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("ocn-release: {message}");
            ExitCode::FAILURE
        }
    }
}

fn usage() -> String {
    "usage:\n  ocn-release gen-keys <secret-file>\n  \
     ocn-release sign --version V --seq N [--expires-days D] --notes-zh T --notes-en T --key FILE --out FILE \
     --darwin-aarch64 FILE --darwin-x86_64 FILE --windows-x86_64 FILE [--url-PLATFORM URL]...\n  \
     ocn-release verify <latest.json>"
        .to_string()
}

/// The workspace root this binary was built from.
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("the workspace root exists")
}

/// True when `dir` or any ancestor carries a `.git` entry: a directory in
/// a main checkout, a file in a linked worktree. One build directory is a
/// worktree among others, so no single root can name every repository.
fn in_a_repository(dir: &Path) -> bool {
    let mut at = Some(dir);
    while let Some(step) = at {
        if step.join(".git").exists() {
            return true;
        }
        at = step.parent();
    }
    false
}

/// Writes a fresh signing seed to `secret` (0600, never overwritten, never
/// inside a repository) and returns its public half.
fn gen_keys(secret: &Path, repo_root: &Path) -> Result<[u8; 32], String> {
    let name = secret.file_name().ok_or("the key path must name a file")?;
    let parent = secret.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let parent = fs::canonicalize(parent).map_err(|e| format!("cannot reach the key directory: {e}"))?;
    if parent.starts_with(repo_root) || in_a_repository(&parent) {
        return Err("the signing key must live outside the repository".to_string());
    }
    let mut seed = [0u8; 32];
    OsRng.fill_bytes(&mut seed);
    let key = SigningKey::from_bytes(&seed);
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(parent.join(name))
        .map_err(|e| format!("cannot create the key file: {e}"))?;
    file.write_all(hex::encode(seed).as_bytes())
        .map_err(|e| format!("cannot write the key file: {e}"))?;
    Ok(key.verifying_key().to_bytes())
}

fn flag<'a>(args: &'a [String], name: &str) -> Result<Option<&'a str>, String> {
    match args.iter().position(|a| a == name) {
        None => Ok(None),
        Some(at) => args.get(at + 1).map(String::as_str).map(Some).ok_or(format!("{name} needs a value")),
    }
}

fn platform_of(flag_name: &str) -> Option<&'static str> {
    let key = flag_name.strip_prefix("--url-")?;
    PLATFORMS.iter().copied().find(|platform| *platform == key)
}

fn parse_sign(args: &[String]) -> Result<SignArgs, String> {
    let need = |name: &str| flag(args, name)?.map(str::to_string).ok_or(format!("{name} is required"));
    let whole = |name: &str, text: &str| text.parse().map_err(|_| format!("{name} must be a whole number"));
    let whole_i64 = |name: &str, text: &str| text.parse::<i64>().map_err(|_| format!("{name} must be a whole number"));
    let mut parsed = SignArgs {
        version: need("--version")?,
        seq: whole("--seq", need("--seq")?.as_str())?,
        expires_days: match flag(args, "--expires-days")? {
            Some(text) => whole_i64("--expires-days", text)?,
            None => DEFAULT_EXPIRES_DAYS,
        },
        notes_zh: need("--notes-zh")?,
        notes_en: need("--notes-en")?,
        key: PathBuf::from(need("--key")?),
        out: PathBuf::from(need("--out")?),
        files: BTreeMap::new(),
        extra_urls: BTreeMap::new(),
    };
    for platform in PLATFORMS {
        let file = need(&format!("--{platform}"))?;
        parsed.files.insert(platform.to_string(), PathBuf::from(file));
    }
    for (at, arg) in args.iter().enumerate() {
        if let Some(platform) = platform_of(arg) {
            let url = args.get(at + 1).ok_or(format!("{arg} needs a value"))?;
            parsed.extra_urls.entry(platform.to_string()).or_default().push(url.clone());
        }
    }
    Ok(parsed)
}

/// Release notes are capped at `MAX_NOTE_BYTES` of UTF-8 (auto-update spec §3.1 step 8);
/// the client would reject such a manifest, so the tool refuses to sign one.
fn check_notes(zh: &str, en: &str) -> Result<(), String> {
    for (name, text) in [("--notes-zh", zh), ("--notes-en", en)] {
        if text.len() > ocn_update::MAX_NOTE_BYTES {
            return Err(format!("{name} is over {} bytes", ocn_update::MAX_NOTE_BYTES));
        }
    }
    Ok(())
}

fn sign(args: &SignArgs) -> Result<(), String> {
    semver::Version::parse(&args.version).map_err(|_| format!("{} is not a semantic version", args.version))?;
    check_notes(&args.notes_zh, &args.notes_en)?;
    let seed = fs::read_to_string(&args.key).map_err(|e| format!("cannot read the signing key: {e}"))?;
    let seed: [u8; 32] = hex::decode(seed.trim())
        .map_err(|_| "the signing key is not hex".to_string())?
        .try_into()
        .map_err(|_| "the signing key must hold 32 bytes of hex".to_string())?;
    let mut platforms = BTreeMap::new();
    for (platform, file) in &args.files {
        let (sha256, size) = ocn_update::sha256_file(file).map_err(|e| format!("{}: {e}", file.display()))?;
        let name = file.file_name().map(|n| n.to_string_lossy()).unwrap_or_default();
        let mut urls = vec![format!("{REPO}/v{}/{name}", args.version)];
        urls.extend(args.extra_urls.get(platform).cloned().unwrap_or_default());
        platforms.insert(platform.as_str(), Installer { sha256: hex::encode(sha256), size, urls });
    }
    let now = OffsetDateTime::now_utc();
    let payload = ocn_update::build_payload(
        &args.version,
        args.seq,
        now,
        now + Duration::days(args.expires_days),
        &args.notes_zh,
        &args.notes_en,
        &platforms,
    );
    let manifest = ocn_update::sign_manifest_with(&seed, &payload, RELEASE_KEY_ID);
    fs::write(&args.out, manifest).map_err(|e| format!("cannot write the manifest: {e}"))?;
    println!("wrote {} (version {}, seq {})", args.out.display(), args.version, args.seq);
    Ok(())
}

/// The client's check over a finished manifest, for every platform.
fn verify(path: &Path) -> Result<(), String> {
    let bytes = fs::read(path).map_err(|e| format!("cannot read the manifest: {e}"))?;
    let build = Build { seq: 0, version: "0.0.0" };
    let mut version = String::new();
    for platform in PLATFORMS {
        let found = ocn_update::verify_manifest(&bytes, ocn_update::unix_now(), build, platform).map_err(|reject| {
            format!("rejected for {platform}: {reject:?} (is the manifest signed with the key whose public half is built in?)")
        })?;
        version = found.version;
        println!("  {platform}: {} bytes, sha256 {}", found.platform.size, hex::encode(found.platform.sha256));
    }
    println!("{} verifies against the built-in key: version {version}", path.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flags(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    fn valid_args(dir: &Path) -> SignArgs {
        SignArgs {
            version: "1.0.0".to_string(),
            seq: 1,
            expires_days: 30,
            notes_zh: "zh notes".to_string(),
            notes_en: "en notes".to_string(),
            key: dir.join("release.key"),
            out: dir.join("latest.json"),
            files: PLATFORMS
                .iter()
                .map(|platform| (platform.to_string(), dir.join(format!("OCN_1.0.0_{platform}.dmg"))))
                .collect(),
            extra_urls: BTreeMap::new(),
        }
    }

    #[test]
    fn gen_keys_sign_and_verify_agree() {
        let dir = tempfile::tempdir().expect("tempdir");
        // A root that contains nothing: the temp dir is outside any repository.
        let outside = Path::new("/not-a-repository");
        let mut args = valid_args(dir.path());
        let public = gen_keys(&args.key, outside).expect("key generated");
        assert_eq!(fs::read_to_string(&args.key).expect("key file").trim().len(), 64, "32 bytes of hex");
        for platform in PLATFORMS {
            fs::write(dir.path().join(format!("OCN_1.0.0_{platform}.dmg")), b"installer bytes").expect("installer");
        }
        args.extra_urls
            .insert("darwin-aarch64".to_string(), vec!["https://mirror.example/OCN_1.0.0.dmg".to_string()]);
        sign(&args).expect("signs");

        // The client's own check, with the fresh key standing in for the built-in one.
        let bytes = fs::read(&args.out).expect("manifest");
        let build = Build { seq: 0, version: "0.0.0" };
        for platform in PLATFORMS {
            let found = ocn_update::verify_manifest_with_key(&public, &bytes, ocn_update::unix_now(), build, platform)
                .unwrap_or_else(|reject| panic!("verifies for {platform}: {reject:?}"));
            assert_eq!(found.version, "1.0.0");
            assert_eq!(found.platform.size, 15);
            let github = format!("https://github.com/OpenChatNet/OpenChatNetwork/releases/download/v1.0.0/OCN_1.0.0_{platform}.dmg");
            let mut expected = vec![github];
            if platform == "darwin-aarch64" {
                expected.push("https://mirror.example/OCN_1.0.0.dmg".to_string());
            }
            assert_eq!(found.platform.urls, expected);
        }
    }

    #[test]
    fn gen_keys_never_overwrites_and_never_writes_inside_the_repository() {
        let dir = tempfile::tempdir().expect("tempdir");
        let outside = Path::new("/not-a-repository");
        let secret = dir.path().join("release.key");
        gen_keys(&secret, outside).expect("key generated");
        assert!(gen_keys(&secret, outside).is_err(), "an existing key file is left alone");

        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).canonicalize().expect("manifest dir exists");
        let inside = repo.join("release.key");
        assert!(gen_keys(&inside, &repo).is_err(), "the repository is no place for a signing key");
        assert!(!inside.exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&secret).expect("key file").permissions().mode() & 0o777, 0o600);
        }
    }

    #[test]
    fn gen_keys_refuses_a_key_below_a_git_entry_wherever_it_is() {
        // A linked worktree's `.git` is a file, a main checkout's a directory;
        // either marks the tree as a repository, at any depth below it.
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(dir.path().join(".git"), "gitdir: /somewhere/else").expect("git file");
        let nested = dir.path().join("deep").join("deeper");
        fs::create_dir_all(&nested).expect("nested dirs");
        let secret = nested.join("release.key");
        assert!(
            gen_keys(&secret, Path::new("/not-a-repository")).is_err(),
            "the walk up finds the .git entry"
        );
        assert!(!secret.exists(), "no key file is created");
    }

    #[test]
    fn sign_refuses_a_version_that_is_not_semantic_and_flags_it_does_not_know() {
        let dir = tempfile::tempdir().expect("tempdir");
        let args = valid_args(dir.path());
        assert_eq!(
            sign(&SignArgs { version: "not.a.version".to_string(), ..args }).unwrap_err(),
            "not.a.version is not a semantic version"
        );
        assert_eq!(parse_sign(&flags(&["--version", "1.0.0"])).unwrap_err(), "--seq is required");
        assert_eq!(
            parse_sign(&flags(&["--version", "1.0.0", "--seq"])).unwrap_err(),
            "--seq needs a value"
        );
        assert!(parse_sign(&flags(&[
            "--version", "1.0.0", "--seq", "1", "--notes-zh", "z", "--notes-en", "e", "--key", "k", "--out", "o",
            "--darwin-aarch64", "a", "--darwin-x86_64", "b", "--windows-x86_64", "c",
        ]))
        .is_ok());
    }

    #[test]
    fn check_notes_accepts_notes_at_the_byte_limit() {
        let notes = "a".repeat(ocn_update::MAX_NOTE_BYTES);
        assert_eq!(notes.len(), 1024);
        check_notes(&notes, &notes).expect("notes at the limit pass");
    }

    #[test]
    fn check_notes_refuses_notes_over_the_byte_limit() {
        let notes = "a".repeat(ocn_update::MAX_NOTE_BYTES + 1);
        // The message names the first offending flag.
        let refused = check_notes(&notes, &notes).unwrap_err();
        assert!(refused.contains("--notes-zh"), "{refused}");
    }

    #[test]
    fn check_notes_counts_bytes_not_characters() {
        // "é" is 2 bytes in UTF-8; use a 3-byte character to be explicit.
        let notes = "\u{1f600}".repeat(400);
        assert!(notes.chars().count() < ocn_update::MAX_NOTE_BYTES);
        assert!(notes.len() > ocn_update::MAX_NOTE_BYTES);
        let refused = check_notes(&notes, &notes).unwrap_err();
        assert!(refused.contains("--notes-zh"), "{refused}");
    }

    #[test]
    fn verify_reports_a_manifest_signed_by_another_key() {
        // Whatever the built-in key is, a test key's manifest must not pass.
        let dir = tempfile::tempdir().expect("tempdir");
        let now = OffsetDateTime::now_utc();
        let payload = ocn_update::build_payload("1.0.0", 1, now, now + Duration::days(30), "zh notes", "en notes", &BTreeMap::new());
        let out = dir.path().join("latest.json");
        fs::write(&out, ocn_update::sign_manifest_with(&[7u8; 32], &payload, RELEASE_KEY_ID)).expect("manifest");
        let refused = verify(&out).unwrap_err();
        assert!(refused.contains("rejected for darwin-aarch64"), "{refused}");
    }
}
