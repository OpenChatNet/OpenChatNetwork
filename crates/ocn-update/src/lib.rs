//! Offline verification of signed update manifests (secure auto-update V1
//! spec §3), shared by the desktop shell and the `ocn-release` signing
//! tool. No network here: the caller hands in bytes and readers.

use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Write},
    path::Path,
};

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// Separates an update manifest from anything else signed with the same key.
pub const DOMAIN: &[u8] = b"OCN-UPDATE-V1";
pub const RELEASE_KEY_ID: &str = "ocn-release-2026";
/// The release signing key's public half; a manifest signed by anything
/// else is discarded.
pub const RELEASE_PUBLIC_KEY: [u8; 32] = [
    0xe1, 0xcd, 0x41, 0xc0, 0x46, 0xdd, 0x52, 0x06, 0x7f, 0x47, 0xba, 0x4f, 0x03, 0x36, 0xe7, 0x10, 0x37, 0x1b,
    0xcc, 0x09, 0x5a, 0xa7, 0x1c, 0x22, 0x90, 0x94, 0x03, 0x94, 0xf5, 0xbd, 0xbc, 0xc6,
];
/// Platform keys of the manifest, in signing order.
pub const PLATFORMS: [&str; 3] = ["darwin-aarch64", "darwin-x86_64", "windows-x86_64"];
pub const MAX_MANIFEST_BYTES: usize = 16 * 1024;
pub const MAX_INSTALLER_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_URLS: usize = 8;
pub const MAX_URL_LEN: usize = 2048;
pub const MAX_NOTE_BYTES: usize = 1024;
/// How much of the installer is read between two hash updates.
pub const CHUNK_BYTES: usize = 64 * 1024;

/// What the running build already has (spec §3.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Build<'a> {
    /// `seq` of the manifest that announced this version.
    pub seq: u64,
    pub version: &'a str,
}

/// Why a manifest is not usable. `NotNewer` is the normal "nothing to
/// install"; the other two mean the manifest itself is wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    Invalid,
    Expired,
    NotNewer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Platform {
    pub sha256: [u8; 32],
    pub size: u64,
    pub urls: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    pub version: String,
    pub seq: u64,
    pub notes_zh: String,
    pub notes_en: String,
    pub platform: Platform,
}

#[derive(Deserialize)]
struct Envelope {
    payload: String,
    key_id: String,
    signature: String,
}

#[derive(Serialize)]
struct EnvelopeOut<'a> {
    payload: &'a str,
    key_id: &'a str,
    signature: String,
}

#[derive(Deserialize)]
struct Payload {
    schema: u32,
    version: String,
    seq: u64,
    /// Presence is required by the manifest schema; nothing reads it yet.
    #[allow(dead_code)]
    published_at: String,
    expires_at: String,
    notes: Notes,
    platforms: BTreeMap<String, Entry>,
}

#[derive(Deserialize)]
struct Notes {
    #[serde(rename = "zh-CN")]
    zh_cn: String,
    en: String,
}

#[derive(Deserialize)]
struct Entry {
    sha256: String,
    size: u64,
    urls: Vec<String>,
}

/// Checks a manifest against the built-in release key.
pub fn verify_manifest(
    bytes: &[u8],
    now_unix: i64,
    build: Build<'_>,
    platform: &str,
) -> Result<Verified, Reject> {
    verify_manifest_with_key(&RELEASE_PUBLIC_KEY, bytes, now_unix, build, platform)
}

/// Spec §3.2, the eight steps in order; the first failure decides, and
/// nothing is adopted from a manifest that failed.
pub fn verify_manifest_with_key(
    public_key: &[u8; 32],
    bytes: &[u8],
    now_unix: i64,
    build: Build<'_>,
    platform: &str,
) -> Result<Verified, Reject> {
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err(Reject::Invalid);
    }
    let envelope: Envelope = serde_json::from_slice(bytes).map_err(|_| Reject::Invalid)?;
    if envelope.key_id != RELEASE_KEY_ID {
        return Err(Reject::Invalid);
    }
    let signature = Signature::from_bytes(&decode_hex_64(&envelope.signature).ok_or(Reject::Invalid)?);
    let key = VerifyingKey::from_bytes(public_key).map_err(|_| Reject::Invalid)?;
    // Same preimage-and-verify shape as `ocn-proto`'s `wire_sign`.
    key.verify(&signable(&envelope.payload), &signature).map_err(|_| Reject::Invalid)?;

    let mut payload: Payload = serde_json::from_str(&envelope.payload).map_err(|_| Reject::Invalid)?;
    if payload.schema != 1 {
        return Err(Reject::Invalid);
    }
    let expires_at = OffsetDateTime::parse(&payload.expires_at, &Rfc3339).map_err(|_| Reject::Expired)?;
    if now_unix >= expires_at.unix_timestamp() {
        return Err(Reject::Expired);
    }
    let version = semver::Version::parse(&payload.version).map_err(|_| Reject::Invalid)?;
    let build_version = semver::Version::parse(build.version).map_err(|_| Reject::Invalid)?;
    if payload.seq <= build.seq || version <= build_version {
        return Err(Reject::NotNewer);
    }
    let entry = payload.platforms.remove(platform).ok_or(Reject::NotNewer)?;
    if payload.notes.zh_cn.len() > MAX_NOTE_BYTES || payload.notes.en.len() > MAX_NOTE_BYTES {
        return Err(Reject::Invalid);
    }
    let decoded = hex::decode(&entry.sha256).map_err(|_| Reject::Invalid)?;
    let sha256: [u8; 32] = decoded.try_into().map_err(|_| Reject::Invalid)?;
    if entry.size == 0 || entry.size > MAX_INSTALLER_BYTES {
        return Err(Reject::Invalid);
    }
    let count_ok = (1..=MAX_URLS).contains(&entry.urls.len());
    if !count_ok || !entry.urls.iter().all(|url| is_https_url(url)) {
        return Err(Reject::Invalid);
    }
    Ok(Verified {
        version: payload.version,
        seq: payload.seq,
        notes_zh: payload.notes.zh_cn,
        notes_en: payload.notes.en,
        platform: Platform { sha256, size: entry.size, urls: entry.urls },
    })
}

/// Spec §3.4: `https://` (case-sensitive), a non-empty authority without
/// `@`, no whitespace or control characters anywhere, at most `MAX_URL_LEN`.
pub fn is_https_url(url: &str) -> bool {
    let scheme = "https://";
    if url.len() > MAX_URL_LEN || !url.starts_with(scheme) {
        return false;
    }
    if url.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return false;
    }
    let authority = url[scheme.len()..].split(['/', '?', '#']).next().unwrap_or("");
    !authority.is_empty() && !authority.contains('@')
}

/// The platform key of a target, or `None` where the updater is unsupported.
/// `std::env::consts::OS` says "macos"; the manifest says "darwin".
pub fn platform_key(os: &str, arch: &str) -> Option<&'static str> {
    let os = if os == "macos" { "darwin" } else { os };
    let wanted = format!("{os}-{arch}");
    PLATFORMS.iter().copied().find(|key| *key == wanted)
}

pub fn current_platform() -> Option<&'static str> {
    platform_key(std::env::consts::OS, std::env::consts::ARCH)
}

/// `dmg` on macOS, `exe` on Windows.
pub fn installer_extension(platform: &str) -> Option<&'static str> {
    match platform {
        "darwin-aarch64" | "darwin-x86_64" => Some("dmg"),
        "windows-x86_64" => Some("exe"),
        _ => None,
    }
}

pub fn unix_now() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

/// The bytes a manifest's signature covers: the domain separator, then the
/// payload byte for byte.
fn signable(payload: &str) -> Vec<u8> {
    let mut bytes = DOMAIN.to_vec();
    bytes.extend_from_slice(payload.as_bytes());
    bytes
}

fn decode_hex_64(text: &str) -> Option<[u8; 64]> {
    let decoded = hex::decode(text).ok()?;
    decoded.try_into().ok()
}

#[derive(Debug)]
pub enum StreamError {
    /// The connection failed, or was cut before the limit was reached.
    Network(io::Error),
    /// The local file could not be written or flushed.
    Disk(io::Error),
    /// More bytes arrived than the manifest announced.
    TooLarge,
}

/// Copies `reader` into `writer` in `CHUNK_BYTES` pieces, hashing as it
/// goes. `on_progress` hears the running total after each piece. A body
/// that stops short of `limit` is not an error here: the caller compares
/// the total with the manifest's size.
pub fn copy_with_hash<R: Read, W: Write>(
    mut reader: R,
    mut writer: W,
    limit: u64,
    mut on_progress: impl FnMut(u64),
) -> Result<([u8; 32], u64), StreamError> {
    let mut hasher = Sha256::new();
    let mut buf = [0u8; CHUNK_BYTES];
    let mut total: u64 = 0;
    loop {
        let n = read_piece(&mut reader, &mut buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        if total > limit {
            return Err(StreamError::TooLarge);
        }
        writer.write_all(&buf[..n]).map_err(StreamError::Disk)?;
        hasher.update(&buf[..n]);
        on_progress(total);
    }
    writer.flush().map_err(StreamError::Disk)?;
    Ok((hasher.finalize().into(), total))
}

/// One piece of at most a buffer's worth; a `Read` may answer with less.
fn read_piece(reader: &mut impl Read, buf: &mut [u8]) -> Result<usize, StreamError> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(StreamError::Network(err)),
        }
    }
    Ok(filled)
}

/// A detached Ed25519 signature over `DOMAIN || payload`.
pub fn sign_payload(key: &SigningKey, payload: &str) -> [u8; 64] {
    key.sign(&signable(payload)).to_bytes()
}

/// The manifest as shipped: the payload string byte for byte, the key id,
/// and the signature in hex (spec §3.1).
pub fn sign_manifest_with(seed: &[u8; 32], payload: &str, key_id: &str) -> String {
    let signature = hex::encode(sign_payload(&SigningKey::from_bytes(seed), payload));
    serde_json::to_string_pretty(&EnvelopeOut { payload, key_id, signature }).expect("strings serialize")
}

/// One platform's package as the manifest describes it. `sha256` is the
/// 64-character hex the manifest carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Installer {
    pub sha256: String,
    pub size: u64,
    pub urls: Vec<String>,
}

/// The manifest payload for one release, compact JSON in the spec §3.1
/// field order; `sign_manifest_with` signs exactly this text.
pub fn build_payload(
    version: &str,
    seq: u64,
    published_at: OffsetDateTime,
    expires_at: OffsetDateTime,
    notes_zh: &str,
    notes_en: &str,
    platforms: &BTreeMap<&str, Installer>,
) -> String {
    #[derive(Serialize)]
    struct NotesOut<'a> {
        #[serde(rename = "zh-CN")]
        zh_cn: &'a str,
        en: &'a str,
    }
    #[derive(Serialize)]
    struct Built<'a> {
        schema: u32,
        version: &'a str,
        seq: u64,
        published_at: String,
        expires_at: String,
        notes: NotesOut<'a>,
        platforms: &'a BTreeMap<&'a str, Installer>,
    }
    let stamp = |at: OffsetDateTime| {
        at.format(&Rfc3339).expect("an RFC 3339 stamp always formats")
    };
    serde_json::to_string(&Built {
        schema: 1,
        version,
        seq,
        published_at: stamp(published_at),
        expires_at: stamp(expires_at),
        notes: NotesOut { zh_cn: notes_zh, en: notes_en },
        platforms,
    })
    .expect("a payload of strings and maps serializes")
}

/// The SHA-256 and length of a file on disk, read in `CHUNK_BYTES` pieces
/// so a 250 MB installer never sits in memory.
pub fn sha256_file(path: &Path) -> io::Result<([u8; 32], u64)> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; CHUNK_BYTES];
    let mut total: u64 = 0;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        hasher.update(&buf[..n]);
    }
    Ok((hasher.finalize().into(), total))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{collections::BTreeMap, fs};
    use time::OffsetDateTime;

    /// A test key standing in for the release key.
    const KEY: [u8; 32] = [7u8; 32];
    const PLATFORM: &str = "darwin-aarch64";
    /// 2027-01-15: inside every test manifest's validity, past its build.
    const NOW: i64 = 1_800_000_000;
    const BUILD: Build<'static> = Build { seq: 1, version: "0.9.0-beta.9" };
    const INSTALLER_URL: &str = "https://example.com/OCN_0.9.0-beta.10_aarch64.dmg";

    /// Verification takes the public half; signing takes the seed, and the
    /// two are different byte strings.
    fn public_of(seed: &[u8; 32]) -> [u8; 32] {
        SigningKey::from_bytes(seed).verifying_key().to_bytes()
    }

    fn good() -> serde_json::Value {
        let mut value = json!({
            "schema": 1,
            "version": "0.9.0-beta.10",
            "seq": 2,
            "published_at": "2026-12-20T08:00:00Z",
            "expires_at": "2027-06-20T08:00:00Z",
            "notes": { "zh-CN": "zh notes", "en": "en notes" },
            "platforms": {}
        });
        value["platforms"][PLATFORM] = json!({
            "sha256": "ab".repeat(32),
            "size": 52_000_000,
            "urls": [INSTALLER_URL]
        });
        value
    }

    fn signed(payload: &serde_json::Value) -> Vec<u8> {
        let text = serde_json::to_string(payload).expect("payload serializes");
        sign_manifest_with(&KEY, &text, RELEASE_KEY_ID).into_bytes()
    }

    fn verify(bytes: &[u8]) -> Result<Verified, Reject> {
        verify_manifest_with_key(&public_of(&KEY), bytes, NOW, BUILD, PLATFORM)
    }

    /// `good()` with one top-level field replaced.
    fn with(field: &str, value: serde_json::Value) -> Vec<u8> {
        let mut payload = good();
        payload[field] = value;
        signed(&payload)
    }

    /// `good()` with one field of this platform's entry replaced.
    fn with_entry(field: &str, value: serde_json::Value) -> Vec<u8> {
        let mut payload = good();
        payload["platforms"][PLATFORM][field] = value;
        signed(&payload)
    }

    #[test]
    fn a_signed_manifest_newer_than_the_build_verifies() {
        let found = verify(&signed(&good())).expect("verifies");
        assert_eq!(found.version, "0.9.0-beta.10");
        assert_eq!(found.seq, 2);
        assert_eq!(found.notes_zh, "zh notes");
        assert_eq!(found.notes_en, "en notes");
        assert_eq!(found.platform.sha256, [0xabu8; 32]);
        assert_eq!(found.platform.size, 52_000_000);
        assert_eq!(found.platform.urls, [INSTALLER_URL]);
    }

    #[test]
    fn a_payload_edited_after_signing_is_invalid() {
        let mut envelope: serde_json::Value =
            serde_json::from_slice(&signed(&good())).expect("envelope parses");
        let edited = envelope["payload"]
            .as_str()
            .expect("payload is a string")
            .replace("52000000", "52000001");
        envelope["payload"] = serde_json::Value::String(edited);
        assert_eq!(
            verify(&serde_json::to_vec(&envelope).expect("serializes")),
            Err(Reject::Invalid)
        );
    }

    #[test]
    fn another_key_a_short_signature_and_a_foreign_key_id_are_invalid() {
        let bytes = signed(&good());
        assert_eq!(
            verify_manifest_with_key(&[9u8; 32], &bytes, NOW, BUILD, PLATFORM),
            Err(Reject::Invalid),
            "signed by another key"
        );
        let original: serde_json::Value = serde_json::from_slice(&bytes).expect("envelope parses");

        let mut short = original.clone();
        short["signature"] = json!("ab");
        assert_eq!(verify(&serde_json::to_vec(&short).unwrap()), Err(Reject::Invalid), "short signature");

        let mut forged = original.clone();
        forged["signature"] = json!(hex::encode([0u8; 64]));
        assert_eq!(verify(&serde_json::to_vec(&forged).unwrap()), Err(Reject::Invalid), "signature that verifies for nothing");

        let mut foreign = original;
        foreign["key_id"] = json!("someone-else");
        assert_eq!(verify(&serde_json::to_vec(&foreign).unwrap()), Err(Reject::Invalid), "unknown key id");
    }

    #[test]
    fn a_body_over_the_cap_a_non_json_payload_and_a_foreign_schema_are_invalid() {
        let mut padded = String::from_utf8(signed(&good())).expect("envelope is UTF-8");
        padded.push_str(&" ".repeat(MAX_MANIFEST_BYTES));
        assert_eq!(verify(padded.as_bytes()), Err(Reject::Invalid), "over the cap");

        let not_json = b"{not json";
        let bytes = sign_manifest_with(&KEY, std::str::from_utf8(not_json).unwrap(), RELEASE_KEY_ID);
        assert_eq!(verify(bytes.as_bytes()), Err(Reject::Invalid), "payload is not JSON");

        assert_eq!(verify(&with("schema", json!(2))), Err(Reject::Invalid), "schema");
    }

    #[test]
    fn an_expired_or_unreadable_expiry_is_expired() {
        assert_eq!(
            verify(&with("expires_at", json!("2020-01-01T00:00:00Z"))),
            Err(Reject::Expired),
            "expired"
        );
        assert_eq!(verify(&with("expires_at", json!("soon"))), Err(Reject::Expired), "unreadable");
        // The same manifest on a clock set far ahead: still "expired", never "nothing new".
        let later = NOW + 400 * 86_400;
        assert_eq!(
            verify_manifest_with_key(&public_of(&KEY), &signed(&good()), later, BUILD, PLATFORM),
            Err(Reject::Expired),
            "a clock ahead of the validity"
        );
    }

    #[test]
    fn a_valid_manifest_that_is_not_newer_is_nothing_to_install() {
        assert_eq!(verify(&with("seq", json!(1))), Err(Reject::NotNewer), "seq not greater, even with a newer version");
        assert_eq!(verify(&with("seq", json!(0))), Err(Reject::NotNewer), "seq lower");

        let mut older = good();
        older["seq"] = json!(5);
        older["version"] = json!("0.9.0-beta.9");
        assert_eq!(verify(&signed(&older)), Err(Reject::NotNewer), "seq greater, version not greater: no downgrade");
    }

    #[test]
    fn a_version_that_is_not_semantic_is_invalid() {
        for version in ["../../evil", "1.0", "latest", ""] {
            assert_eq!(verify(&with("version", json!(version))), Err(Reject::Invalid), "version {version:?}");
        }
    }

    #[test]
    fn a_manifest_without_this_platform_is_nothing_to_install() {
        let mut payload = good();
        let entry = payload["platforms"][PLATFORM].clone();
        payload["platforms"] = json!({ "windows-x86_64": entry });
        assert_eq!(verify(&signed(&payload)), Err(Reject::NotNewer));
    }

    #[test]
    fn a_platform_entry_out_of_bounds_is_invalid() {
        let nine: Vec<String> = (0..9).map(|i| format!("https://example.com/{i}")).collect();
        let cases: Vec<(&str, serde_json::Value)> = vec![
            ("sha256", json!("ab".repeat(31))),
            ("sha256", json!("zz".repeat(32))),
            ("size", json!(0)),
            ("size", json!(MAX_INSTALLER_BYTES + 1)),
            ("urls", json!([])),
            ("urls", json!(nine)),
            ("urls", json!(["http://example.com/a.dmg"])),
            ("urls", json!(["https://user@evil.example/a.dmg"])),
        ];
        for (field, value) in cases {
            assert_eq!(verify(&with_entry(field, value.clone())), Err(Reject::Invalid), "field {field}");
        }
        // The largest allowed size still verifies.
        let mut payload = good();
        payload["platforms"][PLATFORM]["size"] = json!(MAX_INSTALLER_BYTES);
        assert!(verify(&signed(&payload)).is_ok());
    }

    #[test]
    fn notes_over_the_limit_are_invalid() {
        let notes = json!({ "zh-CN": "x".repeat(MAX_NOTE_BYTES + 1), "en": "y" });
        assert_eq!(verify(&with("notes", notes)), Err(Reject::Invalid));
    }

    #[test]
    fn urls_must_be_https_with_a_bare_authority() {
        for url in ["https://example.com/a.dmg", "https://example.com", "https://example.com:8443/a?b=1#c"] {
            assert!(is_https_url(url), "{url}");
        }
        for url in [
            "http://example.com/a",
            "HTTPS://example.com/a",
            "https://",
            "https:///a",
            "https://user@example.com/a",
            "https://exa mple.com/a",
            "https://example.com/\n",
            "ftp://example.com/a",
        ] {
            assert!(!is_https_url(url), "{url}");
        }
        let long = format!("https://example.com/{}", "a".repeat(MAX_URL_LEN));
        assert!(!is_https_url(&long), "over the length limit");
    }

    #[test]
    fn the_build_target_picks_its_platform_and_installer_type() {
        assert_eq!(platform_key("macos", "aarch64"), Some("darwin-aarch64"));
        assert_eq!(platform_key("macos", "x86_64"), Some("darwin-x86_64"));
        assert_eq!(platform_key("windows", "x86_64"), Some("windows-x86_64"));
        assert_eq!(platform_key("linux", "x86_64"), None);
        assert_eq!(installer_extension("darwin-aarch64"), Some("dmg"));
        assert_eq!(installer_extension("darwin-x86_64"), Some("dmg"));
        assert_eq!(installer_extension("windows-x86_64"), Some("exe"));
        assert_eq!(installer_extension("linux-x86_64"), None);
        assert_eq!(PLATFORMS.len(), 3);
    }

    #[test]
    fn the_stream_hashes_what_it_copied_and_reports_progress() {
        let data: Vec<u8> = (0..200_000u32).map(|n| n as u8).collect();
        let mut seen = Vec::new();
        let mut out = Vec::new();
        let (digest, total) =
            copy_with_hash(io::Cursor::new(data.clone()), &mut out, 1_000_000, |n| seen.push(n)).expect("copies");
        assert_eq!(total, 200_000);
        assert_eq!(out, data);
        let expected: [u8; 32] = Sha256::digest(&data).into();
        assert_eq!(digest, expected);
        assert_eq!(seen, [65_536, 131_072, 196_608, 200_000]);
    }

    #[test]
    fn the_stream_stops_at_the_limit() {
        let mut out = Vec::new();
        let result = copy_with_hash(io::Cursor::new(vec![0u8; 100]), &mut out, 99, |_| {});
        assert!(matches!(result, Err(StreamError::TooLarge)), "one byte over the limit");
        assert_eq!(out.len(), 0, "the extra byte is not written");
    }

    #[test]
    fn the_stream_tells_a_dead_connection_from_a_full_disk() {
        struct Dead;
        impl Read for Dead {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("connection reset"))
            }
        }
        struct Full;
        impl Write for Full {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::Error::other("no space left"))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        assert!(matches!(
            copy_with_hash(Dead, &mut Vec::new(), 10, |_| {}),
            Err(StreamError::Network(_))
        ));
        assert!(matches!(
            copy_with_hash(io::Cursor::new([1u8; 4]), Full, 10, |_| {}),
            Err(StreamError::Disk(_))
        ));
    }

    #[test]
    fn a_built_payload_round_trips_through_verification() {
        let platforms = BTreeMap::from([(
            PLATFORM,
            Installer { sha256: "ab".repeat(32), size: 52_000_000, urls: vec![INSTALLER_URL.to_string()] },
        )]);
        let later = OffsetDateTime::from_unix_timestamp(NOW + 90 * 86_400).expect("a valid stamp");
        let payload = build_payload(
            "0.9.0-beta.10",
            2,
            OffsetDateTime::from_unix_timestamp(NOW).expect("a valid stamp"),
            later,
            "zh notes",
            "en notes",
            &platforms,
        );
        // Compact, parseable, and the hash stays a hex string.
        assert!(!payload.contains('\n'), "one line");
        let reparsed: serde_json::Value = serde_json::from_str(&payload).expect("built payload parses");
        assert_eq!(reparsed["notes"]["zh-CN"], "zh notes");
        assert_eq!(reparsed["platforms"][PLATFORM]["sha256"], "ab".repeat(32));
        // Signed as built, byte for byte: no second serialization in between.
        let manifest = sign_manifest_with(&KEY, &payload, RELEASE_KEY_ID);
        let found = verify_manifest_with_key(&public_of(&KEY), manifest.as_bytes(), NOW, BUILD, PLATFORM)
            .expect("verifies");
        assert_eq!(found.seq, 2);
        assert_eq!(found.platform.sha256, [0xabu8; 32]);
    }

    #[test]
    fn a_file_hashes_to_what_was_written() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("OCN_1.0.0_aarch64.dmg");
        fs::write(&file, b"installer bytes").expect("written");
        assert_eq!(
            sha256_file(&file).expect("hashed"),
            (Sha256::digest(b"installer bytes").into(), 15)
        );
        assert!(sha256_file(&dir.path().join("missing")).is_err(), "a missing file is an error, not an empty hash");
    }

    #[test]
    fn the_release_public_key_is_the_generated_one() {
        assert_ne!(
            RELEASE_PUBLIC_KEY,
            [0u8; 32],
            "paste the public half printed by `ocn-release gen-keys`"
        );
    }
}
