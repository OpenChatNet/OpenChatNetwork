//! End-to-end encrypted chunks for an attachment (docs/15 §4). The relay
//! stores cipher text it cannot read: one random key and salt per file,
//! AES-256-GCM per chunk, and the chunk's place bound into both the nonce
//! and the authenticated data — a chunk cannot be moved, dropped, swapped
//! for another file's, or have the file's size lied about.

pub use crate::chat_payload::AttachmentMeta;
use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use libp2p::PeerId;
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::str::FromStr;

pub const ATTACHMENT_VERSION: u32 = 1;
pub const ATTACHMENT_CHUNK_BYTES: usize = 262_144;
pub const ATTACHMENT_KEY_BYTES: usize = 32;
pub const ATTACHMENT_SALT_BYTES: usize = 8;
pub const ATTACHMENT_NONCE_BYTES: usize = 12;
pub const ATTACHMENT_TAG_BYTES: usize = 16;
pub const ATTACHMENT_HASH_BYTES: usize = 32;
/// What the desktop sends at most.
pub const ATTACHMENT_MAX_PLAIN_BYTES: u64 = 20 * 1024 * 1024;
/// What it downloads at most (the relay's default `max_file_size_mb`).
pub const ATTACHMENT_MAX_RECEIVE_BYTES: u64 = 50 * 1024 * 1024;
pub const ATTACHMENT_THUMB_MAX_BYTES: usize = 16_384;
pub const ATTACHMENT_NAME_MAX_CHARS: usize = 255;
pub const ATTACHMENT_MIME_MAX_BYTES: usize = 64;
pub const ATTACHMENT_LOCATIONS_MAX: usize = 4;
pub const ATTACHMENT_LOCATION_MAX_BYTES: usize = 512;
/// The scheme of the one backend this build can fetch from.
pub const BLOB_LOCATION_SCHEME: &str = "ocn-blob://";

/// `AttachmentMeta::kind`: a plain int, so a kind this build does not know
/// still decodes and the gate can refuse it.
pub mod attachment_kind {
    pub const FILE: u32 = 1;
    pub const ORIGINAL: u32 = 2;
}

/// Local failure codes (docs/15 §6.2): never a relay's. They name why no
/// location was left untried, and reach the page only as a reason class.
pub const ATTACHMENT_FAIL_NO_LOCATION: i32 = 9001;
pub const ATTACHMENT_FAIL_ALL_RELAYS: i32 = 9002;
pub const ATTACHMENT_FAIL_HASH: i32 = 9003;
/// No relay spoken to has the blob protocol (`ClientError::BlobUnsupported`).
pub const ATTACHMENT_FAIL_UNSUPPORTED: i32 = 9004;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum AttachmentError {
    #[error("the file is empty")]
    Empty,
    #[error("the file is over the size limit")]
    TooLarge,
    #[error("the chunk does not have its declared length")]
    WrongLength,
    #[error("the chunks are not in order")]
    OutOfOrder,
    #[error("the chunk does not verify")]
    NotOpened,
    #[error("the file could not be read or written on this device")]
    Io,
    #[error("the attachment does not add up")]
    Malformed,
}

/// One file's key material. Debug prints nothing of it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct AttachmentKey {
    pub key: [u8; ATTACHMENT_KEY_BYTES],
    pub salt: [u8; ATTACHMENT_SALT_BYTES],
}

impl std::fmt::Debug for AttachmentKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AttachmentKey { .. }")
    }
}

impl AttachmentKey {
    pub fn generate() -> Self {
        let mut key = [0u8; ATTACHMENT_KEY_BYTES];
        let mut salt = [0u8; ATTACHMENT_SALT_BYTES];
        rand::rngs::OsRng.fill_bytes(&mut key);
        rand::rngs::OsRng.fill_bytes(&mut salt);
        Self { key, salt }
    }
}

/// `chunk_count = ceil(plain_size / ATTACHMENT_CHUNK_BYTES)`.
pub fn chunk_count_of(plain_size: u64) -> u32 {
    plain_size.div_ceil(ATTACHMENT_CHUNK_BYTES as u64) as u32
}

/// No padding: the plain bytes and one tag per chunk.
pub fn cipher_size_of(plain_size: u64) -> u64 {
    plain_size + ATTACHMENT_TAG_BYTES as u64 * u64::from(chunk_count_of(plain_size))
}

/// How many plain bytes chunk `chunk_index` of a `plain_size` file holds.
pub fn plain_len_of(plain_size: u64, chunk_index: u32, chunk_count: u32) -> usize {
    debug_assert!(chunk_index < chunk_count);
    let from = u64::from(chunk_index) * ATTACHMENT_CHUNK_BYTES as u64;
    (plain_size
        .saturating_sub(from)
        .min(ATTACHMENT_CHUNK_BYTES as u64)) as usize
}

/// The size limit first, on both ends of the transfer: an empty file has
/// nothing to send, and more than [`ATTACHMENT_MAX_PLAIN_BYTES`] is refused
/// before a byte is read. Answers the chunk count.
pub fn check_plain_size(plain_size: u64) -> Result<u32, AttachmentError> {
    if plain_size == 0 {
        return Err(AttachmentError::Empty);
    }
    if plain_size > ATTACHMENT_MAX_PLAIN_BYTES {
        return Err(AttachmentError::TooLarge);
    }
    Ok(chunk_count_of(plain_size))
}

/// The 8 random salt bytes, then the chunk index: never reused for two
/// chunks of one file.
fn nonce(salt: &[u8; ATTACHMENT_SALT_BYTES], index: u32) -> [u8; ATTACHMENT_NONCE_BYTES] {
    let mut nonce = [0u8; ATTACHMENT_NONCE_BYTES];
    nonce[..ATTACHMENT_SALT_BYTES].copy_from_slice(salt);
    nonce[ATTACHMENT_SALT_BYTES..].copy_from_slice(&index.to_be_bytes());
    nonce
}

/// Version, the plain size, the chunk size, the chunk count, the index.
fn aad(plain_size: u64, chunk_count: u32, index: u32) -> [u8; 21] {
    let mut aad = [0u8; 21];
    aad[0] = ATTACHMENT_VERSION as u8;
    aad[1..9].copy_from_slice(&plain_size.to_be_bytes());
    aad[9..13].copy_from_slice(&(ATTACHMENT_CHUNK_BYTES as u32).to_be_bytes());
    aad[13..17].copy_from_slice(&chunk_count.to_be_bytes());
    aad[17..21].copy_from_slice(&index.to_be_bytes());
    aad
}

fn cipher_of(key: &AttachmentKey) -> Aes256Gcm {
    Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key.key))
}

/// Encrypt chunk `chunk_index`; it must have exactly its declared length.
pub fn seal_chunk(
    key: &AttachmentKey,
    plain_size: u64,
    chunk_index: u32,
    chunk_count: u32,
    plain: &[u8],
) -> Result<Vec<u8>, AttachmentError> {
    if plain.len() != plain_len_of(plain_size, chunk_index, chunk_count) {
        return Err(AttachmentError::WrongLength);
    }
    cipher_of(key)
        .encrypt(
            Nonce::from_slice(&nonce(&key.salt, chunk_index)),
            Payload {
                msg: plain,
                aad: &aad(plain_size, chunk_count, chunk_index),
            },
        )
        .map_err(|_| AttachmentError::NotOpened)
}

/// Decrypt chunk `chunk_index`; anything it does not agree with fails.
pub fn open_chunk(
    key: &AttachmentKey,
    plain_size: u64,
    chunk_index: u32,
    chunk_count: u32,
    cipher: &[u8],
) -> Result<Vec<u8>, AttachmentError> {
    cipher_of(key)
        .decrypt(
            Nonce::from_slice(&nonce(&key.salt, chunk_index)),
            Payload {
                msg: cipher,
                aad: &aad(plain_size, chunk_count, chunk_index),
            },
        )
        .map_err(|_| AttachmentError::NotOpened)
}

/// `cipher_hash`: SHA-256 of the cipher chunks in order. Fed one plain
/// chunk at a time by the sender, which never keeps the cipher on disk.
#[derive(Default)]
pub struct CipherDigest {
    hasher: Sha256,
    next: u32,
}

impl CipherDigest {
    pub fn new() -> Self {
        Self::default()
    }

    /// Seals the chunk with its index and feeds the cipher to the hash.
    pub fn push(
        &mut self,
        key: &AttachmentKey,
        plain_size: u64,
        index: u32,
        chunk_count: u32,
        plain: &[u8],
    ) -> Result<(), AttachmentError> {
        if index != self.next {
            return Err(AttachmentError::OutOfOrder);
        }
        let sealed = seal_chunk(key, plain_size, index, chunk_count, plain)?;
        self.hasher.update(&sealed);
        self.next += 1;
        Ok(())
    }

    pub fn finish(self) -> [u8; ATTACHMENT_HASH_BYTES] {
        self.hasher.finalize().into()
    }
}

pub fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `ocn-blob://<relay PeerId, base58>/<cipher hash, lowercase hex>`.
pub fn blob_location(relay: &PeerId, cipher_hash: &[u8; ATTACHMENT_HASH_BYTES]) -> String {
    format!("{BLOB_LOCATION_SCHEME}{relay}/{}", hex_lower(cipher_hash))
}

/// The relay and the hash a `ocn-blob://` location names; `None` for any
/// other scheme (left for a later backend) and for a malformed one. The
/// hash must be hex digits only: `u8::from_str_radix` would take a
/// leading `+` as a sign.
pub fn parse_blob_location(location: &str) -> Option<(PeerId, [u8; ATTACHMENT_HASH_BYTES])> {
    let rest = location.strip_prefix(BLOB_LOCATION_SCHEME)?;
    let (relay, hash) = rest.split_once('/')?;
    let hex = hash.as_bytes();
    if hex.len() != ATTACHMENT_HASH_BYTES * 2 {
        return None;
    }
    let mut cipher_hash = [0u8; ATTACHMENT_HASH_BYTES];
    for (slot, pair) in cipher_hash.iter_mut().zip(hex.chunks_exact(2)) {
        *slot = hex_digit(pair[0])? << 4 | hex_digit(pair[1])?;
    }
    Some((PeerId::from_str(relay).ok()?, cipher_hash))
}

/// One strict hex digit: `0`..`9`, `a`..`f`, `A`..`F`, nothing else.
fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// The receive gate's rule for one location (spec §5): non-empty, at most
/// 512 bytes, visible ASCII. The scheme is not looked at.
pub fn check_location(location: &str) -> bool {
    !location.is_empty()
        && location.len() <= ATTACHMENT_LOCATION_MAX_BYTES
        && location.bytes().all(|byte| (0x21..=0x7E).contains(&byte))
}

/// A fresh file id: the hex name of a file on disk.
pub fn new_file_id() -> String {
    let mut id = [0u8; ATTACHMENT_HASH_BYTES];
    rand::rngs::OsRng.fill_bytes(&mut id);
    hex_lower(&id)
}

/// The receive gate (docs/15 §5): what fails it is dropped whole by the
/// caller — no row, no event, no ack. The location scheme is not checked:
/// an address this build cannot fetch is kept for one that can.
pub fn check_inbound(meta: &AttachmentMeta) -> Result<(), AttachmentError> {
    let shape = meta.version == ATTACHMENT_VERSION
        && meta.decrypt_key.len() == ATTACHMENT_KEY_BYTES
        && meta.nonce_salt.len() == ATTACHMENT_SALT_BYTES
        && meta.cipher_hash.len() == ATTACHMENT_HASH_BYTES
        && usize::try_from(meta.chunk_size) == Ok(ATTACHMENT_CHUNK_BYTES)
        && matches!(meta.kind, attachment_kind::FILE | attachment_kind::ORIGINAL)
        && match meta.thumb.as_deref() {
            None => true,
            Some(_) => matches!(meta.thumb_mime.as_str(), "image/jpeg" | "image/webp"),
        };
    if !shape {
        return Err(AttachmentError::Malformed);
    }
    if meta.plain_size == 0 || meta.plain_size > ATTACHMENT_MAX_RECEIVE_BYTES {
        return Err(AttachmentError::TooLarge);
    }
    if meta.chunk_count != chunk_count_of(meta.plain_size)
        || meta.cipher_size != cipher_size_of(meta.plain_size)
    {
        return Err(AttachmentError::Malformed);
    }
    if meta.locations.is_empty()
        || meta.locations.len() > ATTACHMENT_LOCATIONS_MAX
        || !meta
            .locations
            .iter()
            .all(|location| check_location(location))
    {
        return Err(AttachmentError::Malformed);
    }
    if meta
        .thumb
        .as_ref()
        .is_some_and(|thumb| thumb.len() > ATTACHMENT_THUMB_MAX_BYTES)
    {
        return Err(AttachmentError::TooLarge);
    }
    Ok(())
}

/// What the gate lets through but does not trust: the name is cut to
/// [`ATTACHMENT_NAME_MAX_CHARS`] characters without control characters,
/// a mime that is not 1–64 printable bytes reads as octet stream, and a
/// message without a thumb does not keep a thumb mime.
pub fn clean_inbound(meta: &mut AttachmentMeta) {
    let cleaned: String = meta
        .name
        .chars()
        .filter(|c| !c.is_control())
        .take(ATTACHMENT_NAME_MAX_CHARS)
        .collect();
    meta.name = if cleaned.is_empty() {
        "file".to_string()
    } else {
        cleaned
    };
    let mime_ok = !meta.mime.is_empty()
        && meta.mime.len() <= ATTACHMENT_MIME_MAX_BYTES
        && meta.mime.bytes().all(|byte| (0x20..=0x7E).contains(&byte));
    if !mime_ok {
        meta.mime = "application/octet-stream".to_string();
    }
    if meta.thumb.is_none() {
        meta.thumb_mime.clear();
    }
}

/// What this device is about to send, brought to what [`check_inbound`]
/// accepts from anyone else: the name and the mime as `clean_inbound`
/// leaves them, and a thumb that is not a JPEG or a WebP under
/// [`ATTACHMENT_THUMB_MAX_BYTES`] dropped with its mime — a thumb the
/// gate refuses would cost the whole message.
pub fn clean_outbound(meta: &mut AttachmentMeta) {
    clean_inbound(meta);
    let thumb_ok = meta
        .thumb
        .as_ref()
        .is_some_and(|thumb| thumb.len() <= ATTACHMENT_THUMB_MAX_BYTES)
        && matches!(meta.thumb_mime.as_str(), "image/jpeg" | "image/webp");
    if !thumb_ok {
        meta.thumb = None;
        meta.thumb_mime.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(seed: u8) -> AttachmentKey {
        AttachmentKey {
            key: [seed; 32],
            salt: [seed.wrapping_add(1); 8],
        }
    }

    fn plain_of(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn a_file_round_trips_chunk_by_chunk() {
        let key = key(7);
        let plain = plain_of(600_000);
        let count = check_plain_size(plain.len() as u64).expect("a normal file");
        assert_eq!(count, 3, "262144 + 262144 + 75712");
        for index in 0..count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let chunk = &plain[from..(from + ATTACHMENT_CHUNK_BYTES).min(plain.len())];
            let cipher = seal_chunk(&key, plain.len() as u64, index, count, chunk).expect("seals");
            assert_eq!(
                cipher.len(),
                chunk.len() + ATTACHMENT_TAG_BYTES,
                "no padding beyond the tag"
            );
            assert_eq!(
                open_chunk(&key, plain.len() as u64, index, count, &cipher).expect("opens"),
                chunk
            );
        }
    }

    #[test]
    fn a_reordered_chunk_fails_to_open() {
        let key = key(7);
        let plain = plain_of(300_000);
        let count = check_plain_size(300_000).unwrap();
        let second = seal_chunk(&key, 300_000, 1, count, &plain[262_144..]).unwrap();
        assert_eq!(
            open_chunk(&key, 300_000, 0, count, &second),
            Err(AttachmentError::NotOpened),
            "the index is in the nonce and the aad: a chunk cannot change place"
        );
    }

    #[test]
    fn a_truncated_file_fails_to_open() {
        let key = key(7);
        let plain = plain_of(300_000);
        let count = check_plain_size(300_000).unwrap();
        let first = seal_chunk(&key, 300_000, 0, count, &plain[..262_144]).unwrap();
        assert_eq!(
            open_chunk(&key, 200_000, 0, 1, &first),
            Err(AttachmentError::NotOpened),
            "another plain size"
        );
        assert_eq!(
            open_chunk(&key, 300_000, 0, 3, &first),
            Err(AttachmentError::NotOpened),
            "another chunk count"
        );
    }

    #[test]
    fn a_chunk_from_another_file_fails_to_open() {
        let plain = plain_of(10_000);
        let cipher = seal_chunk(&key(7), 10_000, 0, 1, &plain).unwrap();
        assert_eq!(
            open_chunk(&key(8), 10_000, 0, 1, &cipher),
            Err(AttachmentError::NotOpened),
            "another key and salt"
        );
    }

    #[test]
    fn the_last_chunk_may_be_short_and_its_length_is_checked() {
        assert_eq!(plain_len_of(600_000, 0, 3), ATTACHMENT_CHUNK_BYTES);
        assert_eq!(plain_len_of(600_000, 2, 3), 75_712);
        assert_eq!(
            plain_len_of(262_144, 0, 1),
            ATTACHMENT_CHUNK_BYTES,
            "an exact multiple has one full chunk"
        );
        let short = vec![0u8; 1000];
        assert_eq!(
            seal_chunk(&key(7), 600_000, 0, 3, &short),
            Err(AttachmentError::WrongLength),
            "a full chunk is the only thing that seals under index 0"
        );
    }

    #[test]
    fn an_empty_file_and_an_oversized_file_are_refused() {
        assert_eq!(
            check_plain_size(0),
            Err(AttachmentError::Empty),
            "nothing to send"
        );
        assert_eq!(
            check_plain_size(ATTACHMENT_MAX_PLAIN_BYTES),
            Ok(80),
            "the limit itself goes"
        );
        assert_eq!(
            check_plain_size(ATTACHMENT_MAX_PLAIN_BYTES + 1),
            Err(AttachmentError::TooLarge)
        );
    }

    #[test]
    fn sealing_twice_gives_the_same_cipher_and_the_digest_hashes_it() {
        let key = key(7);
        let plain = plain_of(300_000);
        let count = check_plain_size(300_000).unwrap();
        let mut digest = CipherDigest::new();
        let mut whole = Vec::new();
        for index in 0..count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let chunk = &plain[from..(from + ATTACHMENT_CHUNK_BYTES).min(plain.len())];
            let cipher = seal_chunk(&key, 300_000, index, count, chunk).unwrap();
            digest
                .push(&key, 300_000, index, count, chunk)
                .expect("in order");
            whole.extend_from_slice(&cipher);
        }
        assert_eq!(
            digest.finish().as_slice(),
            Sha256::digest(&whole).as_slice(),
            "SHA-256 of the cipher chunks in order"
        );
        assert_eq!(
            seal_chunk(&key, 300_000, 0, count, &plain[..262_144]).unwrap(),
            whole[..262_160],
            "the same file, key and salt seal to the same cipher"
        );
    }

    #[test]
    fn the_digest_refuses_a_chunk_out_of_order() {
        let key = key(7);
        let plain = plain_of(10);
        let mut digest = CipherDigest::new();
        assert_eq!(
            digest.push(&key, 20, 1, 2, &plain),
            Err(AttachmentError::OutOfOrder),
            "nothing before chunk 0"
        );
    }

    #[test]
    fn blob_locations_round_trip_and_foreign_schemes_are_kept() {
        let relay = libp2p::PeerId::random();
        let text = blob_location(&relay, &[0xab; 32]);
        assert!(text.starts_with("ocn-blob://"), "{text}");
        assert!(
            text.ends_with(&format!("/{}", "ab".repeat(32))),
            "the hash is lowercase hex: {text}"
        );
        let (back, hash) = parse_blob_location(&text).expect("parses");
        assert_eq!((back, hash), (relay, [0xab; 32]));
        assert_eq!(
            parse_blob_location("https://example.com/x"),
            None,
            "not ours: the downloader skips it"
        );
        assert_eq!(parse_blob_location("ocn-blob://nope/ab"), None);
        let (back, hash) = parse_blob_location(&format!("{BLOB_LOCATION_SCHEME}{relay}/{}", "AB".repeat(32)))
            .expect("uppercase is still hex");
        assert_eq!((back, hash), (relay, [0xab; 32]));
        let signed = format!("{BLOB_LOCATION_SCHEME}{relay}/{}", "+f".repeat(32));
        assert_eq!(
            parse_blob_location(&signed),
            None,
            "a sign is not a hex digit, whatever from_str_radix says"
        );
        assert_eq!(hex_lower(&[0x00, 0x0f, 0xff]), "000fff");
        assert!(
            check_location("ipfs://QmX"),
            "the receive gate does not look at the scheme"
        );
        assert!(!check_location(""), "never empty");
        assert!(!check_location(&"a".repeat(513)), "at most 512 bytes");
        assert!(!check_location("ocn-blob://a b"), "visible ASCII only");
    }

    use crate::chat_payload::AttachmentMeta;

    fn inbound_meta() -> AttachmentMeta {
        AttachmentMeta {
            version: ATTACHMENT_VERSION,
            name: "photo.jpg".into(),
            mime: "image/jpeg".into(),
            plain_size: 300_000,
            cipher_size: cipher_size_of(300_000),
            cipher_hash: vec![0xab; 32],
            decrypt_key: vec![0x11; 32],
            nonce_salt: vec![0x22; 8],
            chunk_size: ATTACHMENT_CHUNK_BYTES as u32,
            chunk_count: chunk_count_of(300_000),
            kind: attachment_kind::ORIGINAL,
            thumb: Some(vec![0xFF; 3_000]),
            thumb_mime: "image/webp".into(),
            locations: vec!["ocn-blob://relay/ab".into()],
            expires_at_ms: 1_800_000_000_000,
        }
    }

    #[test]
    fn a_sound_attachment_passes_the_gate_whatever_the_location_scheme() {
        assert_eq!(check_inbound(&inbound_meta()), Ok(()));
        let mut foreign = inbound_meta();
        foreign.locations = vec!["https://example.com/a".into(), "ipfs://QmX".into()];
        assert_eq!(
            check_inbound(&foreign),
            Ok(()),
            "the gate keeps what a later backend can fetch (spec §5)"
        );
    }

    #[test]
    fn the_gate_refuses_each_broken_rule() {
        #[allow(clippy::type_complexity)] // the table is the test's contract
        let cases: Vec<(&str, fn(&mut AttachmentMeta))> = vec![
            ("version", |m| m.version = 2),
            ("key length", |m| {
                m.decrypt_key.pop();
            }),
            ("salt length", |m| m.nonce_salt.push(0)),
            ("hash length", |m| m.cipher_hash.clear()),
            ("chunk size", |m| m.chunk_size = 131_072),
            ("chunk count", |m| m.chunk_count = 1),
            ("cipher size", |m| m.cipher_size -= 1),
            ("kind", |m| m.kind = 3),
            ("no location", |m| m.locations.clear()),
            ("five locations", |m| {
                m.locations = vec!["ocn-blob://a/b".into(); 5]
            }),
            ("a location with a space", |m| {
                m.locations = vec!["ocn-blob://a b/cd".into()]
            }),
            ("thumb mime", |m| m.thumb_mime = "text/html".into()),
        ];
        for (what, break_it) in cases {
            let mut meta = inbound_meta();
            break_it(&mut meta);
            assert_eq!(
                check_inbound(&meta),
                Err(AttachmentError::Malformed),
                "{what}"
            );
        }
        let mut huge = inbound_meta();
        huge.plain_size = ATTACHMENT_MAX_RECEIVE_BYTES + 1;
        assert_eq!(
            check_inbound(&huge),
            Err(AttachmentError::TooLarge),
            "over the receive limit"
        );
        let mut empty = inbound_meta();
        empty.plain_size = 0;
        assert_eq!(
            check_inbound(&empty),
            Err(AttachmentError::TooLarge),
            "nothing to download"
        );
        let mut fat_thumb = inbound_meta();
        fat_thumb.thumb = Some(vec![0; ATTACHMENT_THUMB_MAX_BYTES + 1]);
        assert_eq!(
            check_inbound(&fat_thumb),
            Err(AttachmentError::TooLarge),
            "thumb over 16 KB"
        );
    }

    #[test]
    fn a_long_or_dirty_name_is_cut_and_a_bad_mime_becomes_octet_stream() {
        let mut meta = inbound_meta();
        meta.name = format!("a\u{7}b{}", "x".repeat(400));
        meta.mime = "pdf\u{7}".into();
        clean_inbound(&mut meta);
        assert_eq!(
            meta.name.chars().count(),
            ATTACHMENT_NAME_MAX_CHARS,
            "cut to 255 characters"
        );
        assert!(!meta.name.contains('\u{7}'), "control characters are gone");
        assert!(meta.name.starts_with("abx"), "what is left keeps its order");
        assert_eq!(meta.mime, "application/octet-stream");
        let mut bare = inbound_meta();
        bare.thumb = None;
        clean_inbound(&mut bare);
        assert_eq!(bare.thumb_mime, "", "no thumb, no thumb mime");
        assert_eq!(bare.mime, "image/jpeg", "a good mime is kept");
    }

    #[test]
    fn a_thumb_the_gate_would_refuse_is_dropped_on_the_way_out() {
        let mut fat = inbound_meta();
        fat.thumb = Some(vec![0; ATTACHMENT_THUMB_MAX_BYTES + 1]);
        clean_outbound(&mut fat);
        assert!(
            fat.thumb.is_none() && fat.thumb_mime.is_empty(),
            "over 16 KB: the gate on the other side would refuse the whole message"
        );
        let mut odd = inbound_meta();
        odd.thumb_mime = "image/png".into();
        clean_outbound(&mut odd);
        assert!(odd.thumb.is_none() && odd.thumb_mime.is_empty(), "a mime the gate does not list");
        let mut good = inbound_meta();
        clean_outbound(&mut good);
        assert_eq!(
            (good.thumb.as_ref().map(Vec::len), good.thumb_mime.as_str()),
            (Some(3_000), "image/webp"),
            "a thumb that passes is kept"
        );
        let mut dirty = inbound_meta();
        dirty.name = "a\u{7}b".into();
        clean_outbound(&mut dirty);
        assert_eq!(dirty.name, "ab", "the name is cleaned like an inbound one");
    }

    #[test]
    fn a_file_id_is_64_lowercase_hex_characters() {
        let first = new_file_id();
        let second = new_file_id();
        assert_eq!(first.len(), 64);
        assert!(first
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')));
        assert_ne!(first, second);
    }
}
