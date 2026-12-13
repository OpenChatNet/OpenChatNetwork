//! Attachment rules of LAN direct transfer (spec 2026-12-12 §3, §6, §7):
//! the size limit by path, the `p2p://` location and the codes the file
//! card reads.
use std::str::FromStr;

use libp2p::PeerId;

use crate::attachment::{
    chunk_count_of, hex_lower, AttachmentError, AttachmentMeta, ATTACHMENT_HASH_BYTES,
    ATTACHMENT_MAX_PLAIN_BYTES, ATTACHMENT_MAX_RECEIVE_BYTES, BLOB_LOCATION_SCHEME,
};

/// The largest file this build sends at all — only by LAN direct transfer
/// (spec §0 ruling 4). 4 GiB is past `u32::MAX`: every byte length around
/// it is a `u64`.
pub const ATTACHMENT_DIRECT_MAX_PLAIN_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// `chat_attachments.fail_code`: this device's disk cannot hold the file.
pub const ATTACHMENT_FAIL_NO_SPACE: i32 = 9005;
/// `chat_attachments.fail_code`: the sender no longer offers the file.
pub const ATTACHMENT_FAIL_NOT_OFFERED: i32 = 9006;
/// A REMOTE row's wait reason, not a failure: the sender is not on this LAN.
pub const ATTACHMENT_WAIT_SENDER: i32 = 9007;
/// A REMOTE row's wait reason, not a failure: LAN direct transfer is off
/// on this device.
pub const ATTACHMENT_WAIT_NOT_ON_LAN: i32 = 9008;

/// `PeerBlobRefusal` by its wire number (docs/02).
pub const DIRECT_REFUSAL_NOT_ALLOWED: i32 = 1;
pub const DIRECT_REFUSAL_NOT_OFFERED: i32 = 2;
pub const DIRECT_REFUSAL_NO_SPACE: i32 = 3;
pub const DIRECT_REFUSAL_BUSY: i32 = 4;

/// The location scheme of LAN direct transfer (docs/15's reserved name).
pub const P2P_LOCATION_SCHEME: &str = "p2p://";

/// The size limit first, on both ends of the transfer: empty is refused,
/// and so is more than the path allows — 4 GiB with LAN direct transfer
/// on, [`ATTACHMENT_MAX_PLAIN_BYTES`] without. Answers the chunk count.
pub fn check_send_size(plain_size: u64, direct: bool) -> Result<u32, AttachmentError> {
    let cap = if direct { ATTACHMENT_DIRECT_MAX_PLAIN_BYTES } else { ATTACHMENT_MAX_PLAIN_BYTES };
    match plain_size {
        0 => Err(AttachmentError::Empty),
        size if size > cap => Err(AttachmentError::TooLarge),
        size => Ok(chunk_count_of(size)),
    }
}

/// `p2p://<sender PeerId>/<cipher hash>`: the cipher hash is the transfer's
/// id (spec §3, ★1).
pub fn p2p_location(sender: &PeerId, cipher_hash: &[u8; ATTACHMENT_HASH_BYTES]) -> String {
    format!("{P2P_LOCATION_SCHEME}{sender}/{}", hex_lower(cipher_hash))
}

/// The sender and the hash a `p2p://` location names; `None` for any other
/// scheme and for a malformed one.
pub fn parse_p2p_location(location: &str) -> Option<(PeerId, [u8; ATTACHMENT_HASH_BYTES])> {
    parse_hash_location(location, P2P_LOCATION_SCHEME)
}

/// `<scheme><peer>/<64 hex digits>`: the form both location schemes share.
pub(crate) fn parse_hash_location(location: &str, scheme: &str) -> Option<(PeerId, [u8; ATTACHMENT_HASH_BYTES])> {
    let rest = location.strip_prefix(scheme)?;
    let (peer, hash) = rest.split_once('/')?;
    let hex = hash.as_bytes();
    if hex.len() != ATTACHMENT_HASH_BYTES * 2 {
        return None;
    }
    let mut cipher_hash = [0u8; ATTACHMENT_HASH_BYTES];
    for (index, slot) in cipher_hash.iter_mut().enumerate() {
        let pair = &hex[2 * index..2 * index + 2];
        *slot = crate::attachment::hex_digit(pair[0])? << 4 | crate::attachment::hex_digit(pair[1])?;
    }
    Some((PeerId::from_str(peer).ok()?, cipher_hash))
}

/// Whether the message carries a well-formed direct location at all. The
/// location is acted on only after `ChatCore` checked its PeerId against
/// the message's sender (spec §3).
pub fn has_direct_location(meta: &AttachmentMeta) -> bool {
    meta.locations.iter().any(|location| parse_p2p_location(location).is_some())
}

/// A file that travels by LAN only (over 20 MiB): it has a direct location
/// and no relay one, so there is nothing to fall back to.
pub fn direct_only(meta: &AttachmentMeta) -> bool {
    has_direct_location(meta) && !meta.locations.iter().any(|location| location.starts_with(BLOB_LOCATION_SCHEME))
}

/// Whether the relay download may take this row. That path holds the whole
/// cipher stream in memory, so a row past the relay's receive limit is left
/// to the direct path whatever locations it carries.
pub fn relay_fetchable(meta: &AttachmentMeta) -> bool {
    meta.plain_size <= ATTACHMENT_MAX_RECEIVE_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachment::{
        blob_location, check_inbound, cipher_size_of, plain_len_of, AttachmentError,
        AttachmentKey, AttachmentMeta, ATTACHMENT_HASH_BYTES, ATTACHMENT_MAX_PLAIN_BYTES,
        ATTACHMENT_MAX_RECEIVE_BYTES, ATTACHMENT_VERSION, ATTACHMENT_CHUNK_BYTES,
    };

    const GIB: u64 = 1024 * 1024 * 1024;
    const FOUR_GIB: u64 = 4 * GIB;

    fn peer() -> PeerId {
        libp2p::identity::Keypair::generate_ed25519().public().to_peer_id()
    }

    #[test]
    fn four_gigabytes_pass_and_one_byte_more_is_refused() {
        assert_eq!(check_send_size(FOUR_GIB, true), Ok(16_384));
        assert_eq!(check_send_size(FOUR_GIB + 1, true), Err(AttachmentError::TooLarge));
        assert_eq!(check_send_size(ATTACHMENT_MAX_PLAIN_BYTES, false), Ok(80));
        assert_eq!(check_send_size(ATTACHMENT_MAX_PLAIN_BYTES + 1, false), Err(AttachmentError::TooLarge));
        assert_eq!(check_send_size(0, true), Err(AttachmentError::Empty));
    }

    #[test]
    fn a_p2p_location_round_trips() {
        let owner = peer();
        let hash = [0xab; ATTACHMENT_HASH_BYTES];
        let location = p2p_location(&owner, &hash);
        assert_eq!(location, format!("p2p://{owner}/{}", "ab".repeat(32)));
        assert_eq!(parse_p2p_location(&location), Some((owner, hash)));
        assert_eq!(parse_p2p_location(&location.replacen("p2p://", "ocn-blob://", 1)), None);
        assert_eq!(parse_p2p_location("p2p://not-a-peer/abab"), None);
        assert_eq!(parse_p2p_location(&format!("p2p://{owner}/{}", "ab".repeat(31))), None);
        assert_eq!(parse_p2p_location(&format!("p2p://{owner}/{}", "zz".repeat(32))), None);
    }

    #[test]
    fn a_file_is_direct_only_when_it_has_no_relay_location() {
        let owner = peer();
        let mut meta = AttachmentMeta::default();
        meta.locations.push(blob_location(&owner, &[1; ATTACHMENT_HASH_BYTES]));
        assert!(!has_direct_location(&meta));
        meta.locations.push(p2p_location(&owner, &[2; ATTACHMENT_HASH_BYTES]));
        assert!(has_direct_location(&meta));
        assert!(!direct_only(&meta));
        meta.locations.remove(0);
        assert!(direct_only(&meta));
    }

    #[test]
    fn a_file_over_the_relay_limit_is_never_fetched_over_a_relay() {
        let owner = peer();
        let mut meta = AttachmentMeta {
            plain_size: ATTACHMENT_MAX_RECEIVE_BYTES,
            ..AttachmentMeta::default()
        };
        meta.locations.push(blob_location(&owner, &[1; ATTACHMENT_HASH_BYTES]));
        assert!(relay_fetchable(&meta));
        meta.plain_size += 1;
        assert!(!relay_fetchable(&meta));
    }

    /// A meta shaped the way a sender builds one, for any plain size.
    fn shaped(plain_size: u64, _hash: u8) -> AttachmentMeta {
        let key = AttachmentKey { key: [7; 32], salt: [8; 8] };
        let chunk_count = crate::attachment::chunk_count_of(plain_size);
        let mut digest = crate::attachment::CipherDigest::new();
        digest.push(&key, plain_size, 0, chunk_count, &vec![0u8; plain_len_of(plain_size, 0, chunk_count)]).unwrap();
        AttachmentMeta {
            version: ATTACHMENT_VERSION,
            name: "a.bin".into(),
            mime: "application/octet-stream".into(),
            plain_size,
            cipher_size: cipher_size_of(plain_size),
            cipher_hash: digest.finish().to_vec(),
            decrypt_key: key.key.to_vec(),
            nonce_salt: key.salt.to_vec(),
            chunk_size: ATTACHMENT_CHUNK_BYTES as u32,
            chunk_count,
            kind: crate::attachment::attachment_kind::FILE,
            thumb: None,
            thumb_mime: String::new(),
            locations: Vec::new(),
            expires_at_ms: 0,
        }
    }

    #[test]
    fn the_inbound_gate_lets_a_four_gigabyte_file_in_only_with_a_direct_location() {
        let owner = peer();
        let mut meta = shaped(FOUR_GIB, 0);
        assert_eq!(check_inbound(&meta), Err(AttachmentError::TooLarge));
        meta.locations.push(p2p_location(&owner, &[9; ATTACHMENT_HASH_BYTES]));
        assert_eq!(check_inbound(&meta), Ok(()));
        let mut bigger = shaped(FOUR_GIB + 1, 0);
        bigger.locations.push(p2p_location(&owner, &[9; ATTACHMENT_HASH_BYTES]));
        assert_eq!(check_inbound(&bigger), Err(AttachmentError::TooLarge));
        assert_eq!(check_inbound(&shaped(ATTACHMENT_MAX_RECEIVE_BYTES + 1, 0)), Err(AttachmentError::TooLarge));
    }
}
