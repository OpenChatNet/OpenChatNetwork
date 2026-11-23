//! BIP-39 identity derivation (spec M5.1 §2): a 24-word mnemonic is the
//! master secret; root keys come from the entropy directly, device keys are
//! domain-separated so restore reproduces the exact PeerID.

use bip39::{Language, Mnemonic};
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_proto::v1::DeviceCertificate;
use rand::RngCore;
use sha2::{Digest, Sha256};

pub const DEVICE_DERIVE_DOMAIN: &[u8] = b"OCN-DEVICE-0";

pub const INVITE_ROUTE_DOMAIN: &[u8] = b"OCN-INVITE-V1";

pub struct ChatIdentity {
    pub root: RootIdentity,
    pub device: DeviceIdentity,
    pub cert: DeviceCertificate,
    /// Blind salt for the deterministic invite route.
    pub invite_route_salt: [u8; 32],
    /// Capability invite route derived from the root identity & invite_route_salt
    /// (`SHA256("OCN-ROUTE-V2" || root_public_key || invite_route_salt)`).
    pub invite_route_id: [u8; 32],
}

// Manual Debug prints public material only — the signing keys behind
// RootIdentity/DeviceIdentity must never reach logs (spec §2).
impl std::fmt::Debug for ChatIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatIdentity")
            .field("user_id", &self.root.user_id())
            .field("root_public_key", &self.root.public_key())
            .field("device_public_key", &self.device.public_key())
            .finish()
    }
}

/// Multihash PeerId bytes of a device key — mirrors the M4 helper in
/// ocn-client (mls.rs `peer_id_bytes`) so certificate device_peer_id matches
/// relay gate bindings (ticket claims / sender_peer_id).
pub(crate) fn peer_id_bytes(device_pk: &[u8; 32]) -> Vec<u8> {
    ocn_net::peer_id_from_ed25519(device_pk)
        .expect("32-byte ed25519 key always yields a PeerId")
        .to_bytes()
        .to_vec()
}

pub fn device_secret_from(root_secret: &[u8; 32]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(DEVICE_DERIVE_DOMAIN);
    h.update(root_secret);
    h.finalize().into()
}

/// Deterministic blind salt for the invite route.
pub fn invite_route_salt(root_secret: &[u8; 32]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(INVITE_ROUTE_DOMAIN);
    h.update(root_secret);
    h.finalize().into()
}

/// Deterministic invite route bound to `root.public_key()` via
/// `route_id_from_issuer_and_salt(root_pk, invite_route_salt)`.
pub fn invite_route_id(root_secret: &[u8; 32]) -> [u8; 32] {
    let root = RootIdentity::from_secret(*root_secret);
    let salt = invite_route_salt(root_secret);
    ocn_core::route::route_id_from_issuer_and_salt(&root.public_key(), &salt)
}

/// Parse a mnemonic phrase and return its entropy as the root secret.
pub fn root_secret_from_mnemonic(phrase: &str) -> Result<[u8; 32], IdentityError> {
    let mnemonic = Mnemonic::parse_in(Language::English, phrase)
        .map_err(|_| IdentityError::BadMnemonic)?;
    let entropy = mnemonic.to_entropy();
    entropy
        .try_into()
        .map_err(|_| IdentityError::BadMnemonic)
}

/// Fresh 24-word mnemonic (256-bit entropy).
pub fn generate_mnemonic() -> Mnemonic {
    let mut entropy = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut entropy);
    Mnemonic::from_entropy(&entropy).expect("32B entropy always builds a valid mnemonic")
}

/// Derive the full chat identity (root + device + signed certificate) from
/// a root secret. Deterministic: the same secret reproduces the same PeerID.
pub fn identity_from_secret(root_secret: [u8; 32]) -> ChatIdentity {
    let root = RootIdentity::from_secret(root_secret);
    let device = DeviceIdentity::from_secret(device_secret_from(&root_secret));
    let now = now_ms();
    let cert = root.issue_device_certificate(
        device.public_key(),
        &peer_id_bytes(&device.public_key()),
        "desktop-0",
        now,
        now + 86_400_000 * 365,
    );
    let salt = invite_route_salt(&root_secret);
    let route = ocn_core::route::route_id_from_issuer_and_salt(&root.public_key(), &salt);
    ChatIdentity {
        root,
        device,
        cert,
        invite_route_salt: salt,
        invite_route_id: route,
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    #[error("invalid mnemonic phrase")]
    BadMnemonic,
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_core::identity::verify_device_certificate as verify_cert;

    const NOW: u64 = 1_800_000_000_000;

    #[test]
    fn known_vector_root_secret_from_mnemonic() {
        // Official BIP-39 test vector: 24 words from all-zero entropy.
        let phrase = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon art";
        let secret = root_secret_from_mnemonic(phrase).expect("valid 24-word phrase");
        assert_eq!(secret, [0u8; 32], "all-zero entropy vector");
        assert!(matches!(
            root_secret_from_mnemonic("not a mnemonic"),
            Err(IdentityError::BadMnemonic)
        ));
    }

    #[test]
    fn restore_reproduces_root_and_device_identity() {
        let phrase = generate_mnemonic().to_string();
        let s1 = root_secret_from_mnemonic(&phrase).expect("recover");
        let s2 = root_secret_from_mnemonic(&phrase).expect("recover again");
        assert_eq!(s1, s2, "BIP-39 is deterministic");
        let a = identity_from_secret(s1);
        let b = identity_from_secret(s2);
        assert_eq!(a.root.public_key(), b.root.public_key());
        assert_eq!(a.device.public_key(), b.device.public_key());
        // claims_bytes embeds issued_at_ms (wall clock), so cert bytes are
        // only deterministic per-millisecond — key determinism is the
        // restore guarantee, cert freshness is checked by the verify test.
        // Device key is domain-derived, not random.
        assert_eq!(
            a.device.public_key(),
            DeviceIdentity::from_secret(device_secret_from(&s1)).public_key()
        );
    }

    #[test]
    fn invite_route_is_deterministic_domain_separated_and_per_identity() {
        let a = invite_route_id(&[1u8; 32]);
        assert_eq!(a, invite_route_id(&[1u8; 32]), "same secret -> same route (mnemonic restore recovers it)");
        assert_ne!(a, invite_route_id(&[2u8; 32]), "different secret -> different route");
        let mut raw = sha2::Sha256::new();
        raw.update([1u8; 32]);
        let bare: [u8; 32] = raw.finalize().into();
        assert_ne!(a, bare, "domain separation from a bare secret hash");
        let id = identity_from_secret([1u8; 32]);
        assert_eq!(id.invite_route_id, a, "ChatIdentity carries the derived route");
    }

    #[test]
    fn issued_certificate_verifies_against_own_root() {
        let id = identity_from_secret([9u8; 32]);
        let claims = verify_cert(&id.cert, &id.root.user_id(), NOW).expect("cert verifies");
        assert_eq!(claims.device_public_key.to_vec(), id.device.public_key().to_vec());
        // device_peer_id must be the multihash PeerId form, not raw pk.
        assert_eq!(claims.device_peer_id, peer_id_bytes(&id.device.public_key()));
        assert_ne!(claims.device_peer_id, id.device.public_key().to_vec());
    }

    #[test]
    fn mnemonic_never_leaks_into_debug_or_errors() {
        let phrase = generate_mnemonic();
        let err = root_secret_from_mnemonic("garbage words here").unwrap_err();
        let err_text = format!("{err:?} {err}");
        assert!(!err_text.contains("garbage"), "error must not echo input");
        // bip39 masks the phrase in Debug (only lang is printed) — pin it.
        let dbg = format!("{:?}", phrase);
        assert!(!dbg.contains(&phrase.to_string()), "Debug must not print the phrase");
    }
}
