//! OpenMLS signer backed by the OCN device identity.
//!
//! The MLS group signature key is the same Ed25519 key that signs
//! `MessageEnvelope`s on the wire, so a leaf credential's public key is
//! always the relay-verifiable sender device key. The signer holds no
//! state and never writes to MLS storage (spec §2.7).

use openmls::credentials::BasicCredential;
use openmls_traits::signatures::{Signer, SignerError};
use openmls_traits::types::SignatureScheme;

use crate::identity::DeviceIdentity;

/// MLS signer over the device Ed25519 key.
pub struct OcnSigner<'a> {
    device: &'a DeviceIdentity,
}

impl<'a> OcnSigner<'a> {
    pub fn new(device: &'a DeviceIdentity) -> Self {
        Self { device }
    }

    /// The wrapped device identity, for envelope building on the send path.
    pub fn device(&self) -> &'a DeviceIdentity {
        self.device
    }

    /// BasicCredential identity bytes: `user_id || device_public_key` (64B).
    /// `members()` enumeration recovers the three-tier identity from this
    /// (spec §2.7).
    pub fn credential_identity(user_id: &[u8; 32], device_public_key: &[u8; 32]) -> Vec<u8> {
        let mut identity = Vec::with_capacity(64);
        identity.extend_from_slice(user_id);
        identity.extend_from_slice(device_public_key);
        identity
    }

    /// Build the leaf credential for this device under the given user.
    pub fn credential(
        user_id: &[u8; 32],
        device: &DeviceIdentity,
    ) -> openmls::credentials::CredentialWithKey {
        let credential = BasicCredential::new(Self::credential_identity(user_id, &device.public_key()));
        openmls::credentials::CredentialWithKey {
            credential: credential.into(),
            signature_key: device.public_key().to_vec().into(),
        }
    }
}

impl Signer for OcnSigner<'_> {
    fn sign(&self, payload: &[u8]) -> Result<Vec<u8>, SignerError> {
        Ok(self.device.sign_raw(payload).to_vec())
    }

    fn signature_scheme(&self) -> SignatureScheme {
        SignatureScheme::ED25519
    }
}

#[cfg(all(test, feature = "mls"))]
mod tests {
    use super::*;
    use ed25519_dalek::Verifier;

    #[test]
    fn signer_uses_ed25519_scheme() {
        let device = DeviceIdentity::from_secret([2u8; 32]);
        let signer = OcnSigner::new(&device);
        assert_eq!(signer.signature_scheme(), SignatureScheme::ED25519);
    }

    #[test]
    fn signature_verifies_against_device_public_key() {
        let device = DeviceIdentity::from_secret([3u8; 32]);
        let signer = OcnSigner::new(&device);
        let signature = signer.sign(b"mls payload").unwrap();
        let verifying_key =
            ed25519_dalek::VerifyingKey::from_bytes(&device.public_key()).unwrap();
        verifying_key
            .verify(
                b"mls payload",
                &ed25519_dalek::Signature::from_slice(&signature).expect("64-byte signature"),
            )
            .expect("signature must verify under the device key");
    }

    #[test]
    fn tampered_payload_is_rejected() {
        let device = DeviceIdentity::from_secret([3u8; 32]);
        let signer = OcnSigner::new(&device);
        let signature = signer.sign(b"mls payload").unwrap();
        let verifying_key =
            ed25519_dalek::VerifyingKey::from_bytes(&device.public_key()).unwrap();
        assert!(verifying_key
            .verify(
                b"tampered",
                &ed25519_dalek::Signature::from_slice(&signature).expect("64-byte signature")
            )
            .is_err());
    }

    #[test]
    fn credential_identity_is_user_id_concat_device_key() {
        let device = DeviceIdentity::from_secret([4u8; 32]);
        let user_id = [9u8; 32];
        let identity = OcnSigner::credential_identity(&user_id, &device.public_key());
        assert_eq!(identity.len(), 64);
        assert_eq!(&identity[..32], &user_id);
        assert_eq!(&identity[32..], &device.public_key());
    }

    #[test]
    fn credential_carries_device_public_key() {
        let device = DeviceIdentity::from_secret([5u8; 32]);
        let user_id = [8u8; 32];
        let credential = OcnSigner::credential(&user_id, &device);
        assert_eq!(credential.signature_key.as_slice(), &device.public_key());
    }
}
