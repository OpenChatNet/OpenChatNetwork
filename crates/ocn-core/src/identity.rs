use ed25519_dalek::{SigningKey, VerifyingKey};
use ocn_proto::v1::{DeviceCertificate, DeviceCertificateClaims};
use ocn_proto::wire_sign::{
    domain_sha256, sign_wire_bytes, verify_and_decode, DOMAIN_DEVICE_CERT, DOMAIN_DEVICE_ID,
    DOMAIN_USER_ID,
};
use prost::Message;
use rand::rngs::OsRng;

use crate::error::OcnError;

const CERT_VERSION: u32 = 1;

pub fn user_id_from_public_key(root_public_key: &[u8; 32]) -> [u8; 32] {
    domain_sha256(DOMAIN_USER_ID, root_public_key)
}

pub fn device_id_from(user_id: &[u8; 32], device_public_key: &[u8; 32]) -> [u8; 32] {
    let mut body = Vec::with_capacity(64);
    body.extend_from_slice(user_id);
    body.extend_from_slice(device_public_key);
    domain_sha256(DOMAIN_DEVICE_ID, &body)
}

pub struct RootIdentity {
    signing_key: SigningKey,
}

impl RootIdentity {
    pub fn generate() -> Self {
        Self {
            signing_key: SigningKey::generate(&mut OsRng),
        }
    }

    pub fn from_secret(secret: [u8; 32]) -> Self {
        Self {
            signing_key: SigningKey::from_bytes(&secret),
        }
    }

    pub fn secret_bytes(&self) -> [u8; 32] {
        self.signing_key.to_bytes()
    }

    pub fn public_key(&self) -> [u8; 32] {
        self.signing_key.verifying_key().to_bytes()
    }

    pub fn user_id(&self) -> [u8; 32] {
        user_id_from_public_key(&self.public_key())
    }

    pub fn sign(&self, domain: &[u8], body_bytes: &[u8]) -> [u8; 64] {
        sign_wire_bytes(&self.signing_key, domain, body_bytes)
    }

    pub fn issue_device_certificate(
        &self,
        device_public_key: [u8; 32],
        device_peer_id: &[u8],
        device_name: &str,
        issued_at_ms: u64,
        expires_at_ms: u64,
    ) -> DeviceCertificate {
        let user_id = self.user_id();
        let claims = DeviceCertificateClaims {
            cert_version: CERT_VERSION,
            user_id: user_id.to_vec(),
            root_public_key: self.public_key().to_vec(),
            device_id: device_id_from(&user_id, &device_public_key).to_vec(),
            device_peer_id: device_peer_id.to_vec(),
            device_public_key: device_public_key.to_vec(),
            device_name: device_name.to_string(),
            issued_at_ms,
            expires_at_ms,
        };
        let claims_bytes = claims.encode_to_vec();
        let signature = self.sign(DOMAIN_DEVICE_CERT, &claims_bytes).to_vec();
        DeviceCertificate {
            claims_bytes,
            signature,
        }
    }
}

pub struct DeviceIdentity {
    signing_key: SigningKey,
}

impl DeviceIdentity {
    pub fn generate() -> Self {
        Self {
            signing_key: SigningKey::generate(&mut OsRng),
        }
    }

    pub fn from_secret(secret: [u8; 32]) -> Self {
        Self {
            signing_key: SigningKey::from_bytes(&secret),
        }
    }

    pub fn public_key(&self) -> [u8; 32] {
        self.signing_key.verifying_key().to_bytes()
    }

    pub fn sign(&self, domain: &[u8], body_bytes: &[u8]) -> [u8; 64] {
        sign_wire_bytes(&self.signing_key, domain, body_bytes)
    }

    /// Sign raw bytes with the device key, no domain separation.
    ///
    /// MLS signs TLS-serialized structures that carry their own framing, so
    /// the OpenMLS signer must produce a plain Ed25519 signature — unlike
    /// the wire envelope signature, which is domain-separated via
    /// `sign_wire_bytes`.
    pub fn sign_raw(&self, payload: &[u8]) -> [u8; 64] {
        use ed25519_dalek::Signer as _;
        self.signing_key.sign(payload).to_bytes()
    }
}

pub fn verify_device_certificate(
    cert: &DeviceCertificate,
    expected_user_id: &[u8; 32],
    now_ms: u64,
) -> Result<DeviceCertificateClaims, OcnError> {
    let claims = DeviceCertificateClaims::decode(cert.claims_bytes.as_slice())
        .map_err(|_| OcnError::InvalidFormat)?;

    let root_public_key: [u8; 32] = claims
        .root_public_key
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidSignature)?;

    if claims.user_id != expected_user_id
        || user_id_from_public_key(&root_public_key) != *expected_user_id
    {
        return Err(OcnError::InvalidSignature);
    }

    let device_public_key: [u8; 32] = claims
        .device_public_key
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidSignature)?;
    if claims.device_id != device_id_from(expected_user_id, &device_public_key) {
        return Err(OcnError::InvalidSignature);
    }

    if now_ms < claims.issued_at_ms || now_ms > claims.expires_at_ms {
        return Err(OcnError::InvalidTimestamp);
    }

    let root_key = VerifyingKey::from_bytes(&root_public_key).map_err(|_| OcnError::InvalidSignature)?;
    let _: DeviceCertificateClaims = verify_and_decode(
        root_key.as_bytes(),
        DOMAIN_DEVICE_CERT,
        &cert.claims_bytes,
        &cert.signature,
    )?;
    Ok(claims)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_proto::wire_sign::{domain_sha256, DOMAIN_USER_ID};
    use prost::Message;

    const NOW: u64 = 1_800_000_000_000;
    const DAY: u64 = 86_400_000;

    fn certificate(root: &RootIdentity, device: &DeviceIdentity) -> DeviceCertificate {
        root.issue_device_certificate(
            device.public_key(),
            b"peer-device-1",
            "laptop",
            NOW - DAY,
            NOW + DAY,
        )
    }

    #[test]
    fn user_id_is_domain_separated_hash_of_root_public_key() {
        let root = RootIdentity::from_secret([1u8; 32]);
        assert_eq!(
            root.user_id(),
            domain_sha256(DOMAIN_USER_ID, &root.public_key())
        );
    }

    #[test]
    fn valid_certificate_verifies_for_its_user() {
        let root = RootIdentity::from_secret([1u8; 32]);
        let device = DeviceIdentity::from_secret([2u8; 32]);
        let claims =
            verify_device_certificate(&certificate(&root, &device), &root.user_id(), NOW).unwrap();
        assert_eq!(claims.device_public_key, device.public_key().to_vec());
        assert_eq!(claims.device_name, "laptop");
        assert_eq!(
            claims.device_id,
            device_id_from(&root.user_id(), &device.public_key()).to_vec()
        );
    }

    #[test]
    fn certificate_for_another_user_is_rejected() {
        let root = RootIdentity::from_secret([1u8; 32]);
        let other = RootIdentity::from_secret([9u8; 32]);
        let device = DeviceIdentity::from_secret([2u8; 32]);
        assert_eq!(
            verify_device_certificate(&certificate(&root, &device), &other.user_id(), NOW),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn expired_certificate_is_rejected() {
        let root = RootIdentity::from_secret([1u8; 32]);
        let device = DeviceIdentity::from_secret([2u8; 32]);
        assert_eq!(
            verify_device_certificate(&certificate(&root, &device), &root.user_id(), NOW + 2 * DAY),
            Err(OcnError::InvalidTimestamp)
        );
    }

    #[test]
    fn not_yet_valid_certificate_is_rejected() {
        let root = RootIdentity::from_secret([1u8; 32]);
        let device = DeviceIdentity::from_secret([2u8; 32]);
        assert_eq!(
            verify_device_certificate(&certificate(&root, &device), &root.user_id(), NOW - 2 * DAY),
            Err(OcnError::InvalidTimestamp)
        );
    }

    #[test]
    fn tampered_claims_are_rejected() {
        let root = RootIdentity::from_secret([1u8; 32]);
        let device = DeviceIdentity::from_secret([2u8; 32]);
        let mut cert = certificate(&root, &device);
        let mut claims = DeviceCertificateClaims::decode(cert.claims_bytes.as_slice()).unwrap();
        claims.device_name = "evil".into();
        cert.claims_bytes = claims.encode_to_vec();
        assert_eq!(
            verify_device_certificate(&cert, &root.user_id(), NOW),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn malformed_claims_bytes_are_invalid_format() {
        let root = RootIdentity::from_secret([1u8; 32]);
        let device = DeviceIdentity::from_secret([2u8; 32]);
        let mut cert = certificate(&root, &device);
        cert.claims_bytes = vec![0xff, 0xff, 0xff];
        assert_eq!(
            verify_device_certificate(&cert, &root.user_id(), NOW),
            Err(OcnError::InvalidFormat)
        );
    }
}
