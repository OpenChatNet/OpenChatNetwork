use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use prost::Message;
use sha2::{Digest, Sha256};

pub const DOMAIN_USER_ID: &[u8] = b"OCN-USER-ID-V1";
pub const DOMAIN_DEVICE_ID: &[u8] = b"OCN-DEVICE-ID-V1";
pub const DOMAIN_DEVICE_CERT: &[u8] = b"OCN-DEVICE-CERT-V1";
pub const DOMAIN_RELAY_ADV: &[u8] = b"OCN-RELAY-ADV-V1";
pub const DOMAIN_ROUTE_ID: &[u8] = b"OCN-ROUTE-V1";
pub const DOMAIN_ROUTE_SALT: &[u8] = b"OCN-ROUTE-SALT-V1";
pub const DOMAIN_ROUTE_V2: &[u8] = b"OCN-ROUTE-V2";
pub const DOMAIN_TOPIC_ID: &[u8] = b"OCN-TOPIC-V1";
pub const DOMAIN_TICKET: &[u8] = b"OCN-TICKET-V1";
pub const DOMAIN_MSG_ID: &[u8] = b"OCN-MSG-ID-V1";
pub const DOMAIN_ENVELOPE_SIG: &[u8] = b"OCN-ENVELOPE-SIG-V1";
pub const DOMAIN_RELAY_RECEIPT: &[u8] = b"OCN-RELAY-RECEIPT-V1";
pub const DOMAIN_DELIVERY_ACK: &[u8] = b"OCN-DELIVERY-ACK-V1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    #[error("invalid public key")]
    InvalidPublicKey,
    #[error("signature verification failed")]
    InvalidSignature,
    #[error("protobuf decode failed")]
    Decode,
}

fn preimage(domain: &[u8], body_bytes: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(domain.len() + body_bytes.len());
    buf.extend_from_slice(domain);
    buf.extend_from_slice(body_bytes);
    buf
}

pub fn domain_sha256(domain: &[u8], body_bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(preimage(domain, body_bytes)).into()
}

pub fn sign_wire_bytes(signing_key: &SigningKey, domain: &[u8], body_bytes: &[u8]) -> [u8; 64] {
    signing_key.sign(&preimage(domain, body_bytes)).to_bytes()
}

pub fn verify_wire_bytes(
    public_key: &[u8],
    domain: &[u8],
    body_bytes: &[u8],
    signature: &[u8],
) -> Result<(), WireError> {
    let key_bytes: [u8; 32] = public_key
        .try_into()
        .map_err(|_| WireError::InvalidPublicKey)?;
    let verifying_key =
        VerifyingKey::from_bytes(&key_bytes).map_err(|_| WireError::InvalidPublicKey)?;
    let signature = Signature::from_slice(signature).map_err(|_| WireError::InvalidSignature)?;
    verifying_key
        .verify(&preimage(domain, body_bytes), &signature)
        .map_err(|_| WireError::InvalidSignature)
}

pub fn verify_and_decode<T: Message + Default>(
    public_key: &[u8],
    domain: &[u8],
    body_bytes: &[u8],
    signature: &[u8],
) -> Result<T, WireError> {
    verify_wire_bytes(public_key, domain, body_bytes, signature)?;
    T::decode(body_bytes).map_err(|_| WireError::Decode)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::ProtocolVersion;

    fn key() -> SigningKey {
        SigningKey::from_bytes(&[7u8; 32])
    }

    fn body() -> Vec<u8> {
        ProtocolVersion { major: 1, minor: 2, patch: 3 }.encode_to_vec()
    }

    #[test]
    fn domain_sha256_matches_manual_concatenation() {
        let expected: [u8; 32] = Sha256::digest([DOMAIN_MSG_ID, &body()].concat()).into();
        assert_eq!(domain_sha256(DOMAIN_MSG_ID, &body()), expected);
    }

    #[test]
    fn domain_sha256_is_domain_separated() {
        assert_ne!(
            domain_sha256(DOMAIN_MSG_ID, &body()),
            domain_sha256(DOMAIN_ENVELOPE_SIG, &body())
        );
    }

    #[test]
    fn signed_wire_bytes_verify_with_matching_key_and_domain() {
        let sk = key();
        let pk = sk.verifying_key().to_bytes();
        let sig = sign_wire_bytes(&sk, DOMAIN_ENVELOPE_SIG, &body());
        assert_eq!(verify_wire_bytes(&pk, DOMAIN_ENVELOPE_SIG, &body(), &sig), Ok(()));
    }

    #[test]
    fn tampered_body_fails_verification() {
        let sk = key();
        let pk = sk.verifying_key().to_bytes();
        let sig = sign_wire_bytes(&sk, DOMAIN_ENVELOPE_SIG, &body());
        let mut tampered = body();
        tampered[0] ^= 0x01;
        assert_eq!(
            verify_wire_bytes(&pk, DOMAIN_ENVELOPE_SIG, &tampered, &sig),
            Err(WireError::InvalidSignature)
        );
    }

    #[test]
    fn wrong_domain_fails_verification() {
        let sk = key();
        let pk = sk.verifying_key().to_bytes();
        let sig = sign_wire_bytes(&sk, DOMAIN_ENVELOPE_SIG, &body());
        assert_eq!(
            verify_wire_bytes(&pk, DOMAIN_RELAY_RECEIPT, &body(), &sig),
            Err(WireError::InvalidSignature)
        );
    }

    #[test]
    fn malformed_public_key_is_rejected() {
        assert_eq!(
            verify_wire_bytes(&[0u8; 5], DOMAIN_ENVELOPE_SIG, &body(), &[0u8; 64]),
            Err(WireError::InvalidPublicKey)
        );
    }

    #[test]
    fn verify_and_decode_returns_message_when_signature_is_valid() {
        let sk = key();
        let pk = sk.verifying_key().to_bytes();
        let sig = sign_wire_bytes(&sk, DOMAIN_ENVELOPE_SIG, &body());
        let decoded: ProtocolVersion =
            verify_and_decode(&pk, DOMAIN_ENVELOPE_SIG, &body(), &sig).unwrap();
        assert_eq!(decoded, ProtocolVersion { major: 1, minor: 2, patch: 3 });
    }

    #[test]
    fn verify_and_decode_checks_signature_before_decoding() {
        let pk = key().verifying_key().to_bytes();
        let result: Result<ProtocolVersion, _> =
            verify_and_decode(&pk, DOMAIN_ENVELOPE_SIG, &body(), &[0u8; 64]);
        assert_eq!(result, Err(WireError::InvalidSignature));
    }
}
