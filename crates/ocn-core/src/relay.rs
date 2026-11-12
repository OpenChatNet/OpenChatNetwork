use ocn_proto::v1::{
    ProtocolVersion, Reachability, RelayAdvertisement, RelayAdvertisementBody, RelayLimits,
    RelayReceipt, RelayReceiptBody,
};
use ocn_proto::wire_sign::{
    verify_and_decode, verify_wire_bytes, DOMAIN_RELAY_ADV, DOMAIN_RELAY_RECEIPT,
};
use prost::Message;

use crate::error::OcnError;
use crate::identity::DeviceIdentity;

/// Sequence number reported when the original `local_sequence` can no longer be determined.
/// Valid relay sequences start at 1, so 0 is never a real position.
pub const UNKNOWN_SEQUENCE: u64 = 0;

pub struct AdvertisementSpec {
    pub addresses: Vec<String>,
    pub limits: RelayLimits,
    pub reachability: Reachability,
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
}

pub fn sign_advertisement(
    identity: &DeviceIdentity,
    relay_id: &[u8],
    spec: AdvertisementSpec,
) -> RelayAdvertisement {
    let body = RelayAdvertisementBody {
        protocol_version: Some(ProtocolVersion {
            major: 1,
            minor: 0,
            patch: 0,
        }),
        relay_id: relay_id.to_vec(),
        public_key: identity.public_key().to_vec(),
        addresses: spec.addresses,
        capabilities: vec!["relay".into()],
        limits: Some(spec.limits),
        reachability: spec.reachability as i32,
        operator_id: vec![],
        region: String::new(),
        issued_at_ms: spec.issued_at_ms,
        expires_at_ms: spec.expires_at_ms,
    };
    let body_bytes = body.encode_to_vec();
    let signature = identity.sign(DOMAIN_RELAY_ADV, &body_bytes).to_vec();
    RelayAdvertisement {
        body_bytes,
        signature,
    }
}

pub fn verify_advertisement(
    advertisement: &RelayAdvertisement,
    expected_relay_id: &[u8],
    now_ms: u64,
) -> Result<RelayAdvertisementBody, OcnError> {
    let body = RelayAdvertisementBody::decode(advertisement.body_bytes.as_slice())
        .map_err(|_| OcnError::InvalidFormat)?;
    verify_wire_bytes(
        &body.public_key,
        DOMAIN_RELAY_ADV,
        &advertisement.body_bytes,
        &advertisement.signature,
    )?;
    if body.relay_id != expected_relay_id {
        return Err(OcnError::InvalidPeerId);
    }
    if now_ms > body.expires_at_ms {
        return Err(OcnError::InvalidTimestamp);
    }
    Ok(body)
}

pub fn sign_receipt(identity: &DeviceIdentity, body: &RelayReceiptBody) -> RelayReceipt {
    let body_bytes = body.encode_to_vec();
    let signature = identity.sign(DOMAIN_RELAY_RECEIPT, &body_bytes).to_vec();
    RelayReceipt {
        body_bytes,
        signature,
    }
}

pub fn verify_receipt(
    receipt: &RelayReceipt,
    relay_public_key: &[u8; 32],
) -> Result<RelayReceiptBody, OcnError> {
    Ok(verify_and_decode(
        relay_public_key,
        DOMAIN_RELAY_RECEIPT,
        &receipt.body_bytes,
        &receipt.signature,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    const RELAY_ID: &[u8] = b"relay-peer-id-bytes";
    const NOW: u64 = 1_800_000_000_000;
    const MIN: u64 = 60_000;

    fn spec(expires_at_ms: u64) -> AdvertisementSpec {
        AdvertisementSpec {
            addresses: vec!["/ip4/127.0.0.1/udp/4001/quic-v1".into()],
            limits: RelayLimits {
                max_connections: 500,
                max_routes: 2000,
                max_message_size: 1_048_576,
                max_cache_bytes: 512 * 1024 * 1024,
                default_ttl_seconds: 600,
            },
            reachability: Reachability::Public,
            issued_at_ms: NOW,
            expires_at_ms,
        }
    }

    fn receipt_body() -> RelayReceiptBody {
        RelayReceiptBody {
            message_id: vec![1; 32],
            route_id: vec![2; 32],
            relay_id: RELAY_ID.to_vec(),
            local_sequence: 42,
            accepted_at_ms: NOW,
            expires_at_ms: NOW + 10 * MIN,
        }
    }

    #[test]
    fn signed_advertisement_verifies_for_its_relay_id() {
        let relay_key = DeviceIdentity::from_secret([3u8; 32]);
        let adv = sign_advertisement(&relay_key, RELAY_ID, spec(NOW + 30 * MIN));
        let body = verify_advertisement(&adv, RELAY_ID, NOW).unwrap();
        assert_eq!(body.relay_id, RELAY_ID.to_vec());
        assert_eq!(body.public_key, relay_key.public_key().to_vec());
        assert_eq!(body.addresses, vec!["/ip4/127.0.0.1/udp/4001/quic-v1".to_string()]);
    }

    #[test]
    fn advertisement_for_another_peer_id_is_rejected() {
        let relay_key = DeviceIdentity::from_secret([3u8; 32]);
        let adv = sign_advertisement(&relay_key, RELAY_ID, spec(NOW + 30 * MIN));
        assert_eq!(
            verify_advertisement(&adv, b"someone-else", NOW),
            Err(OcnError::InvalidPeerId)
        );
    }

    #[test]
    fn tampered_advertisement_is_rejected() {
        let relay_key = DeviceIdentity::from_secret([3u8; 32]);
        let mut adv = sign_advertisement(&relay_key, RELAY_ID, spec(NOW + 30 * MIN));
        let mut body = RelayAdvertisementBody::default();
        prost::Message::merge(&mut body, adv.body_bytes.as_slice()).unwrap();
        body.addresses = vec!["/ip4/6.6.6.6/udp/4001/quic-v1".into()];
        adv.body_bytes = prost::Message::encode_to_vec(&body);
        assert_eq!(
            verify_advertisement(&adv, RELAY_ID, NOW),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn expired_advertisement_is_rejected() {
        let relay_key = DeviceIdentity::from_secret([3u8; 32]);
        let adv = sign_advertisement(&relay_key, RELAY_ID, spec(NOW + MIN));
        assert_eq!(
            verify_advertisement(&adv, RELAY_ID, NOW + 2 * MIN),
            Err(OcnError::InvalidTimestamp)
        );
    }

    #[test]
    fn receipt_verifies_with_relay_public_key() {
        let relay_key = DeviceIdentity::from_secret([3u8; 32]);
        let receipt = sign_receipt(&relay_key, &receipt_body());
        assert_eq!(verify_receipt(&receipt, &relay_key.public_key()), Ok(receipt_body()));
    }

    #[test]
    fn receipt_signed_by_other_key_is_rejected() {
        let relay_key = DeviceIdentity::from_secret([3u8; 32]);
        let other = DeviceIdentity::from_secret([4u8; 32]);
        let receipt = sign_receipt(&relay_key, &receipt_body());
        assert_eq!(
            verify_receipt(&receipt, &other.public_key()),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn tampered_receipt_is_rejected() {
        let relay_key = DeviceIdentity::from_secret([3u8; 32]);
        let mut receipt = sign_receipt(&relay_key, &receipt_body());
        let mut body = receipt_body();
        body.local_sequence = 43;
        receipt.body_bytes = prost::Message::encode_to_vec(&body);
        assert_eq!(
            verify_receipt(&receipt, &relay_key.public_key()),
            Err(OcnError::InvalidSignature)
        );
    }
}
