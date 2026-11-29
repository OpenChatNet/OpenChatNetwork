use ocn_proto::v1::{GroupAdmissionTicket, MessageEnvelope, MessageEnvelopeBody};
use ocn_proto::wire_sign::{domain_sha256, verify_and_decode, DOMAIN_ENVELOPE_SIG, DOMAIN_MSG_ID};
use prost::Message;

use crate::error::OcnError;
use crate::identity::DeviceIdentity;

pub fn build_envelope(
    device: &DeviceIdentity,
    body: &MessageEnvelopeBody,
    ticket: GroupAdmissionTicket,
) -> MessageEnvelope {
    let body_bytes = body.encode_to_vec();
    let message_id = domain_sha256(DOMAIN_MSG_ID, &body_bytes).to_vec();
    let signature = device.sign(DOMAIN_ENVELOPE_SIG, &body_bytes).to_vec();
    MessageEnvelope {
        body_bytes,
        message_id,
        admission_ticket: Some(ticket),
        signature,
    }
}

pub fn verify_envelope(
    envelope: &MessageEnvelope,
    device_public_key: &[u8; 32],
) -> Result<MessageEnvelopeBody, OcnError> {
    if envelope.message_id.as_slice() != domain_sha256(DOMAIN_MSG_ID, &envelope.body_bytes) {
        return Err(OcnError::InvalidSignature);
    }
    let body: MessageEnvelopeBody = verify_and_decode(
        device_public_key,
        DOMAIN_ENVELOPE_SIG,
        &envelope.body_bytes,
        &envelope.signature,
    )?;
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::RootIdentity;
    use crate::ticket::issue_ticket;
    use ocn_proto::v1::{GroupAdmissionTicketClaims, GroupRole, MessageType, ProtocolVersion};
    use ocn_proto::wire_sign::{domain_sha256, DOMAIN_MSG_ID};
    use prost::Message;

    const NOW: u64 = 1_800_000_000_000;

    fn body() -> MessageEnvelopeBody {
        MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: vec![7; 32],
            sender_peer_id: b"peer-alice".to_vec(),
            sender_device_id: vec![4; 32],
            epoch: 3,
            message_type: MessageType::MlsApplication as i32,
            created_at_ms: NOW,
            ttl_seconds: 600,
            mls_payload: b"ciphertext".to_vec(),
            sender_card: Vec::new(),
        }
    }

    fn ticket() -> GroupAdmissionTicket {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        issue_ticket(
            &issuer,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: vec![7; 32],
                member_user_id: vec![3; 32],
                member_device_id: vec![4; 32],
                member_peer_id: b"peer-alice".to_vec(),
                member_device_public_key: vec![5; 32],
                role: GroupRole::Member as i32,
                valid_from_ms: NOW - 1_000,
                expires_at_ms: NOW + 1_000_000,
                epoch_min: 0,
                epoch_max: 100,
                permissions: vec!["submit".into()],
                issuer_user_id: vec![],
                issuer_public_key: vec![],
                route_salt: vec![0u8; 32],
            },
        )
    }

    #[test]
    fn built_envelope_verifies_and_carries_wire_message_id() {
        let device = DeviceIdentity::from_secret([5u8; 32]);
        let env = build_envelope(&device, &body(), ticket());
        let decoded = verify_envelope(&env, &device.public_key()).unwrap();
        assert_eq!(decoded, body());
        assert_eq!(env.message_id, domain_sha256(DOMAIN_MSG_ID, &env.body_bytes).to_vec());
    }

    #[test]
    fn identical_body_yields_identical_message_id_and_bytes() {
        let device = DeviceIdentity::from_secret([5u8; 32]);
        let a = build_envelope(&device, &body(), ticket());
        let b = build_envelope(&device, &body(), ticket());
        assert_eq!(a.message_id, b.message_id);
        assert_eq!(a.body_bytes, b.body_bytes);
        assert_eq!(a.signature, b.signature);
    }

    #[test]
    fn tampered_body_bytes_are_rejected() {
        let device = DeviceIdentity::from_secret([5u8; 32]);
        let mut env = build_envelope(&device, &body(), ticket());
        let mut tampered = body();
        tampered.epoch = 4;
        env.body_bytes = tampered.encode_to_vec();
        assert_eq!(
            verify_envelope(&env, &device.public_key()),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn mismatched_message_id_is_rejected() {
        let device = DeviceIdentity::from_secret([5u8; 32]);
        let mut env = build_envelope(&device, &body(), ticket());
        env.message_id = vec![0u8; 32];
        assert_eq!(
            verify_envelope(&env, &device.public_key()),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn envelope_signed_by_other_device_is_rejected() {
        let device = DeviceIdentity::from_secret([5u8; 32]);
        let other = DeviceIdentity::from_secret([6u8; 32]);
        let env = build_envelope(&device, &body(), ticket());
        assert_eq!(
            verify_envelope(&env, &other.public_key()),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn a_body_with_a_card_round_trips_byte_for_byte() {
        // Spec 2026-11-29 §10: a card that rides the body survives the
        // encoding unchanged, so the signature made over the bytes still
        // verifies after the peer decodes and re-encodes.
        let mut with_card = body();
        with_card.sender_card = vec![9; 128];
        let bytes = with_card.encode_to_vec();
        let decoded = MessageEnvelopeBody::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded, with_card);
        assert_eq!(decoded.encode_to_vec(), bytes);
    }

    #[test]
    fn old_bytes_without_a_card_decode_with_no_card() {
        // proto3: an empty sender_card is the default, so an older sender
        // that never wrote field 10 decodes to `vec![]` — and an empty
        // card never hits the wire at all (fields encode in number order,
        // so the card-less bytes are a prefix of the card-carrying ones).
        let without_card = body();
        let bytes = without_card.encode_to_vec();
        let mut with_card = body();
        with_card.sender_card = vec![9; 128];
        assert!(
            with_card.encode_to_vec().starts_with(&bytes),
            "an empty card adds nothing to the wire bytes"
        );
        let decoded = MessageEnvelopeBody::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.sender_card, Vec::<u8>::new());
        assert_eq!(decoded, without_card);
    }
}
