//! GROUP_CONTROL payload codec (spec §5.1 step 4; docs/02 §10 type 6).
//!
//! ocn-proto is frozen, so the GROUP_CONTROL plaintext lives here as a
//! prost struct and travels INSIDE an E+1 MLS application ciphertext; the
//! OUTER envelope merely names the `MessageType::GroupControl` type. Victim
//! members cannot decrypt it — forward secrecy of the post-removal epoch.
//!
//! Every parse takes attacker-controlled bytes and fails closed: bounded
//! decode, exact-size field checks, no panics.

use ocn_proto::v1::GroupAdmissionTicket;
use prost::Message;

/// Grace window length (spec §5.1 step 4 / docs/02 §6.3: 60 s).
pub const SWITCH_DEADLINE_MS: u64 = 60_000;

/// Decode input cap: a legitimate payload with ~a few hundred member
/// bindings stays far below this; anything larger is hostile.
const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

/// One retained member's admission ticket for the NEW route
/// (spec §5.1 step 4: tickets: {member_device_id -> ticket}).
#[derive(Clone, PartialEq, prost::Message)]
pub struct MemberTicketBinding {
    /// 32B device public key of the member this ticket is bound to.
    #[prost(bytes, tag = "1")]
    pub member_device_id: Vec<u8>,
    #[prost(message, required, tag = "2")]
    pub ticket: GroupAdmissionTicket,
}

/// GROUP_CONTROL plaintext, carried INSIDE an E+1 MLS application
/// ciphertext (spec §5.1 step 4; docs/02 §10 type 6 names the OUTER
/// envelope type). Victim members cannot decrypt it (FS, E+1 secrets).
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupControlPayload {
    /// 32B new group route key; each member derives route_id_new itself via
    /// `derive_route(group_id, group_route_key)`.
    #[prost(bytes, tag = "1")]
    pub group_route_key: Vec<u8>,
    #[prost(message, repeated, tag = "2")]
    pub tickets: Vec<MemberTicketBinding>,
    /// Absolute epoch ms after which the old route may be retired
    /// (lazy judgment: now vs deadline, no timers).
    #[prost(uint64, tag = "3")]
    pub switch_deadline_ms: u64,
}

#[derive(Debug, PartialEq)]
pub enum ControlError {
    /// Unparseable, oversized, or wrong-size inner fields.
    Malformed,
    /// The new route key is not exactly 32 bytes.
    BadRouteKey,
    /// No member ticket bindings at all.
    NoTickets,
}

/// Build with deadline = now_ms + SWITCH_DEADLINE_MS.
pub fn build_group_control(
    group_route_key_new: [u8; 32],
    tickets: Vec<MemberTicketBinding>,
    now_ms: u64,
) -> GroupControlPayload {
    GroupControlPayload {
        group_route_key: group_route_key_new.to_vec(),
        tickets,
        switch_deadline_ms: now_ms.saturating_add(SWITCH_DEADLINE_MS),
    }
}

/// Parse attacker-controlled bytes: length-bounded decode, 32B route key,
/// non-empty tickets, every binding's device id exactly 32B. Never panics.
pub fn parse_group_control(bytes: &[u8]) -> Result<GroupControlPayload, ControlError> {
    if bytes.is_empty() || bytes.len() > MAX_PAYLOAD_BYTES {
        return Err(ControlError::Malformed);
    }
    let payload = GroupControlPayload::decode(bytes).map_err(|_| ControlError::Malformed)?;
    if payload.group_route_key.len() != 32 {
        return Err(ControlError::BadRouteKey);
    }
    if payload.tickets.is_empty() {
        return Err(ControlError::NoTickets);
    }
    if payload
        .tickets
        .iter()
        .any(|b| b.member_device_id.len() != 32)
    {
        return Err(ControlError::Malformed);
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_proto::v1::GroupAdmissionTicketClaims;

    fn sample_ticket(device: [u8; 32], route_id: [u8; 32]) -> GroupAdmissionTicket {
        let issuer = crate::identity::RootIdentity::from_secret([9u8; 32]);
        crate::ticket::issue_ticket(
            &issuer,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route_id.to_vec(),
                member_user_id: vec![1u8; 32],
                member_device_id: device.to_vec(),
                member_peer_id: device.to_vec(),
                member_device_public_key: device.to_vec(),
                role: 0,
                valid_from_ms: 0,
                expires_at_ms: 1_000_000,
                epoch_min: 1,
                epoch_max: 2,
                permissions: vec!["submit".into()],
                issuer_user_id: vec![],
                issuer_public_key: vec![],
                route_salt: vec![0u8; 32],
            },
        )
    }

    #[test]
    fn group_control_roundtrips() {
        let now = 1_800_000_000_000u64;
        let payload = build_group_control(
            [4u8; 32],
            vec![
                MemberTicketBinding {
                    member_device_id: vec![1u8; 32],
                    ticket: sample_ticket([1u8; 32], [5u8; 32]),
                },
                MemberTicketBinding {
                    member_device_id: vec![2u8; 32],
                    ticket: sample_ticket([2u8; 32], [5u8; 32]),
                },
            ],
            now,
        );
        let parsed = parse_group_control(&payload.encode_to_vec()).expect("parses");
        assert_eq!(parsed, payload);
        assert_eq!(parsed.switch_deadline_ms, now + SWITCH_DEADLINE_MS);
        assert_eq!(parsed.group_route_key, vec![4u8; 32]);
        assert_eq!(parsed.tickets.len(), 2);
    }

    #[test]
    fn parse_rejects_bad_input() {
        // empty
        assert_eq!(parse_group_control(&[]), Err(ControlError::Malformed));
        // oversized
        assert_eq!(
            parse_group_control(&vec![0u8; MAX_PAYLOAD_BYTES + 1]),
            Err(ControlError::Malformed)
        );
        // truncated (cut mid-ticket; the last few bytes can sit on an
        // encoding boundary, so cut well inside the payload)
        let payload = build_group_control(
            [4u8; 32],
            vec![MemberTicketBinding {
                member_device_id: vec![1u8; 32],
                ticket: sample_ticket([1u8; 32], [5u8; 32]),
            }],
            0,
        );
        let bytes = payload.encode_to_vec();
        assert_eq!(
            parse_group_control(&bytes[..bytes.len() / 2]),
            Err(ControlError::Malformed)
        );
        assert_eq!(
            parse_group_control(&bytes[..bytes.len() - 8]),
            Err(ControlError::Malformed)
        );
        // short route key built via struct literal
        let short_key = GroupControlPayload {
            group_route_key: vec![4u8; 16],
            tickets: payload.tickets.clone(),
            switch_deadline_ms: 0,
        };
        assert_eq!(
            parse_group_control(&short_key.encode_to_vec()),
            Err(ControlError::BadRouteKey)
        );
        // zero tickets
        let no_tickets = GroupControlPayload {
            group_route_key: vec![4u8; 32],
            tickets: vec![],
            switch_deadline_ms: 0,
        };
        assert_eq!(
            parse_group_control(&no_tickets.encode_to_vec()),
            Err(ControlError::NoTickets)
        );
        // short device id in a binding
        let short_binding = GroupControlPayload {
            group_route_key: vec![4u8; 32],
            tickets: vec![MemberTicketBinding {
                member_device_id: vec![1u8; 16],
                ticket: sample_ticket([1u8; 32], [5u8; 32]),
            }],
            switch_deadline_ms: 0,
        };
        assert_eq!(
            parse_group_control(&short_binding.encode_to_vec()),
            Err(ControlError::Malformed)
        );
    }
}
