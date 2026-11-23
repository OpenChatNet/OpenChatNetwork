use hmac::{Hmac, Mac};
use ocn_proto::wire_sign::{domain_sha256, DOMAIN_ROUTE_SALT, DOMAIN_ROUTE_V2, DOMAIN_TOPIC_ID};
use sha2::{Digest, Sha256};

pub const TOPIC_PREFIX: &str = "ocn/topic/v1/";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteIds {
    pub route_id: [u8; 32],
    pub route_salt: [u8; 32],
    pub topic_id: String,
}

/// Blind per-group salt derived from `group_route_key` and `group_id`.
/// Indistinguishable from random bytes to relays; reveals nothing about `group_id`.
pub fn derive_route_salt(group_id: &[u8; 32], group_route_key: &[u8; 32]) -> [u8; 32] {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(group_route_key).expect("HMAC accepts any key length");
    mac.update(DOMAIN_ROUTE_SALT);
    mac.update(group_id);
    mac.finalize().into_bytes().into()
}

/// Stateless cryptographic trust anchor binding `route_id` to `issuer_public_key`.
/// Any blind relay can verify `route_id_from_issuer_and_salt(issuer_pk, route_salt) == route_id`
/// without storing group state or risking TOFU races.
pub fn route_id_from_issuer_and_salt(
    issuer_public_key: &[u8; 32],
    route_salt: &[u8; 32],
) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(DOMAIN_ROUTE_V2);
    h.update(issuer_public_key);
    h.update(route_salt);
    h.finalize().into()
}

pub fn derive_route_from_salt(issuer_public_key: &[u8; 32], route_salt: &[u8; 32]) -> RouteIds {
    let route_id = route_id_from_issuer_and_salt(issuer_public_key, route_salt);
    let topic_id = topic_id_from_route(&route_id);
    RouteIds {
        route_id,
        route_salt: *route_salt,
        topic_id,
    }
}

pub fn derive_route(
    group_id: &[u8; 32],
    group_route_key: &[u8; 32],
    issuer_public_key: &[u8; 32],
) -> RouteIds {
    let route_salt = derive_route_salt(group_id, group_route_key);
    derive_route_from_salt(issuer_public_key, &route_salt)
}

pub fn topic_id_from_route(route_id: &[u8; 32]) -> String {
    let topic_hash = domain_sha256(DOMAIN_TOPIC_ID, route_id);
    format!("{TOPIC_PREFIX}{}", hex::encode(topic_hash))
}

#[cfg(test)]
mod tests {
    use super::*;

    const GROUP_ID: [u8; 32] = [0x11; 32];
    const ROUTE_KEY: [u8; 32] = [0x22; 32];
    const ISSUER_PK: [u8; 32] = [0x55; 32];

    #[test]
    fn route_id_binds_issuer_public_key_and_blind_salt() {
        let mut mac = Hmac::<Sha256>::new_from_slice(&ROUTE_KEY).unwrap();
        mac.update(b"OCN-ROUTE-SALT-V1");
        mac.update(&GROUP_ID);
        let expected_salt: [u8; 32] = mac.finalize().into_bytes().into();
        let expected_route: [u8; 32] = Sha256::digest(
            [b"OCN-ROUTE-V2".as_slice(), &ISSUER_PK, &expected_salt].concat(),
        )
        .into();

        let ids = derive_route(&GROUP_ID, &ROUTE_KEY, &ISSUER_PK);
        assert_eq!(ids.route_salt, expected_salt);
        assert_eq!(ids.route_id, expected_route);
        assert_eq!(
            route_id_from_issuer_and_salt(&ISSUER_PK, &ids.route_salt),
            ids.route_id
        );
    }

    #[test]
    fn topic_id_is_prefixed_lowercase_hex_of_domain_separated_route_hash() {
        let ids = derive_route(&GROUP_ID, &ROUTE_KEY, &ISSUER_PK);
        let digest: [u8; 32] =
            Sha256::digest([b"OCN-TOPIC-V1".as_slice(), &ids.route_id].concat()).into();
        assert_eq!(ids.topic_id, format!("ocn/topic/v1/{}", hex::encode(digest)));
    }

    #[test]
    fn derivation_is_deterministic() {
        assert_eq!(
            derive_route(&GROUP_ID, &ROUTE_KEY, &ISSUER_PK),
            derive_route(&GROUP_ID, &ROUTE_KEY, &ISSUER_PK)
        );
    }

    #[test]
    fn rotating_route_key_changes_route_and_topic() {
        let before = derive_route(&GROUP_ID, &ROUTE_KEY, &ISSUER_PK);
        let after = derive_route(&GROUP_ID, &[0x33; 32], &ISSUER_PK);
        assert_ne!(before.route_id, after.route_id);
        assert_ne!(before.route_salt, after.route_salt);
        assert_ne!(before.topic_id, after.topic_id);
    }

    #[test]
    fn different_issuers_cannot_derive_same_route() {
        assert_ne!(
            derive_route(&GROUP_ID, &ROUTE_KEY, &ISSUER_PK).route_id,
            derive_route(&GROUP_ID, &ROUTE_KEY, &[0x66; 32]).route_id
        );
    }

    #[test]
    fn different_groups_with_same_key_get_different_routes() {
        assert_ne!(
            derive_route(&GROUP_ID, &ROUTE_KEY, &ISSUER_PK).route_id,
            derive_route(&[0x44; 32], &ROUTE_KEY, &ISSUER_PK).route_id
        );
    }
}
