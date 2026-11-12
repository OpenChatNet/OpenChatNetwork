use hmac::{Hmac, Mac};
use ocn_proto::wire_sign::{domain_sha256, DOMAIN_ROUTE_ID, DOMAIN_TOPIC_ID};
use sha2::Sha256;

pub const TOPIC_PREFIX: &str = "ocn/topic/v1/";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteIds {
    pub route_id: [u8; 32],
    pub topic_id: String,
}

pub fn derive_route(group_id: &[u8; 32], group_route_key: &[u8; 32]) -> RouteIds {
    let mut mac = Hmac::<Sha256>::new_from_slice(group_route_key).expect("HMAC accepts any key length");
    mac.update(DOMAIN_ROUTE_ID);
    mac.update(group_id);
    let route_id: [u8; 32] = mac.finalize().into_bytes().into();
    let topic_id = topic_id_from_route(&route_id);
    RouteIds { route_id, topic_id }
}

pub fn topic_id_from_route(route_id: &[u8; 32]) -> String {
    let topic_hash = domain_sha256(DOMAIN_TOPIC_ID, route_id);
    format!("{TOPIC_PREFIX}{}", hex::encode(topic_hash))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::Digest;

    const GROUP_ID: [u8; 32] = [0x11; 32];
    const ROUTE_KEY: [u8; 32] = [0x22; 32];

    #[test]
    fn route_id_is_hmac_of_domain_and_group_id() {
        let mut mac = Hmac::<Sha256>::new_from_slice(&ROUTE_KEY).unwrap();
        mac.update(b"OCN-ROUTE-V1");
        mac.update(&GROUP_ID);
        let expected: [u8; 32] = mac.finalize().into_bytes().into();
        assert_eq!(derive_route(&GROUP_ID, &ROUTE_KEY).route_id, expected);
    }

    #[test]
    fn topic_id_is_prefixed_lowercase_hex_of_domain_separated_route_hash() {
        let ids = derive_route(&GROUP_ID, &ROUTE_KEY);
        let digest: [u8; 32] = Sha256::digest([b"OCN-TOPIC-V1".as_slice(), &ids.route_id].concat()).into();
        assert_eq!(ids.topic_id, format!("ocn/topic/v1/{}", hex::encode(digest)));
    }

    #[test]
    fn derivation_is_deterministic() {
        assert_eq!(
            derive_route(&GROUP_ID, &ROUTE_KEY),
            derive_route(&GROUP_ID, &ROUTE_KEY)
        );
    }

    #[test]
    fn rotating_route_key_changes_route_and_topic() {
        let before = derive_route(&GROUP_ID, &ROUTE_KEY);
        let after = derive_route(&GROUP_ID, &[0x33; 32]);
        assert_ne!(before.route_id, after.route_id);
        assert_ne!(before.topic_id, after.topic_id);
    }

    #[test]
    fn different_groups_with_same_key_get_different_routes() {
        assert_ne!(
            derive_route(&GROUP_ID, &ROUTE_KEY).route_id,
            derive_route(&[0x44; 32], &ROUTE_KEY).route_id
        );
    }
}
