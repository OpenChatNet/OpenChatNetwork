pub const HANDSHAKE: &str = "/ocn/handshake/1.0.0";
pub const DISCOVERY: &str = "/ocn/discovery/1.0.0";
pub const GROUP: &str = "/ocn/group/1.0.0";
pub const MESSAGE: &str = "/ocn/message/1.0.0";
pub const PUSH: &str = "/ocn/push/1.0.0";
pub const SYNC: &str = "/ocn/sync/1.0.0";
pub const SYNC_WATERMARK_FEATURE: &str = "ocn.sync.scan-watermark-v1";
pub const RANGE_SYNC: &str = "/ocn/range-sync/1.0.0";
pub const RANGE_SYNC_FEATURE: &str = "ocn.range-sync-v1";
pub const KAD: &str = "/ocn/kad/1.0.0";
pub const IDENTIFY: &str = "/ocn/1.0.0";

pub const RELAY_PROVIDER_KEY: &str = "OCN/DISCOVERY/RELAY/V1/ALL";

pub const MAX_FRAME_BYTES: usize = 2 * 1_048_576;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_protocol_constants_match_ocnp_v1() {
        assert_eq!(SYNC, "/ocn/sync/1.0.0");
        assert_eq!(SYNC_WATERMARK_FEATURE, "ocn.sync.scan-watermark-v1");
    }
}

#[cfg(test)]
mod range_sync_tests {
    use super::*;

    #[test]
    fn range_sync_protocol_constants_match_ocn_m3_5() {
        assert_eq!(RANGE_SYNC, "/ocn/range-sync/1.0.0");
        assert_eq!(RANGE_SYNC_FEATURE, "ocn.range-sync-v1");
    }
}
