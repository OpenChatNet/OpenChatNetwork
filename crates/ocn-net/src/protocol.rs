pub const HANDSHAKE: &str = "/ocn/handshake/1.0.0";
pub const DISCOVERY: &str = "/ocn/discovery/1.0.0";
pub const GROUP: &str = "/ocn/group/1.0.0";
pub const MESSAGE: &str = "/ocn/message/1.0.0";
pub const PUSH: &str = "/ocn/push/1.0.0";
pub const SYNC: &str = "/ocn/sync/1.0.0";
pub const SYNC_WATERMARK_FEATURE: &str = "ocn.sync.scan-watermark-v1";
pub const RANGE_SYNC: &str = "/ocn/range-sync/1.0.0";
pub const RANGE_SYNC_FEATURE: &str = "ocn.range-sync-v1";
/// The relay's temporary encrypted blob store.
pub const BLOB: &str = "/ocn/blob/1.0.0";
/// Request timeout of every protocol but the blob one.
pub const RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// A blob chunk is 256 KiB: inside the 10 s timeout that would ask the
/// link for 205 kbit/s, so blob RPCs get their own timeout.
pub const BLOB_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// Client-to-client file pull on one LAN (docs/02, spec 2026-12-12): the
/// receiver asks a desktop app that has the file. Only clients that turned
/// LAN direct transfer on install it; a relay never does.
pub const PEER_BLOB: &str = "/ocn/peer-blob/1.0.0";
/// A chunk is fetched one RPC at a time over a home link: 30 s, as the
/// relay's blob RPC. The same timeout bounds how long an inbound request
/// may wait for the upper layer's answer.
pub const PEER_BLOB_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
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
    use crate::direct::DIRECT_LISTEN_ADDRS;

    #[test]
    fn range_sync_protocol_constants_match_ocn_m3_5() {
        assert_eq!(RANGE_SYNC, "/ocn/range-sync/1.0.0");
        assert_eq!(RANGE_SYNC_FEATURE, "ocn.range-sync-v1");
    }

    #[test]
    fn blob_rides_its_own_protocol_name_with_a_thirty_second_timeout() {
        assert_eq!(BLOB, "/ocn/blob/1.0.0");
        assert_eq!(BLOB_RPC_TIMEOUT, std::time::Duration::from_secs(30));
        assert_eq!(RPC_TIMEOUT, std::time::Duration::from_secs(10), "the other protocols keep their timeout");
    }

    #[test]
    fn peer_blob_rides_its_own_protocol_name_with_a_thirty_second_timeout() {
        assert_eq!(PEER_BLOB, "/ocn/peer-blob/1.0.0");
        assert_eq!(PEER_BLOB_RPC_TIMEOUT, std::time::Duration::from_secs(30));
        assert_eq!(DIRECT_LISTEN_ADDRS, ["/ip4/0.0.0.0/tcp/0", "/ip4/0.0.0.0/udp/0/quic-v1"]);
    }
}
