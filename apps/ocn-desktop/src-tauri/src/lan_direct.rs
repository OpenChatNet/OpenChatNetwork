//! The LAN direct file transfer switch's pure decisions (LAN direct
//! transfer spec §8): what a file's size needs before it may be sent, and
//! what the status bar reports about LAN discovery while the direct
//! transfer is on.

use ocn_chat::attachment::AttachmentError;
use ocn_chat::attachment_direct::ATTACHMENT_DIRECT_MAX_PLAIN_BYTES;

use crate::executor::LanDiscovery;
use crate::protocol::CommandError;

/// The gate of `send_attachment`, before any relay work (LAN direct
/// transfer spec §1.1). `Err` carries the code the page words: a file over
/// the relay limit asks for the direct transfer switch, one over 4 GiB is
/// refused whatever the switches say.
pub(crate) fn check_send_size(size: u64, lan_direct: bool) -> Result<(), CommandError> {
    ocn_chat::attachment_direct::check_send_size(size, lan_direct)
        .map(|_| ())
        .map_err(|err| CommandError::new(size_code(size, &err), err.to_string()))
}

/// The code for a size the gate refused.
fn size_code(size: u64, err: &AttachmentError) -> &'static str {
    match err {
        AttachmentError::TooLarge if size <= ATTACHMENT_DIRECT_MAX_PLAIN_BYTES => {
            "attachment_needs_lan_direct"
        }
        AttachmentError::TooLarge => "attachment_too_large",
        _ => "attachment_invalid",
    }
}

/// The status bar's LAN discovery while the direct transfer is on: the
/// node runs mDNS for it whatever the user's own switch says (the service
/// starts mDNS with the direct transfer and stops it after), so the bar
/// reports it on. The user's own mark is kept as it was.
pub(crate) fn lan_discovery_reported(switch: LanDiscovery, lan_direct: bool) -> LanDiscovery {
    LanDiscovery {
        enabled: switch.enabled || lan_direct,
        auto: switch.auto,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::LanDiscovery;
    use ocn_chat::attachment::ATTACHMENT_MAX_PLAIN_BYTES;

    #[test]
    fn a_file_over_the_relay_limit_needs_the_switch_and_one_over_four_gibibytes_is_refused() {
        assert!(check_send_size(ATTACHMENT_MAX_PLAIN_BYTES, false).is_ok());
        let err = check_send_size(ATTACHMENT_MAX_PLAIN_BYTES + 1, false).unwrap_err();
        assert_eq!(err.code, "attachment_needs_lan_direct");
        assert!(check_send_size(ATTACHMENT_MAX_PLAIN_BYTES + 1, true).is_ok());
        assert!(check_send_size(ATTACHMENT_DIRECT_MAX_PLAIN_BYTES, true).is_ok());
        let err = check_send_size(ATTACHMENT_DIRECT_MAX_PLAIN_BYTES + 1, true).unwrap_err();
        assert_eq!(err.code, "attachment_too_large");
        let err = check_send_size(ATTACHMENT_DIRECT_MAX_PLAIN_BYTES + 1, false).unwrap_err();
        assert_eq!(err.code, "attachment_too_large", "no switch helps past 4 GiB");
        let err = check_send_size(0, true).unwrap_err();
        assert_eq!(err.code, "attachment_invalid", "an empty file is not a size problem");
    }

    #[test]
    fn the_status_bar_reports_lan_discovery_on_while_the_direct_transfer_runs_it() {
        let mine = LanDiscovery { enabled: true, auto: false };
        assert_eq!(lan_discovery_reported(mine, true), mine);
        assert_eq!(lan_discovery_reported(LanDiscovery::OFF, false), LanDiscovery::OFF);
        assert_eq!(
            lan_discovery_reported(LanDiscovery::OFF, true),
            LanDiscovery { enabled: true, auto: false },
            "on, and not the user's doing: no automatic mark is added"
        );
    }
}
