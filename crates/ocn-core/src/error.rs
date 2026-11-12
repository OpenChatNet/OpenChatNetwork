use std::fmt;

use ocn_proto::wire_sign::WireError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OcnError {
    VersionUnsupported,
    InvalidFormat,
    MessageTooLarge,
    InvalidSignature,
    InvalidPeerId,
    InvalidTimestamp,
    InvalidTtl,
    MessageExpired,
    RouteNotSubscribed,
    UnauthorizedRoute,
    InvalidTicket,
    TicketExpired,
    InvalidEpoch,
    RouteMismatch,
    RelayUnavailable,
    RelayOverloaded,
    RelayNotReady,
    ReplicationFailed,
    DuplicateMessage,
    RateLimited,
    CacheMiss,
    CacheExpired,
    CacheQuotaExceeded,
    InvalidCursor,
    CacheGap,
    SyncLimitExceeded,
}

impl OcnError {
    pub fn code(self) -> u32 {
        match self {
            Self::VersionUnsupported => 1001,
            Self::InvalidFormat => 1002,
            Self::MessageTooLarge => 1003,
            Self::InvalidSignature => 1004,
            Self::InvalidPeerId => 1005,
            Self::InvalidTimestamp => 1006,
            Self::InvalidTtl => 1007,
            Self::MessageExpired => 1008,
            Self::RouteNotSubscribed => 2001,
            Self::UnauthorizedRoute => 2002,
            Self::InvalidTicket => 2003,
            Self::TicketExpired => 2004,
            Self::InvalidEpoch => 2005,
            Self::RouteMismatch => 2006,
            Self::RelayUnavailable => 3001,
            Self::RelayOverloaded => 3002,
            Self::RelayNotReady => 3003,
            Self::ReplicationFailed => 3004,
            Self::DuplicateMessage => 3005,
            Self::RateLimited => 3006,
            Self::CacheMiss => 4001,
            Self::CacheExpired => 4002,
            Self::CacheQuotaExceeded => 4003,
            Self::InvalidCursor => 4004,
            Self::CacheGap => 4005,
            Self::SyncLimitExceeded => 4006,
        }
    }

    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::RouteNotSubscribed
                | Self::TicketExpired
                | Self::InvalidEpoch
                | Self::RelayUnavailable
                | Self::RelayOverloaded
                | Self::RelayNotReady
                | Self::ReplicationFailed
                | Self::RateLimited
                | Self::CacheQuotaExceeded
                | Self::SyncLimitExceeded
        )
    }
}

impl fmt::Display for OcnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OCN_{:04} {:?}", self.code(), self)
    }
}

impl std::error::Error for OcnError {}

impl From<WireError> for OcnError {
    fn from(err: WireError) -> Self {
        match err {
            WireError::InvalidPublicKey | WireError::InvalidSignature => Self::InvalidSignature,
            WireError::Decode => Self::InvalidFormat,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_match_protocol_error_table() {
        assert_eq!(OcnError::InvalidSignature.code(), 1004);
        assert_eq!(OcnError::InvalidTicket.code(), 2003);
        assert_eq!(OcnError::RouteMismatch.code(), 2006);
        assert_eq!(OcnError::CacheGap.code(), 4005);
    }

    #[test]
    fn retryable_follows_protocol_table() {
        assert!(OcnError::TicketExpired.retryable());
        assert!(OcnError::RelayOverloaded.retryable());
        assert!(!OcnError::InvalidSignature.retryable());
        assert!(!OcnError::InvalidTicket.retryable());
    }

    #[test]
    fn wire_errors_map_to_protocol_codes() {
        assert_eq!(OcnError::from(WireError::InvalidSignature), OcnError::InvalidSignature);
        assert_eq!(OcnError::from(WireError::InvalidPublicKey), OcnError::InvalidSignature);
        assert_eq!(OcnError::from(WireError::Decode), OcnError::InvalidFormat);
    }
}
