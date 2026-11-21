//! R0-R4 outbound send state machine (spec M5.1 §4). Pure: no IO, no clock.
//! States advance one-way; duplicate or regressing events are ignored.

/// Composed locally, not yet handed to any relay.
pub const STATE_R0: u8 = 0;
/// Accepted by at least one relay.
pub const STATE_R1: u8 = 1;
/// Accepted by every target relay (MVP: both).
pub const STATE_R2: u8 = 2;
/// At least one group member's device confirmed delivery (spec Ruling 5:
/// first ack wins; UI shows n/m from chat_acks).
pub const STATE_R4: u8 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendEvent {
    RelayAccepted {
        /// true when this is the FIRST relay acceptance for the message.
        first: bool,
    },
    DeliveryAcked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendOutcome {
    Advanced(u8),
    Unchanged,
}

/// One-way transition table. Returns None for any event that cannot advance
/// the state (duplicates, regressions, or events after R4).
pub fn advance(current: u8, event: SendEvent) -> Option<u8> {
    match (current, event) {
        (STATE_R0, SendEvent::RelayAccepted { first: true }) => Some(STATE_R1),
        (STATE_R0, SendEvent::DeliveryAcked) => Some(STATE_R4),
        (STATE_R1, SendEvent::RelayAccepted { first: false }) => Some(STATE_R2),
        (STATE_R1, SendEvent::DeliveryAcked) => Some(STATE_R4),
        (STATE_R2, SendEvent::DeliveryAcked) => Some(STATE_R4),
        // Everything else: duplicates, regressions, unknown states, or
        // events past R4 — frozen.
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn happy_path_r0_through_r4() {
        assert_eq!(advance(STATE_R0, SendEvent::RelayAccepted { first: true }), Some(STATE_R1));
        assert_eq!(advance(STATE_R1, SendEvent::RelayAccepted { first: false }), Some(STATE_R2));
        assert_eq!(advance(STATE_R2, SendEvent::DeliveryAcked), Some(STATE_R4));
    }

    #[test]
    fn first_ack_reaches_r4_directly_from_r1() {
        // The peer may sync faster than the second relay's acceptance.
        assert_eq!(advance(STATE_R1, SendEvent::DeliveryAcked), Some(STATE_R4));
        assert_eq!(advance(STATE_R0, SendEvent::DeliveryAcked), Some(STATE_R4));
        assert_eq!(advance(STATE_R2, SendEvent::DeliveryAcked), Some(STATE_R4));
    }

    #[test]
    fn duplicate_ack_is_idempotent_and_r4_never_regresses() {
        assert_eq!(advance(STATE_R4, SendEvent::DeliveryAcked), None);
        assert_eq!(advance(STATE_R4, SendEvent::RelayAccepted { first: true }), None);
        assert_eq!(advance(STATE_R4, SendEvent::RelayAccepted { first: false }), None);
        assert_eq!(advance(STATE_R2, SendEvent::RelayAccepted { first: true }), None);
        assert_eq!(advance(STATE_R2, SendEvent::RelayAccepted { first: false }), None);
        assert_eq!(advance(STATE_R1, SendEvent::RelayAccepted { first: true }), None);
    }

    #[test]
    fn partial_submit_holds_r1_not_r2() {
        // Only relay A answered: R0 -> R1 and it stays there. A timeout is
        // the absence of an event; the machine has no input for it, so no
        // transition can fire — documented here by the unhandled state.
        assert_eq!(advance(STATE_R0, SendEvent::RelayAccepted { first: true }), Some(STATE_R1));
        assert_eq!(advance(STATE_R1, SendEvent::RelayAccepted { first: true }), None);
    }

    #[test]
    fn unknown_states_are_frozen() {
        // Anything outside the table cannot advance (defensive against
        // corrupt state bytes in the store).
        assert_eq!(advance(9, SendEvent::DeliveryAcked), None);
        assert_eq!(advance(3, SendEvent::DeliveryAcked), None);
    }
}
