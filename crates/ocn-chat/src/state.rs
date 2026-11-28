//! R0-R4 outbound send state machine (spec M5.1 §4). Pure: no IO, no clock.
//! States advance one-way; duplicate or regressing events are ignored.

/// Composed locally, not yet handed to any relay.
pub const STATE_R0: u8 = 0;
/// Accepted by at least one relay.
pub const STATE_R1: u8 = 1;
/// Accepted by every target relay (MVP: both).
pub const STATE_R2: u8 = 2;
/// Failed: every relay refused it, or no relay took it within the retry
/// window. Terminal like R4 — an ack still proves delivery, and only the
/// user's retry sends it again.
pub const STATE_R3: u8 = 3;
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
    /// The user asked a failed send to go again.
    Retried,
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
        (STATE_R3, SendEvent::DeliveryAcked) => Some(STATE_R4),
        (STATE_R3, SendEvent::Retried) => Some(STATE_R0),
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
        assert_eq!(advance(5, SendEvent::DeliveryAcked), None);
    }

    #[test]
    fn a_failed_send_leaves_r3_only_for_an_ack_or_a_retry() {
        // Acceptance 2026-11-28: a send no relay took reads as failed, not
        // as "sending" for ever. It is terminal like R4, with two ways out:
        // an ack proves the message did land after all, and the user's
        // retry puts it back in flight.
        assert_eq!(advance(STATE_R3, SendEvent::DeliveryAcked), Some(STATE_R4));
        assert_eq!(advance(STATE_R3, SendEvent::Retried), Some(STATE_R0));
        assert_eq!(
            advance(STATE_R3, SendEvent::RelayAccepted { first: true }),
            None,
            "a late receipt is no proof of delivery"
        );
        assert_eq!(advance(STATE_R0, SendEvent::Retried), None, "in flight already");
        assert_eq!(advance(STATE_R4, SendEvent::Retried), None, "delivered already");
    }
}
