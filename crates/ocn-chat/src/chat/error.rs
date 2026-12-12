//! The error type of the chat module and what deleting a contact reports.
use super::*;

/// What deleting a contact took (2026-11-29): the conversation rows of
/// that person that went, pending or not, listed or hidden, and the
/// history with them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ContactDeleted {
    pub conversations: u32,
    pub messages: u64,
    pub bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ChatError {
    // ServiceError is a plain Debug enum (no Display) — converted explicitly.
    #[error("mls: {0:?}")]
    Mls(ServiceError),
    #[error("store: {0}")]
    Store(#[from] ClientStoreError),
    #[error("card: {0}")]
    Card(#[from] crate::card::CardError),
    #[error("identity: {0}")]
    Identity(#[from] crate::identity::IdentityError),
    #[error("client: {0}")]
    Client(#[from] ClientError),
    #[error("network spawn failed: {0}")]
    Spawn(String),
    #[error("relay refused the subscribe")]
    SubscribeRejected,
    #[error("no route ticket cached for this group")]
    NoTicket,
    #[error("malformed envelope or payload")]
    Malformed,
    /// The conversation is not a pending invite (unknown, or already
    /// established): "remove this invite" refuses and touches nothing
    /// (V1.1-A acceptance batch 1, ruling B6).
    #[error("the conversation is not a pending invite")]
    NotPendingInvite,
    /// The phrase-derived identity does not match the identity an
    /// existing store is pinned to (final-review I3): opening would
    /// silently re-key the store, so it is refused. No store content is
    /// touched and no key material appears in the error (R12).
    #[error("recovery phrase does not match this device's stored identity")]
    IdentityMismatch,
    /// A picture failed validation (V1.1-B spec §7: `avatar_invalid`,
    /// `avatar_too_large`).
    #[error("picture: {0}")]
    Picture(#[from] crate::profile::PictureError),
    /// Inline media failed the gate (V1.3 spec §5: `media_too_large`,
    /// `media_invalid`).
    #[error("media: {0}")]
    Media(#[from] crate::media::MediaError),
    /// `set_contact_avatar` on a conversation that is missing or not a DM.
    #[error("conversation not found")]
    NotFound,
    /// This side's route ticket for the conversation ran out and this
    /// device does not issue the route's tickets (V1.1-C spec §7).
    #[error("the conversation's route ticket has expired")]
    TicketExpired,
    /// A failed upload whose kept file is gone while nothing reached the
    /// relays (docs/15 §6.3: the page says the original file is no longer
    /// on this device).
    #[error("the original file is no longer on this device")]
    AttachmentFileGone,
    /// A file that cannot be sent: empty, over the cap, or not readable
    /// on this device (docs/15 §6.3, step 1).
    #[error(transparent)]
    Attachment(#[from] crate::attachment::AttachmentError),
    /// The scanned card is this device's own (one conversation per contact,
    /// 2026-11-29).
    #[error("a device cannot add its own card")]
    CannotAddSelf,
    /// The application's greeting is over `GREETING_MAX_BYTES`.
    #[error("greeting over {GREETING_MAX_BYTES} bytes")]
    GreetingTooLong,
    /// The contact already has a standing conversation; the id names it
    /// (the shell answers with the code only, the chat is on the list).
    #[error("this contact already has a conversation")]
    AlreadyContact { group_id: [u8; 32] },
    /// An invite to this contact waits for the other side; the id is the
    /// waiting invite.
    #[error("an invite to this contact is already waiting")]
    InviteAlreadyPending { group_id: [u8; 32] },
    /// The card's KeyPackage went into an invite the other side already
    /// accepted: their side has spent it, so a new invite built from it
    /// would fail over there (`mls: NotActive`). The id is that chat.
    #[error("this card was already used for an accepted invite")]
    CardUsed { group_id: [u8; 32] },
    /// The scanned card's invite ticket ran out (spec 2026-11-29 §3):
    /// the holder must generate a new card.
    #[error("the card's invite ticket has expired")]
    CardExpired,
    /// An application to this device already waits for an answer (spec
    /// 2026-11-29 §7.1): one pending application per person.
    #[error("an application to this contact is already waiting")]
    RequestAlreadyPending { target_user_id: [u8; 32] },
    #[error("invalid group name")]
    InvalidGroupName,
    #[error("group is full")]
    GroupFull,
    #[error("not the group owner")]
    NotGroupOwner,
    #[error("already a group member")]
    AlreadyGroupMember,
    #[error("group removed")]
    GroupRemoved,
    #[error("the owner cannot leave; dissolve the group instead")]
    OwnerCannotLeave,
    #[error("invalid key package")]
    InvalidKeyPackage,
    #[error("not a direct message")]
    NotADm,
}
