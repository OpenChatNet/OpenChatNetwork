//! Unit tests of the chat module, one file per topic.
//! The fixtures they share are in the four `support*` modules.
mod support;
mod support_relays;
mod support_requests;
mod support_media;
mod basics;
mod invites;
mod contacts;
mod groups;
mod group_lifecycle;
mod send_retry;
mod renewals;
mod applications;
mod attachments;
mod transfers;
mod direct_rows;

use super::*;
use crate::attachment::{attachment_kind, ATTACHMENT_CHUNK_BYTES, ATTACHMENT_VERSION};
use crate::attachment::{ATTACHMENT_FAIL_ALL_RELAYS, ATTACHMENT_FAIL_NO_LOCATION};
use ocn_client::store::{ATTACHMENT_DOWNLOADING, ATTACHMENT_REMOTE};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::RootIdentity;
use ocn_core::ticket::{issue_ticket, verify_ticket};
use ocn_proto::v1::{
    ContactRequestBody, GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole,
    MessageType, ProtocolVersion,
};
use ocn_proto::wire_sign::{domain_sha256, DOMAIN_MSG_ID};
use crate::card::verify_identity_card;
use crate::media::MediaError;
use crate::profile::PictureError;

use super::send::{envelope_msg_id};
use super::service::{merge_relay_views, invite_resend_interval, invite_next_due, pending_invites_due_for_resend};
use super::service_send::{rate_limited};
