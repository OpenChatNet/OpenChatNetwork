//! Identity cards, adding a contact, and the contact gate.
use super::*;
use super::send::{hex_preview};

/// Verify a card, naming an expired invite ticket (spec 2026-11-29 §3):
/// every other card failure stays `ChatError::Card`.
pub(super) fn verify_card(bytes: &[u8], now_ms: u64) -> Result<crate::card::VerifiedIdentityCard, ChatError> {
    crate::card::verify_identity_card(bytes, now_ms).map_err(|err| match err {
        crate::card::CardError::TicketExpired => ChatError::CardExpired,
        other => ChatError::Card(other),
    })
}

/// A greeting as it travels and is kept: trimmed, control characters
/// other than newline replaced by a space. `None` when nothing is left.
pub fn clean_greeting(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() && c != '\n' { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// `greeting` (already clean) cut to `GREETING_MAX_BYTES` on a character
/// boundary, for what a peer sends that does not respect the cap.
pub(super) fn fit_greeting(greeting: String) -> Option<String> {
    if greeting.len() <= GREETING_MAX_BYTES {
        return Some(greeting);
    }
    let mut cut = GREETING_MAX_BYTES;
    while !greeting.is_char_boundary(cut) {
        cut -= 1;
    }
    clean_greeting(&greeting[..cut])
}

impl ChatCore {
    /// Mint this identity's QR identity card in the new format (spec
    /// 2026-11-29 §3): no KeyPackage — whoever scans it applies back
    /// with a ContactRequest, and this side seals the Welcome on accept.
    /// The tier is the invite ticket's lifetime, nothing else.
    pub fn identity_card(
        &mut self,
        preferred_relays: &[String],
        validity: CardValidity,
    ) -> Result<crate::card::IdentityCard, ChatError> {
        let nickname = self.card_nickname()?;
        Ok(crate::card::build_identity_card(
            &self.identity,
            &[],
            preferred_relays,
            &nickname,
            validity.ms(),
        ))
    }

    /// The old card format (KeyPackage inside, year-long ticket): what
    /// the old flow's tests still invite with. The desktop no longer
    /// shows it.
    pub fn legacy_identity_card(
        &mut self,
        preferred_relays: &[String],
    ) -> Result<crate::card::IdentityCard, ChatError> {
        // The card carries the current nickname as a signed hint (V1.1-B
        // spec §10): whatever the own profile holds right now.
        let nickname = self.card_nickname()?;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        let prepared = self
            .mls
            .prepare_key_package(&signer, &credential)
            .map_err(ChatError::Mls)?;
        let kp_tls = prepared
            .key_package
            .tls_serialize_detached()
            .map_err(|_| ChatError::Malformed)?;
        Ok(crate::card::build_identity_card(
            &self.identity,
            &kp_tls,
            preferred_relays,
            &nickname,
            CardValidity::Long.ms(),
        ))
    }

    /// Scan a card (spec 2026-11-29 §7.1). An old-format card (KeyPackage
    /// inside) is invited as before; a new-format card gets an application
    /// back instead — the holder creates the group on accept. Every check
    /// runs before anything is written, so a refusal leaves no row.
    pub fn add_contact_from_qr(
        &mut self,
        card_bytes: &[u8],
        now_ms: u64,
        group_id: [u8; 32],
        group_route_key: [u8; 32],
    ) -> Result<(AppliedContact, MessageEnvelope, PeerTarget), ChatError> {
        self.add_contact_from_card(card_bytes, now_ms, group_id, group_route_key, None)
    }

    /// `add_contact_from_qr` with the greeting the applicant attached
    /// (2026-12-01). It rides a ContactRequest only: a card that invites
    /// directly (no KeyPackage of the holder's to answer) has nowhere to
    /// carry it, and the words are dropped. Over `GREETING_MAX_BYTES`
    /// (after trimming) is `GreetingTooLong`, refused before any row.
    pub fn add_contact_from_card(
        &mut self,
        card_bytes: &[u8],
        now_ms: u64,
        group_id: [u8; 32],
        group_route_key: [u8; 32],
        greeting: Option<&str>,
    ) -> Result<(AppliedContact, MessageEnvelope, PeerTarget), ChatError> {
        let greeting = greeting.and_then(clean_greeting);
        if greeting.as_ref().is_some_and(|g| g.len() > GREETING_MAX_BYTES) {
            return Err(ChatError::GreetingTooLong);
        }
        let verified = verify_card(card_bytes, now_ms)?;
        // One conversation per contact (acceptance 2026-11-29): the gate
        // runs before anything exists, so a refusal leaves no row.
        if verified.user_id == self.user_id() {
            return Err(ChatError::CannotAddSelf);
        }
        let replaced = self.contact_gate(verified.user_id, now_ms)?;
        if verified.key_package.is_empty() {
            return self.apply_contact_from_card(card_bytes, &verified, now_ms, greeting);
        }
        // A card is single-use on the holder's side (its KeyPackage goes
        // into the Welcome they join with): one whose invite they already
        // accepted is refused here, or their answer would be NotActive
        // (2026-11-29). Records age out first so the table stays small.
        let kp_hash: [u8; 32] = Sha256::digest(&verified.key_package).into();
        self.purge_used_cards(now_ms)?;
        if self.store().chat_card_spent(kp_hash)? {
            let spent_on = self
                .store()
                .chat_used_card_group(kp_hash)?
                .unwrap_or(group_id);
            return Err(ChatError::CardUsed { group_id: spent_on });
        }
        // A deleted contact comes back with a fresh invite (2026-11-29).
        self.store().chat_remove_deleted_contact(verified.user_id)?;
        let (welcome, targets) =
            self.invite_card_holder(group_id, group_route_key, &verified, &verified.key_package, true, replaced, now_ms)?;
        Ok((AppliedContact::Invited { group_id }, welcome, targets))
    }

    /// Apply to the holder of a new-format card (spec 2026-11-29 §7.1):
    /// a fresh KeyPackage rides a ContactRequest on the holder's invite
    /// route, under the card's wildcard ticket; they seal the Welcome to
    /// it on accept. The old chats the gate named are hidden on accept,
    /// not here — until then nothing about the contact has changed.
    /// `greeting` is already clean and within the cap.
    fn apply_contact_from_card(
        &mut self,
        card_bytes: &[u8],
        card: &crate::card::VerifiedIdentityCard,
        now_ms: u64,
        greeting: Option<String>,
    ) -> Result<(AppliedContact, MessageEnvelope, PeerTarget), ChatError> {
        let target_device_pk = card.device_public_key;
        // One pending application per device: a second scan of the card
        // changes nothing while the first waits — "waits" meaning the
        // stored card still verifies, so a resend can carry it. One whose
        // card ran out (scanned from an old QR image, less life left than
        // the TTL) gives way to the new application here. The check is
        // keyed on the device, so the same person's second device can
        // carry a second application.
        if let Some(existing) = self.store().chat_get_contact_request(target_device_pk)? {
            if verify_card(&existing.card_bytes, now_ms).is_ok() {
                return Err(ChatError::RequestAlreadyPending { target_user_id: card.user_id });
            }
            self.cancel_contact_request(target_device_pk)?;
        }
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        let prepared = self
            .mls
            .prepare_key_package(&signer, &credential)
            .map_err(ChatError::Mls)?;
        let key_package = prepared
            .key_package
            .tls_serialize_detached()
            .map_err(|_| ChatError::Malformed)?;
        // Our card rides the body (spec §4): the holder sees who is asking.
        let sender_card = self.identity_card(&[], CardValidity::Short)?.encode();
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: card.invite_route_id.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: 0,
            message_type: MessageType::ContactRequest as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: ContactRequestBody {
                key_package: key_package.clone(),
                greeting: greeting.clone().unwrap_or_default(),
            }
            .encode_to_vec(),
            sender_card,
        };
        let request = ocn_core::envelope::build_envelope(
            &self.identity.device,
            &body,
            card.invite_ticket.clone(),
        );
        // Cleared only once the application actually stands: above this
        // line any failure must leave the deletion tombstone in place.
        self.store().chat_remove_deleted_contact(card.user_id)?;
        self.store().chat_put_contact_request(&ChatContactRequestOutRow {
            target_device_pk,
            target_user_id: card.user_id,
            nickname: card.nickname.clone().filter(|n| !n.is_empty()),
            card_bytes: card_bytes.to_vec(),
            key_package,
            key_package_hash: prepared.hash,
            created_at_ms: now_ms,
            greeting,
        })?;
        Ok((
            AppliedContact::Requested { target_user_id: card.user_id, target_device_pk },
            request,
            PeerTarget(card.preferred_relays.clone()),
        ))
    }

    /// Create the DM group and seal a Welcome to a scanned card's
    /// KeyPackage (the old flow; also what accepting an application does,
    /// spec §7.5). `record_card` writes the used-card record — true for a
    /// scanned card, false for an application's KeyPackage, which is
    /// never on a card.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn invite_card_holder(
        &mut self,
        group_id: [u8; 32],
        group_route_key: [u8; 32],
        card: &crate::card::VerifiedIdentityCard,
        key_package_tls: &[u8],
        record_card: bool,
        replaced: Vec<[u8; 32]>,
        now_ms: u64,
    ) -> Result<(MessageEnvelope, PeerTarget), ChatError> {
        let route_ids = ocn_core::route::derive_route(
            &group_id,
            &group_route_key,
            &self.identity.root.public_key(),
        );
        let route_id = route_ids.route_id;
        let route_salt = route_ids.route_salt;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        self.mls
            .create_group(&signer, &credential, group_id, route_id, group_route_key)
            .map_err(ChatError::Mls)?;
        // Both admission tickets are minted by our root: in the face-to-face
        // QR flow the scanner is the founding admin of the fresh group.
        let invitee_ticket = member_ticket(
            &self.identity.root,
            route_id,
            route_salt,
            &card.user_id,
            &card.device_public_key,
            &crate::identity::peer_id_bytes(&card.device_public_key),
            0,
            u64::MAX,
            now_ms,
        );
        // KeyPackage TLS bytes from the card -> validated KeyPackage: the
        // card signature already covers the bytes, but validation is free
        // defense-in-depth (leaf signature, lifetime, version).
        let kp_in = KeyPackageIn::tls_deserialize(&mut &key_package_tls[..])
            .map_err(|_| ChatError::Malformed)?;
        let key_package = kp_in
            .validate(ocn_core::mls::MlsProvider::new().crypto(), MlsVersion::default())
            .map_err(|_| ChatError::Malformed)?;
        let pack = self
            .mls
            .invite(&signer, group_id, &key_package, &invitee_ticket)
            .map_err(ChatError::Mls)?;
        let own_ticket = member_ticket(
            &self.identity.root,
            route_id,
            route_salt,
            &self.identity.root.user_id(),
            &self.identity.device.public_key(),
            &crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            0,
            u64::MAX,
            now_ms,
        );
        // invite() caches the invitee's ticket; the inviter must send with
        // its own (relay submit gates bind member_peer_id to the sender).
        self.mls
            .set_route_ticket(group_id, own_ticket.clone())
            .map_err(ChatError::Mls)?;
        self.clear_ticket_refused(group_id)?;
        // The invitee shows who is asking before joining (spec 2026-11-29
        // §3): our card rides the body, which build_envelope signs whole.
        // Our card on the Welcome is the new format (spec 2026-11-29
        // §7.1): no KeyPackage is generated for it. Stored on the
        // pending-invite row so a resend reuses it (ruling P1).
        let sender_card = self
            .identity_card(&[], CardValidity::Short)?
            .encode();
        // Welcome rides the INVITE route from the scanned card using the
        // holder-signed wildcard `invite_submit` ticket embedded in the card.
        let invite_route = card.invite_route_id;
        let invite_ticket = card.invite_ticket.clone();
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: invite_route.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: self.mls.epoch(group_id).map_err(ChatError::Mls)?,
            message_type: MessageType::MlsWelcome as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: pack.clone(),
            sender_card: sender_card.clone(),
        };
        let welcome = ocn_core::envelope::build_envelope(
            &self.identity.device,
            &body,
            invite_ticket.clone(),
        );
        self.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
            group_id,
            invite_route_id: invite_route,
            peer_user_id: card.user_id,
            mls_payload: pack,
            invite_ticket: invite_ticket.encode_to_vec(),
            created_at_ms: now_ms,
            sender_card,
        })?;
        if record_card {
            let kp_hash: [u8; 32] = Sha256::digest(key_package_tls).into();
            self.store().chat_record_card(kp_hash, group_id, now_ms)?;
        }
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: "dm".into(),
            display_name: None,
            note: None,
            pending_peer: true,
            created_at_ms: now_ms,
            peer_user_id: Some(card.user_id),
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        // The chats the new invite replaces leave the list: their history
        // stays, and a message on one brings it back like any hidden chat.
        for old in replaced {
            if let Err(err) = self.store().chat_set_hidden(old, true) {
                tracing::warn!(
                    group_id = %hex_preview(&old),
                    error = %err,
                    "an expired chat stayed on the list"
                );
            }
        }
        // The card's signed nickname is a hint for the pending list
        // (V1.1-B spec §10.3): adopted only when nothing is known about
        // this user yet. Every session-synced profile (stamp >= 1) outranks it.
        if let Some(nickname) = &card.nickname {
            self.store()
                .chat_put_profile_if_absent(&ChatProfileRow {
                    user_id: card.user_id,
                    nickname: nickname.clone(),
                    avatar: None,
                    avatar_mime: None,
                    updated_at_ms: 0,
                    received_at_ms: now_ms,
                })?;
        }
        Ok((welcome, PeerTarget(card.preferred_relays.clone())))
    }

    /// The one-conversation-per-contact gate of `add_contact_from_qr`
    /// (2026-11-29), before anything is written. A standing DM answers
    /// `AlreadyContact` (and goes back on the list if it was hidden); an
    /// invite inside its TTL answers `InviteAlreadyPending`; an invite past
    /// its TTL is discarded here. DMs whose ticket ran out (V1.1-C: cards
    /// are exchanged again) are answered with their ids — the caller hides
    /// them once the new invite stands.
    fn contact_gate(&self, peer: [u8; 32], now_ms: u64) -> Result<Vec<[u8; 32]>, ChatError> {
        let rows: Vec<ChatConversationRow> = self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .filter(|row| row.kind == "dm" && row.peer_user_id == Some(peer))
            .collect();
        if let Some(row) = rows
            .iter()
            .find(|row| !row.pending_peer && !self.ticket_expired(row.group_id, now_ms))
        {
            if row.hidden {
                self.store().chat_set_hidden(row.group_id, false)?;
            }
            return Err(ChatError::AlreadyContact { group_id: row.group_id });
        }
        // An invite's age is its pending-invite row's (what the resend
        // tick and the TTL line read), not the conversation row's.
        let invites = self.store().chat_list_pending_invites()?;
        let mut expired = Vec::new();
        for row in &rows {
            if row.pending_peer {
                let created_at_ms = invites
                    .iter()
                    .find(|invite| invite.group_id == row.group_id)
                    .map(|invite| invite.created_at_ms)
                    .unwrap_or(row.created_at_ms);
                if now_ms.saturating_sub(created_at_ms) >= INVITE_TTL_MS {
                    self.store().chat_discard_pending_invite(row.group_id)?;
                } else {
                    return Err(ChatError::InviteAlreadyPending { group_id: row.group_id });
                }
            } else {
                expired.push(row.group_id);
            }
        }
        Ok(expired)
    }

}
