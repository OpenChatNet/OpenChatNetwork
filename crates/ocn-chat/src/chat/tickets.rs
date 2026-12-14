//! Ticket renewal and the route a ticket is for.
use super::*;
use super::send::{hex_preview};

/// The route a ticket is for, read from its claims.
pub(super) fn ticket_route_id(ticket: &GroupAdmissionTicket) -> Result<[u8; 32], ChatError> {
    GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
        .map_err(|_| ChatError::Malformed)?
        .route_id
        .as_slice()
        .try_into()
        .map_err(|_| ChatError::Malformed)
}

/// What `MlsService::current_route_ticket` says when it holds no ticket.
const NO_CACHED_TICKET: &str = "no cached route ticket for the commit envelope";

/// A ticket from before the route salt existed: no relay verifies it.
fn legacy_ticket(claims: &GroupAdmissionTicketClaims) -> bool {
    claims.route_salt.len() != 32
}


impl ChatCore {
    /// Install the issuer's renewal (V1.1-C spec §6.2). Any failed check
    /// drops the whole envelope: no write, no event, no error — the issuer
    /// pushes again. Returns one `ConversationUpdated` when the
    /// conversation was expired and is not any more.
    pub(super) fn on_ticket_renewal(
        &mut self,
        group_id: [u8; 32],
        sender_user_id: [u8; 32],
        renewal: &TicketRenewal,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let now = self.now();
        let ignored = |why: &str| {
            tracing::debug!(
                group_id = %hex_preview(&group_id),
                reason = why,
                "ticket renewal ignored"
            );
            Vec::new()
        };
        // 1. A ticket to compare against.
        let Some((_, cached_claims)) = self.effective_ticket(group_id)? else {
            return Ok(ignored("no cached ticket"));
        };
        // 2. The sender is the issuer of the ticket we hold.
        if sender_user_id.as_slice() != cached_claims.issuer_user_id.as_slice() {
            return Ok(ignored("the sender is not the issuer"));
        }
        // 3. Our binding.
        let own_pk = self.identity.device.public_key();
        let Some(binding) = renewal.tickets.iter().find(|b| b.member_device_id == own_pk) else {
            return Ok(ignored("no binding for this device"));
        };
        // 4. Signature, issuer consistency, route anchor, clock, epoch.
        let route_id = self.route_of_group(group_id)?;
        let epoch = self.mls.epoch(group_id).map_err(ChatError::Mls)?;
        let claims = match verify_ticket(&binding.ticket, now, &route_id, epoch) {
            Ok(claims) => claims,
            Err(err) => return Ok(ignored(&format!("ticket not valid on this route: {err:?}"))),
        };
        // 5. The same issuer as the ticket we hold, and the salt of the
        //    route as derived from it.
        let Some((_, route_key)) = self.stored_route(group_id)? else {
            return Ok(ignored("no conversation record"));
        };
        let Ok(issuer_pk) = <[u8; 32]>::try_from(claims.issuer_public_key.as_slice()) else {
            return Ok(ignored("issuer key is not 32 bytes"));
        };
        let derived = ocn_core::route::derive_route(&group_id, &route_key, &issuer_pk);
        if claims.issuer_user_id != cached_claims.issuer_user_id
            || claims.issuer_public_key != cached_claims.issuer_public_key
        {
            return Ok(ignored("another issuer"));
        }
        if claims.route_salt != derived.route_salt {
            return Ok(ignored("the salt is not the route's"));
        }
        // 6. For this user and this device, in every id form.
        if claims.member_user_id != self.identity.root.user_id()
            || claims.member_device_id != own_pk
            || claims.member_device_public_key != own_pk
            || claims.member_peer_id != crate::identity::peer_id_bytes(&own_pk)
        {
            return Ok(ignored("the ticket is not for this device"));
        }
        // 7. The full member permissions.
        if ["submit", "sync", "subscribe"]
            .iter()
            .any(|need| !claims.permissions.iter().any(|p| p == need))
        {
            return Ok(ignored("permissions are missing"));
        }
        // 8. Strictly newer than what we hold.
        if claims.expires_at_ms <= cached_claims.expires_at_ms {
            return Ok(ignored("not newer than the ticket in effect"));
        }
        self.mls
            .install_route_ticket(group_id, binding.ticket.clone())
            .map_err(ChatError::Mls)?;
        self.self_minted_expired.remove(&group_id);
        // The list showed the expired line while the ticket was past its
        // time, legacy, or refused by the relays: it re-reads now.
        let refused_line = self.clear_ticket_refused(group_id)?;
        let line_was_up =
            legacy_ticket(&cached_claims) || now > cached_claims.expires_at_ms || refused_line;
        Ok(if line_was_up {
            vec![ChatEvent::ConversationUpdated { group_id }]
        } else {
            Vec::new()
        })
    }

    /// Answer a renewal request (V1.1-C spec §6.3): only the route's
    /// issuer answers, only a device on the roster, one ticket for that
    /// device, at most once a minute per device.
    pub(super) fn on_ticket_renew_request(
        &mut self,
        group_id: [u8; 32],
        sender_device_pk: [u8; 32],
    ) -> Result<(), ChatError> {
        let Some((route_id, route_salt)) = self.anchored_route(group_id)? else {
            tracing::debug!(group_id = %hex_preview(&group_id), "renewal request ignored: not the issuer");
            return Ok(());
        };
        let key = (group_id, sender_device_pk);
        let now = self.now();
        if let Some(last) = self.renew_replied.get(&key) {
            if now.saturating_sub(*last) < RENEW_REPLY_COOLDOWN_MS {
                return Ok(());
            }
        }
        let Some(member) = self
            .mls
            .members(group_id)
            .map_err(ChatError::Mls)?
            .into_iter()
            .find(|m| m.device_public_key == sender_device_pk)
        else {
            tracing::debug!(group_id = %hex_preview(&group_id), "renewal request ignored: device not on the roster");
            return Ok(());
        };
        let ticket = self.mint_member_ticket(
            route_id,
            route_salt,
            &member.user_id,
            &member.device_public_key,
            0,
            u64::MAX,
            now,
        );
        let payload = ChatPayload::ticket_renewal(vec![MemberTicketBinding {
            member_device_id: sender_device_pk.to_vec(),
            ticket,
        }]);
        // Recorded only when the reply was actually queued.
        if self.queue_payload(group_id, &payload, "a ticket renewal is lost; the device asks again") {
            self.renew_replied.insert(key, now);
        }
        Ok(())
    }

    /// A Chat from the issuer while our ticket is inside the window asks
    /// for a fresh one now (V1.1-C spec §5.3): a member only, at most once
    /// every `RENEW_REQUEST_ON_CHAT_INTERVAL_MS`. Recorded only when the
    /// request was actually queued — an expired ticket seals nothing.
    pub(super) fn maybe_queue_ticket_renew_request(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
    ) -> Result<(), ChatError> {
        let now = self.now();
        let Ok(Some((_, claims))) = self.effective_ticket(group_id) else {
            return Ok(());
        };
        if sender.as_slice() != claims.issuer_user_id.as_slice()
            || claims.expires_at_ms.saturating_sub(now) >= RENEW_BEFORE_MS
        {
            return Ok(());
        }
        if let Some(last) = self.renew_requested.get(&group_id) {
            if now.saturating_sub(*last) < RENEW_REQUEST_ON_CHAT_INTERVAL_MS {
                return Ok(());
            }
        }
        if self.queue_payload(
            group_id,
            &ChatPayload::ticket_renew_request(),
            "a ticket renewal request is lost; the next tick asks again",
        ) {
            self.renew_requested.insert(group_id, now);
        }
        Ok(())
    }

    /// One renewal tick (V1.1-C spec §5). The issuer renews itself and
    /// pushes one envelope of tickets to the roster when its own ticket is
    /// inside the window (`RENEW_BEFORE_MS`) or it self-minted after an
    /// expiry — at most once a day. A member inside the window asks the
    /// issuer — at most once an hour; a member whose ticket already ran out
    /// can seal nothing and waits for the issuer's push. A pending invite
    /// and a conversation without an MLS group are skipped. Everything is
    /// queued into `pending_envelopes`; the tick itself emits no event (the
    /// expiry that clears shows on the shell's next list read).
    pub fn maintain_tickets(&mut self, now_ms: u64) -> Result<Vec<ChatEvent>, ChatError> {
        for row in self.store().chat_list_conversations()? {
            let group_id = row.group_id;
            if row.pending_peer {
                continue;
            }
            let marked = self.self_minted_expired.contains(&group_id);
            let claims = match self.effective_ticket(group_id) {
                Ok(Some((_, claims))) => claims,
                Ok(None) => continue,
                Err(err) => {
                    // A row whose MLS group is gone (a restored store).
                    tracing::debug!(
                        group_id = %hex_preview(&group_id),
                        error = %err,
                        "renewal tick skips the conversation"
                    );
                    continue;
                }
            };
            let in_window = claims.expires_at_ms.saturating_sub(now_ms) < RENEW_BEFORE_MS;
            // A legacy ticket (before the route salt) is as good as an
            // expired one on the wire: the issuer renews the whole roster
            // at once, whatever the clock says (acceptance 2026-11-28).
            let legacy = legacy_ticket(&claims);
            if !in_window && !marked && !legacy {
                continue;
            }
            match self.anchored_route(group_id)? {
                Some((route_id, route_salt)) => {
                    let due = self
                        .renew_pushed
                        .get(&group_id)
                        .map_or(true, |last| now_ms.saturating_sub(*last) >= RENEW_PUSH_INTERVAL_MS);
                    // The mark bypasses the day's throttle: the roster has
                    // not been told of the self-minted ticket yet.
                    if !marked && !due {
                        continue;
                    }
                    if let Err(err) = self.renew_own_ticket(group_id, route_id, route_salt, now_ms) {
                        tracing::debug!(
                            group_id = %hex_preview(&group_id),
                            error = %err,
                            "renewal tick skips the self-renewal"
                        );
                        continue;
                    }
                    // A failed build keeps the mark: the next tick pushes.
                    let payload = match self.build_renewal(group_id, route_id, route_salt, now_ms) {
                        Ok(payload) => payload,
                        Err(err) => {
                            tracing::debug!(
                                group_id = %hex_preview(&group_id),
                                error = %err,
                                "renewal tick skips the push"
                            );
                            continue;
                        }
                    };
                    if self.queue_payload(group_id, &payload, "a ticket renewal is lost; the peer's next pull asks again") {
                        self.self_minted_expired.remove(&group_id);
                        self.renew_pushed.insert(group_id, now_ms);
                    }
                }
                None => {
                    // Expired: nothing can be sealed. Legacy: no relay
                    // would take the request. The issuer's push is the way.
                    if now_ms > claims.expires_at_ms || legacy {
                        continue;
                    }
                    let due = self
                        .renew_requested
                        .get(&group_id)
                        .map_or(true, |last| now_ms.saturating_sub(*last) >= RENEW_REQUEST_INTERVAL_MS);
                    if !due {
                        continue;
                    }
                    if self.queue_payload(
                        group_id,
                        &ChatPayload::ticket_renew_request(),
                        "a ticket renewal request is lost; the next tick asks again",
                    ) {
                        self.renew_requested.insert(group_id, now_ms);
                    }
                }
            }
        }
        Ok(Vec::new())
    }

    /// The issuer renews its own ticket (spec §5.2): a fresh one installed
    /// in the slot in effect, and the roster marked as not told — the mark
    /// is spent only by a queued push, so a push that fails this tick is
    /// retried on the next one instead of being forgotten behind the now
    /// fresh own ticket.
    pub(super) fn renew_own_ticket(
        &mut self,
        group_id: [u8; 32],
        route_id: [u8; 32],
        route_salt: [u8; 32],
        now_ms: u64,
    ) -> Result<(), ChatError> {
        let own_pk = self.identity.device.public_key();
        let own = self.mint_member_ticket(
            route_id,
            route_salt,
            &self.identity.root.user_id(),
            &own_pk,
            0,
            u64::MAX,
            now_ms,
        );
        self.mls.install_route_ticket(group_id, own).map_err(ChatError::Mls)?;
        self.self_minted_expired.insert(group_id);
        self.clear_ticket_refused(group_id)?;
        Ok(())
    }

    /// The issuer's push (spec §5.1): one binding per roster device, each
    /// a ticket for the route that lives `MEMBER_TICKET_LIFETIME_MS` from
    /// `now_ms`, valid for any epoch.
    pub(super) fn build_renewal(
        &self,
        group_id: [u8; 32],
        route_id: [u8; 32],
        route_salt: [u8; 32],
        now_ms: u64,
    ) -> Result<ChatPayload, ChatError> {
        let tickets = self
            .mls
            .members(group_id)
            .map_err(ChatError::Mls)?
            .into_iter()
            .map(|m| MemberTicketBinding {
                member_device_id: m.device_public_key.to_vec(),
                ticket: self.mint_member_ticket(
                    route_id,
                    route_salt,
                    &m.user_id,
                    &m.device_public_key,
                    0,
                    u64::MAX,
                    now_ms,
                ),
            })
            .collect();
        Ok(ChatPayload::ticket_renewal(tickets))
    }

    /// The ticket a send, a subscribe or a sync on `group_id` carries
    /// (V1.1-C spec §5.2). Returned as is while it is valid. Missing or
    /// expired: only the root that anchors the route
    /// (`derive_route(group_id, group_route_key, own pk).route_id == the
    /// stored route_id`) mints one — on expiry the conversation is also
    /// marked for one whole-roster push on the next tick. A member with an
    /// expired ticket gets `ChatError::TicketExpired`.
    pub fn group_route_ticket(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<GroupAdmissionTicket, ChatError> {
        let now = self.now();
        let current = self.effective_ticket(group_id)?;
        if let Some((ticket, claims)) = &current {
            if now <= claims.expires_at_ms {
                return Ok(ticket.clone());
            }
        }
        let Some((route_id, route_salt)) = self.anchored_route(group_id)? else {
            return match current {
                Some(_) => Err(ChatError::TicketExpired),
                None => Err(ChatError::Mls(ServiceError::Mls(ConversationError::Mls(
                    NO_CACHED_TICKET,
                )))),
            };
        };
        let ticket = self.mint_member_ticket(
            route_id,
            route_salt,
            &self.identity.root.user_id(),
            &self.identity.device.public_key(),
            0,
            u64::MAX,
            now,
        );
        self.mls
            .install_route_ticket(group_id, ticket.clone())
            .map_err(ChatError::Mls)?;
        if current.is_some() {
            // The expiry fallback ran: the roster still needs the push.
            self.self_minted_expired.insert(group_id);
        }
        self.clear_ticket_refused(group_id)?;
        Ok(ticket)
    }

    /// Forget that the relays refused this conversation's ticket; true when
    /// there was something to forget (the expired line was up).
    pub(super) fn clear_ticket_refused(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        Ok(self.store().chat_ticket_clear(group_id)?)
    }

    /// The ticket in effect and its claims: the transition slot's during a
    /// rotation, else the last one installed. `Ok(None)` when there is none.
    pub(super) fn effective_ticket(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<(GroupAdmissionTicket, GroupAdmissionTicketClaims)>, ChatError> {
        let ticket = match self.mls.current_route_ticket(group_id) {
            Ok(ticket) => ticket,
            Err(ServiceError::Mls(ConversationError::Mls(NO_CACHED_TICKET))) => return Ok(None),
            Err(err) => return Err(ChatError::Mls(err)),
        };
        let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        Ok(Some((ticket, claims)))
    }

    /// `(route_id, group_route_key)` as the conversation record holds them.
    #[allow(clippy::type_complexity)]
    pub(super) fn stored_route(&self, group_id: [u8; 32]) -> Result<Option<([u8; 32], [u8; 32])>, ChatError> {
        let Some(record) = self.store().mls_get_conversation(&group_id)? else {
            return Ok(None);
        };
        let route_id: [u8; 32] = record
            .route_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Mls(ServiceError::UnknownGroup))?;
        let route_key: [u8; 32] = record
            .group_route_key
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Mls(ServiceError::UnknownGroup))?;
        Ok(Some((route_id, route_key)))
    }

    /// The route this root anchors, with its salt; `None` when the stored
    /// route was issued by another root (we are a member, not the issuer).
    #[allow(clippy::type_complexity)]
    pub(super) fn anchored_route(&self, group_id: [u8; 32]) -> Result<Option<([u8; 32], [u8; 32])>, ChatError> {
        let Some((route_id, route_key)) = self.stored_route(group_id)? else {
            return Ok(None);
        };
        let derived = ocn_core::route::derive_route(
            &group_id,
            &route_key,
            &self.identity.root.public_key(),
        );
        Ok((derived.route_id == route_id).then_some((derived.route_id, derived.route_salt)))
    }

    /// Whether this device's root issues the route's tickets (V1.1-C
    /// spec §5): the QR scanner in a DM, the founder in a group.
    pub fn anchors_route(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        Ok(self.anchored_route(group_id)?.is_some())
    }

    /// Whether this side can no longer send in the conversation because
    /// its ticket is no good (V1.1-C spec §7.1, acceptance 2026-11-28): a
    /// non-issuer whose ticket in effect is past `expires_at_ms`, or in the
    /// format from before the route salt existed (no relay verifies it), or
    /// one every relay refused with a ticket error. No ticket, an issuer, a
    /// group this service does not hold, or a store error read as false.
    pub fn ticket_expired(&self, group_id: [u8; 32], now_ms: u64) -> bool {
        let Ok(Some((_, claims))) = self.effective_ticket(group_id) else {
            return false;
        };
        if self.anchors_route(group_id).unwrap_or(true) {
            return false;
        }
        legacy_ticket(&claims)
            || now_ms > claims.expires_at_ms
            || self.store().chat_ticket_is_refused(group_id).unwrap_or(false)
    }

    /// Self-signed capability ticket on an arbitrary route (spec M5.2
    /// Mint a capability ticket for a route OWNED by this identity
    /// (`route_id == route_id_from_issuer_and_salt(root_pk, route_salt)`).
    pub fn route_ticket(
        &self,
        route_id: [u8; 32],
        route_salt: [u8; 32],
        now_ms: u64,
        permissions: &[&str],
    ) -> GroupAdmissionTicket {
        ocn_core::ticket::issue_ticket(
            &self.identity.root,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route_id.to_vec(),
                member_user_id: self.identity.root.user_id().to_vec(),
                member_device_id: self.identity.device.public_key().to_vec(),
                member_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
                member_device_public_key: self.identity.device.public_key().to_vec(),
                role: GroupRole::Member as i32,
                valid_from_ms: now_ms
                    .saturating_sub(ocn_core::ticket::MEMBER_TICKET_VALID_FROM_SKEW_MS),
                expires_at_ms: now_ms + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS,
                epoch_min: 0,
                epoch_max: u64::MAX,
                permissions: permissions.iter().map(|s| s.to_string()).collect(),
                route_salt: route_salt.to_vec(),
                ..Default::default()
            },
        )
    }

    /// Capability ticket on OUR invite route: A (subscriber) wants
    /// subscribe+sync+submit; bound cryptographically via `invite_route_salt`.
    pub fn invite_route_ticket(&self, now_ms: u64, permissions: &[&str]) -> GroupAdmissionTicket {
        self.route_ticket(
            self.identity.invite_route_id,
            self.identity.invite_route_salt,
            now_ms,
            permissions,
        )
    }

}
