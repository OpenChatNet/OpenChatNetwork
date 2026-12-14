//! Keeping the route of every group followed and rotated.
use super::*;
use super::send::{hex_preview};

impl ChatCore {
    /// Whether the pump keeps following a conversation's route (V1.2
    /// spec §6.5 / R8). A DM or a pending invite: always. A group: while
    /// this side is a member, and — once it was removed, left, or the
    /// group was dissolved — until MLS goes Inactive, so the commit that
    /// ends the membership still lands (R27: a leaver stays Active until
    /// the covering commit removes it; the dissolve notice leads the
    /// commit). A store failure follows: an empty pull costs less than a
    /// missed route.
    pub fn route_is_followed(&self, group_id: [u8; 32]) -> bool {
        let Ok(Some(row)) = self.store().chat_get_conversation(group_id) else {
            return true;
        };
        if row.kind != "group" {
            return true;
        }
        let removed = self
            .store()
            .chat_removed(group_id)
            .map(|flag| flag.unwrap_or(0))
            .unwrap_or(0);
        // Fix 3: the OWNER of a dissolved group keeps its MLS row (and its
        // Active status) only so the removal commit can be re-sent; it has
        // nothing to receive, so the pump is done with it at once. A member
        // never carries the marker and keeps following until the commit.
        if removed == REMOVED_DISSOLVED && self.store().chat_dissolve_pending(group_id).unwrap_or(false) {
            return false;
        }
        match self.mls.conversation_row(&group_id) {
            Ok(Some(record)) => record.status == MlsConversationStatus::Active,
            Ok(None) => removed == REMOVED_NO,
            Err(_) => true,
        }
    }

    /// A rotation without a removal (V1.2 spec §5.4): the owner re-mints
    /// the tickets, broadcasts the control on the old route, and installs
    /// its own. None when the rotation was refused (logged): the old route
    /// stays.
    pub(super) fn rotate_route(&mut self, group_id: [u8; 32], now: u64) -> Result<Option<ChatEvent>, ChatError> {
        let signer = OcnSigner::new(&self.identity.device);
        match self
            .mls
            .rotate_route(&signer, &self.identity.root, group_id, rand::random(), now)
        {
            Ok(out) => {
                self.pending_envelopes.push(out.control_envelope);
                Ok(Some(ChatEvent::RouteRotated { group_id }))
            }
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "route rotation refused; the old route stays");
                Ok(None)
            }
        }
    }

    /// R17: after the epoch moved, replay what was buffered for it and
    /// react to each commit / control / rollback the replay applied.
    pub(crate) fn drain_after_advance(&mut self, group_id: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        let outcome = match self.mls.drain_tracked(group_id) {
            Ok(outcome) => outcome,
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the buffered replay failed; retried on the next advance");
                return Ok(Vec::new());
            }
        };
        let mut events = Vec::new();
        for (envelope, message) in outcome.delivered {
            let Ok(body) = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) else {
                continue;
            };
            let Ok(pk) = <[u8; 32]>::try_from(body.sender_device_id.as_slice()) else {
                continue;
            };
            events.extend(self.land_delivered(group_id, &envelope, message, &pk)?);
        }
        for effect in outcome.commits {
            events.extend(self.on_commit_applied(group_id, effect.joined, effect.removed, effect.author, &effect.left)?);
        }
        if outcome.controls > 0 {
            events.extend(self.on_group_control(group_id)?);
        }
        if outcome.rolled_back {
            events.extend(self.on_rolled_back(group_id)?);
        }
        Ok(events)
    }

    /// V1.2 spec §5.3, the 30s tick's local half (the network half is
    /// `old_route_targets` + `resolve_gap_route`): a window past its
    /// deadline retires; the owner re-sends the control — and an
    /// unconfirmed commit (R5) — every tick while the window lasts; a
    /// rotation armed on the row but never installed here (a restart
    /// between the kick's flush and the apply) is rebuilt and installed.
    /// One group's failure is logged, never the tick's.
    pub fn maintain_routes(&mut self, now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        for row in self.store().chat_list_conversations()? {
            let group_id = row.group_id;
            // R27 safety net: a leave proposal still waiting for its cover
            // re-sends at most once per retry window. This covers the
            // epoch race (the proposal read `Ignored` on the owner), a
            // rolled-back covering commit, and a restart (the REMOVED_LEAVING
            // marker is persisted, the stamp is not — so the first tick
            // after a restart goes at once, which is the net's point).
            if row.kind == "group"
                && self.store().chat_removed(group_id).ok().flatten() == Some(REMOVED_LEAVING)
                && matches!(
                    self.mls.conversation_row(&group_id),
                    Ok(Some(record)) if record.status == MlsConversationStatus::Active
                )
                && now.saturating_sub(self.leave_last_resend.get(&group_id).copied().unwrap_or(0))
                    >= JOIN_REQUEST_RETRY_MS
            {
                self.repropose_leave(group_id);
                self.leave_last_resend.insert(group_id, now);
            }
            // Fix 3: a dissolve is not live (nothing to command), but its
            // removal commit is still owed to a relay — the R5 resend below
            // never reaches a group that is not live, so it runs here. With
            // the commit already taken (a crash before the teardown), the
            // tick finishes the teardown instead.
            if row.kind == "group" && self.store().chat_dissolve_pending(group_id).unwrap_or(false) {
                match self.mls.pending_commit(group_id) {
                    Ok(Some(_)) => self.resend_pending_commit(group_id),
                    Ok(None) => {
                        if let Err(err) = self.finish_dissolve(group_id) {
                            tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the dissolved group was not forgotten; retried on the next tick");
                        }
                    }
                    Err(err) => {
                        tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the dissolve commit was not re-sent this tick");
                    }
                }
                continue;
            }
            if row.kind != "group" || !self.group_is_live(row.group_id)? {
                continue;
            }
            // A store error reading the phase — or a group's armed-route
            // row — is logged and skips only this group's rotation arms,
            // never the tick and never the group's R5 resend below.
            match self.mls.route_phase(group_id, now) {
                Err(err) => {
                    tracing::debug!(group_id = %hex_preview(&group_id), error = ?err, "route tick skips the rotation arms");
                }
                Ok(RoutePhase::OldOnly) => {
                    // Armed but never installed (a restart between the
                    // kick's flush and the apply): rebuild, install, queue.
                    let armed = match self.mls.pending_route(group_id) {
                        Ok(pending) => pending.is_some(),
                        Err(err) => {
                            tracing::debug!(group_id = %hex_preview(&group_id), error = ?err, "the armed rotation could not be read; retried on the next tick");
                            false
                        }
                    };
                    if armed {
                        match self.self_heal_rotation(group_id, now) {
                            Ok(()) => events.push(ChatEvent::RouteRotated { group_id }),
                            Err(err) => {
                                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "an armed rotation could not be installed; retried on the next tick");
                            }
                        }
                    }
                }
                Ok(RoutePhase::DualTrack { route_id_old, switch_deadline_ms, .. }) => {
                    if now >= switch_deadline_ms {
                        match self.mls.retire_old_route(group_id, now) {
                            Ok(true) => events.push(ChatEvent::RouteRetired { group_id, route_id_old }),
                            Ok(false) => {}
                            Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the old route did not retire; retried on the next tick"),
                        }
                    } else {
                        self.resend_rotation(group_id, now);
                    }
                }
                // The deadline tick itself already reads NewOnly (route_phase
                // flips at `now >= deadline`), so the retirement is attempted
                // here too.
                Ok(RoutePhase::NewOnly) => {
                    // A live window's row holds the old route id; a retired
                    // row holds 32 zero bytes (the deadline column is the
                    // rotated marker). The idempotence of this arm comes
                    // from `retire_old_route` answering `Ok(false)` once the
                    // window is gone, not from any guard here; unreadable
                    // bytes only skip the retirement report.
                    let route_id_old: Option<[u8; 32]> = match self.mls.conversation_row(&group_id) {
                        Ok(Some(record)) => record.route_id_old.as_slice().try_into().ok(),
                        _ => None,
                    };
                    match self.mls.retire_old_route(group_id, now) {
                        Ok(true) => {
                            if let Some(route_id_old) = route_id_old {
                                events.push(ChatEvent::RouteRetired { group_id, route_id_old });
                            }
                        }
                        Ok(false) => {
                            // No window to retire, but this group carries the
                            // rotated-history marker: `route_phase` reports
                            // NewOnly for it from its SECOND rotation on, so
                            // an armed-but-uninstalled rotation (the crash
                            // the self-heal exists for) is healed here, not
                            // in the OldOnly arm.
                            let armed = match self.mls.pending_route(group_id) {
                                Ok(pending) => pending.is_some(),
                                Err(err) => {
                                    tracing::debug!(group_id = %hex_preview(&group_id), error = ?err, "the armed rotation could not be read; retried on the next tick");
                                    false
                                }
                            };
                            if armed {
                                match self.self_heal_rotation(group_id, now) {
                                    Ok(()) => events.push(ChatEvent::RouteRotated { group_id }),
                                    Err(err) => {
                                        tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "an armed rotation could not be installed; retried on the next tick");
                                    }
                                }
                            }
                        }
                        Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the old route did not retire; retried on the next tick"),
                    }
                }
            }
            // R5 is "until a relay takes it" — not "until the window
            // retires": a commit no relay confirmed within the window (the
            // owner kicked while offline, then restarted, which drops the
            // in-memory queue) still goes out on every tick. No-op when
            // nothing is pending; the relay's Duplicate reply ends the loop.
            self.resend_pending_commit(group_id);
        }
        Ok(events)
    }

    /// Spec §5.3 self-heal: the rotation is on the row, nothing is in
    /// memory (the staged control is not persisted). Build the control
    /// again — tickets are minted at build time for whoever is in the
    /// group now, and the build is what stages it — install our own
    /// window, and queue that control for the wire.
    fn self_heal_rotation(&mut self, group_id: [u8; 32], now: u64) -> Result<(), ChatError> {
        self.mls.ensure_pending_rotation(group_id).map_err(ChatError::Mls)?;
        let signer = OcnSigner::new(&self.identity.device);
        let control = self
            .mls
            .group_control_envelope(&signer, &self.identity.root, group_id, now)
            .map_err(ChatError::Mls)?;
        self.mls
            .apply_group_control(group_id, &self.identity.device.public_key())
            .map_err(ChatError::Mls)?;
        self.pending_envelopes.push(control);
        Ok(())
    }

    /// The owner's share of a tick inside a window (spec §5.3): the
    /// control goes out again, and (from `maintain_routes`, for every live
    /// group) so does a commit no relay confirmed yet (R5). A relay keeps
    /// 120s of ids. Failures are logged: the next tick tries again. Note
    /// the control is NOT de-duplicated by members: each rebuild mints
    /// fresh tickets and a fresh ciphertext, so every tick's copy carries a
    /// new message id and re-applies on the members (a `RouteRotated` event
    /// per owner tick) — harmless, but the executor's subscribe handling
    /// must stay idempotent (flagged for Task 14).
    fn resend_rotation(&mut self, group_id: [u8; 32], now: u64) {
        if self.mls.pending_route(group_id).map_err(ChatError::Mls).ok().flatten().is_none() {
            return;
        }
        let signer = OcnSigner::new(&self.identity.device);
        match self
            .mls
            .group_control_envelope(&signer, &self.identity.root, group_id, now)
        {
            Ok(control) => self.pending_envelopes.push(control),
            Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the control was not re-sent this tick"),
        }
    }

    /// R4: every live group inside a window, with the route being
    /// retired — the executor pulls each on its old route as well.
    #[allow(clippy::type_complexity)] // the brief's (group_id, route_id_old) pair list
    pub fn old_route_targets(&self, now: u64) -> Result<Vec<([u8; 32], [u8; 32])>, ChatError> {
        let mut targets = Vec::new();
        for row in self.store().chat_list_conversations()? {
            if row.kind != "group" || !self.group_is_live(row.group_id)? {
                continue;
            }
            if let RoutePhase::DualTrack { route_id_old, .. } = self.mls.route_phase(row.group_id, now).map_err(ChatError::Mls)? {
                targets.push((row.group_id, route_id_old));
            }
        }
        Ok(targets)
    }

    /// R5: a relay took `envelope`. When it is our pending commit for a
    /// group, that group's resend loop ends. Fix 3: a dissolve among those
    /// groups is torn down the moment its commit is the one taken.
    pub fn on_envelope_accepted(&mut self, envelope: &MessageEnvelope) -> Result<(), ChatError> {
        let pending = self.mls.groups_with_pending_commit().map_err(ChatError::Mls)?;
        for group_id in &pending {
            self.mls.note_accepted(*group_id, &envelope.message_id).map_err(ChatError::Mls)?;
        }
        for group_id in &pending {
            if self.store().chat_dissolve_pending(*group_id)? {
                self.finish_dissolve(*group_id)?;
            }
        }
        Ok(())
    }

    /// Route owning a conversation (spec M5.3 R9): the route resolve_gap
    /// syncs. Unknown group or non-32-byte route id reports UnknownGroup.
    pub fn route_of_group(&self, group_id: [u8; 32]) -> Result<[u8; 32], ChatError> {
        self.store()
            .mls_list_conversations()?
            .into_iter()
            .find(|r| r.group_id.as_slice() == group_id.as_slice())
            .and_then(|r| r.route_id.as_slice().try_into().ok())
            .ok_or(ChatError::Mls(ServiceError::UnknownGroup))
    }

    /// The ticket of a route being retired (R4), for the desktop's sync
    /// round: one pull unit reads it when the unit runs.
    pub fn retiring_route_ticket(
        &self,
        group_id: [u8; 32],
    ) -> Result<GroupAdmissionTicket, ChatError> {
        self.mls.old_route_ticket(group_id).map_err(ChatError::Mls)
    }
}
