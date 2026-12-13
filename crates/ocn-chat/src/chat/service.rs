//! The service layer: opening, subscriptions, invite routes, relays, backup.
use super::*;
use super::attachments::{default_attachments_dir};
use super::send::{hex_preview};
use super::service_send::{submit_one_envelope, submit_pending_envelopes};

/// One row of the relay panel (M5.3): discovery results merged with the
/// user's saved preferences. `peer_id` is the relay's ed25519 public key
/// (the relay_prefs primary key); `rtt_ms` stays None until the caller
/// probes with `measure_rtt` — latency is never persisted.
#[derive(Debug, Clone)]
pub struct RelayView {
    pub peer_id: [u8; 32],
    pub label: Option<String>,
    pub blocked: bool,
    pub rtt_ms: Option<u64>,
    /// docs/13 §9.2: found over mDNS on this device's LAN (the panel tags it).
    pub lan: bool,
}

/// Merge discovered relays with saved preferences, keyed by relay public
/// key: a discovered relay inherits its pref's label/blocked flag, a
/// pref-only relay (currently undiscovered) still shows up.
pub(super) fn merge_relay_views(discovered: &[RelayInfo], prefs: &[RelayPrefRow]) -> Vec<RelayView> {
    let mut views: Vec<RelayView> = discovered
        .iter()
        .map(|r| RelayView {
            peer_id: r.public_key,
            label: None,
            blocked: false,
            rtt_ms: None,
            lan: r.lan,
        })
        .collect();
    for pref in prefs {
        if let Some(view) = views.iter_mut().find(|v| v.peer_id == pref.peer_id) {
            view.label = pref.label.clone();
            view.blocked = pref.blocked;
        } else {
            views.push(RelayView {
                peer_id: pref.peer_id,
                label: pref.label.clone(),
                blocked: pref.blocked,
                rtt_ms: None,
                lan: false,
            });
        }
    }
    views
}

/// How long pump_once waits for a relay push before returning empty.
const PUSH_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Keepalive cadence for the invite route subscription (spec M5.2 §2.1):
/// relays clear push state on connection loss and idle routes are reclaimed,
/// so the invitee side re-subscribes at most this often.
const INVITE_RESUBSCRIBE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Automatic resend cadence of a pending invite (spec §9.2), by the
/// invite's age: every minute for the first ten, every quarter-hour
/// until two hours, every two hours after that.
pub(super) fn invite_resend_interval(age_ms: u64) -> std::time::Duration {
    let secs = if age_ms < 600_000 {
        60
    } else if age_ms < 7_200_000 {
        900
    } else {
        7200
    };
    std::time::Duration::from_secs(secs)
}

/// Keepalive scheduling, two tiers (spec M5.3 R3): success -> 60s, a
/// failed (re)subscribe -> 10s so a flapping relay heals fast without
/// per-pick churn. Returns the Instant the next attempt is due at.
pub(super) fn invite_next_due(last: Option<std::time::Instant>, failed: bool) -> std::time::Instant {
    let gap = if failed { 10 } else { INVITE_RESUBSCRIBE_INTERVAL.as_secs() };
    last.unwrap_or_else(std::time::Instant::now)
        + std::time::Duration::from_secs(gap)
}

/// Pending invites still inside the TTL window: the MANUAL "resend"
/// button's list (spec §9.2) — every one of them, whatever its age. The
/// automatic tick selects through `ChatCore::invites_due_for_resend`.
pub(super) fn pending_invites_due_for_resend(
    core: &ChatCore, now_ms: u64,
) -> Result<Vec<ChatPendingInviteRow>, ChatError> {
    Ok(core.store().chat_list_pending_invites()?
        .into_iter()
        .filter(|r| now_ms.saturating_sub(r.created_at_ms) < INVITE_TTL_MS)
        .collect())
}


impl ChatService {
    /// Production entry point: derive the identity, open the store, and
    /// spawn the network end. `mnemonic = None` creates a fresh identity
    /// (the 24-word phrase is handed to the UI exactly once via the return
    /// value); `Some` restores. The client config's secret is replaced by
    /// the derived device secret so the transport peer always matches the
    /// chat identity. Restoring over an EXISTING store pinned to a
    /// different identity fails [`ChatError::IdentityMismatch`] before
    /// anything is written; a fresh store (or one never bound) opens
    /// unchanged and is pinned on success (final-review I3).
    ///
    /// `attachments_dir` is where kept files and finished downloads live
    /// (docs/15 §6.2); None means beside the store. Rows the last run
    /// left mid-transfer are recovered here (docs/15 §6.6) — nothing
    /// listens for events yet, so only the log tells.
    pub async fn open_with_attachments(
        mnemonic: Option<String>,
        client: ClientConfig,
        store_path: &Path,
        attachments_dir: Option<PathBuf>,
    ) -> Result<(ChatService, Option<bip39::Mnemonic>), ChatError> {
        let (root_secret, fresh) = match mnemonic {
            Some(phrase) => (crate::identity::root_secret_from_mnemonic(&phrase)?, None),
            None => {
                let m = crate::identity::generate_mnemonic();
                (crate::identity::root_secret_from_mnemonic(&m.to_string())?, Some(m))
            }
        };
        let identity = crate::identity::identity_from_secret(root_secret);
        // Store-identity binding (final-review I3), checked BEFORE the
        // store is opened so a refusal touches nothing: an existing store
        // pinned to a different identity means the phrase is wrong —
        // error typed instead of silently re-keying the store.
        let store_existed = store_path.try_exists().unwrap_or(false);
        if store_existed
            && !crate::fingerprint::verify(store_path, &identity.root.user_id())
        {
            return Err(ChatError::IdentityMismatch);
        }
        let mls = MlsService::open(ClientStore::open(store_path)?).map_err(ChatError::Mls)?;
        let bootstrap = client.bootstrap.clone();
        let lan_discovery = client.mdns;
        let handle = ocn_client::spawn(ClientConfig {
            secret: crate::identity::device_secret_from(&root_secret),
            bootstrap: client.bootstrap,
            mdns: client.mdns,
        })
        .await
        .map_err(|e| ChatError::Spawn(e.to_string()))?;
        // Pin the store to this identity (fresh stores get their first
        // fingerprint here; legacy stores without one get bound now).
        crate::fingerprint::persist(store_path, &identity.root.user_id())
            .map_err(|e| ChatError::Store(ClientStoreError::Io(e)))?;
        // The direct pull wakes the pump through the relay transfers' bell.
        let transfers = TransferHub::new(SECOND_RELAY_GRACE);
        let direct = DirectHub::new(transfers.notify_arc());
        let mut service = ChatService {
            core: ChatCore::new(mls, identity),
            handle,
            relays: Vec::new(),
            // First subscribe is explicit at startup, not timer-driven.
            invite_subscribe_due: std::time::Instant::now(),
            root_secret,
            store_path: store_path.to_path_buf(),
            bootstrap,
            transfers,
            direct,
            serving: service_direct::Serving::default(),
            offers: std::collections::VecDeque::new(),
            lan_discovery,
            attachments_dir: default_attachments_dir(store_path),
        };
        // One-time backfill of conversation peers (V1.1-B spec §5.3). A
        // failure is logged, not returned: the rows it missed are retried
        // at the next start, and nothing else waits on them.
        if let Err(err) = service.core.migrate_conversation_peers() {
            tracing::warn!(error = %err, "conversation peer backfill not finished; retried at the next start");
        }
        // One conversation per contact, for the rows written before the
        // gate existed (2026-11-29). Idempotent, so a failure here costs
        // one start with the duplicates still listed.
        match service.core.dedupe_dms() {
            Ok(0) => {}
            Ok(n) => tracing::info!(rows = n, "duplicate chats of a contact taken off the list"),
            Err(err) => tracing::warn!(error = %err, "duplicate chats of a contact not collapsed; retried at the next start"),
        }
        // Used-card records older than three days (2026-11-29). Same
        // stance: a failure costs one start with a few stale rows.
        match service.core.purge_used_cards(now_ms()) {
            Ok(0) => {}
            Ok(n) => tracing::debug!(rows = n, "used-card records aged out"),
            Err(err) => tracing::warn!(error = %err, "used-card records not purged; retried at the next start"),
        }
        // Applications nobody answered for three days (2026-11-29 §7.7).
        match service.core.expire_contact_requests(now_ms()) {
            Ok(0) => {}
            Ok(n) => tracing::info!(rows = n, "unanswered applications cancelled"),
            Err(err) => tracing::warn!(error = %err, "applications not expired; retried on the tick"),
        }
        let attachments_dir = attachments_dir.unwrap_or_else(|| default_attachments_dir(store_path));
        std::fs::create_dir_all(&attachments_dir)
            .map_err(|err| ChatError::Store(ClientStoreError::Io(err)))?;
        service.attachments_dir = attachments_dir.clone();
        service.core.set_attachment_dir(Some(attachments_dir));
        if let Err(err) = service.core.recover_attachments() {
            tracing::warn!(error = %err, "attachment recovery did not finish");
        }
        // The node's inbound LAN requests reach the direct hub, and wake
        // the pump with it (LAN direct transfer spec §7).
        if let Some(node) = service.handle.take_direct_inbound() {
            service.direct.forward(node);
        }
        service.direct.mark_dirty();
        // ★15: what arrived while this device was away waits as REMOTE.
        service.transfers.mark_dirty();
        Ok((service, fresh))
    }

    /// `open_with_attachments` with the default attachments directory
    /// (`<store path>.attachments`).
    pub async fn open(
        mnemonic: Option<String>,
        client: ClientConfig,
        store_path: &Path,
    ) -> Result<(ChatService, Option<bip39::Mnemonic>), ChatError> {
        Self::open_with_attachments(mnemonic, client, store_path, None).await
    }

    /// Submit the envelopes queued outside the receive loop — today the
    /// profile push `set_own_profile` queued — to every relay. Errors are
    /// swallowed for the same reason the ack flush swallows them.
    pub async fn flush_pending_envelopes(&mut self, relays: &[RelayInfo]) {
        submit_pending_envelopes(&mut self.core, &self.handle, relays).await;
    }

    /// One queued envelope to the relays — one job unit (stability batch
    /// spec §5.2, ruling P1). Returns whether it left the queue and the
    /// relays whose submit errored (the contract is on `submit_one_envelope`
    /// and `SubmitOutcome`). `left == false` means either that the queue
    /// was empty or that the head stayed; `has_pending_envelopes` tells the
    /// two apart.
    pub async fn submit_envelope(&mut self, relays: &[RelayInfo]) -> SubmitOutcome {
        submit_one_envelope(&mut self.core, &self.handle, relays).await
    }

    /// Whether the send queue holds an envelope: after `submit_envelope`
    /// answered `left == false`, true means the head stayed queued and
    /// false means the queue was empty.
    pub fn has_pending_envelopes(&self) -> bool {
        !self.core.pending_envelopes.is_empty()
    }

    pub fn core(&self) -> &ChatCore {
        &self.core
    }

    pub fn core_mut(&mut self) -> &mut ChatCore {
        &mut self.core
    }

    /// Protocol-level handle (discovery, sync, panel queries) for callers
    /// that need more than the chat surface.
    pub fn handle(&self) -> &ClientHandle {
        &self.handle
    }

    /// The bootstrap addresses the client was opened with, in dial order.
    pub fn bootstrap(&self) -> &[libp2p::Multiaddr] {
        &self.bootstrap
    }

    /// Subscribe to the group's route on every relay with realtime push
    /// enabled — the precondition for pump_once to observe traffic.
    /// Resilient per relay: one temporarily unreachable relay does not block
    /// subscribing to the remaining healthy relays.
    pub async fn subscribe_push(
        &mut self,
        group_id: [u8; 32],
        relays: &[RelayInfo],
    ) -> Result<(), ChatError> {
        let mut results = self.subscribe_push_many(&[group_id], relays).await;
        match results.pop() {
            Some((_, result)) => result,
            None => unreachable!("one group in, one result out"),
        }
    }

    /// `subscribe_push` for many groups in one pass: every (group, relay)
    /// request is in flight together, so the pass costs one relay round
    /// trip however many conversations there are (the pump loop waits it
    /// out). The results come back in `groups` order; a group whose
    /// ticket cannot be read fails on its own, the others still go.
    pub async fn subscribe_push_many(
        &mut self,
        groups: &[[u8; 32]],
        relays: &[RelayInfo],
    ) -> Vec<([u8; 32], Result<(), ChatError>)> {
        // Per group: the ticket and the route its claims name.
        let mut targets: Vec<(usize, GroupAdmissionTicket, [u8; 32])> = Vec::new();
        let mut results: Vec<Option<([u8; 32], Result<(), ChatError>)>> =
            (0..groups.len()).map(|_| None).collect();
        for (index, &group_id) in groups.iter().enumerate() {
            let target = self.core.group_route_ticket(group_id).and_then(|ticket| {
                let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
                    .map_err(|_| ChatError::Malformed)?;
                let route: [u8; 32] = claims
                    .route_id
                    .as_slice()
                    .try_into()
                    .map_err(|_| ChatError::Malformed)?;
                Ok((ticket, route))
            });
            match target {
                Ok((ticket, route)) => targets.push((index, ticket, route)),
                Err(err) => results[index] = Some((group_id, Err(err))),
            }
        }
        let ChatService { handle, relays: cache, .. } = self;
        let requests: Vec<RouteSubscribeRequest> = targets
            .iter()
            .flat_map(|(_, ticket, route)| {
                relays.iter().map(move |_| RouteSubscribeRequest {
                    route_id: route.to_vec(),
                    ticket: Some(ticket.clone()),
                    enable_realtime_push: true,
                })
            })
            .collect();
        let asks = requests.iter().zip(relays.iter().cycle()).map(|(request, info)| {
            handle.subscribe(info.peer_id, request.clone())
        });
        let answers = futures::future::join_all(asks).await;
        let relays_len = relays.len();
        let mut answers = answers.into_iter();
        for (index, _, _) in targets {
            let mut accepted = 0usize;
            let mut last_err: Option<ChatError> = None;
            for _ in 0..relays_len {
                match answers.next().expect("one answer per (group, relay) ask") {
                    Ok(response) if response.accepted => accepted += 1,
                    Ok(_) => last_err = Some(ChatError::SubscribeRejected),
                    Err(err) => last_err = Some(ChatError::Client(err)),
                }
            }
            let result = if relays_len > 0 && accepted == 0 {
                Err(last_err.unwrap_or(ChatError::SubscribeRejected))
            } else {
                Ok(())
            };
            results[index] = Some((groups[index], result));
        }
        // A peer that has only subscribed (never sent) still needs the
        // relay set cached so pump_once can flush its auto-acks.
        let results: Vec<([u8; 32], Result<(), ChatError>)> =
            results.into_iter().map(|slot| slot.expect("every group got a result")).collect();
        if results.iter().any(|(_, result)| result.is_ok()) {
            *cache = relays.to_vec();
        }
        results
    }

    /// Subscribe to OUR invite route (derived from the root secret, spec
    /// M5.2 §2.1) on every relay with realtime push — the channel QR
    /// scanners submit Welcome envelopes to. Idempotent; this is also
    /// the reconnect path: ConnectionClosed clears the relay's
    /// push_peers, so a re-established connection without a
    /// re-subscribe receives nothing.
    pub async fn subscribe_invite_route(
        &mut self,
        relays: &[RelayInfo],
    ) -> Result<(), ChatError> {
        let mut accepted = 0usize;
        let mut last_err: Option<ChatError> = None;
        for info in relays {
            match self.subscribe_invite_route_on(info).await {
                Ok(taken) => accepted += taken as usize,
                Err(err) => last_err = Some(err),
            }
        }
        if !relays.is_empty() && accepted == 0 {
            return Err(last_err.unwrap_or(ChatError::SubscribeRejected));
        }
        self.relays = relays.to_vec();
        self.invite_subscribe_due = invite_next_due(None, false);
        Ok(())
    }

    /// One relay's subscribe of OUR invite route — one job unit of the
    /// desktop's rounds (stability batch spec §5.2). `Ok(true)`: the
    /// relay accepted; `Err`: it refused or could not be asked.
    pub async fn subscribe_invite_route_on(&mut self, info: &RelayInfo) -> Result<bool, ChatError> {
        let route = self.core.identity.invite_route_id;
        let ticket = self
            .core
            .invite_route_ticket(now_ms(), &["subscribe", "sync", "submit"]);
        match self
            .handle
            .subscribe(
                info.peer_id,
                RouteSubscribeRequest {
                    route_id: route.to_vec(),
                    ticket: Some(ticket),
                    enable_realtime_push: true,
                },
            )
            .await
        {
            Ok(response) if response.accepted => Ok(true),
            Ok(_) => Err(ChatError::SubscribeRejected),
            Err(err) => Err(ChatError::Client(err)),
        }
    }

    /// The outcome of a round of `subscribe_invite_route_on` (stability
    /// batch spec §5.2): a relay that took the route is cached and the
    /// next keepalive is the 60 s tier; with none, only the next attempt
    /// moves closer (the 10 s tier) and the cache stays as it was.
    pub fn invite_route_subscribed(&mut self, relays: &[RelayInfo], accepted: usize) {
        if accepted > 0 {
            self.relays = relays.to_vec();
            self.invite_subscribe_due = invite_next_due(None, false);
        } else {
            self.invite_subscribe_due = invite_next_due(None, true);
        }
    }

    /// Whether the keepalive tick has a round to run: due now, with a
    /// relay to ask. The relays are the cached ones.
    pub fn invite_route_due(&self) -> Option<Vec<RelayInfo>> {
        if std::time::Instant::now() < self.invite_subscribe_due || self.relays.is_empty() {
            return None;
        }
        Some(self.relays.clone())
    }

    /// The automatic resend (V1.1-C spec §9.2): every pending invite the
    /// tiers say is due now, with rebuilt envelopes — and every outgoing
    /// application on the same tiers (spec 2026-11-29 §7.7).
    pub async fn resend_due_invites(
        &mut self,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<u64, ChatError> {
        let rows = self.core.invites_due_for_resend(now_ms)?;
        let requests = self.core.contact_requests_due_for_resend(now_ms)?;
        let sent = self.resend_rows(rows, relays, now_ms).await?
            + self.resend_requests(requests, relays, now_ms).await?;
        Ok(sent)
    }

    /// The manual "resend" button (spec §9.2): every pending invite inside
    /// the TTL, whatever its age, plus the applications the tiers say are
    /// due now (`contact_requests_due_for_resend` selects and stamps them).
    pub async fn resend_pending_invites(&mut self, relays: &[RelayInfo]) -> Result<u64, ChatError> {
        let now = now_ms();
        let rows = pending_invites_due_for_resend(&self.core, now)?;
        let requests = self.core.contact_requests_due_for_resend(now)?;
        let sent = self.resend_rows(rows, relays, now).await?
            + self.resend_requests(requests, relays, now).await?;
        Ok(sent)
    }

    /// Applications, with rebuilt envelopes (spec 2026-11-29 §7.7): the
    /// same posture as `resend_rows`. One whose card ran out is cancelled
    /// (the tick already does that; this is the belt); any other rebuild
    /// failure is skipped and its expiry takes it.
    async fn resend_requests(
        &mut self,
        rows: Vec<ChatContactRequestOutRow>,
        relays: &[RelayInfo],
        now: u64,
    ) -> Result<u64, ChatError> {
        let mut sent = 0;
        for row in rows {
            sent += self.resend_request_row(row, relays, now).await as u64;
        }
        Ok(sent)
    }

    /// One outgoing application, resent with a rebuilt envelope — one
    /// job unit. A card that ran out is cancelled as the tick did.
    pub async fn resend_request_row(
        &mut self,
        row: ChatContactRequestOutRow,
        relays: &[RelayInfo],
        now: u64,
    ) -> bool {
        let envelope = match self.core.rebuild_contact_request_envelope(&row, now) {
            Ok(envelope) => envelope,
            // A card that ran out between the selection and here
            // carries no resend, now or later: the row goes.
            Err(ChatError::CardExpired) => {
                tracing::warn!(target = %hex_preview(&row.target_device_pk), "an application whose card ran out was cancelled");
                if let Err(err) = self.core.cancel_contact_request(row.target_device_pk) {
                    tracing::warn!(error = %err, "the application stayed; the tick takes it");
                }
                return false;
            }
            Err(_) => return false,
        };
        for info in relays {
            let _ = self.handle.submit(info.peer_id, &envelope).await;
        }
        true
    }

    /// Resend `rows` with REBUILT envelopes (spec M5.2 §2.5): fresh
    /// created_at_ms -> new message_id, so each relay treats it as new and
    /// pushes to subscribers. Serves invitees that were offline or
    /// unsubscribed when the original Welcome went out; a resend to an
    /// already-joined peer fails harmlessly inside MLS (KeyPackage already
    /// consumed) and changes nothing. Counts attempts, not deliveries.
    async fn resend_rows(
        &mut self,
        rows: Vec<ChatPendingInviteRow>,
        relays: &[RelayInfo],
        now: u64,
    ) -> Result<u64, ChatError> {
        let mut sent = 0;
        for row in rows {
            sent += self.resend_invite_row(row, relays, now).await as u64;
        }
        Ok(sent)
    }

    /// One pending invite, resent with a REBUILT envelope — one job unit
    /// of the desktop's resend round (stability batch spec §5.2). Counts
    /// attempts, like `resend_rows`.
    pub async fn resend_invite_row(
        &mut self,
        row: ChatPendingInviteRow,
        relays: &[RelayInfo],
        now: u64,
    ) -> bool {
        let Ok(envelope) = self.core.rebuild_welcome_envelope(&row, now) else {
            return false;
        };
        for info in relays {
            let _ = self.handle.submit(info.peer_id, &envelope).await;
        }
        true
    }

    /// Keepalive tick (spec M5.2 §2.1): re-subscribe the invite route
    /// when due. Best-effort — errors are swallowed; a failure only
    /// pulls the next attempt closer (10s tier) and a live subscription
    /// keeps working regardless.
    pub async fn maintain_invite_route(&mut self) {
        if std::time::Instant::now() < self.invite_subscribe_due || self.relays.is_empty() {
            return;
        }
        let relays = self.relays.clone();
        let failed = self.subscribe_invite_route(&relays).await.is_err();
        self.invite_subscribe_due = invite_next_due(None, failed);
    }

    /// How long an upload waits for its second relay once the first is
    /// done (docs/15 ★17): 30 s, shorter where a test says so.
    pub fn set_second_relay_grace(&mut self, grace: std::time::Duration) {
        self.transfers.set_second_relay_grace(grace);
    }

    /// Events that may have landed a file to fetch (docs/15 §6.4, ★15):
    /// the next poll looks for it.
    pub(super) fn note_inbound(&mut self, events: &[ChatEvent]) {
        if events
            .iter()
            .any(|event| matches!(event, ChatEvent::MessageNew { inbound: true, .. }))
        {
            self.transfers.mark_dirty();
            self.direct.mark_dirty();
        }
    }

    /// Cancel-safe wait for the next pushed envelope from any relay.
    /// Callers using `tokio::select!` against UI commands should await this
    /// directly and then hand the returned envelope to `process_pushed_envelope`.
    pub async fn recv_push(&mut self) -> Option<MessageEnvelope> {
        self.handle.recv_push().await
    }

    /// Process one pushed envelope through ChatCore and flush any auto-acks.
    pub async fn process_pushed_envelope(
        &mut self,
        envelope: MessageEnvelope,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let events = self.core.receive_envelope(&envelope)?;
        self.note_inbound(&events);
        submit_pending_envelopes(&mut self.core, &self.handle, &self.relays).await;
        Ok(events)
    }

    /// One receive tick: take a relay push (bounded wait), run it through
    /// the ChatCore receive path, and submit any auto-ack it queued.
    /// Periodic sync is driven separately by the caller.
    pub async fn pump_once(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        self.maintain_invite_route().await;
        let envelope = match tokio::time::timeout(PUSH_WAIT, self.handle.recv_push()).await {
            Ok(Some(envelope)) => envelope,
            // Idle tick (timeout) or actor shutdown: nothing to report.
            Ok(None) | Err(_) => return Ok(Vec::new()),
        };
        self.process_pushed_envelope(envelope).await
    }

    /// Single-sample relay RTT in milliseconds: one timed handshake round
    /// trip (plan probe ruling — no ping protocol exists in V1).
    pub async fn measure_rtt(&self, relay: libp2p::PeerId) -> Result<u64, ChatError> {
        let start = std::time::Instant::now();
        self.handle.handshake(relay).await?;
        Ok(start.elapsed().as_millis() as u64)
    }

    /// The relay panel rows: current discovery merged with saved
    /// preferences. `rtt_ms` is None until the caller probes.
    pub async fn relay_panel(&self) -> Result<Vec<RelayView>, ChatError> {
        let discovered = self.handle.discover_relays().await?;
        let prefs = self.core.store().relay_prefs()?;
        Ok(merge_relay_views(&discovered, &prefs))
    }

    /// docs/13 §9.2: turn LAN relay discovery (mDNS) on or off for this
    /// process. Off forgets the addresses mDNS brought; established
    /// connections stay up. It runs while LAN direct file transfer is on
    /// whatever this says: a pull dials the addresses mDNS brings.
    /// Nothing is persisted here: the caller owns the setting.
    pub async fn set_lan_discovery(&mut self, enabled: bool) -> Result<(), ChatError> {
        self.lan_discovery = enabled;
        Ok(self.handle.set_mdns(enabled || self.core.lan_direct_on()).await?)
    }

    /// Block or unblock a relay by public key for the panel (M5.3 reads
    /// the flag when choosing where to submit). Upsert: the first block
    /// of a relay lands on a table with no row for it yet.
    pub async fn set_relay_blocked(
        &mut self,
        peer_id: [u8; 32],
        blocked: bool,
    ) -> Result<(), ChatError> {
        Ok(self.core.store().relay_pref_upsert(peer_id, None, blocked, now_ms())?)
    }

    /// Forget a relay's saved preference (the panel's Remove). Nothing is
    /// kept against it, so discovery lists it again once it answers.
    pub async fn remove_relay(&mut self, peer_id: [u8; 32]) -> Result<(), ChatError> {
        Ok(self.core.store().relay_pref_delete(peer_id)?)
    }

    /// OCNBK001 export (spec R8): sealed with the backup key derived from
    /// the identity root secret. Busy -> caller retries when quiet.
    pub fn export_backup(
        &self,
        out_path: &std::path::Path,
        scope: crate::backup::BackupScope,
    ) -> Result<crate::backup::BackupExport, ChatError> {
        let key = crate::backup::backup_key_from(&self.root_secret);
        crate::backup::export_backup(&key, &self.store_path, out_path, scope)
            .map_err(|e| ChatError::Spawn(format!("backup: {e}")))
    }

}
