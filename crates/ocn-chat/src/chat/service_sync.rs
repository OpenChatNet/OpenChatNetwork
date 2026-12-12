//! The service layer: resolving gaps and pulling a relay.
use super::*;
use super::send::{hex_preview};
use super::service_send::{submit_pending_envelopes};

/// What one relay's pull of one route did (stability batch spec §5.2).
#[derive(Debug, Default)]
pub struct RelayPull {
    pub merged: u32,
    /// The relay has more to give but this pass could not take it.
    pub stalled: bool,
    /// The sync request itself failed: nothing moved, and the caller
    /// skips the relay for the rest of its round (R3).
    pub relay_failed: bool,
    pub events: Vec<ChatEvent>,
}

/// Outcome of `ChatService::resolve_gap` (spec M5.3 R9): how many messages
/// the sync+merge converged into the store, and whether any cursor still
/// carries a cache gap afterwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GapResolveSummary {
    pub merged: u32,
    pub gaps_remaining: bool,
}

/// Page cap for one resolve_gap call per relay (spec M5.3 R9): 10 pages
/// of 100 messages bound the loop so a pathological relay cannot pin the
/// pump; hitting the cap with more to pull reports gaps_remaining and
/// the next call pages on from the stored cursor.
const GAP_SYNC_MAX_PAGES: usize = 10;


impl ChatService {
    /// Cache-gap recovery (spec M5.3 R9): for the conversation's route,
    /// sync every given relay from the local cursor and merge each
    /// response into the store, then re-check the gap flags.
    ///
    /// Paging: while the relay reports `has_more`, keep pulling pages (one
    /// fresh sync_id per pass and relay, shared by its pages — the replay
    /// session pins (peer, sync_id) to one route) up to
    /// [`GAP_SYNC_MAX_PAGES`]; hitting the cap, or a
    /// relay that reports more but makes no progress, reports
    /// `gaps_remaining` so the next call continues from the cursor.
    ///
    /// Synced envelopes are replayed through the receive path BEFORE the
    /// merge: merge marks message_dedup, and a deduped envelope would be
    /// Ignored downstream — the decrypted chat row would never land. If
    /// any envelope FAILS MLS processing this round, the relay's
    /// apply_sync is skipped entirely: handle_envelope un-burns the
    /// failed id (it stays replayable) and the cursor stays where it was,
    /// so the next tick (or the user re-pressing the gap button) retries;
    /// envelopes that already replayed land again next round as harmless
    /// duplicates. The held cursor means non-convergence, which is
    /// reported: `gaps_remaining` is true (transient failures heal on
    /// retry; permanent poison at least stays visible instead of lying).
    /// Relays that cannot be synced are skipped the same way
    /// (their gap cursor stays untouched).
    /// Returns the merge summary plus every ChatEvent the synced envelopes
    /// produced (MessageNew / AckCount / ...). Callers that surface a UI
    /// (the desktop shell) MUST forward these — the sync tick is the only
    /// delivery path once a group-route push subscription has died, and
    /// swallowing the events left the UI stale (acceptance ③, 2026-11-23).
    pub async fn resolve_gap(
        &mut self,
        group_id: [u8; 32],
        relays: &[RelayInfo],
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        // The follow predicate (R8), not `group_is_live`: a DM has no group
        // row at all and a kick victim must keep pulling until the commit
        // that ends its membership lands; a removed, left or dissolved
        // group answers `group_removed`.
        if !self.core.route_is_followed(group_id) {
            return Err(ChatError::GroupRemoved);
        }
        let route = self.core.route_of_group(group_id)?;
        let ticket = self.core.group_route_ticket(group_id)?;
        self.resolve_gap_on(group_id, route, ticket, relays).await
    }

    /// R4: the same pull for a route being retired — with THAT route's
    /// ticket (`last_ticket` is still the old route's during a window).
    /// Buffered commits and controls the replay lets land are handled by
    /// the receive path itself (R17's drain lives in `apply_handled`).
    pub async fn resolve_gap_route(
        &mut self,
        group_id: [u8; 32],
        route: [u8; 32],
        relays: &[RelayInfo],
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        if !self.core.route_is_followed(group_id) {
            return Err(ChatError::GroupRemoved);
        }
        let ticket = self.core.mls.old_route_ticket(group_id).map_err(ChatError::Mls)?;
        self.resolve_gap_on(group_id, route, ticket, relays).await
    }

    /// The pull itself, over one route with one ticket — the live-route
    /// special case is `resolve_gap`, the retiring-route one is
    /// `resolve_gap_route`.
    async fn resolve_gap_on(
        &mut self,
        group_id: [u8; 32],
        route: [u8; 32],
        ticket: GroupAdmissionTicket,
        relays: &[RelayInfo],
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        let mut merged = 0u32;
        let mut stalled = false;
        let mut events = Vec::new();
        for info in relays {
            let pull = self
                .pull_relay(group_id, route, ticket.clone(), info)
                .await?;
            merged += pull.merged;
            stalled |= pull.stalled;
            events.extend(pull.events);
        }
        submit_pending_envelopes(&mut self.core, &self.handle, relays).await;
        let (summary, remaining) = self.finish_pull(route, relays, merged, stalled)?;
        // The re-check's GapDetected rides the returned events: callers
        // that forward them (the sync tick) are what puts the gap bar on
        // screen. Dropping it here left the bar unreachable (acceptance ④).
        events.extend(remaining);
        Ok((summary, events))
    }

    /// One relay's pull of one route — one job unit of the desktop's sync
    /// round (stability batch spec §5.2): pages from the local cursor,
    /// replays every synced envelope, merges the pages. The job queue
    /// composes these the way `resolve_gap_on` does.
    pub async fn pull_relay(
        &mut self,
        group_id: [u8; 32],
        route: [u8; 32],
        ticket: GroupAdmissionTicket,
        info: &RelayInfo,
    ) -> Result<RelayPull, ChatError> {
        let mut pull = RelayPull::default();
        let ChatService { core, handle, .. } = self;
        let relay_id: [u8; 32] = info.public_key;
        let mut after = core
            .store()
            .get_cursor(&relay_id, &route)?
            .map(|c| c.scan_sequence)
            .unwrap_or(0);
        let mut pages = 0usize;
        // Fresh session id per pass, random: the relay pins a replay
        // session to (peer, sync_id) and answers an identical request
        // with the cached response, so a later pass that reused this
        // pass's id would never see anything new. Pages within the
        // pass keep the id — that is what lets the relay tell a
        // continuation from a new pass.
        let mut sync_id = [0u8; 16];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut sync_id);
        loop {
            let request = CacheSyncRequest {
                route_id: route.to_vec(),
                after_local_sequence: after,
                max_messages: 100,
                max_bytes: 1 << 20,
                high_watermark: 0,
                sync_id: sync_id.to_vec(),
                admission_ticket: Some(ticket.clone()),
                ..Default::default()
            };
            let Ok(response) = handle.sync(info.peer_id, request).await else {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    relay = %hex_preview(&relay_id),
                    after,
                    "cache sync request failed; relay skipped this round"
                );
                pull.relay_failed = true;
                break;
            };
            let mut mls_failed = false;
            for item in &response.items {
                let Some(envelope) = item.envelope.as_ref() else { continue };
                let (item_events, failed) = core.receive_envelope_tracked(envelope)?;
                mls_failed |= failed;
                for event in item_events {
                    pull.merged += matches!(
                        &event,
                        ChatEvent::MessageNew { group_id: g, .. } if *g == group_id
                    ) as u32;
                    pull.events.push(event);
                }
            }
            if mls_failed {
                // Never advance the cursor past an envelope MLS could
                // not process: apply_sync would re-insert its dedup
                // row and burn the un-burned id for good. The cursor
                // stays, so this relay is NOT converged — report it
                // (the tick/user retries; transient failures heal,
                // permanent poison at least stops lying about it).
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    relay = %hex_preview(&relay_id),
                    after,
                    items = response.items.len(),
                    "MLS processing failed for a synced envelope; cursor held"
                );
                pull.stalled = true;
                break;
            }
            let summary = core
                .mls
                .apply_sync(&relay_id, &route, &response, now_ms())
                .map_err(ChatError::Mls)?;
            pull.merged += summary.inserted_messages;
            pages += 1;
            let next = response.next_scan_sequence;
            if !response.has_more {
                break;
            }
            if next <= after {
                // has_more without progress would pin the loop; treat
                // the relay as not converged this call.
                pull.stalled = true;
                break;
            }
            if pages >= GAP_SYNC_MAX_PAGES {
                // Page cap reached with more to pull: report the gap
                // so the next call pages on from the cursor.
                pull.stalled = true;
                break;
            }
            after = next;
        }
        self.note_inbound(&pull.events);
        Ok(pull)
    }

    /// A conversation's last sync unit: its gap flags re-checked over
    /// every relay the round pulled — not only the first: a
    /// blocked-then-unblocked relay is wherever the discovery order puts
    /// it, and its cursor is the one that carries the gap.
    pub fn finish_pull(
        &mut self,
        route: [u8; 32],
        relays: &[RelayInfo],
        merged: u32,
        stalled: bool,
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        let core = &mut self.core;
        let mut remaining = Vec::new();
        let mut seen_relays = std::collections::HashSet::new();
        for relay_id in relays.iter().map(|r| r.public_key) {
            if seen_relays.insert(relay_id) {
                remaining.extend(core.gap_events(&relay_id, std::slice::from_ref(&route))?);
            }
        }
        let gaps_remaining = !remaining.is_empty() || stalled;
        Ok((
            GapResolveSummary {
                merged,
                gaps_remaining,
            },
            remaining,
        ))
    }
}
