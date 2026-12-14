//! Roster devices, resend tiers, how long invites last, new cards, and contact applications.
use super::support::*;
use super::support_requests::*;
use super::*;

#[test]
fn a_renewal_whose_member_user_id_is_not_ours_is_ignored() {
    assert_renewal_ignored("member user id", |claims| claims.member_user_id = vec![0xEE; 32]);
}

#[test]
fn a_renewal_without_the_full_permissions_is_ignored() {
    assert_renewal_ignored("permissions", |claims| {
        claims.permissions = vec!["submit".into(), "sync".into()];
    });
}

#[test]
fn a_tampered_renewal_is_ignored() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    let mut fresh = fresh_ticket(&b, now, |_| {});
    fresh.signature[0] ^= 1;
    let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
    assert!(b.receive_envelope(&env).expect("received").is_empty());
    assert_eq!(
        claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
        now + 10 * DAY
    );
}

/// Ruling P7: another route is another salt or another issuer — the
/// route clause refuses it before the salt and issuer clauses could.
#[test]
fn a_renewal_for_another_route_is_ignored() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    let other_route = ocn_core::route::derive_route(&GROUP, &ROUTE, &dm_issuer().public_key());
    let ticket = ticket_with(&dm_issuer(), &b.identity, &other_route, |claims| {
        claims.valid_from_ms = now - 60_000;
        claims.expires_at_ms = now + 364 * DAY;
    });
    let env = sealed_renewal(&mut a, vec![binding_for(&b, ticket)]);
    assert!(b.receive_envelope(&env).expect("received").is_empty());
    assert_eq!(
        claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
        now + 10 * DAY
    );
}

/// Ruling P7: a ticket signed by another root names that root as its
/// issuer, so it is refused as "not our issuer" (the only clause a
/// forged renewal can reach — its route would be another's too).
#[test]
fn a_renewal_signed_by_another_root_is_ignored() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    let other = RootIdentity::from_secret([0xEE; 32]);
    let their_route = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &other.public_key());
    let ticket = ticket_with(&other, &b.identity, &their_route, |claims| {
        claims.valid_from_ms = now - 60_000;
        claims.expires_at_ms = now + 364 * DAY;
    });
    let env = sealed_renewal(&mut a, vec![binding_for(&b, ticket)]);
    assert!(b.receive_envelope(&env).expect("received").is_empty());
    assert_eq!(
        claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
        now + 10 * DAY
    );
}

/// Review Focus 1: the issuer's clock more than the skew ahead.
#[test]
fn a_renewal_dated_in_the_future_is_ignored() {
    let now = now_ms();
    assert_renewal_ignored("dated in the future", |claims| {
        claims.valid_from_ms = now + 4 * 60_000
    });
}

#[test]
fn a_renewal_that_is_not_newer_is_ignored() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 400 * DAY);
    let fresh = fresh_ticket(&b, now, |_| {});
    let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
    assert!(b.receive_envelope(&env).expect("received").is_empty());
    assert_eq!(
        claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
        now + 400 * DAY,
        "the longer-lived ticket stays"
    );
}

#[test]
fn an_expired_renewal_is_ignored() {
    let now = now_ms();
    assert_renewal_ignored("expired", |claims| claims.expires_at_ms = now - 120_000);
}

#[test]
fn a_renewal_from_a_member_is_ignored() {
    // The receiver anchors the route: a "renewal" from the member is
    // not from the issuer of its ticket.
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 10 * DAY);
    let fresh = fresh_ticket(&a, now, |_| {});
    let env = sealed_renewal(&mut b, vec![binding_for(&a, fresh)]);
    assert!(a.receive_envelope(&env).expect("received").is_empty());
    assert_eq!(
        claims_of(&a.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
        now + 10 * DAY
    );
}

#[test]
fn a_renewal_without_a_cached_ticket_is_ignored() {
    // A group created but never given a ticket: check 1 refuses before
    // anything is written.
    let ia = crate::identity::identity_from_secret([11u8; 32]);
    let mut a = service();
    let sa = OcnSigner::new(&ia.device);
    let credential = OcnSigner::credential(&ia.root.user_id(), &ia.device);
    let route = dm_route();
    a.create_group(&sa, &credential, GROUP, route.route_id, [3u8; 32])
        .expect("create");
    let mut core = ChatCore::new(a, ia);
    let now = now_ms();
    let own_pk = core.identity.device.public_key();
    let ticket = ocn_core::ticket::member_ticket(
        &dm_issuer(),
        route.route_id,
        route.route_salt,
        &core.identity.root.user_id(),
        &own_pk,
        &ocn_net_peer_id_bytes(&own_pk),
        0,
        u64::MAX,
        now,
    );
    let ChatPayload { kind: Some(Kind::TicketRenewal(renewal)) } =
        ChatPayload::ticket_renewal(vec![binding_for(&core, ticket)])
    else {
        panic!("a renewal");
    };
    let events = core
        .on_ticket_renewal(GROUP, dm_issuer().user_id(), &renewal)
        .expect("ignored, not an error");
    assert!(events.is_empty());
    assert!(core.mls.current_route_ticket(GROUP).is_err(), "nothing was installed");
}

#[test]
fn an_expired_conversation_recovers_when_the_renewal_arrives() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now - 120_000);
    assert!(b.ticket_expired(GROUP, b.now()), "expired before");
    let fresh = fresh_ticket(&b, now, |_| {});
    let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
    let events = b.receive_envelope(&env).expect("received");
    assert!(
        matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id }] if *group_id == GROUP),
        "one event tells the shell the conversation is back: {events:?}"
    );
    assert!(!b.ticket_expired(GROUP, b.now()), "sending again");
    assert_eq!(b.send_message(GROUP, b"hi").map(|(_, _, ticket)| claims_of(&ticket).expires_at_ms).unwrap(), now + 364 * DAY);
}

#[test]
fn an_issuer_answers_a_roster_device_once_a_minute() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let request = sealed_renew_request(&mut b);
    let events = a.receive_envelope(&request).expect("received");
    assert!(events.is_empty(), "a reply is silent");
    assert_eq!(a.pending_envelopes.len(), 1, "one reply");
    let reply = a.take_pending_envelopes().remove(0);
    assert!(b.receive_envelope(&reply).expect("received").is_empty());
    let claims = claims_of(&b.mls.current_route_ticket(GROUP).unwrap());
    assert_eq!(claims.member_device_id, b.identity.device.public_key().to_vec());
    // Ruling P12: the reply path stamps with the core's own clock.
    assert_eq!(
        claims.expires_at_ms - claims.valid_from_ms,
        ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS + ocn_core::ticket::MEMBER_TICKET_VALID_FROM_SKEW_MS
    );
    assert_eq!(claims.epoch_max, u64::MAX);
    // Half a minute later: the cooldown holds.
    for core in [&mut a, &mut b] {
        core.advance_clock(30_000);
    }
    a.receive_envelope(&sealed_renew_request(&mut b)).expect("received");
    assert!(a.pending_envelopes.is_empty(), "inside the minute");
    // A minute after the first reply: answered again.
    for core in [&mut a, &mut b] {
        core.advance_clock(30_000);
    }
    a.receive_envelope(&sealed_renew_request(&mut b)).expect("received");
    assert_eq!(a.pending_envelopes.len(), 1);
}

/// Ruling P8: reached by a direct call — a device outside the roster
/// cannot produce an MLS-authenticated ciphertext.
#[test]
fn a_device_outside_the_roster_gets_no_reply() {
    let (mut a, _b, _ua, _ub) = established_pair();
    a.on_ticket_renew_request(GROUP, [0xEE; 32]).expect("ignored, not an error");
    assert!(a.pending_envelopes.is_empty());
    assert!(a.renew_replied.is_empty(), "the cooldown slot is not spent");
}

#[test]
fn a_request_to_a_member_is_ignored() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let request = sealed_renew_request(&mut a);
    assert!(b.receive_envelope(&request).expect("received").is_empty());
    assert!(b.pending_envelopes.is_empty(), "a member issues nothing");
}

/// Spec §5.3: a Chat from the issuer asks at once — the wire order is
/// ack, profile request, ticket request — at most once per 5 minutes.
#[test]
fn a_chat_from_the_issuer_triggers_an_immediate_request_once_every_five_minutes() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    assert_eq!(b.receive_envelope(&sealed_chat_from(&mut a)).expect("lands").len(), 1, "MessageNew");
    let first = b.take_pending_envelopes();
    assert_eq!(first.len(), 3, "ack, profile request, ticket request");
    for env in &first {
        a.receive_envelope(env).expect("a handles it");
    }
    assert_eq!(a.pending_envelopes.len(), 1, "only the ticket request gets an answer");
    a.take_pending_envelopes();
    // Stamped with the core's own clock a moment after `now`.
    let stamped = *b.renew_requested.get(&GROUP).expect("recorded as asked");
    assert!(stamped >= now && stamped - now < 60_000, "stamped {stamped}, chat at {now}");
    assert_eq!(b.receive_envelope(&sealed_chat_from(&mut a)).expect("lands").len(), 1);
    assert_eq!(b.take_pending_envelopes().len(), 1, "inside five minutes: ack only");
    for core in [&mut a, &mut b] {
        core.advance_clock(RENEW_REQUEST_ON_CHAT_INTERVAL_MS);
    }
    b.receive_envelope(&sealed_chat_from(&mut a)).expect("lands");
    let third = b.take_pending_envelopes();
    assert_eq!(third.len(), 2, "ack and ticket request again");
    for env in &third {
        a.receive_envelope(env).expect("a handles it");
    }
    assert_eq!(a.pending_envelopes.len(), 1, "answered again");
}

#[test]
fn a_chat_from_a_member_triggers_no_request() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 10 * DAY);
    let chat = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());
    a.receive_envelope(&chat).expect("lands");
    assert_eq!(a.pending_envelopes.len(), 2, "ack and profile request, nothing more");
    assert!(!a.renew_requested.contains_key(&GROUP));
}

/// Review Focus 3: the Chat lands; nothing can be sealed.
#[test]
fn an_expired_member_asks_for_nothing_on_a_chat_from_the_issuer() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 120_000);
    let chat = seal_from(&mut a, &ChatPayload::chat(b"hi").encode());
    let events = b.receive_envelope(&chat).expect("the Chat lands");
    assert_eq!(events.len(), 1, "MessageNew");
    assert!(b.pending_envelopes.is_empty(), "no ack, no profile request, no ticket request");
    assert!(b.renew_requested.is_empty(), "nothing is recorded as asked");
    assert!(b.ticket_expired(GROUP, b.now()));
}

// ---- Expiry on the wire (V1.1-C spec §7) ----

#[tokio::test]
async fn subscribing_with_an_expired_member_ticket_is_ticket_expired_before_any_network() {
    let (_a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 120_000);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("store.db");
    let (mut service, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap();
    service.core = b;
    let relays = vec![RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [0u8; 32], lan: false }];
    let err = service.subscribe_push(GROUP, &relays).await.expect_err("refused");
    assert!(matches!(err, ChatError::TicketExpired), "{err:?}");
}

/// The batch pass the pump's `subscribe_all_routes` runs (unlock
/// latency, 2026-12-05): one result per group, in the order asked,
/// each judged on its own — a group whose ticket is gone fails alone.
#[tokio::test]
async fn the_batch_subscribe_answers_per_group_in_the_order_asked() {
    let (_a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 120_000);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("store.db");
    let (mut service, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap();
    service.core = b;
    let relays = vec![RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [0u8; 32], lan: false }];
    let unknown = [5u8; 32];
    let results = service.subscribe_push_many(&[GROUP, unknown, GROUP], &relays).await;
    let order: Vec<[u8; 32]> = results.iter().map(|(group_id, _)| *group_id).collect();
    assert_eq!(order, vec![GROUP, unknown, GROUP]);
    assert!(results.iter().all(|(_, result)| result.is_err()), "no relay was asked");
    assert!(matches!(results[0].1, Err(ChatError::TicketExpired)));
    assert!(matches!(results[2].1, Err(ChatError::TicketExpired)));

    // Nothing to ask, nothing refused: an empty relay list is a pass.
    assert!(service.subscribe_push_many(&[], &relays).await.is_empty());
}

#[test]
fn resend_intervals_have_three_tiers() {
    assert_eq!(invite_resend_interval(0).as_secs(), 60);
    assert_eq!(invite_resend_interval(599_999).as_secs(), 60);
    assert_eq!(invite_resend_interval(600_000).as_secs(), 900);
    assert_eq!(invite_resend_interval(7_199_999).as_secs(), 900);
    assert_eq!(invite_resend_interval(7_200_000).as_secs(), 7200);
    assert_eq!(invite_resend_interval(u64::MAX - 1).as_secs(), 7200);
}

/// Ruling P4: due at `anchor + interval(age at the anchor)`, the
/// anchor being the last resend or the creation.
#[test]
fn an_invite_is_resent_per_tier_and_an_expired_one_never() {
    let mut core = fresh_core(41);
    let created = 10_000_000_000_000;
    seed_pending(&core, 1, created);
    seed_pending(&core, 2, created - INVITE_TTL_MS); // expired on arrival
    assert_eq!(due(&mut core, created + 30_000), Vec::<u8>::new(), "30 s old: not yet");
    assert_eq!(due(&mut core, created + 59_999), Vec::<u8>::new());
    assert_eq!(due(&mut core, created + 60_000), vec![1], "a minute old: first resend");
    assert_eq!(core.invite_last_resend.get(&[1u8; 32]), Some(&(created + 60_000)), "stamped when selected");
    assert_eq!(due(&mut core, created + 119_999), Vec::<u8>::new(), "the minute after a resend: not yet");
    assert_eq!(due(&mut core, created + 120_000), vec![1], "inside the first ten minutes: every minute");
    // The last resend was at ten minutes (age at the anchor 10 min):
    // the quarter-hour tier.
    core.invite_last_resend.insert([1u8; 32], created + 600_000);
    assert_eq!(due(&mut core, created + 1_499_999), Vec::<u8>::new());
    assert_eq!(due(&mut core, created + 1_500_000), vec![1]);
    // The last resend was at two hours ten minutes: the two-hour tier.
    core.invite_last_resend.insert([1u8; 32], created + 7_800_000);
    assert_eq!(due(&mut core, created + 14_999_999), Vec::<u8>::new());
    assert_eq!(due(&mut core, created + 15_000_000), vec![1]);
    // An expired invite is never due — and the manual list skips it too.
    assert!(!core.invite_last_resend.contains_key(&[2u8; 32]));
    let manual: Vec<u8> = pending_invites_due_for_resend(&core, created + 15_000_000)
        .unwrap()
        .into_iter()
        .map(|r| r.group_id[0])
        .collect();
    assert_eq!(manual, vec![1], "the manual path lists only invites inside the TTL");
}

#[test]
fn an_invite_over_a_minute_old_is_resent_right_after_a_restart() {
    // A fresh core has no stamps: the anchor is the creation.
    let mut core = fresh_core(42);
    let now = now_ms();
    seed_pending(&core, 3, now - 30_000);
    seed_pending(&core, 4, now - 30 * 60_000);
    assert_eq!(due(&mut core, now), vec![4], "half an hour old: overdue at once; 30 s old: not yet");
}

/// Review Focus 5 (spec §12): a pending invite created before the
/// upgrade, between ten minutes and three days old, is pending again.
#[test]
fn an_invite_between_ten_minutes_and_three_days_is_pending_again() {
    let core = fresh_core(43);
    let now = now_ms();
    seed_pending(&core, 5, now - 30 * 60_000);
    seed_pending(&core, 6, now - 71 * 3_600_000);
    seed_pending(&core, 7, now - 72 * 3_600_000);
    let listed: Vec<u8> = pending_invites_due_for_resend(&core, now)
        .unwrap()
        .into_iter()
        .map(|r| r.group_id[0])
        .collect();
    assert_eq!(listed, vec![6, 5], "inside three days: pending (oldest first); at three days: expired");
}

#[test]
fn invites_last_three_days() {
    assert_eq!(INVITE_TTL_MS, 72 * 3_600_000);
    assert_eq!(WELCOME_TTL_SECONDS, 259_200);
}

// ---- Final review pins ----

/// The dm_pair tickets used to expire on a fixed 2027 date; the send
/// gate reads that expiry against the wall clock, so the suite would
/// have turned red on that date. The fixture now lives a year from now.
#[test]
fn fixture_tickets_stay_valid_whatever_the_wall_clock_says() {
    let (a, b, _ua, _ub) = established_pair();
    let route = dm_route();
    for core in [&a, &b] {
        let ticket = core.mls.current_route_ticket(GROUP).expect("a cached ticket");
        let far = now_ms() + 364 * DAY;
        verify_ticket(&ticket, far, &route.route_id, 0).expect("valid a year out");
        assert!(!core.ticket_expired(GROUP, far));
        assert!(!core.ticket_expired(GROUP, NOW + 10 * DAY));
    }
}

/// Final review: the tick re-minted the issuer's own ticket before the
/// push, so a push that failed once left a fresh own ticket and no mark
/// — the roster was never told that cycle. Renewing itself now marks
/// the roster as not told, and only a queued push spends the mark.
#[test]
fn an_issuer_that_renews_itself_keeps_the_roster_marked_until_a_push_goes_out() {
    let (mut a, _b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 30 * DAY);
    let route = dm_route();
    a.renew_own_ticket(GROUP, route.route_id, route.route_salt, now)
        .expect("self-renew");
    assert!(a.self_minted_expired.contains(&GROUP), "the roster is not told yet");
    let claims = claims_of(&a.mls.current_route_ticket(GROUP).unwrap());
    assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
    // A push a minute ago: the day's throttle alone would refuse.
    a.renew_pushed.insert(GROUP, now - 60_000);
    a.maintain_tickets(now).expect("tick");
    assert_eq!(a.pending_envelopes.len(), 1, "the mark bypasses the throttle");
    assert!(!a.self_minted_expired.contains(&GROUP), "spent by the push");
}

#[test]
fn a_new_card_carries_no_key_package_and_the_legacy_one_still_does() {
    // Spec 2026-11-29 §3: identity_card builds the new format — no
    // KeyPackage, the ticket's lifetime is the tier's.
    let mut a = fresh_core(71);
    let card = a.identity_card(&[], CardValidity::Short).expect("card");
    assert!(card.initial_key_package.is_empty());
    let verified = crate::card::verify_identity_card(&card.encode(), now_ms()).expect("verify");
    assert!(verified.key_package.is_empty());
    assert_eq!(verified.user_id, a.user_id());
    // The legacy card still carries one: the old flow invites with it.
    let legacy = a.legacy_identity_card(&[]).expect("legacy card");
    assert!(!legacy.initial_key_package.is_empty());
}

#[test]
fn scanning_a_new_card_sends_a_contact_request_and_keeps_no_conversation_row() {
    let (a, b, request, now) = requested_pair(81, 82);
    // No group, no conversation, no pending invite on a's side.
    assert!(a.store().chat_list_conversations().unwrap().is_empty());
    assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
    assert!(a.mls.epoch(GROUP).is_err(), "MLS made no group for an application");
    // One outgoing application, holding the KeyPackage for the answer.
    let rows = a.store().chat_list_contact_requests().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].target_user_id, b.user_id());
    assert_eq!(rows[0].target_device_pk, b.identity.device.public_key());
    assert!(!rows[0].key_package.is_empty());
    assert_eq!(rows[0].created_at_ms, now);
    // The envelope is a ContactRequest on b's invite route, signed by a,
    // carrying a's new-format card and the very KeyPackage we stored.
    let body = verify_envelope(&request, &a.identity.device.public_key()).expect("signed by a");
    assert_eq!(body.message_type, MessageType::ContactRequest as i32);
    assert_eq!(body.route_id, b.identity.invite_route_id.to_vec());
    assert_eq!(body.sender_device_id, a.identity.device.public_key().to_vec());
    assert_eq!(body.ttl_seconds, WELCOME_TTL_SECONDS);
    assert!(body.mls_payload.len() + body.sender_card.len() <= CONTACT_REQUEST_MAX_BYTES);
    let parsed = ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap();
    assert_eq!(parsed.key_package, rows[0].key_package);
    let sender_card = verify_identity_card(&body.sender_card, now).unwrap();
    assert_eq!(sender_card.user_id, a.user_id());
    assert!(sender_card.key_package.is_empty(), "a's card on the request is new-format too");
}

#[test]
fn the_same_new_card_twice_while_pending_is_request_already_pending() {
    let (mut a, mut b, _r, _now) = requested_pair(83, 84);
    let card = new_card(&mut b);
    let again = a.add_contact_from_qr(&card.encode(), now_ms() + 60_000, GROUP_B, [5u8; 32]);
    assert!(matches!(again, Err(ChatError::RequestAlreadyPending { target_user_id }) if target_user_id == b.user_id()));
    assert_eq!(a.store().chat_list_contact_requests().unwrap().len(), 1, "one pending application per person");
}

#[test]
fn a_pending_old_invite_to_the_same_person_still_answers_invite_already_pending() {
    // The gate runs before the format split: an unexpired old-flow
    // invite to b is still "already waiting".
    let (mut a, _b, (card, _welcome)) = unanswered_invite(85, 86);
    assert!(!card.initial_key_package.is_empty(), "the fixture card is old-format");
    let mut b = fresh_core(86);
    let new = new_card(&mut b);
    let applied = a.add_contact_from_qr(&new.encode(), now_ms(), GROUP_B, [5u8; 32]);
    assert!(matches!(applied, Err(ChatError::InviteAlreadyPending { group_id }) if group_id == GROUP));
}

#[test]
fn cannot_add_self_applies_to_new_cards() {
    let mut a = fresh_core(87);
    let card = new_card(&mut a);
    assert!(matches!(
        a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]),
        Err(ChatError::CannotAddSelf)
    ));
}

#[test]
fn an_old_card_still_invites_and_carries_a_new_format_sender_card() {
    // Review Focus #4: the old flow is untouched, and the Welcome
    // carries our new-format card (no KeyPackage generated for it).
    let mut a = fresh_core(88);
    let mut b = fresh_core(89);
    let card = b.legacy_identity_card(&[]).expect("legacy card");
    let (applied, welcome, _t) =
        a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]).expect("old card invites");
    assert!(matches!(applied, AppliedContact::Invited { group_id } if group_id == GROUP));
    assert_eq!(
        a.store().chat_used_card_group(Sha256::digest(&card.initial_key_package).into()).unwrap(),
        Some(GROUP)
    );
    let body = verify_envelope(&welcome, &a.identity.device.public_key()).unwrap();
    assert_eq!(body.message_type, MessageType::MlsWelcome as i32);
    let on_welcome = verify_identity_card(&body.sender_card, now_ms()).unwrap();
    assert!(on_welcome.key_package.is_empty(), "the sender card is new-format");
    assert_eq!(on_welcome.user_id, a.user_id());
    let events = b.receive_envelope(&welcome).expect("b joins");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { group_id } if *group_id == GROUP)));
}

#[test]
fn an_expired_new_card_is_card_expired_and_writes_nothing() {
    let (mut a, mut b, _r, _now) = requested_pair(90, 91);
    a.advance_clock(8 * 86_400_000);
    let card = new_card(&mut b);
    let applied = a.add_contact_from_qr(&card.encode(), a.now(), GROUP_B, [5u8; 32]);
    assert!(matches!(applied, Err(ChatError::CardExpired)));
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 1, "only the first application stands");
}

#[test]
fn an_application_lands_in_new_friends_with_its_key_package() {
    let (a, mut b, request, _) = requested_pair(101, 102);
    let sender = a.identity.device.public_key();
    let events = b.receive_envelope(&request).expect("stored");
    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender));
    let rows = b.list_invite_requests().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].kind, CHAT_REQUEST_KIND_CONTACT);
    assert_eq!(rows[0].inviter_user_id, a.user_id());
    assert_eq!(rows[0].status, CHAT_INVITE_PENDING);
    assert!(!rows[0].key_package.is_empty(), "kept for the Welcome on accept");
    // Nothing joined, nothing created: the group is the holder's call.
    assert!(b.store().chat_get_conversation(GROUP).unwrap().is_none());
    assert!(b.store().chat_list_conversations().unwrap().is_empty());
    // A resend of the same payload asks nobody twice.
    let events = b.receive_envelope(&request).expect("stored again");
    assert!(events.is_empty());
    assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 1);
}

#[test]
fn an_application_carries_its_greeting_and_the_holder_sees_it() {
    let (a, mut b, request) = greeted_pair(111, 112, "Hi, it's Ada — we met at the meetup");
    // Kept with the outgoing row, and on the wire as field 2.
    assert_eq!(
        a.store().chat_list_contact_requests().unwrap()[0].greeting.as_deref(),
        Some("Hi, it's Ada — we met at the meetup")
    );
    let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
    assert_eq!(
        ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting,
        "Hi, it's Ada — we met at the meetup"
    );
    let sender = a.identity.device.public_key();
    b.receive_envelope(&request).expect("stored");
    let rows = b.list_invite_requests().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].greeting.as_deref(), Some("Hi, it's Ada — we met at the meetup"));
    // A resend of the same payload keeps the words first seen.
    b.receive_envelope(&request).expect("stored again");
    assert_eq!(b.list_invite_requests().unwrap()[0].greeting, rows[0].greeting);
    // Without one, nothing is sent and nothing is shown.
    let (a, mut b, request, _) = requested_pair(113, 114);
    assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting, None);
    let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
    assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, "");
    b.receive_envelope(&request).expect("stored");
    assert_eq!(b.list_invite_requests().unwrap()[0].greeting, None);
}

#[test]
fn a_greeting_is_trimmed_and_control_characters_do_not_travel() {
    let (a, _b, request) = greeted_pair(115, 116, "  hi \u{7}there\u{1F}\n second line  ");
    let expected = Some("hi  there \n second line");
    assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting.as_deref(), expected);
    let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
    assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, expected.unwrap());
    // Only whitespace is no greeting.
    let (a, _b, request) = greeted_pair(117, 118, " \n\t ");
    assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting, None);
    let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
    assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, "");
}

#[test]
fn a_greeting_over_the_cap_is_refused_before_any_row() {
    let mut a = fresh_core(119);
    let mut b = fresh_core(120);
    let card = new_card(&mut b);
    let long: String = "\u{4E2D}".repeat(107); // 321 bytes of one script
    assert_eq!(long.len(), GREETING_MAX_BYTES + 1);
    let err = a
        .add_contact_from_card(&card.encode(), now_ms(), GROUP, [3u8; 32], Some(&long))
        .expect_err("over the cap");
    assert!(matches!(err, ChatError::GreetingTooLong), "{err:?}");
    assert!(a.store().chat_list_contact_requests().unwrap().is_empty());
    assert!(a.store().chat_list_conversations().unwrap().is_empty());
    // The cap itself passes: 80 characters of any width fit.
    let fits: String = "\u{1F600}".repeat(80);
    assert_eq!(fits.len(), GREETING_MAX_BYTES);
    a.add_contact_from_card(&card.encode(), now_ms(), GROUP, [3u8; 32], Some(&fits))
        .expect("at the cap");
    assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting.as_deref(), Some(fits.as_str()));
}

#[test]
fn a_resend_of_the_application_carries_the_greeting() {
    let (mut a, _b, _request) = greeted_pair(121, 122, "still me");
    let row = a.store().chat_list_contact_requests().unwrap().remove(0);
    let rebuilt = a.rebuild_contact_request_envelope(&row, now_ms()).expect("rebuild");
    let body = verify_envelope(&rebuilt, &a.identity.device.public_key()).unwrap();
    assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, "still me");
}

#[test]
fn a_greeting_from_the_wire_is_bounded_and_malformed_bytes_drop_the_request() {
    // Over the cap from a peer that does not respect it: kept, cut at
    // the cap on a character boundary, control characters replaced.
    let mut a = fresh_core(123);
    let mut b = fresh_core(124);
    let mut body = application_body(&mut a, &b);
    let long = format!("{}\u{1F}!", "\u{4E2D}".repeat(107));
    body.mls_payload = ContactRequestBody { key_package: key_package_of(&body), greeting: long }.encode_to_vec();
    b.receive_envelope(&request_envelope(&a, &b, &body)).expect("stored");
    let greeting = b.list_invite_requests().unwrap().remove(0).greeting.expect("kept");
    // 106 of the 107 characters fit; what came after the cut is gone,
    // and so is the space the control character became.
    assert_eq!(greeting, "\u{4E2D}".repeat(106));
    assert!(greeting.len() <= GREETING_MAX_BYTES);

    // Not UTF-8: the body does not parse, so the request is dropped
    // like any other malformed one, and nothing is written.
    let sender = a.identity.device.public_key();
    b.decline_invite(sender).unwrap();
    b.delete_invite_request(sender).unwrap();
    let mut body = application_body(&mut a, &b);
    let mut payload = body.mls_payload.clone();
    payload.extend_from_slice(&[0x12, 0x02, 0xFF, 0xFE]); // field 2, two invalid bytes
    body.mls_payload = payload;
    assert!(b.receive_envelope(&request_envelope(&a, &b, &body)).unwrap().is_empty());
    assert!(b.list_invite_requests().unwrap().is_empty(), "the malformed one wrote no row");
}

#[test]
fn a_request_at_the_size_limit_lands_and_one_byte_more_is_dropped() {
    // Review Focus #1: the limit is inclusive.
    let (a, mut b, request, _) = requested_pair(103, 104);
    let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
    let at_limit = request_envelope(&a, &b, &padded_to_total(body.clone(), CONTACT_REQUEST_MAX_BYTES));
    assert!(matches!(
        b.receive_envelope(&at_limit).unwrap().as_slice(),
        [ChatEvent::InviteReceived { .. }]
    ));
    let over = request_envelope(&a, &b, &padded_to_total(body, CONTACT_REQUEST_MAX_BYTES + 1));
    assert!(b.receive_envelope(&over).unwrap().is_empty());
    assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 1);
    assert_eq!(b.list_invite_requests().unwrap().len(), 1, "the oversized one wrote no row");
}

#[test]
fn a_request_failing_any_check_is_dropped_without_a_row() {
    let mut a = fresh_core(105);
    let mut b = fresh_core(106);
    let mut mallory = fresh_core(107);
    let body = application_body(&mut a, &b);
    let good = request_envelope(&a, &b, &body);
    assert!(matches!(b.receive_envelope(&good).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]),
        "the fixture itself must land");
    b.decline_invite(a.identity.device.public_key()).unwrap();
    b.delete_invite_request(a.identity.device.public_key()).unwrap();
    assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 0);

    // 1. Not signed by the device it names.
    let forged = request_envelope(&mallory, &b, &body);
    // 2. Past the size limit (handled by the test above; here a 9 KB blob).
    let mut huge = body.clone();
    huge.mls_payload = vec![0u8; 9_000];
    let huge = request_envelope(&a, &b, &huge);
    // 3. Not a ContactRequestBody.
    let mut bad_proto = body.clone();
    bad_proto.mls_payload = vec![0xFF; 10];
    let bad_proto = request_envelope(&a, &b, &bad_proto);
    // 4. The sender card does not verify.
    let mut bad_card = body.clone();
    bad_card.sender_card[3] ^= 0xFF;
    let bad_card = request_envelope(&a, &b, &bad_card);
    // 5. A valid card that names another device (Review Focus #2).
    let mut other_device = body.clone();
    other_device.sender_card = new_card(&mut mallory).encode();
    let other_device = request_envelope(&a, &b, &other_device);
    // 6. A KeyPackage that does not parse.
    let mut bad_kp = body.clone();
    let mut parsed = ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap();
    parsed.key_package = vec![9u8; 200];
    bad_kp.mls_payload = parsed.encode_to_vec();
    let bad_kp = request_envelope(&a, &b, &bad_kp);
    // 7. A KeyPackage bound to another identity.
    let signer = OcnSigner::new(&mallory.identity.device);
    let credential = OcnSigner::credential(&mallory.identity.root.user_id(), &mallory.identity.device);
    let foreign = mallory.mls.prepare_key_package(&signer, &credential).expect("prepare");
    let mut foreign_kp = body.clone();
    parsed.key_package = foreign.key_package.tls_serialize_detached().unwrap();
    foreign_kp.mls_payload = parsed.encode_to_vec();
    let foreign_kp = request_envelope(&a, &b, &foreign_kp);

    for (what, envelope) in [
        ("forged signature", forged), ("too large", huge), ("bad proto", bad_proto),
        ("bad card", bad_card), ("card names another device", other_device),
        ("bad key package", bad_kp), ("foreign key package", foreign_kp),
    ] {
        assert!(b.receive_envelope(&envelope).unwrap().is_empty(), "{what}");
        assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 0, "{what}");
        assert!(b.list_invite_requests().unwrap().is_empty(), "{what}: no row in any status");
    }
}

#[test]
fn a_request_whose_card_expired_is_dropped() {
    // Review Focus #5: a short card shown eight days later.
    let (_a, mut b, request, _) = requested_pair(108, 109);
    b.advance_clock(8 * 86_400_000);
    assert!(b.receive_envelope(&request).unwrap().is_empty());
    assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 0);
    assert!(b.list_invite_requests().unwrap().is_empty(), "an expired card writes no row");
}
