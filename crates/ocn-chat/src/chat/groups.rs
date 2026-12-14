//! Creating a group, inviting, and asking to join.
use super::*;
use super::send::{hex_preview};
use super::service::{invite_resend_interval};
use super::timeline::{credential_owner};

/// A group name is a nickname (V1.2 spec §4.1): the same cleaning, and a
/// name whose cleaned form runs over `NICKNAME_MAX_CHARS` scalars is
/// None (the caller answers `InvalidGroupName`) rather than silently
/// shortened. None also when nothing usable is left.
pub fn clean_group_name(raw: &str) -> Option<String> {
    if crate::profile::clean_name_uncut(raw).chars().count() > crate::profile::NICKNAME_MAX_CHARS {
        return None;
    }
    let cleaned = crate::profile::clean_nickname(raw);
    (!cleaned.is_empty()).then_some(cleaned)
}


impl ChatCore {
    /// The "invite accepted" notice at join: the own row (R0, kind 1) and
    /// its envelope queued for transport. Answers the row's seq.
    pub(super) fn queue_invite_accepted(&mut self, group_id: [u8; 32]) -> Result<u64, ChatError> {
        let (seq, envelope, _ticket) = self.send_invite_accepted(group_id)?;
        self.pending_envelopes.push(envelope);
        Ok(seq)
    }

    /// The pending invites the automatic tick resends now (V1.1-C spec
    /// §9.2, ruling P4): those inside the TTL whose next due time passed —
    /// `anchor + interval(age at the anchor)`, the anchor being the last
    /// resend or the creation. Each selected invite is stamped with
    /// `now_ms` here, before anything goes out: a failed submit is not
    /// retried by the tier logic (the manual button still covers it).
    pub fn invites_due_for_resend(
        &mut self,
        now_ms: u64,
    ) -> Result<Vec<ChatPendingInviteRow>, ChatError> {
        let mut due = Vec::new();
        for row in self.store().chat_list_pending_invites()? {
            if now_ms.saturating_sub(row.created_at_ms) >= INVITE_TTL_MS {
                continue;
            }
            let anchor = self
                .invite_last_resend
                .get(&row.group_id)
                .copied()
                .unwrap_or(row.created_at_ms);
            let due_at = anchor.saturating_add(
                invite_resend_interval(anchor.saturating_sub(row.created_at_ms)).as_millis() as u64,
            );
            if now_ms >= due_at {
                self.invite_last_resend.insert(row.group_id, now_ms);
                due.push(row);
            }
        }
        Ok(due)
    }

    /// A member ticket signed by our root for one device (spec §3.2).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn mint_member_ticket(
        &self,
        route_id: [u8; 32],
        route_salt: [u8; 32],
        member_user_id: &[u8],
        member_device_pk: &[u8; 32],
        epoch_min: u64,
        epoch_max: u64,
        now_ms: u64,
    ) -> GroupAdmissionTicket {
        member_ticket(
            &self.identity.root,
            route_id,
            route_salt,
            member_user_id,
            member_device_pk,
            &crate::identity::peer_id_bytes(member_device_pk),
            epoch_min,
            epoch_max,
            now_ms,
        )
    }

    // ---- Groups (V1.2 spec §3-§7). Creation lands this task; the invite,
    // ---- join, kick, rotate and dissolve paths are Tasks 9-16.

    /// V1.2 spec §4.1: found a group. The route is anchored by this
    /// device's root (the owner mints every ticket). The owner is the only
    /// member until the invites are taken; `created` is the first line.
    pub fn create_group(
        &mut self,
        name: &str,
        member_user_ids: &[[u8; 32]],
        now: u64,
    ) -> Result<([u8; 32], Vec<ChatEvent>), ChatError> {
        let name = clean_group_name(name).ok_or(ChatError::InvalidGroupName)?;
        if member_user_ids.is_empty() {
            return Err(ChatError::Malformed);
        }
        let mut members: Vec<[u8; 32]> = Vec::new();
        for id in member_user_ids {
            if members.contains(id) {
                continue;
            }
            self.established_dm_of(*id)?;
            members.push(*id);
        }
        if members.len() + 1 > GROUP_MEMBER_LIMIT {
            return Err(ChatError::GroupFull);
        }
        let group_id: [u8; 32] = rand::random();
        let group_route_key: [u8; 32] = rand::random();
        let route_ids =
            ocn_core::route::derive_route(&group_id, &group_route_key, &self.identity.root.public_key());
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.user_id(), &self.identity.device);
        self.mls
            .create_group(&signer, &credential, group_id, route_ids.route_id, group_route_key)
            .map_err(ChatError::Mls)?;
        let ticket = self.mint_member_ticket(
            route_ids.route_id,
            route_ids.route_salt,
            &self.user_id(),
            &self.identity.device.public_key(),
            0,
            u64::MAX,
            now,
        );
        self.mls.set_route_ticket(group_id, ticket).map_err(ChatError::Mls)?;
        self.ensure_group_row(group_id, &name, now)?;
        self.land_system_row(group_id, SYSTEM_EVENT_CREATED, self.user_id(), "", None, now)?;
        let mut events = vec![ChatEvent::GroupCreated { group_id }];
        for member in &members {
            events.extend(self.invite_to_group(group_id, *member, now)?);
        }
        Ok((group_id, events))
    }

    /// V1.2 spec §7.1: the roster with what the drawer shows. Names follow
    /// the sender rule (remark > synced nickname > short id); this device
    /// first, then by name.
    pub fn group_members(&self, group_id: [u8; 32]) -> Result<Vec<GroupMember>, ChatError> {
        self.require_live_group(group_id)?;
        let own = self.user_id();
        let owner = self.group_owner_user_id(group_id)?;
        let mut members: Vec<GroupMember> = self
            .mls
            .members(group_id)
            .map_err(ChatError::Mls)?
            .into_iter()
            .map(|m| {
                Ok(GroupMember {
                    user_id: m.user_id,
                    device_pk: m.device_public_key,
                    leaf_index: m.leaf_index,
                    name: self.user_display(&m.user_id)?,
                    avatar_updated_at_ms: self.user_avatar_stamp(&m.user_id)?,
                    is_self: m.user_id == own,
                    is_owner: m.user_id == owner,
                })
            })
            .collect::<Result<_, ChatError>>()?;
        members.sort_by(|a, b| b.is_self.cmp(&a.is_self).then_with(|| a.name.cmp(&b.name)));
        Ok(members)
    }

    /// R14: the owner is whoever issued the ticket in effect.
    pub fn group_owner_user_id(&self, group_id: [u8; 32]) -> Result<[u8; 32], ChatError> {
        let (_, claims) = self
            .effective_ticket(group_id)?
            .ok_or(ChatError::Mls(ServiceError::UnknownGroup))?;
        claims
            .issuer_user_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)
    }

    /// The group's conversation row, written explicitly as a group: the
    /// generic restore path labels a two-member conversation "dm".
    pub(super) fn ensure_group_row(&self, group_id: [u8; 32], name: &str, now: u64) -> Result<(), ChatError> {
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: "group".into(),
            display_name: Some(name.to_owned()),
            note: None,
            pending_peer: false,
            created_at_ms: now,
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        self.store().chat_set_group_meta(group_id, name, now)?;
        Ok(())
    }

    /// A system line (V1.2 spec §3.2): local only, never sent, never
    /// retried — state R4 (ruling R12). `actor` is always filled, own
    /// actions included (the UI says "you" when it is the own id).
    /// `from_name` / `new_name` are the `renamed` line's two names; empty /
    /// None on every other line. Returns the row's seq.
    pub(super) fn land_system_row(
        &self,
        group_id: [u8; 32],
        event: u8,
        actor: [u8; 32],
        from_name: &str,
        new_name: Option<&str>,
        now: u64,
    ) -> Result<u64, ChatError> {
        let body = SystemRowBody {
            event: u32::from(event),
            actor_user_id: actor.to_vec(),
            from_name: from_name.to_owned(),
            new_name: new_name.map(str::to_owned),
        };
        let seq = self.store().chat_insert_outbound_of_kind(
            group_id,
            rand::random(),
            &body.encode_to_vec(),
            CHAT_ROW_KIND_SYSTEM,
            crate::state::STATE_R4,
            now,
        )?;
        self.store().chat_set_row_sender_user_id(seq, actor)?;
        Ok(seq)
    }

    /// A command on a group: the row exists, it is a group, this side was
    /// not removed from it, and MLS still tracks it (Review Focus 5).
    pub(super) fn require_live_group(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        let row = self
            .store()
            .chat_get_conversation(group_id)?
            .ok_or(ChatError::NotFound)?;
        if row.kind != "group" {
            return Err(ChatError::NotFound);
        }
        if self.store().chat_removed(group_id)?.unwrap_or(0) != 0 {
            return Err(ChatError::GroupRemoved);
        }
        if !matches!(
            self.mls.conversation_row(&group_id).map_err(ChatError::Mls)?,
            Some(record) if record.status == MlsConversationStatus::Active
        ) {
            return Err(ChatError::GroupRemoved);
        }
        Ok(())
    }

    /// Whether `group_id` is a group this side can still talk on: a group
    /// row, not removed, and an Active MLS group (R27: a leaver's flag is
    /// `REMOVED_LEAVING` while it waits, and its row is Inactive once the
    /// cover landed — either way it is not live).
    /// The executor's `tracked_groups` and the old-route pull use it too.
    pub fn group_is_live(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        self.require_live_group(group_id).map(|_| true).or_else(|err| match err {
            ChatError::NotFound | ChatError::GroupRemoved => Ok(false),
            other => Err(other),
        })
    }

    /// Owner-only commands (R14).
    pub(super) fn require_owner(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        if !self.anchors_route(group_id)? {
            return Err(ChatError::NotGroupOwner);
        }
        Ok(())
    }

    /// V1.2 spec §4.2: one invitation card, on the member's DM. It rides
    /// the normal send path (R0-R2, acked by the peer) and the owner keeps
    /// no invite row: a request that comes back names the group (R19).
    pub fn invite_to_group(
        &mut self,
        group_id: [u8; 32],
        member_user_id: [u8; 32],
        _now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        if member_user_id == self.user_id() {
            return Err(ChatError::CannotAddSelf);
        }
        let members = self.mls.members(group_id).map_err(ChatError::Mls)?;
        if members.len() >= GROUP_MEMBER_LIMIT {
            return Err(ChatError::GroupFull);
        }
        if members.iter().any(|m| m.user_id == member_user_id) {
            return Err(ChatError::AlreadyGroupMember);
        }
        let dm = self.established_dm_of(member_user_id)?;
        let name = self
            .store()
            .chat_get_conversation(group_id)?
            .and_then(|row| row.display_name)
            .unwrap_or_else(|| display_name_for(&group_id));
        let body = GroupInviteRowBody { target_group_id: group_id.to_vec(), group_name: name.clone() };
        let (seq, envelope, _ticket) = self.send_row(
            dm,
            ChatPayload::group_invite(&group_id, &name),
            &body.encode_to_vec(),
            CHAT_ROW_KIND_GROUP_INVITE,
        )?;
        self.pending_envelopes.push(envelope);
        Ok(vec![ChatEvent::MessageNew { group_id: dm, local_seq: seq, inbound: false }])
    }

    /// The status a (re)delivered card leaves the invite row in (spec
    /// §4.3): `joined` once this side holds the group and it is active.
    pub(super) fn invite_status_for(&self, target: [u8; 32]) -> u8 {
        let active = matches!(self.store().chat_get_conversation(target), Ok(Some(row)) if row.kind == "group")
            && matches!(
                self.mls.conversation_row(&target),
                Ok(Some(record)) if record.status == MlsConversationStatus::Active
            );
        if active { GROUP_INVITE_JOINED } else { GROUP_INVITE_PENDING }
    }

    /// V1.2 spec §4.3: a card on an established DM. The inviter is the
    /// MLS-authenticated sender, never anything in the card. The invite
    /// row is upserted before the card row lands (review M4, accepted): a
    /// store failure in `land_inbound` leaves a `pending` invite with no
    /// card row, but after the envelope's dedup id is spent neither write
    /// is retried — reordering would only move which of the two writes is
    /// the lost one.
    pub(super) fn on_group_invite_card(
        &mut self,
        dm: [u8; 32],
        envelope: &MessageEnvelope,
        auth_sender_pk: [u8; 32],
        inviter: [u8; 32],
        card: &GroupInvite,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !self.is_dm(dm) {
            return Ok(Vec::new());
        }
        let Ok(target) = <[u8; 32]>::try_from(card.target_group_id.as_slice()) else {
            return Ok(Vec::new());
        };
        let name = clean_group_name(&card.group_name).unwrap_or_else(|| display_name_for(&target));
        let status = self.invite_status_for(target);
        self.store().chat_upsert_group_invite(&ChatGroupInviteRow {
            target_group_id: target,
            dm_group_id: dm,
            inviter_user_id: inviter,
            group_name: name.clone(),
            status,
            requested_at_ms: 0,
            key_package_hash: None,
            key_package: Vec::new(),
            received_at_ms: self.now(),
        })?;
        let body = GroupInviteRowBody { target_group_id: target.to_vec(), group_name: name };
        let seq = self.land_inbound(
            dm,
            envelope,
            &body.encode_to_vec(),
            CHAT_ROW_KIND_GROUP_INVITE,
            auth_sender_pk,
            inviter,
            Landed::Plain,
        )?;
        Ok(vec![
            ChatEvent::MessageNew { group_id: dm, local_seq: seq, inbound: true },
            ChatEvent::GroupInviteChanged { dm_group_id: dm, target_group_id: target },
        ])
    }

    /// The card's answer (spec §4.4): yes asks to join, no cancels.
    pub fn respond_group_invite(
        &mut self,
        target_group_id: [u8; 32],
        accept: bool,
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if accept {
            self.request_group_join(target_group_id, now)
        } else {
            self.cancel_group_join(target_group_id, now)
        }
    }

    /// V1.2 spec §4.4: ask the owner. A fresh KeyPackage every time (R15);
    /// the request rides the DM as a pending envelope with no timeline row
    /// and is resent by `resend_group_join_requests` until the Welcome
    /// comes or the week is over.
    pub fn request_group_join(
        &mut self,
        target_group_id: [u8; 32],
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut invite = self
            .store()
            .chat_get_group_invite(target_group_id)?
            .ok_or(ChatError::NotFound)?;
        if invite.status == GROUP_INVITE_REQUESTED {
            return Ok(Vec::new());
        }
        if !matches!(invite.status, GROUP_INVITE_PENDING | GROUP_INVITE_DECLINED | GROUP_INVITE_UNRESPONSIVE) {
            return Err(ChatError::NotFound);
        }
        let dm = invite.dm_group_id;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.user_id(), &self.identity.device);
        let prepared = self.mls.prepare_key_package(&signer, &credential).map_err(ChatError::Mls)?;
        let kp_tls = prepared
            .key_package
            .tls_serialize_detached()
            .map_err(|_| ChatError::Malformed)?;
        invite.status = GROUP_INVITE_REQUESTED;
        invite.requested_at_ms = now;
        invite.key_package_hash = Some(prepared.hash);
        invite.key_package = kp_tls.clone();
        if let Err(err) = self.store().chat_upsert_group_invite(&invite) {
            // The package row and its init secret are already persisted:
            // drop them so a failed request leaves no orphan package that a
            // later Welcome could open (review M6).
            if let Err(discard) = self.mls.discard_key_package(prepared.hash) {
                tracing::debug!(error = ?discard, "could not discard the request's key package");
            }
            return Err(err.into());
        }
        self.queue_join_request(dm, target_group_id, &kp_tls);
        self.group_request_last_resend.insert(target_group_id, now);
        Ok(vec![ChatEvent::GroupInviteChanged { dm_group_id: dm, target_group_id }])
    }

    fn queue_join_request(&mut self, dm: [u8; 32], target: [u8; 32], kp_tls: &[u8]) -> bool {
        self.queue_payload(
            dm,
            &ChatPayload::group_join_request(kp_tls, &target),
            "the join request is resent every minute while it is requested",
        )
    }

    /// "Cancel" or "decline" (spec §4.4): the package is withdrawn so a
    /// late Welcome cannot be opened; asking again later makes a new one.
    pub fn cancel_group_join(
        &mut self,
        target_group_id: [u8; 32],
        _now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let invite = self
            .store()
            .chat_get_group_invite(target_group_id)?
            .ok_or(ChatError::NotFound)?;
        if !matches!(invite.status, GROUP_INVITE_PENDING | GROUP_INVITE_REQUESTED) {
            return Err(ChatError::NotFound);
        }
        if let Some(hash) = invite.key_package_hash {
            if let Err(err) = self.mls.discard_key_package(hash) {
                tracing::debug!(error = ?err, "join request package already gone at cancel");
            }
        }
        self.store().chat_set_group_invite_status(target_group_id, GROUP_INVITE_DECLINED)?;
        self.group_request_last_resend.remove(&target_group_id);
        Ok(vec![ChatEvent::GroupInviteChanged { dm_group_id: invite.dm_group_id, target_group_id }])
    }

    /// The 60 s tick (spec §4.4): every `requested` invite is resent; at
    /// seven days it becomes `unresponsive` and the package is withdrawn.
    pub fn resend_group_join_requests(&mut self, now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        for invite in self.store().chat_list_group_invites_by_status(GROUP_INVITE_REQUESTED)? {
            if now.saturating_sub(invite.requested_at_ms) >= JOIN_REQUEST_GIVE_UP_MS {
                if let Some(hash) = invite.key_package_hash {
                    if let Err(err) = self.mls.discard_key_package(hash) {
                        tracing::debug!(error = ?err, "join request package already gone at give-up");
                    }
                }
                self.store().chat_set_group_invite_status(invite.target_group_id, GROUP_INVITE_UNRESPONSIVE)?;
                self.group_request_last_resend.remove(&invite.target_group_id);
                events.push(ChatEvent::GroupInviteChanged {
                    dm_group_id: invite.dm_group_id,
                    target_group_id: invite.target_group_id,
                });
                continue;
            }
            let due = self
                .group_request_last_resend
                .get(&invite.target_group_id)
                .map(|last| now.saturating_sub(*last) >= JOIN_REQUEST_RETRY_MS)
                .unwrap_or(true);
            if due {
                self.queue_join_request(invite.dm_group_id, invite.target_group_id, &invite.key_package);
                self.group_request_last_resend.insert(invite.target_group_id, now);
            }
        }
        Ok(events)
    }

    /// The requester's KeyPackage (spec §4.5): it must parse, validate,
    /// and its leaf credential must name the MLS-authenticated requester.
    /// Returns it with the device key the ticket will name — taken from the
    /// leaf's signature key, which `validate()` just proved the requester
    /// holds, not from the credential identity the requester wrote itself
    /// (review M1).
    fn requester_key_package(
        kp_tls: &[u8],
        requester: [u8; 32],
    ) -> Option<(openmls::prelude::KeyPackage, [u8; 32])> {
        let kp_in = KeyPackageIn::tls_deserialize(&mut &kp_tls[..]).ok()?;
        let key_package = kp_in
            .validate(ocn_core::mls::MlsProvider::new().crypto(), MlsVersion::default())
            .ok()?;
        let (user, _) = credential_owner(key_package.leaf_node().credential().serialized_content())?;
        let device: [u8; 32] = openmls::prelude::OpenMlsSignaturePublicKey::from_signature_key(
                key_package.leaf_node().signature_key().clone(),
                openmls::prelude::SignatureScheme::ED25519,
            )
            .as_slice()
            .try_into()
            .ok()?;
        (user == requester).then_some((key_package, device))
    }

    pub(super) fn queue_group_welcome(&mut self, dm: [u8; 32], pack: &[u8], name: &str) -> bool {
        self.queue_payload(
            dm,
            &ChatPayload::group_welcome(pack, name),
            "the requester's resend brings another request",
        )
    }

    /// V1.2 spec §4.5: the owner's answer to a join request. Every refusal
    /// is silent — the requester can only wait or give up — and a store or
    /// MLS failure after the add propagates (the dedup id is spent).
    pub(super) fn on_group_join_request(
        &mut self,
        dm: [u8; 32],
        requester: [u8; 32],
        request: &GroupJoinRequest,
    ) -> Result<(), ChatError> {
        let Some(target) = <[u8; 32]>::try_from(request.target_group_id.as_slice()).ok() else {
            return Ok(());
        };
        let holds = matches!(self.store().chat_get_conversation(target), Ok(Some(row)) if row.kind == "group");
        let anchor = self.anchored_route(target)?;
        let live = holds
            && self.store().chat_removed(target)?.unwrap_or(0) == 0
            && anchor.is_some();
        if !live {
            tracing::debug!(group_id = %hex_preview(&target), "join request for a group this side does not own; ignored");
            return Ok(());
        }
        let Ok(members) = self.mls.members(target) else {
            return Ok(());
        };
        let hash: [u8; 32] = Sha256::digest(&request.key_package).into();
        if members.iter().any(|m| m.user_id == requester) {
            // Added on an earlier request, Welcome maybe lost (R20): answer
            // again with the pack kept on the request row; a member who
            // never asked is ignored.
            if let Some(row) = self.store().chat_get_group_request(hash)? {
                if !row.welcome_pack.is_empty() {
                    let name = self
                        .store()
                        .chat_get_conversation(target)?
                        .and_then(|row| row.display_name)
                        .unwrap_or_else(|| display_name_for(&target));
                    self.queue_group_welcome(dm, &row.welcome_pack, &name);
                }
            }
            return Ok(());
        }
        if members.len() >= GROUP_MEMBER_LIMIT {
            tracing::warn!(group_id = %hex_preview(&target), "group is full; join request ignored");
            return Ok(());
        }
        let Some((key_package, device)) = Self::requester_key_package(&request.key_package, requester) else {
            tracing::warn!(group_id = %hex_preview(&target), "join request carries a key package that is not the requester's; ignored");
            return Ok(());
        };
        let now = self.now();
        // Belt-and-braces: `live` above already required `anchor.is_some()`;
        // a receive path never panics on input either way (review M5).
        let Some((route_id, route_salt)) = anchor else {
            return Ok(());
        };
        let epoch = self.mls.epoch(target).map_err(ChatError::Mls)?;
        let ticket = self.mint_member_ticket(route_id, route_salt, &requester, &device, epoch, u64::MAX, now);
        let signer = OcnSigner::new(&self.identity.device);
        let pack = match self.mls.invite(&signer, target, &key_package, &ticket) {
            Ok(pack) => pack,
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&target), error = ?err, "the add was refused; join request ignored");
                return Ok(());
            }
        };
        // invite() caches the new member's ticket; the owner sends with its
        // own (relay submit gates bind member_peer_id to the sender).
        let own = self.mint_member_ticket(
            route_id,
            route_salt,
            &self.user_id(),
            &self.identity.device.public_key(),
            0,
            u64::MAX,
            now,
        );
        self.mls.set_route_ticket(target, own).map_err(ChatError::Mls)?;
        // The add commit reaches the other members on the group route (R5:
        // the tick resends it until a relay takes it).
        if let Some(commit) = self.mls.last_commit_envelope(target).map_err(ChatError::Mls)? {
            self.pending_envelopes.push(commit);
        }
        // The row goes down before the Welcome is queued (R20): a repeated
        // request after a restart still finds the pack to answer with.
        self.store().chat_put_group_request(&ChatGroupRequestRow {
            key_package_hash: hash,
            group_id: target,
            requester_user_id: requester,
            dm_group_id: dm,
            handled_at_ms: now,
            welcome_pack: pack.clone(),
        })?;
        let name = self
            .store()
            .chat_get_conversation(target)?
            .and_then(|row| row.display_name)
            .unwrap_or_else(|| display_name_for(&target));
        self.queue_group_welcome(dm, &pack, &name);
        Ok(())
    }

}
