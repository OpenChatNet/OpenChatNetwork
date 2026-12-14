// Pure display-mapping helpers (no policy decisions live here): id
// shortening, the gap-notice latch and identity-lifecycle error copy.
// User-facing strings come from the i18n dictionary, never from literals
// here.

import { effectiveLocale, t } from "./i18n";
import { errorCode, type AddContactOutcome, type ConversationDto, type TimelineItemDto, type UpdateDto } from "./bindings";
import { formatBytes } from "./bytes";

/** first8...last8 shortening for 64-char hex ids. */
export function shortHex(hex: string): string {
  return `${hex.slice(0, 8)}...${hex.slice(-8)}`;
}

/**
 * Gap-notice latch, keyed by group id. `gap_detected` is reported once,
 * by the sync pass that sees the gap, and that pass often runs while the
 * chat page is not mounted (a relay is unblocked on the Relay page; the
 * next tick then reports the gap). The app records the gap here and
 * shows the bar whenever that conversation is open, until resolve_gap
 * reports the gap gone.
 */
export function withGap(
  gaps: Record<string, number>,
  groupId: string,
  throughSequence: number,
): Record<string, number> {
  return { ...gaps, [groupId]: throughSequence };
}

export function withoutGap(
  gaps: Record<string, number>,
  groupId: string,
): Record<string, number> {
  if (!(groupId in gaps)) return gaps;
  const next = { ...gaps };
  delete next[groupId];
  return next;
}

/** Dictionary keys for the typed error codes of the identity lifecycle
 * commands (CommandError.code — service.rs / executor.rs). */
const LIFECYCLE_ERROR_KEYS: Record<string, string> = {
  identity_mismatch: "auth.error.identityMismatch",
  bad_mnemonic: "auth.error.badMnemonic",
  backup_import_failed: "auth.error.backupImportFailed",
};

/**
 * Identity lifecycle error copy (I3). Known codes get dedicated copy in
 * the current locale; everything else gets the generic friendly line.
 * The raw code and message from Rust go to the console only, never to
 * the screen.
 */
export function lifecycleErrorCopy(code: string, fallback: string): string {
  const key = LIFECYCLE_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`identity lifecycle command failed: code=${code || "(none)"} message=${fallback}`);
  return t("auth.error.generic");
}

/** A pending invite stops being acceptable at `inviteExpiresAtMs`. An
 * established conversation, or one with no expiry, is never expired. */
export function inviteExpired(c: ConversationDto, nowMs: number): boolean {
  return c.pendingPeer && c.inviteExpiresAtMs !== null && nowMs >= c.inviteExpiresAtMs;
}

/** Time left on a pending invite, rounded up (V1.1-C spec §9.3): days
 * from a day, hours from an hour, minutes below that — each step rounds
 * up, so 23 h and a blink already reads "1 day", never "24 hours". Empty
 * once the invite is expired — the caller shows the "expired" label. */
export function formatInviteRemaining(ms: number): string {
  if (ms <= 0) return "";
  const minutes = Math.ceil(ms / 60_000);
  if (minutes < 60) return t("contacts.ttlMinutes", { min: minutes });
  const hours = Math.ceil(minutes / 60);
  if (hours < 24) return t("contacts.ttlHours", { n: hours });
  return t("contacts.ttlDays", { n: Math.ceil(hours / 24) });
}

/** When a request arrived (ruling P8): the clock for today, the date otherwise. */
export function formatRequestTime(atMs: number, nowMs: number = Date.now()): string {
  const at = new Date(atMs);
  const now = new Date(nowMs);
  const sameDay =
    at.getFullYear() === now.getFullYear() && at.getMonth() === now.getMonth() && at.getDate() === now.getDate();
  const pad = (n: number) => String(n).padStart(2, "0");
  if (sameDay) return `${pad(at.getHours())}:${pad(at.getMinutes())}`;
  return `${at.getFullYear()}-${pad(at.getMonth() + 1)}-${pad(at.getDate())}`;
}

/** The day a card runs out (spec 2026-11-29 §10.1): the local calendar day, zero-padded. */
export function formatCardExpiry(atMs: number): string {
  const at = new Date(atMs);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${at.getFullYear()}-${pad(at.getMonth() + 1)}-${pad(at.getDate())}`;
}

/** Two-tier copy for a failed decision on an invite request (accept or
 * decline): only an MLS accept failure asks for a resend, an expired card
 * has a line of its own (`card_expired`), a stopped service
 * gets the existing fallback, everything else the generic line. The raw code
 * and message go to the console only. */
export function inviteErrorCopy(code: string, raw: string): string {
  console.error(`invite request decision failed: code=${code || "(none)"} message=${raw}`);
  return t(
    code === "card_expired"
      ? "friends.request.cardExpired"
      : code === "accept_failed"
        ? "contacts.acceptFailed"
        : code === "service_down"
          ? "auth.error.generic"
          : "contacts.error.generic",
  );
}

/** Typed error codes of "remove this invite" (CommandError.code —
 * executor.rs) that have a line of their own. `not_pending` says the
 * invite is already gone; `service_down` is the app's existing fallback. */
const REMOVE_INVITE_ERROR_KEYS: Record<string, string> = {
  not_pending: "chats.remove.notPending",
  service_down: "auth.error.generic",
};

/** Error copy for removing an invite (two-tier rule): `not_pending` and a
 * stopped service get their known line, everything else (a store failure
 * included) the retry line. The raw code and message from Rust go to the
 * console only, never to the screen. */
export function removeInviteErrorCopy(code: string, fallback: string): string {
  const key = REMOVE_INVITE_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`remove invite failed: code=${code || "(none)"} message=${fallback}`);
  return t("chats.remove.failed");
}

/** Typed error codes of "send a failed message again" that have a line of
 *  their own (acceptance 2026-11-28). */
const RETRY_ERROR_KEYS: Record<string, string> = {
  no_relays: "chats.retry.noRelays",
  // The kept copy of a failed upload is gone and the relays never got it (docs/15 §6.3).
  attachment_file_gone: "chat.attach.gone",
};

/** Two-tier copy for a refused retry: a friendly line, the raw code and
 *  message to the console only. */
export function retryErrorCopy(code: string, raw: string): string {
  const key = RETRY_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`retry message failed: code=${code || "(none)"} message=${raw}`);
  return t("chats.retry.failed");
}

/** Typed error codes of "add a contact from a card" that have a line of their own. */
const ADD_CONTACT_ERROR_KEYS: Record<string, string> = {
  card_malformed: "contacts.error.badCard",
  no_relays: "contacts.error.noRelays",
  submit_rejected: "contacts.error.rejected",
  service_down: "auth.error.generic",
  cannot_add_self: "contacts.error.cannotAddSelf",
  already_contact: "contacts.error.alreadyContact",
  invite_already_pending: "contacts.error.inviteAlreadyPending",
  card_used: "contacts.error.cardUsed",
  card_expired: "contacts.error.cardExpired",
  request_already_pending: "contacts.notice.requestPending",
  greeting_too_long: "contacts.error.greetingTooLong",
};

/** The refused adds that are news rather than failures (one conversation
 *  per contact): shown on the status line, not the error line. */
export const ADD_CONTACT_NOTICE_CODES: ReadonlySet<string> = new Set(["already_contact", "invite_already_pending", "request_already_pending"]);

/** The status line for a card scan that went through (2026-11-29 §7.1). */
export function addContactOutcomeCopy(outcome: AddContactOutcome): string {
  if (outcome.kind === "requested") return t("contacts.notice.requested", { name: shortHex(outcome.userId) });
  return t("contacts.addSuccess", { id: shortHex(outcome.groupId) });
}

/** Two-tier copy for a refused "add contact": a friendly line, the raw message to the console. */
export function addContactErrorCopy(code: string, raw: string): string {
  const key = ADD_CONTACT_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`add contact failed: code=${code || "(none)"} message=${raw}`);
  return t("contacts.error.failed");
}

/** Two-tier copy for a failed "delete contact": a friendly line, the raw message to the console. */
export function deleteContactErrorCopy(code: string, raw: string): string {
  if (code === "not_found") return t("contacts.delete.gone");
  console.warn(`delete contact failed: code=${code || "(none)"} message=${raw}`);
  return t("contacts.delete.failed");
}

/** Default file name for an export: local date and minute, so two exports
 *  of one day rarely share a name (the backend numbers the rest), and
 *  `-lite` marks the scope without history. */
export function suggestedBackupPath(withHistory: boolean, now: Date = new Date()): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  const day = `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())}`;
  const time = `${pad(now.getHours())}${pad(now.getMinutes())}`;
  return `~/Documents/ocn-backup-${day}-${time}${withHistory ? "" : "-lite"}.ocnbk`;
}

/** Typed error codes of "export a backup" (CommandError.code) that have a
 *  line of their own. */
const EXPORT_ERROR_KEYS: Record<string, string> = {
  backup_busy: "me.exportBusy",
  backup_too_many_copies: "me.exportTooMany",
  invalid_extension: "me.badExtension",
};

/** Error copy for an export (two-tier rule): a mapped code gets its known
 *  line, everything else the retry line. The raw code and message from
 *  Rust go to the console only, never to the screen. */
export function exportErrorCopy(code: string, raw: string): string {
  const key = EXPORT_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`export backup failed: code=${code || "(none)"} message=${raw}`);
  return t("me.exportFailed");
}

/** Typed error codes of saving a profile (CommandError.code — executor.rs)
 *  that have a line of their own. */
const PROFILE_ERROR_KEYS: Record<string, string> = {
  avatar_invalid: "me.avatar.invalid",
  avatar_too_large: "me.avatar.tooLarge",
  // `not_found` (executor.rs): the conversation row is gone, e.g. between the list read and the click.
  not_found: "contacts.picture.gone",
};

/** Dictionary keys for the bootstrap editor's error codes (commands.rs). */
const BOOTSTRAP_ERROR_KEYS: Record<string, string> = {
  bootstrap_no_address: "relays.bootstrap.noAddress",
};

/** Two-tier copy for a refused bootstrap save/reset: a friendly line, the
 *  raw code and message to the console only. */
export function bootstrapErrorCopy(code: string, raw: string): string {
  const key = BOOTSTRAP_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`bootstrap list command failed: code=${code || "(none)"} message=${raw}`);
  return t("relays.bootstrap.saveFailed");
}

/** Dictionary keys for the LAN switch error codes: the discovery switch
 *  (executor.rs `lan_discovery`, session.rs `settings`) and the direct
 *  transfer switch (spec 2026-12-12 §8: `lan_direct`, same `settings`). */
const LAN_ERROR_KEYS: Record<string, string> = {
  lan_discovery: "relays.lan.startFailed",
  lan_direct: "relays.direct.startFailed",
  settings: "relays.lan.saveFailed",
};

/** Two-tier copy for a refused LAN switch (discovery or direct transfer): a
 *  friendly line, the raw code and message to the console only. */
export function lanErrorCopy(code: string, raw: string): string {
  const key = LAN_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`LAN discovery switch failed: code=${code || "(none)"} message=${raw}`);
  return t("relays.lan.failed");
}

/** Two-tier copy for a refused profile save: a friendly line, the raw code
 *  and message to the console only. */
export function profileErrorCopy(code: string, raw: string): string {
  const key = PROFILE_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`save profile failed: code=${code || "(none)"} message=${raw}`);
  return t("me.profile.saveFailed");
}

/** `GROUP_INVITE_*` (ocn-client store), as read on an invite card. */
export const GROUP_INVITE_STATUS = { pending: 0, requested: 1, joined: 2, declined: 3, unresponsive: 4 } as const;

/** `SYSTEM_EVENT_*` (ocn-chat chat_payload), as read on a system line. */
export const SYSTEM_EVENT = { created: 0, joined: 1, left: 2, removed: 3, renamed: 4, dissolved: 5, memberJoined: 6 } as const;

/** `REMOVED_*` (ocn-client store), as read on `ConversationDto.removed`. `leaving` (R27): the leave proposal is queued, waiting for the owner's covering commit. */
export const REMOVED = { no: 0, kicked: 1, dissolved: 2, leaving: 3 } as const;

/** Typed error codes of the group commands (CommandError.code — executor.rs / chat.rs) that have a line of their own. */
const GROUP_ERROR_KEYS: Record<string, string> = {
  invalid_group_name: "group.error.invalidGroupName",
  group_full: "group.error.groupFull",
  not_group_owner: "group.error.notOwner",
  already_group_member: "group.error.alreadyMember",
  group_removed: "group.error.groupRemoved",
  owner_cannot_leave: "group.error.ownerLeave",
  no_relays: "group.error.noRelays",
  // `not_found` (executor.rs): the conversation row is gone since the list was read.
  not_found: "group.error.notFound",
  service_down: "auth.error.generic",
};

/** Two-tier copy for a refused group command: a friendly line; the raw code and message go to the console only. */
export function groupErrorCopy(code: string, raw: string): string {
  const key = GROUP_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`group command failed: code=${code || "(none)"} message=${raw}`);
  return t("group.error.failed");
}

/** The name the list and the header show (V1.2 spec §6.4): a group carries its member count. */
export function conversationTitle(c: ConversationDto): string {
  const name = c.displayName ?? shortHex(c.groupId);
  return c.kind === "group" ? t("group.titleCount", { name, count: c.memberCount }) : name;
}

/**
 * What the list shows under a conversation: a group's last message with
 * its sender as the prefix (spec §6.4), an invite card or a system line
 * worded by its own key (the shell hands the inviter / the actor as
 * `lastMessageSenderName`, the group's name as the preview). Null when
 * there is nothing.
 */
export function groupPreview(c: ConversationDto): string | null {
  if (c.lastMessageKind === "group_invite") {
    return t("group.invite.by", { name: c.lastMessageSenderName ?? "", group: c.lastMessagePreview ?? "" });
  }
  if (c.lastMessageKind === "system") {
    return systemLineCopy(
      { ...SYSTEM_ROW, systemEvent: c.lastMessageSystemEvent ?? 0, actorName: c.lastMessageSenderName ?? "" },
      null,
    );
  }
  // A picture, a sticker or a voice note previews as its kind (V1.3 spec §3.4), a file
  // as its word and its name (docs/15 §8.1); a group still names the sender.
  const kind = c.lastMessageKind;
  if (kind === "image" || kind === "sticker" || kind === "voice" || kind === "file" || kind === "picture_file") {
    const word =
      kind === "file" ? t("chats.preview.file") : kind === "picture_file" ? t("chats.preview.image") : mediaKindCopy(kind);
    const body = kind === "file" || kind === "picture_file" ? `${word} ${c.lastMessagePreview ?? ""}` : word;
    return c.kind === "group" && c.lastMessageSenderName !== null
      ? t("chats.groupPreview", { name: c.lastMessageSenderName, body })
      : body;
  }
  const body = c.lastMessagePreview;
  if (body === null) return null;
  if (c.kind === "group" && c.lastMessageSenderName !== null) {
    return t("chats.groupPreview", { name: c.lastMessageSenderName, body });
  }
  return body;
}

/** A media row's word in the list and wherever a message is summarised (V1.3 spec §3.4). */
export function mediaKindCopy(kind: "image" | "sticker" | "voice"): string {
  return t(`chats.preview.${kind}`);
}

/** Inline media (V1.3 spec §10): a known code gets its line, anything else a generic failure — the detail goes to the console. */
const MEDIA_ERROR_KEYS: Record<string, string> = {
  media_too_large: "media.error.tooLarge",
  media_invalid: "media.error.invalid",
  image_unreadable: "media.error.unreadable",
  sticker_too_large: "media.error.stickerTooLarge",
  not_found: "media.error.gone",
  no_relays: "chats.retry.noRelays",
  save_failed: "media.error.saveFailed",
  invalid_path: "media.error.invalidPath",
  attachment_too_large: "chat.attach.tooLarge",
  attachment_needs_lan_direct: "chat.attach.needsLanDirect",
  attachment_invalid: "chat.attach.invalid",
  attachment_file_gone: "chat.attach.gone",
  service_down: "auth.error.generic",
};

/** Codes the shell really emits that deliberately have no line of their own: they take the generic failure, and the "unmapped" warning would be misleading. */
const MEDIA_GENERIC_CODES: ReadonlySet<string> = new Set(["internal", "store", "locked", "compress_failed"]);

export function mediaErrorCopy(code: string, raw: string): string {
  const key = MEDIA_ERROR_KEYS[code];
  if (key !== undefined) return t(key);
  if (!MEDIA_GENERIC_CODES.has(code)) console.warn(`media: unmapped error code=${code}`, raw);
  return t("media.error.failed");
}

/**
 * The reason of a failed transfer (docs/15 §8.2), in five lines. The code is
 * a local 9xxx or a relay's; whatever is not one of the known classes is the
 * generic failure, and the detail goes to the console.
 */
const ATTACHMENT_GENERIC_CODES: ReadonlySet<number> = new Set([1002, 3001, 3006, 5002, 5005, 5006, 5007, 5008, 9001, 9002, 9003]);

/** False only where trying again cannot help: no address this version understands (docs/15 §6.4), the relay's copy is gone (5003 — the card says the relay's copy is gone), or the sender withdrew a file that only travels by LAN (9006, spec 2026-12-12 §6). */
export function attachmentRetryable(failCode: number): boolean {
  return failCode !== 9001 && failCode !== 5003 && failCode !== 9006;
}

export function attachmentFailCopy(code: number): string {
  if (code === 5001 || code === 9004) return t("chat.file.reason.unsupported");
  if (code === 5004) return t("chat.file.reason.relayFull");
  if (code === 5003) return t("chat.file.reason.gone");
  // A LAN direct transfer's own failures (spec 2026-12-12 §6).
  if (code === 9005) return t("chat.file.reason.noSpace");
  if (code === 9006) return t("chat.file.reason.notOffered");
  if (code >= 2002 && code <= 2006) return t("chat.file.reason.unauthorized");
  if (code !== 0 && !ATTACHMENT_GENERIC_CODES.has(code)) console.warn(`attachment: unmapped failure code=${code}`);
  return t("chat.file.reason.failed");
}

/** Voice failures are the frontend's own codes (voiceRecorder.ts); "" for a cancelled take: the caller shows nothing. */
const VOICE_ERROR_KEYS: Record<string, string> = {
  unsupported: "voice.error.unsupported",
  denied: "voice.error.denied",
  noDevice: "voice.error.noDevice",
  failed: "voice.error.failed",
  tooShort: "voice.error.tooShort",
};

export function voiceErrorCopy(code: string): string {
  const key = VOICE_ERROR_KEYS[code];
  return key === undefined ? "" : t(key);
}

/** A system line with nothing but the event and the actor: the list's wording for a system last row. */
const SYSTEM_ROW: TimelineItemDto = {
  localSeq: 0,
  kind: "system",
  body: "",
  inbound: true,
  state: 4,
  acks: 0,
  media: null,
  attachment: null,
  createdAtMs: 0,
  senderUserId: null,
  senderName: null,
  senderAvatarUpdatedAtMs: null,
  groupInvite: null,
  systemEvent: 0,
  actorUserId: null,
  actorName: "",
  fromName: null,
  newName: null,
};

/**
 * One system line in the reader's language (V1.2 spec §6.2): who did
 * what — "you" when this side did it — with the old name on a rename.
 * The new name comes from `newName` only: `body` is empty on a system row
 * (it used to carry the row's protobuf bytes, fix 2). The list's wording
 * (no names) stays short.
 */
export function systemLineCopy(item: TimelineItemDto, selfId: string | null): string {
  const who = item.actorName || shortHex(item.actorUserId ?? "");
  const actor = item.actorUserId !== null && item.actorUserId === selfId ? t("group.notice.you") : who;
  switch (item.systemEvent) {
    case SYSTEM_EVENT.created:
      return t("group.notice.created", { actor });
    case SYSTEM_EVENT.joined:
    case SYSTEM_EVENT.memberJoined:
      return t("group.notice.joined", { actor });
    case SYSTEM_EVENT.left:
      return t("group.notice.left", { actor });
    case SYSTEM_EVENT.removed:
      return t("group.notice.removed", { actor });
    case SYSTEM_EVENT.renamed: {
      const to = item.newName ?? "";
      if (to === "") return t("group.notice.renamed", { actor });
      return item.fromName
        ? t("group.notice.renamedFrom", { actor, from: item.fromName, to })
        : t("group.notice.renamedTo", { actor, to });
    }
    case SYSTEM_EVENT.dissolved:
      return t("group.notice.dissolved", { actor });
    default:
      return "";
  }
}

// --- Secure auto-update (V1 spec §6.3) -------------------------------------

/** Error codes the shell's updater answers with (updater.rs), each with a line of its own. */
const UPDATE_ERROR_KEYS: Readonly<Record<string, string>> = {
  "update.network": "update.error.network",
  "update.expired": "update.error.expired",
  "update.manifest": "update.error.manifest",
  "update.download": "update.error.download",
  "update.busy": "update.error.busy",
  "update.nothing": "update.error.nothing",
  "update.open": "update.error.open",
};

/** Codes that deliberately have no line of their own: the lock screen and the recovery screen own themselves. */
const UPDATE_SILENT_CODES: ReadonlySet<string> = new Set(["locked", "service_down", "internal"]);

/** The line for an update error code; the raw message goes to the console only. */
export function updateErrorCopy(code: string, raw: string): string {
  const key = UPDATE_ERROR_KEYS[code];
  if (key !== undefined) return t(key);
  if (!UPDATE_SILENT_CODES.has(code)) console.warn(`update: unmapped error code=${code || "(none)"}`, raw);
  return t("update.error.generic");
}

/** The updater's one status line, for every state; "" while idle. */
export function updateStatus(state: UpdateDto): string {
  switch (state.status) {
    case "idle":
      return "";
    case "checking":
      return t("update.checking");
    case "none":
      return t("update.none");
    case "available":
      return t("update.available", { version: state.version });
    case "downloading":
      return t("update.downloading", { received: formatBytes(state.received), total: formatBytes(state.size) });
    case "ready":
      return t("update.ready", { version: state.version });
    case "failed":
      return updateErrorCopy(state.error, "");
  }
}

/** What the one button does in a state: null while the shell is busy (checking, downloading). */
export function updateAction(state: UpdateDto): "check" | "download" | "install" | null {
  switch (state.status) {
    case "idle":
    case "none":
      return "check";
    case "available":
      return "download";
    case "ready":
      return "install";
    case "failed":
      // A failed download keeps the manifest: download again, no new check.
      return state.canDownload ? "download" : "check";
    default:
      return null;
  }
}

/** Whether the global strip has something to say: an update to fetch or install, or a download in flight. */
export function updateBarWorthy(state: UpdateDto): boolean {
  const action = updateAction(state);
  return action === "download" || action === "install" || state.status === "downloading";
}

/** The release notes in the interface language, as text; "" outside `available`. */
export function updateNotes(state: UpdateDto): string {
  if (state.status !== "available") return "";
  return effectiveLocale() === "en" ? state.notesEn : state.notesZh;
}

/**
 * What a refused update command leaves on screen, or null when the page
 * should keep what it shows (a `locked` refusal already sends the app to
 * the lock screen; `service_down` belongs to the onboarding flow).
 */
export function updateRejected(prev: UpdateDto, err: unknown): UpdateDto | null {
  const code = errorCode(err);
  if (code === "" || UPDATE_SILENT_CODES.has(code)) return null;
  // What could be downloaded before can still be: a failure is no reason to re-check.
  const canDownload =
    prev.status === "available" || prev.status === "ready" || (prev.status === "failed" && prev.canDownload);
  return { status: "failed", error: code, canDownload };
}
