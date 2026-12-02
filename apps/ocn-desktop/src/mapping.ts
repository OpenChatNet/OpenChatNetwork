// Pure display-mapping helpers (no policy decisions live here): id
// shortening, the gap-notice latch and identity-lifecycle error copy.
// User-facing strings come from the i18n dictionary, never from literals
// here.

import { t } from "./i18n";
import type { AddContactOutcome, ConversationDto } from "./bindings";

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

/** Two-tier copy for a refused profile save: a friendly line, the raw code
 *  and message to the console only. */
export function profileErrorCopy(code: string, raw: string): string {
  const key = PROFILE_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`save profile failed: code=${code || "(none)"} message=${raw}`);
  return t("me.profile.saveFailed");
}
