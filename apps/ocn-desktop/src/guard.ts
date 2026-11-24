// Pure helpers of the app lock (V1.1-A): the activity throttle, the
// spot-check positions, the countdown, and the typed-code → copy mapping.
// No policy lives here and nothing calls Tauri from here.

import { errorCode, errorMessage, type AuthAvailability, type ConcealedDto } from "./bindings";
import { dictionaryKeys, t } from "./i18n";

/** How long a revealed phrase stays on screen (matches REVEAL_LIMIT). */
export const REVEAL_SECONDS = 60;
/** §4.4: at most one activity signal per two seconds. */
export const ACTIVITY_INTERVAL_MS = 2000;
export const IDLE_LOCK_CHOICES = [0, 5, 15] as const;
const SPOT_WORDS = 24;

/**
 * Leading-edge throttle: the first signal goes out at once, further ones
 * inside the interval are dropped (the next input sends a fresh one).
 */
export function createActivitySender(send: () => void, now: () => number = Date.now): () => boolean {
  let last = Number.NEGATIVE_INFINITY;
  return () => {
    const at = now();
    if (at - last < ACTIVITY_INTERVAL_MS) return false;
    last = at;
    send();
    return true;
  };
}

/** Two different 1-based word positions for the spot check (§7.4). */
export function pickSpotCheckPositions(random: () => number = Math.random): [number, number] {
  const a = 1 + Math.floor(random() * SPOT_WORDS);
  let b = 1 + Math.floor(random() * SPOT_WORDS);
  if (b === a) b = (b % SPOT_WORDS) + 1;
  return [a, b];
}

/** Whole seconds left before `deadlineMs`, never below zero. */
export function remainingSeconds(deadlineMs: number, nowMs: number): number {
  return Math.max(0, Math.ceil((deadlineMs - nowMs) / 1000));
}

/** Dictionary keys of the typed codes that have dedicated copy (§9.3). */
const GUARD_ERROR_KEYS: Record<string, string> = {
  auth_failed: "guard.error.auth_failed",
  protection_unavailable: "guard.error.protection_unavailable",
  spot_check_failed: "guard.error.spot_check_failed",
  export_failed: "guard.error.export_failed",
  settings: "guard.error.settings",
  invalid_path: "guard.error.invalid_path",
  keychain_locked: "guard.error.keychain_locked",
  keychain_unavailable: "guard.error.keychain_unavailable",
};

/** Codes the user caused on purpose: nothing to say (§3.5). */
const SILENT_CODES = new Set(["auth_busy", "auth_cancelled"]);

/**
 * Friendly copy for a rejected lock / phrase / backup command. An empty
 * string means "say nothing". Unmapped codes get the generic line; the
 * code and the raw message go to the console only.
 */
export function guardErrorCopy(err: unknown, auth?: AuthAvailability): string {
  const code = errorCode(err);
  if (SILENT_CODES.has(code)) return "";
  if (code === "auth_unavailable") return authUnavailableCopy(auth ?? "unknown");
  if (code === "auth_unsupported") return authUnavailableCopy("unsupported");
  const key = GUARD_ERROR_KEYS[code];
  if (key) return t(key);
  console.warn(`guard command failed: code=${code || "(none)"} message=${errorMessage(err)}`);
  return t("auth.error.generic");
}

/** Why the device cannot authenticate, in the current locale (§3.4). */
export function authUnavailableCopy(auth: AuthAvailability): string {
  const key = `auth.unavailable.${auth}`;
  return dictionaryKeys("en").includes(key) ? t(key) : t("auth.unavailable.unknown");
}

/**
 * Whether an authentication prompt is worth showing. `unknown` is still
 * worth a try: the prompt itself reports the real reason (§8).
 */
export function authCanPrompt(auth: AuthAvailability): boolean {
  return auth === "available" || auth === "unknown";
}

/** Dictionary key of the note shown after the phrase was put away. */
export function concealNoteKey(cause: ConcealedDto["cause"]): string {
  return cause === "creationDeadline" ? "auth.creationConcealed" : `me.concealed.${cause}`;
}
