// Pure display-mapping helpers (no policy decisions live here): id
// shortening and identity-lifecycle error copy. User-facing strings come
// from the i18n dictionary, never from literals here.

import { t } from "./i18n";

/** first8...last8 shortening for 64-char hex ids. */
export function shortHex(hex: string): string {
  return `${hex.slice(0, 8)}...${hex.slice(-8)}`;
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
