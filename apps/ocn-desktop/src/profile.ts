// The user's own nickname, local only (desktop UI round, 2026-11-27):
// kept in localStorage, shown on the rail avatar and beside this
// device's messages. Contacts cannot see it until profile sync ships
// with V1.1-B.
import { createSignal } from "solid-js";
import { t } from "./i18n";

const STORAGE_KEY = "ocn.nickname";
export const NICKNAME_MAX = 24;

function load(): string | null {
  try {
    return localStorage.getItem(STORAGE_KEY);
  } catch {
    return null;
  }
}

const [stored, setStored] = createSignal<string | null>(load());

/** What the user typed, trimmed; null while the default name is in use. */
export function nickname(): string | null {
  return stored();
}

/** The name to show: the nickname, or the default. */
export function selfName(): string {
  return stored() ?? t("me.defaultNickname");
}

/**
 * Keep a nickname locally; an empty name returns to the default. False
 * when storage refused the write: nothing changes on screen then.
 */
export function setNickname(name: string): boolean {
  const trimmed = name.trim().slice(0, NICKNAME_MAX);
  try {
    if (trimmed) localStorage.setItem(STORAGE_KEY, trimmed);
    else localStorage.removeItem(STORAGE_KEY);
  } catch {
    console.warn("nickname not stored: storage refused the write");
    return false;
  }
  setStored(trimmed || null);
  return true;
}
