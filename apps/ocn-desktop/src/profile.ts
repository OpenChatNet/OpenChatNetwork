// The user's own nickname and profile stamp (V1.1-B profile sync). The
// store owns the profile; this mirror is what the shell last answered,
// in memory only — cleared with the pictures on lock (§4.5) and read
// again from `identity_info` on unlock. Nothing profile-shaped touches
// localStorage any more (one migration reads the old keys once).
import { createSignal } from "solid-js";
import { t } from "./i18n";

export const NICKNAME_MAX = 24;

export interface SelfProfile {
  /** Trimmed nickname, or null while the default name is in use. */
  nickname: string | null;
  /** `IdentityDto.profileUpdatedAtMs`: null until the first `set_own_profile`. */
  updatedAtMs: number | null;
}

const [stored, setStored] = createSignal<SelfProfile | null>(null);

export function selfProfile(): SelfProfile | null {
  return stored();
}

/** Mirror what the shell answered (identity_info, set_own_profile); null on lock. */
export function setSelfProfile(profile: SelfProfile | null): void {
  setStored(profile);
}

/** What the user set, or null while the default name is in use. */
export function nickname(): string | null {
  return stored()?.nickname ?? null;
}

/** The name to show: the nickname, or the default. */
export function selfName(): string {
  return nickname() ?? t("me.defaultNickname");
}
