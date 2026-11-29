import { Show } from "solid-js";
import { selfName } from "../profile";
import { NO_PICTURE, ownSource, usePicture } from "../pictures";
import { t } from "../i18n";
import Avatar from "./Avatar";
import StatusDot from "./StatusDot";

export type Page = "chats" | "contacts" | "relays" | "me" | "settings";

// Left navigation rail. The own picture at the top is the one way to the
// me page; chats, contacts and relays follow. Add/QR lives in the pages.
// The gear at the bottom is the fifth page, Settings (spec 2026-11-28 §3.6).
export default function NavBar(props: {
  page: Page;
  onPage: (page: Page) => void;
  totalUnread?: number;
  /** V1.1-A §4.3: always safe, no prompt. The pump answers `app://locked`. */
  onLockNow: () => void;
  /** True until the phrase is written down or exported (V1.1-A §5). */
  backupUnconfirmed?: boolean;
  /** Own user id: the key of the own picture. Null before the identity was read, and while locked. */
  selfId: string | null;
  /** Stamp of the own profile (IdentityDto.profileUpdatedAtMs); absent before the identity was read. */
  profileStamp?: number | null;
}) {
  const btn = (active: boolean) =>
    `relative flex h-[42px] w-[42px] items-center justify-center rounded-xl transition ${
      active
        ? "bg-[var(--accent-soft)] text-[var(--accent)]"
        : "cursor-pointer bg-transparent text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
    }`;
  const svg = "h-5 w-5";
  const ownName = () => (props.selfId === null ? t("me.defaultNickname") : selfName());
  // No user id (before the identity was read, and nothing else is rendered
  // while locked): the placeholder id "self" only picks a tone, nothing is
  // ever asked of the shell under it.
  const ownUrl = usePicture(() =>
    props.selfId === null || props.profileStamp === undefined ? NO_PICTURE : ownSource(props.profileStamp),
  );

  return (
    <aside class="z-10 flex w-[66px] flex-shrink-0 flex-col items-center justify-between border-r border-[var(--border)] bg-[var(--bg-rail)] py-[18px]">
      <div class="flex w-full flex-col items-center gap-3">
        <button
          type="button"
          data-testid="nav-me"
          title={t("nav.me")}
          aria-label={t("nav.me")}
          onClick={() => props.onPage("me")}
          class={`relative mb-2 flex h-[42px] w-[42px] flex-shrink-0 items-center justify-center rounded-full transition ${
            props.page === "me"
              ? "ring-2 ring-[var(--accent)] ring-offset-2 ring-offset-[var(--bg-rail)]"
              : "hover:ring-2 hover:ring-[var(--border-strong)]"
          }`}
        >
          <Avatar
            id={props.selfId ?? "self"}
            name={ownName()}
            size={42}
            round
            pictureUrl={ownUrl()}
          />
          <Show when={props.backupUnconfirmed}>
            <span
              data-testid="backup-dot"
              title={t("nav.backupDot")}
              class="absolute -bottom-0.5 -right-0.5 h-2.5 w-2.5 rounded-full border-2 border-[var(--bg-rail)] bg-[var(--danger)]"
            />
          </Show>
        </button>

        <button
          type="button"
          title={t("nav.chats")}
          aria-label={t("nav.chats")}
          class={btn(props.page === "chats")}
          onClick={() => props.onPage("chats")}
        >
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" class={svg}>
            <path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z" />
          </svg>
          <Show when={(props.totalUnread ?? 0) > 0}>
            <span class="absolute right-2 top-2 h-2 w-2 rounded-full bg-[var(--danger)]" />
          </Show>
        </button>

        <button
          type="button"
          title={t("nav.contacts")}
          aria-label={t("nav.contacts")}
          class={btn(props.page === "contacts")}
          onClick={() => props.onPage("contacts")}
        >
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" class={svg}>
            <path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2" />
            <circle cx="9" cy="7" r="4" />
            <path d="M23 21v-2a4 4 0 0 0-3-3.87" />
            <path d="M16 3.13a4 4 0 0 1 0 7.75" />
          </svg>
        </button>

        <button
          type="button"
          title={t("nav.relays")}
          aria-label={t("nav.relays")}
          class={btn(props.page === "relays")}
          onClick={() => props.onPage("relays")}
        >
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" class={svg}>
            <rect x="2" y="2" width="20" height="8" rx="2" />
            <rect x="2" y="14" width="20" height="8" rx="2" />
            <line x1="6" y1="6" x2="6.01" y2="6" />
            <line x1="6" y1="18" x2="6.01" y2="18" />
          </svg>
        </button>
      </div>

      <div class="flex w-full flex-col items-center gap-3">
        <button
          type="button"
          title={t("nav.lockNow")}
          aria-label={t("nav.lockNow")}
          class={btn(false)}
          onClick={() => props.onLockNow()}
        >
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" class={svg}>
            <rect x="3" y="11" width="18" height="11" rx="2" />
            <path d="M7 11V7a5 5 0 0 1 10 0v4" />
          </svg>
        </button>
        <button
          type="button"
          title={t("nav.settings")}
          aria-label={t("nav.settings")}
          data-testid="nav-settings"
          class={btn(props.page === "settings")}
          onClick={() => props.onPage("settings")}
        >
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" class={svg}>
            <circle cx="12" cy="12" r="3" />
            <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z" />
          </svg>
        </button>
        <StatusDot onClick={() => props.onPage("relays")} />
      </div>
    </aside>
  );
}
