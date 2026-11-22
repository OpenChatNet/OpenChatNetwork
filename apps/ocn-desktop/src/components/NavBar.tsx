import StatusDot from "./StatusDot";

export type Page = "chats" | "contacts" | "relays" | "me";

// Left navigation rail (prototype .rail). The bottom slot carries the
// service health dot (StatusDot owns the service://status listener).
export default function NavBar(props: {
  page: Page;
  onPage: (page: Page) => void;
}) {
  const btn = (active: boolean) =>
    `flex h-[42px] w-[42px] items-center justify-center rounded-xl transition ${
      active
        ? "bg-[var(--accent-soft)] text-[var(--accent)]"
        : "cursor-pointer bg-transparent text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
    }`;
  const svg = "h-5 w-5";

  return (
    <aside class="z-10 flex w-[66px] flex-shrink-0 flex-col items-center justify-between border-r border-[var(--border)] bg-[var(--bg-rail)] py-[18px]">
      <div class="flex w-full flex-col items-center gap-3">
        <button
          type="button"
          title="我的身份名片 (identity_card)"
          onClick={() => props.onPage("contacts")}
          class="mb-2 cursor-pointer"
        >
          <div class="flex h-[42px] w-[42px] items-center justify-center rounded-xl border border-[var(--accent)] bg-[var(--bg-surface)] text-sm font-bold text-[var(--accent)] shadow-[0_0_14px_var(--accent-soft)]">
            OCN
          </div>
        </button>

        <button
          type="button"
          title="单聊会话"
          class={btn(props.page === "chats")}
          onClick={() => props.onPage("chats")}
        >
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" class={svg}>
            <path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z" />
          </svg>
        </button>

        <button
          type="button"
          title="联系人与待确认节点"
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
          title="中继网络面板 (relay_panel)"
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

        <button
          type="button"
          title="身份管理与备份 (identity_info)"
          class={btn(props.page === "me")}
          onClick={() => props.onPage("me")}
        >
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" class={svg}>
            <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z" />
          </svg>
        </button>
      </div>

      <StatusDot />
    </aside>
  );
}
