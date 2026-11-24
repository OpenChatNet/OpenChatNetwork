import { For, Show, createEffect, createSignal, on, onCleanup, onMount } from "solid-js";
import {
  cmd,
  errorMessage,
  onChatEvent,
  type ConversationDto,
  type TimelineItemDto,
} from "../bindings";
import { shortHex } from "../mapping";
import { t } from "../i18n";
import GapBar from "../components/GapBar";
import MessageBubble from "../components/MessageBubble";
import MyQrModal from "../components/MyQrModal";

// --- Shared resizable conversation sidebar -------------------------------

const SIDEBAR_WIDTH_KEY = "ocn.sidebarWidth";
const SIDEBAR_MIN = 220;
const SIDEBAR_MAX = 440;
const SIDEBAR_DEFAULT = 280;

function loadSidebarWidth(): number {
  try {
    const raw = localStorage.getItem(SIDEBAR_WIDTH_KEY);
    if (raw) {
      const n = Number(raw);
      if (Number.isFinite(n)) return Math.min(SIDEBAR_MAX, Math.max(SIDEBAR_MIN, Math.round(n)));
    }
  } catch {
    // Ignore storage errors.
  }
  return SIDEBAR_DEFAULT;
}

const [sidebarWidth, setSidebarWidth] = createSignal<number>(loadSidebarWidth());

function saveSidebarWidth(w: number) {
  try {
    localStorage.setItem(SIDEBAR_WIDTH_KEY, String(w));
  } catch {
    // Ignore storage errors.
  }
}

function dayKey(ms: number): string {
  const d = new Date(ms);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}

function formatDayLabel(ms: number): string {
  const key = dayKey(ms);
  const now = new Date();
  const today = dayKey(now.getTime());
  if (key === today) return t("chats.today");
  const yesterday = new Date(now);
  yesterday.setDate(now.getDate() - 1);
  if (key === dayKey(yesterday.getTime())) return t("chats.yesterday");
  return key;
}

function formatListTime(ms: number | null): string {
  if (!ms) return "";
  const d = new Date(ms);
  const now = new Date();
  if (dayKey(ms) === dayKey(now.getTime())) {
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false });
  }
  const yesterday = new Date(now);
  yesterday.setDate(now.getDate() - 1);
  if (dayKey(ms) === dayKey(yesterday.getTime())) {
    return t("chats.yesterday");
  }
  return `${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}

const QUICK_EMOJIS = [
  "😀", "😂", "🥰", "😎", "🤔", "😅", "🙏", "👍",
  "👏", "🎉", "🔥", "❤️", "✨", "🤝", "👌", "🚀",
  "😊", "😢", "😮", "🤩", "💯", "✅", "☕", "🌙",
];

/** Conversation rows for both the chats and contacts pages (resizable). */
export function ConversationList(props: {
  conversations: ConversationDto[];
  activeGroupId: string | null;
  unreadByGroup?: Record<string, number>;
  mode: "chats" | "contacts";
  onSelect: (groupId: string) => void;
  onAddContact?: () => void;
}) {
  const [query, setQuery] = createSignal("");
  const [dragging, setDragging] = createSignal(false);

  const startResize = (e: PointerEvent) => {
    e.preventDefault();
    const startX = e.clientX;
    const startW = sidebarWidth();
    setDragging(true);
    document.body.style.cursor = "col-resize";
    document.body.style.userSelect = "none";

    const onMove = (ev: PointerEvent) => {
      const next = Math.min(SIDEBAR_MAX, Math.max(SIDEBAR_MIN, Math.round(startW + ev.clientX - startX)));
      setSidebarWidth(next);
    };
    const onUp = () => {
      setDragging(false);
      document.body.style.cursor = "";
      document.body.style.userSelect = "";
      saveSidebarWidth(sidebarWidth());
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
    };
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
  };

  const filtered = () => {
    const q = query().trim().toLowerCase();
    return props.conversations.filter(
      (c) =>
        q === "" ||
        (c.displayName ?? "").toLowerCase().includes(q) ||
        c.groupId.toLowerCase().includes(q),
    );
  };
  const pending = () => filtered().filter((c) => c.pendingPeer);
  const established = () => filtered().filter((c) => !c.pendingPeer);

  const preview = (c: ConversationDto) => {
    if (c.pendingPeer) return t("chats.pendingPreview");
    if (c.lastMessagePreview && c.lastMessagePreview.trim() !== "") {
      return c.lastMessagePreview;
    }
    return t("chats.encryptedPreview");
  };

  return (
    <section
      style={{ width: `${sidebarWidth()}px` }}
      class="relative flex flex-shrink-0 flex-col border-r border-[var(--border)] bg-[var(--bg-panel)]"
    >
      <div class="flex flex-col gap-3 px-4 pb-3 pt-[18px]">
        <div class="flex items-center justify-between">
          <span class="text-base font-semibold tracking-tight">
            {props.mode === "chats" ? t("chats.title") : t("chats.contactsTitle")}
          </span>
          <Show when={props.onAddContact}>
            <button
              type="button"
              onClick={() => props.onAddContact?.()}
              title={t("chats.addContact")}
              aria-label={t("chats.addContact")}
              class="flex h-7 w-7 cursor-pointer items-center justify-center rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] text-sm font-semibold text-[var(--text-secondary)] hover:border-[var(--accent)] hover:text-[var(--accent)]"
            >
              +
            </button>
          </Show>
        </div>
        <input
          type="text"
          placeholder={t("chats.searchPlaceholder")}
          value={query()}
          onInput={(e) => setQuery(e.currentTarget.value)}
          class="w-full rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 text-[13px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
        />
      </div>
      <div class="flex flex-1 flex-col gap-1 overflow-y-auto px-2.5 pb-4 pt-1.5">
        <Show when={pending().length > 0}>
          <div class="px-2.5 pb-1 pt-2.5 text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
            {t("chats.pendingSection")}
          </div>
          <For each={pending()}>{(c) => <Row conversation={c} />}</For>
          <div class="px-2.5 pb-1 pt-2.5 text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
            {t("chats.activeSection")}
          </div>
        </Show>
        <For each={established()}>{(c) => <Row conversation={c} />}</For>
      </div>

      {/* Right-edge resize handle */}
      <div
        role="separator"
        aria-orientation="vertical"
        onPointerDown={startResize}
        onDblClick={() => {
          setSidebarWidth(SIDEBAR_DEFAULT);
          saveSidebarWidth(SIDEBAR_DEFAULT);
        }}
        class={`absolute -right-1 top-0 z-10 h-full w-2 cursor-col-resize transition-colors ${
          dragging() ? "bg-[var(--accent)]/40" : "hover:bg-[var(--accent)]/25"
        }`}
      />
    </section>
  );

  function Row(props2: { conversation: ConversationDto }) {
    const c = () => props2.conversation;
    const name = () => c().displayName ?? shortHex(c().groupId);
    const unread = () => props.unreadByGroup?.[c().groupId] ?? 0;
    const timeLabel = () => formatListTime(c().lastMessageAtMs);
    return (
      <button
        type="button"
        onClick={() => props.onSelect(c().groupId)}
        class={`flex w-full items-center gap-3 rounded-[10px] px-2.5 py-2.5 text-left transition ${
          c().groupId === props.activeGroupId
            ? "bg-[var(--accent-soft)]"
            : "cursor-pointer hover:bg-[var(--bg-hover)]"
        }`}
      >
        <div class="relative flex h-[42px] w-[42px] flex-shrink-0 items-center justify-center rounded-xl border border-[var(--border-strong)] bg-[var(--bg-surface)] text-sm font-semibold text-[var(--text-secondary)]">
          {name().slice(0, 1).toUpperCase()}
          <span
            class={`absolute -bottom-0.5 -right-0.5 h-2.5 w-2.5 rounded-full border-2 border-[var(--bg-panel)] ${
              c().pendingPeer ? "bg-[var(--warning)]" : "bg-[var(--success)]"
            }`}
          />
        </div>
        <div class="min-w-0 flex-1">
          <div class="mb-0.5 flex items-center justify-between gap-1.5">
            <div class="flex min-w-0 items-center gap-1.5">
              <span
                class={`truncate text-sm font-medium ${
                  c().pendingPeer ? "text-[var(--text-secondary)]" : ""
                }`}
              >
                {name()}
              </span>
              <Show when={c().pendingPeer}>
                <span class="flex-shrink-0 rounded bg-amber-500/[0.16] px-1.5 py-px text-[10px] font-semibold text-[var(--warning)]">
                  {t("chats.pendingBadge")}
                </span>
              </Show>
            </div>
            <Show when={timeLabel()}>
              <span class="flex-shrink-0 text-[11px] text-[var(--text-muted)]">
                {timeLabel()}
              </span>
            </Show>
          </div>
          <div class="flex items-center justify-between gap-2">
            <div class="truncate text-[12.5px] text-[var(--text-secondary)]">
              {preview(c())}
            </div>
            <Show when={unread() > 0}>
              <span class="flex h-[18px] min-w-[18px] flex-shrink-0 items-center justify-center rounded-full bg-[var(--accent)] px-1.5 text-[10.5px] font-bold text-[var(--accent-text)]">
                {unread() > 99 ? "99+" : unread()}
              </span>
            </Show>
          </div>
        </div>
      </button>
    );
  }
}

// --- Chats page: sidebar + open conversation + info drawer ---------------

export default function Chats(props: {
  conversations: ConversationDto[];
  activeGroupId: string | null;
  unreadByGroup?: Record<string, number>;
  /** Latched gap of the open conversation (app level), null when none. */
  gapThrough?: number | null;
  onGapResolved?: (groupId: string) => void;
  onSelect: (groupId: string) => void;
  onAddContact?: () => void;
  onConversationsChanged?: () => void;
}) {
  const [timeline, setTimeline] = createSignal<TimelineItemDto[]>([]);
  const [resolving, setResolving] = createSignal(false);
  const [resending, setResending] = createSignal(false);
  const [resendNotice, setResendNotice] = createSignal("");
  const [draft, setDraft] = createSignal("");
  const [error, setError] = createSignal("");
  const [qrOpen, setQrOpen] = createSignal(false);
  const [drawerOpen, setDrawerOpen] = createSignal(false);
  const [emojiOpen, setEmojiOpen] = createSignal(false);
  const [remarkDraft, setRemarkDraft] = createSignal("");
  const [remarkSaved, setRemarkSaved] = createSignal(false);
  const [fpCopied, setFpCopied] = createSignal(false);

  const active = () =>
    props.conversations.find((c) => c.groupId === props.activeGroupId) ?? null;

  const reloadTimeline = async () => {
    const id = props.activeGroupId;
    if (!id) return;
    try {
      const items = await cmd.timeline(id);
      if (props.activeGroupId !== id) return;
      setTimeline(items);
    } catch (e) {
      if (props.activeGroupId === id) setError(errorMessage(e));
    }
  };

  // Sync timeline & remark draft when active conversation changes.
  createEffect(
    on(
      () => props.activeGroupId,
      (id) => {
        setError("");
        setEmojiOpen(false);
        setRemarkSaved(false);
        if (id === null) {
          setTimeline([]);
          setRemarkDraft("");
          return;
        }
        const conv = props.conversations.find((c) => c.groupId === id);
        setRemarkDraft(conv?.displayName ?? "");
        void reloadTimeline();
      },
    ),
  );

  onMount(() => {
    let disposed = false;
    let unlisten: (() => void) | undefined;
    onChatEvent((e) => {
      const open = props.activeGroupId;
      if (e.type === "message_state" && e.groupId === open) {
        setTimeline((items) =>
          items.map((it) => (it.localSeq === e.localSeq ? { ...it, state: e.state } : it)),
        );
      } else if (e.type === "ack_count" && e.groupId === open) {
        void reloadTimeline();
      } else if (
        (e.type === "message_new" || e.type === "contact_joined") &&
        e.groupId === open
      ) {
        void reloadTimeline();
      }
    })
      .then((u) => {
        if (disposed) u();
        else unlisten = u;
      })
      .catch((err) => {
        setError(errorMessage(err));
      });
    onCleanup(() => {
      disposed = true;
      unlisten?.();
    });
  });

  // Auto-scroll: track whether the user was near the bottom BEFORE the new
  // message expands scrollHeight, and always scroll when switching groups or
  // sending a message ourselves.
  let area: HTMLDivElement | undefined;
  let textareaEl: HTMLTextAreaElement | undefined;
  let lastGroup: string | null = null;
  let stickyBottom = true;
  let forceScrollBottom = false;

  const onTimelineScroll = () => {
    if (!area) return;
    const distFromBottom = area.scrollHeight - area.scrollTop - area.clientHeight;
    stickyBottom = distFromBottom < 80;
  };

  createEffect(() => {
    const group = props.activeGroupId;
    void timeline().length;
    const switched = group !== lastGroup;
    lastGroup = group;
    if (switched) stickyBottom = true;
    const shouldScroll = switched || forceScrollBottom || stickyBottom;
    forceScrollBottom = false;
    queueMicrotask(() => {
      if (!area) return;
      if (shouldScroll) {
        area.scrollTo(0, area.scrollHeight);
      }
    });
  });

  const resizeTextarea = () => {
    if (!textareaEl) return;
    textareaEl.style.height = "auto";
    textareaEl.style.height = `${Math.min(textareaEl.scrollHeight, 120)}px`;
  };

  let optimisticSeq = -1;

  const send = async () => {
    const id = props.activeGroupId;
    const text = draft().trim();
    if (!id || text === "" || active()?.pendingPeer) return;
    const tempSeq = optimisticSeq--;
    forceScrollBottom = true;
    setTimeline((items) => [
      ...items,
      { localSeq: tempSeq, body: text, inbound: false, state: 0, acks: 0, createdAtMs: Date.now() },
    ]);
    setDraft("");
    setEmojiOpen(false);
    queueMicrotask(resizeTextarea);
    try {
      setError("");
      const localSeq = await cmd.sendMessage(id, text);
      setTimeline((items) =>
        items.map((it) =>
          it.localSeq === tempSeq ? { ...it, localSeq, createdAtMs: Date.now() } : it,
        ),
      );
      await reloadTimeline();
      props.onConversationsChanged?.();
    } catch (e) {
      setTimeline((items) => items.filter((it) => it.localSeq !== tempSeq));
      if (draft().trim() === "") {
        setDraft(text);
        queueMicrotask(resizeTextarea);
      }
      setError(errorMessage(e));
    }
  };

  const insertEmoji = (emoji: string) => {
    setDraft((d) => d + emoji);
    queueMicrotask(() => {
      resizeTextarea();
      textareaEl?.focus();
    });
  };

  const saveRemark = async () => {
    const id = props.activeGroupId;
    if (!id) return;
    try {
      await cmd.renameConversation(id, remarkDraft().trim());
      setRemarkSaved(true);
      props.onConversationsChanged?.();
      window.setTimeout(() => setRemarkSaved(false), 2000);
    } catch (e) {
      setError(errorMessage(e));
    }
  };

  const copyFingerprint = async (fp: string) => {
    await navigator.clipboard?.writeText(fp);
    setFpCopied(true);
    window.setTimeout(() => setFpCopied(false), 2000);
  };

  const resendInvite = async () => {
    try {
      setResending(true);
      setResendNotice("");
      const attempted = await cmd.resendInvites();
      setResendNotice(attempted > 0 ? t("chats.resentOk") : t("chats.resentNone"));
    } catch (e) {
      setResendNotice(errorMessage(e));
    } finally {
      setResending(false);
    }
  };

  const resolveGap = async () => {
    const id = props.activeGroupId;
    if (!id) return;
    try {
      setResolving(true);
      const summary = await cmd.resolveGap(id);
      // The latch lives at app level: a page switch does not clear it,
      // only a sync that reports the gap gone does.
      if (!summary.gapsRemaining) props.onGapResolved?.(id);
      await reloadTimeline();
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setResolving(false);
    }
  };

  return (
    <div class="flex h-full min-w-0 flex-1">
      <ConversationList
        conversations={props.conversations}
        activeGroupId={props.activeGroupId}
        unreadByGroup={props.unreadByGroup}
        mode="chats"
        onSelect={props.onSelect}
        onAddContact={props.onAddContact}
      />

      <main class="relative flex min-w-0 flex-1 flex-col bg-[var(--bg-app)]">
        <Show
          when={active()}
          fallback={
            <div class="flex flex-1 flex-col items-center justify-center gap-3 text-sm text-[var(--text-muted)]">
              <span>{t("chats.emptyHint")}</span>
              <Show when={props.onAddContact}>
                <button
                  type="button"
                  onClick={() => props.onAddContact?.()}
                  class="cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-4 py-2 text-xs font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)]"
                >
                  {t("chats.addContact")}
                </button>
              </Show>
            </div>
          }
        >
          {(conv) => {
            const peerName = () => conv().displayName ?? shortHex(conv().groupId);
            const peerInitial = () => peerName().slice(0, 1).toUpperCase();
            return (
              <div class="flex h-full min-w-0 flex-1">
                <div class="flex h-full min-w-0 flex-1 flex-col">
                  <header class="flex h-16 flex-shrink-0 items-center justify-between border-b border-[var(--border)] bg-[var(--bg-panel)] px-6">
                    <div class="flex min-w-0 items-center gap-3">
                      <div class="flex h-[42px] w-[42px] flex-shrink-0 items-center justify-center rounded-xl border border-[var(--border-strong)] bg-[var(--bg-surface)] text-sm font-semibold text-[var(--text-secondary)]">
                        {peerInitial()}
                      </div>
                      <div class="min-w-0">
                        <h2 class="flex items-center gap-2 truncate text-[15px] font-semibold">
                          <span class="truncate">{peerName()}</span>
                          <Show when={!conv().pendingPeer}>
                            <span class="inline-flex flex-shrink-0 items-center gap-1 rounded-full bg-[var(--accent-soft)] px-2 py-0.5 text-[11px] font-medium text-[var(--accent)]">
                              {t("chats.e2eeBadge")}
                            </span>
                          </Show>
                        </h2>
                        <div class="mt-0.5 font-mono text-[11.5px] text-[var(--text-muted)]">
                          {t("chats.sessionId")}: {shortHex(conv().groupId)}
                        </div>
                      </div>
                    </div>

                    <div class="flex flex-shrink-0 items-center gap-2">
                      <button
                        type="button"
                        onClick={() => setQrOpen(true)}
                        title={t("chats.myQrTooltip")}
                        aria-label={t("chats.myQrTooltip")}
                        class="flex h-9 w-9 cursor-pointer items-center justify-center rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] text-[var(--text-secondary)] transition hover:border-[var(--accent)] hover:text-[var(--accent)]"
                      >
                        <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
                          <rect x="3" y="3" width="7" height="7" />
                          <rect x="14" y="3" width="7" height="7" />
                          <rect x="3" y="14" width="7" height="7" />
                          <path d="M14 14h3v3h-3zM20 14h1v3h-1zM14 20h7v1h-7z" />
                        </svg>
                      </button>
                      <button
                        type="button"
                        onClick={() => setDrawerOpen((v) => !v)}
                        title={t("chats.detailsTooltip")}
                        aria-label={t("chats.detailsTooltip")}
                        class={`flex h-9 w-9 cursor-pointer items-center justify-center rounded-[10px] border transition ${
                          drawerOpen()
                            ? "border-[var(--accent)] bg-[var(--accent-soft)] text-[var(--accent)]"
                            : "border-[var(--border)] bg-[var(--bg-surface)] text-[var(--text-secondary)] hover:border-[var(--accent)] hover:text-[var(--accent)]"
                        }`}
                      >
                        <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
                          <circle cx="12" cy="12" r="10" />
                          <line x1="12" y1="16" x2="12" y2="12" />
                          <line x1="12" y1="8" x2="12.01" y2="8" />
                        </svg>
                      </button>
                    </div>
                  </header>

                  <GapBar
                    throughSequence={props.gapThrough ?? null}
                    busy={resolving()}
                    onResolve={() => void resolveGap()}
                  />

                  <Show
                    when={!conv().pendingPeer}
                    fallback={
                      <div class="mx-auto mt-6 flex max-w-[440px] flex-col items-center gap-3 rounded-[14px] border border-amber-500/35 bg-[var(--bg-panel)] p-5 text-center">
                        <div class="text-[15px] font-semibold text-[var(--warning)]">
                          {t("chats.pendingBannerTitle")}
                        </div>
                        <div class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
                          {t("chats.pendingBannerDesc")}
                        </div>
                        <button
                          type="button"
                          disabled={resending()}
                          onClick={() => void resendInvite()}
                          class="cursor-pointer rounded-lg border border-amber-500/40 bg-amber-500/[0.15] px-3.5 py-1.5 text-[12px] font-medium text-[var(--warning)] hover:bg-amber-500/[0.25] disabled:opacity-50"
                        >
                          {resending() ? t("chats.resending") : t("chats.resendBtn")}
                        </button>
                        <Show when={resendNotice()}>
                          <div class="text-[12px] text-[var(--text-secondary)]">{resendNotice()}</div>
                        </Show>
                      </div>
                    }
                  >
                    <div
                      ref={area}
                      onScroll={onTimelineScroll}
                      class="flex flex-1 flex-col gap-4 overflow-y-auto p-6"
                    >
                      <div class="self-center rounded-full border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-1 text-[11.5px] text-[var(--text-muted)]">
                        {t("chats.e2eeBanner")}
                      </div>
                      <For each={timeline()}>
                        {(item, i) => {
                          const prev = () => (i() > 0 ? timeline()[i() - 1] : null);
                          const showDate = () =>
                            item.createdAtMs > 0 &&
                            (!prev() || dayKey(prev()!.createdAtMs) !== dayKey(item.createdAtMs));
                          return (
                            <>
                              <Show when={showDate()}>
                                <div class="my-1 flex items-center gap-3 self-stretch">
                                  <div class="h-px flex-1 bg-[var(--border)]" />
                                  <span class="text-[11px] font-medium text-[var(--text-muted)]">
                                    {formatDayLabel(item.createdAtMs)}
                                  </span>
                                  <div class="h-px flex-1 bg-[var(--border)]" />
                                </div>
                              </Show>
                              <MessageBubble item={item} peerInitial={peerInitial()} />
                            </>
                          );
                        }}
                      </For>
                    </div>

                    <div class="relative px-6 pb-5 pt-3.5">
                      <Show when={emojiOpen()}>
                        <div class="absolute bottom-[82px] left-6 z-20 grid grid-cols-8 gap-1 rounded-xl border border-[var(--border-strong)] bg-[var(--bg-panel)] p-2.5 shadow-xl">
                          <For each={QUICK_EMOJIS}>
                            {(emoji) => (
                              <button
                                type="button"
                                onClick={() => insertEmoji(emoji)}
                                class="flex h-8 w-8 cursor-pointer items-center justify-center rounded-lg text-lg transition hover:bg-[var(--bg-hover)]"
                              >
                                {emoji}
                              </button>
                            )}
                          </For>
                        </div>
                      </Show>
                      <Show when={error()}>
                        <div class="mb-2 text-[12px] text-[var(--danger)]">{error()}</div>
                      </Show>
                      <div class="flex items-end gap-2 rounded-[14px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2.5 focus-within:border-[var(--accent)]">
                        <button
                          type="button"
                          onClick={() => setEmojiOpen((v) => !v)}
                          title={t("chats.emojiTooltip")}
                          aria-label={t("chats.emojiTooltip")}
                          class={`flex h-[34px] w-[34px] flex-shrink-0 cursor-pointer items-center justify-center rounded-lg transition ${
                            emojiOpen()
                              ? "bg-[var(--accent-soft)] text-[var(--accent)]"
                              : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                          }`}
                        >
                          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
                            <circle cx="12" cy="12" r="10" />
                            <path d="M8 14s1.5 2 4 2 4-2 4-2" />
                            <line x1="9" y1="9" x2="9.01" y2="9" />
                            <line x1="15" y1="9" x2="15.01" y2="9" />
                          </svg>
                        </button>
                        <textarea
                          ref={textareaEl}
                          rows={1}
                          placeholder={t("chats.inputPlaceholder")}
                          value={draft()}
                          onInput={(e) => {
                            setDraft(e.currentTarget.value);
                            resizeTextarea();
                          }}
                          onKeyDown={(e) => {
                            if (e.key === "Enter" && !e.shiftKey && !e.isComposing && e.keyCode !== 229) {
                              e.preventDefault();
                              void send();
                            }
                          }}
                          class="max-h-[120px] flex-1 resize-none bg-transparent py-1 text-sm leading-relaxed text-[var(--text-primary)] outline-none"
                        />
                        <button
                          type="button"
                          disabled={draft().trim() === ""}
                          onClick={() => void send()}
                          class="h-[34px] flex-shrink-0 cursor-pointer rounded-lg bg-[var(--accent)] px-3.5 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-45"
                        >
                          {t("chats.send")}
                        </button>
                      </div>
                    </div>
                  </Show>
                </div>

                {/* Right-side Contact Info Drawer */}
                <Show when={drawerOpen()}>
                  <aside class="flex w-[290px] flex-shrink-0 flex-col gap-5 overflow-y-auto border-l border-[var(--border)] bg-[var(--bg-panel)] p-5">
                    <div class="flex items-center justify-between">
                      <h3 class="text-[14.5px] font-semibold">{t("drawer.title")}</h3>
                      <button
                        type="button"
                        onClick={() => setDrawerOpen(false)}
                        class="flex h-7 w-7 cursor-pointer items-center justify-center rounded-lg text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                      >
                        ✕
                      </button>
                    </div>

                    <div class="flex flex-col items-center gap-2 rounded-xl border border-[var(--border)] bg-[var(--bg-surface)] p-4">
                      <div class="flex h-14 w-14 items-center justify-center rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-panel)] text-xl font-bold text-[var(--accent)]">
                        {peerInitial()}
                      </div>
                      <div class="max-w-full truncate text-[15px] font-semibold">{peerName()}</div>
                      <div
                        class={`text-[11.5px] ${
                          conv().pendingPeer ? "text-[var(--warning)]" : "text-[var(--success)]"
                        }`}
                      >
                        {conv().pendingPeer ? t("drawer.statusPending") : t("drawer.statusOnline")}
                      </div>
                    </div>

                    <div class="flex flex-col gap-2">
                      <label class="text-[12px] font-medium text-[var(--text-secondary)]">
                        {t("drawer.remarkLabel")}
                      </label>
                      <div class="flex gap-2">
                        <input
                          type="text"
                          placeholder={t("drawer.remarkPlaceholder")}
                          value={remarkDraft()}
                          onInput={(e) => setRemarkDraft(e.currentTarget.value)}
                          onKeyDown={(e) => {
                            if (e.key === "Enter") void saveRemark();
                          }}
                          class="min-w-0 flex-1 rounded-lg border border-[var(--border)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-[12.5px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
                        />
                        <button
                          type="button"
                          onClick={() => void saveRemark()}
                          class="flex-shrink-0 cursor-pointer rounded-lg bg-[var(--accent)] px-3 py-1.5 text-[12px] font-semibold text-[var(--accent-text)]"
                        >
                          {remarkSaved() ? t("drawer.saved") : t("drawer.save")}
                        </button>
                      </div>
                    </div>

                    <div class="flex flex-col gap-2">
                      <div class="flex items-center justify-between">
                        <span class="text-[12px] font-medium text-[var(--text-secondary)]">
                          {t("drawer.fingerprintLabel")}
                        </span>
                        <button
                          type="button"
                          onClick={() => void copyFingerprint(conv().groupId)}
                          class="cursor-pointer text-[11.5px] font-medium text-[var(--accent)] hover:underline"
                        >
                          {fpCopied() ? t("drawer.copied") : t("drawer.copy")}
                        </button>
                      </div>
                      <div class="break-all rounded-lg border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 font-mono text-[11px] leading-relaxed text-[var(--text-secondary)]">
                        {conv().groupId}
                      </div>
                      <p class="text-[11.5px] leading-relaxed text-[var(--text-muted)]">
                        {t("drawer.fingerprintHint")}
                      </p>
                    </div>
                  </aside>
                </Show>
              </div>
            );
          }}
        </Show>
      </main>

      <MyQrModal open={qrOpen()} onClose={() => setQrOpen(false)} />
    </div>
  );
}
