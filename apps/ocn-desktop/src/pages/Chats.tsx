import { For, Show, createEffect, createSignal, on, onCleanup, onMount } from "solid-js";
import {
  cmd,
  errorCode,
  errorMessage,
  onChatEvent,
  type ConversationDto,
  type MediaMetaDto,
  type StickerInfoDto,
  type TimelineItemDto,
  TIMELINE_PAGE,
  TIMELINE_PAGE_MAX,
} from "../bindings";
import { conversationTitle, groupPreview, lanErrorCopy, mediaErrorCopy, REMOVED, retryErrorCopy, shortHex, voiceErrorCopy } from "../mapping";
import { t } from "../i18n";
import ContextMenu, { anchoredMenu, type MenuEntry, type MenuState } from "../components/ContextMenu";
import CreateGroupModal from "../components/CreateGroupModal";
import HistoryActions, { type HistoryKind, type HistoryRequest } from "../components/HistoryActions";
import { contextMenuDecision, contextMenuFacts } from "../contextMenuPolicy";
import { prepareAttachment, sendAttachment, withAttachmentState, withDirectState } from "../attachments";
import { collectSticker, saveMediaAs, sendPicture, sendVoice, type CollectOutcome, type SaveOutcome } from "../mediaActions";
import { UnreadablePictureError, compressImageFile, type CompressedImage } from "../media";
import { releaseMediaUrls } from "../mediaUrls";
import { VoiceError, startVoice, voiceSupported, type VoiceSession, type VoiceTake } from "../voiceRecorder";
import ConversationAvatar from "../components/ConversationAvatar";
import FingerprintBlock from "../components/FingerprintBlock";
import GapBar from "../components/GapBar";
import GroupDetailsDrawer from "../components/GroupDetailsDrawer";
import GroupInviteCard from "../components/GroupInviteCard";
import ImageViewer from "../components/ImageViewer";
import { PaperclipIcon } from "../components/FileMessage";
import MessageBubble from "../components/MessageBubble";
import PastePreview from "../components/PastePreview";
import StickerPanel from "../components/StickerPanel";
import VoiceLevel from "../components/VoiceLevel";
import { stopVoicePlayback, voiceClock } from "../components/VoiceMessage";
import SystemLine from "../components/SystemLine";
import PendingInviteCard from "../components/PendingInviteCard";
import { inviteExpired } from "../mapping";
import { useNow } from "../clock";
import { dividerLabel, startsTimeGroup } from "../timeDivider";
import { continuesGroup } from "../messageGroup";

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
  return `${d.getFullYear()}-${d.getMonth()}-${d.getDate()}`;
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

/**
 * The selected conversation (V1.3.1 §2.2): a solid card in the accent's row
 * colour. The text tokens are overridden on the row itself, so everything
 * inside reads white without a conditional of its own.
 */
const ROW_ACTIVE =
  "bg-[var(--bg-row-active)] [--text-primary:#ffffff] [--text-secondary:rgba(255,255,255,0.9)] [--text-muted:rgba(255,255,255,0.9)]";
/** A count or state badge on the selected row: white, in the row's colour. */
const BADGE_ON_ACTIVE = "bg-white text-[var(--bg-row-active)]";

/** Conversation rows for both the chats and contacts pages (resizable). */
export function ConversationList(props: {
  conversations: ConversationDto[];
  activeGroupId: string | null;
  unreadByGroup?: Record<string, number>;
  onSelect: (groupId: string) => void;
  onAddContact?: () => void;
  /** The device clock (ms); a pending invite is "expired" from its expiry on. Absent: read the clock directly. */
  nowMs?: number;
  /** Contacts page: the entry pinned above the list (New Friends). */
  pinnedEntry?: { label: string; badge: number; active: boolean; onSelect: () => void };
  /** Contacts page: established contacts in one plain list, no pending section. */
  establishedOnly?: boolean;
  /** Chats page: a conversation taken off the list is not shown (spec 2026-11-28 §3.2). */
  listFilter?: (c: ConversationDto) => boolean;
  /** A conversation's history was cleared, or the conversation was taken off the list. */
  onChanged?: () => void;
  /** The conversation was taken off the list: the owner closes it if it was open. */
  onRemoved?: (groupId: string) => void;
  /** The conversation's history was cleared: the owner reads its timeline again if it is open. */
  onHistoryCleared?: (groupId: string) => void;
}) {
  const [query, setQuery] = createSignal("");
  const [dragging, setDragging] = createSignal(false);

  // The row menu and the confirm it opens (spec 2026-11-28 §3.1, §3.2).
  const [menu, setMenu] = createSignal<{ c: ConversationDto; x: number; y: number } | null>(null);
  const [request, setRequest] = createSignal<HistoryRequest | null>(null);

  // The + menu (V1.2 spec §7.3): add a contact, or start a group.
  const [plusMenu, setPlusMenu] = createSignal<MenuState | null>(null);
  const [createOpen, setCreateOpen] = createSignal(false);
  const plusEntries = (): MenuEntry[] => [
    { id: "add-contact", label: t("chats.addContact"), onSelect: () => props.onAddContact?.() },
    { id: "create-group", label: t("contextMenu.createGroup"), onSelect: () => setCreateOpen(true) },
  ];

  /** The system menu or the Copy menu wins → no row menu (one menu, not two). A pending invite has no history: none either. */
  const onRowContextMenu = (c: ConversationDto) => (e: MouseEvent) => {
    if (c.pendingPeer || contextMenuDecision(contextMenuFacts(e), import.meta.env.DEV) !== "mute") return;
    e.preventDefault();
    setMenu({ c, x: e.clientX, y: e.clientY });
  };
  const menuEntries = (): MenuEntry[] => {
    const opened = menu();
    if (!opened) return [];
    const c = opened.c;
    const entries: MenuEntry[] = [
      { id: "clear", label: t("contextMenu.clearHistory"), onSelect: () => setRequest({ kind: "clear", conversation: c }) },
    ];
    // Off the chats list already: nothing left to delete (spec §3.2 item 5).
    if (!c.hidden) {
      entries.push({ id: "delete", label: t("contextMenu.deleteConversation"), onSelect: () => setRequest({ kind: "delete", conversation: c }) });
    }
    return entries;
  };
  const historyDone = (kind: HistoryKind, groupId: string) => {
    setRequest(null);
    if (kind === "clear") props.onHistoryCleared?.(groupId);
    else props.onRemoved?.(groupId);
    props.onChanged?.();
  };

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
        (props.listFilter?.(c) ?? true) &&
        (q === "" ||
          (c.displayName ?? "").toLowerCase().includes(q) ||
          c.groupId.toLowerCase().includes(q)),
    );
  };
  const pending = () => filtered().filter((c) => c.pendingPeer);
  // Contacts lists people: a group row stays on the chats page only (V1.2 spec §6.5).
  const established = () => filtered().filter((c) => !c.pendingPeer && !(props.establishedOnly && c.kind === "group"));

  const preview = (c: ConversationDto) => {
    if (c.pendingPeer) return t("chats.pendingPreview");
    if (c.lastMessageKind === "invite_accepted") {
      return t(c.lastMessageInbound ? "chats.inviteAccepted.inbound" : "chats.inviteAccepted.outbound");
    }
    // A group's last message carries its sender; a card or a system line
    // reads by its own wording (V1.2 spec §6.4).
    const shown = groupPreview(c);
    if (shown === null || shown.trim() === "") return t("chats.encryptedPreview");
    return shown;
  };

  return (
    <section
      style={{ width: `${sidebarWidth()}px` }}
      class="relative flex flex-shrink-0 flex-col border-r border-[var(--border)] bg-[var(--bg-panel)]"
    >
      {/* One row as tall as the chat header (V1.3.1 §2.3.3): the search field, then add. */}
      <div class="flex h-14 flex-shrink-0 items-center gap-2 border-b border-[var(--border)] px-4">
        <input
          type="text"
          placeholder={t("chats.searchPlaceholder")}
          value={query()}
          onInput={(e) => setQuery(e.currentTarget.value)}
          class="h-9 min-w-0 flex-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 text-[13px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
        />
        <Show when={props.onAddContact}>
          <button
            type="button"
            onClick={(e) => setPlusMenu(anchoredMenu(e.currentTarget.getBoundingClientRect()))}
            title={t("chats.addContact")}
            aria-label={t("chats.addContact")}
            class="flex h-9 w-9 flex-shrink-0 cursor-pointer items-center justify-center rounded-full border border-[var(--border-strong)] bg-[var(--bg-surface)] text-sm font-semibold text-[var(--text-secondary)] hover:border-[var(--accent)] hover:text-[var(--accent)]"
          >
            +
          </button>
        </Show>
      </div>
      <Show when={props.pinnedEntry}>
        {(entry) => (
          <button
            type="button"
            data-testid="pinned-entry"
            onClick={() => entry().onSelect()}
            class={`mx-3 mb-1 flex items-center gap-3 rounded-[12px] px-2.5 py-2 text-left transition ${
              entry().active ? ROW_ACTIVE : "cursor-pointer hover:bg-[var(--bg-hover)]"
            }`}
          >
            <span
              class={`flex h-[38px] w-[38px] flex-shrink-0 items-center justify-center rounded-xl border text-xl font-semibold ${
                entry().active ? "border-transparent bg-[rgba(255,255,255,0.18)] text-white" : "border-[var(--border-strong)] bg-[var(--bg-surface)] text-[var(--accent)]"
              }`}
            >
              +
            </span>
            <span class="min-w-0 flex-1 truncate text-[13.5px] font-medium text-[var(--text-primary)]">
              {entry().label}
            </span>
            <Show when={entry().badge > 0}>
              <span
                data-testid="pinned-badge"
                class={`flex h-[18px] min-w-[18px] flex-shrink-0 items-center justify-center rounded-full px-1.5 text-[10.5px] font-bold ${
                  entry().active ? BADGE_ON_ACTIVE : "bg-[var(--accent)] text-[var(--accent-text)]"
                }`}
              >
                {entry().badge}
              </span>
            </Show>
          </button>
        )}
      </Show>
      <div class="flex flex-1 flex-col gap-1 overflow-y-auto px-2.5 pb-4 pt-1.5">
        <Show when={!props.establishedOnly && pending().length > 0}>
          <div class="px-2.5 pb-1 pt-2.5 text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
            {t("chats.pendingSection")}
          </div>
          <For each={pending()}>{(c) => <Row conversation={c} />}</For>
          <div class="px-2.5 pb-1 pt-2.5 text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
            {t("chats.activeSection")}
          </div>
        </Show>
        <For each={established()}>{(c) => <Row conversation={c} />}</For>
        <Show when={props.establishedOnly && established().length === 0}>
          <div class="px-2.5 py-6 text-center text-[12px] text-[var(--text-muted)]">
            {t("contacts.contactEmpty")}
          </div>
        </Show>
      </div>

      <Show when={menu()}>
        {(opened) => (
          <ContextMenu
            state={{ x: opened().x, y: opened().y }}
            entries={menuEntries()}
            onClose={() => setMenu(null)}
          />
        )}
      </Show>
      <Show when={request()}>
        {(pending) => (
          <HistoryActions request={pending()} onClose={() => setRequest(null)} onDone={historyDone} />
        )}
      </Show>
      <Show when={plusMenu()}>
        {(state) => <ContextMenu state={state()} entries={plusEntries()} onClose={() => setPlusMenu(null)} />}
      </Show>
      <Show when={createOpen()}>
        <CreateGroupModal
          conversations={props.conversations}
          onCreated={() => {
            setCreateOpen(false);
            props.onChanged?.();
          }}
          onClose={() => setCreateOpen(false)}
        />
      </Show>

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
    const name = () => conversationTitle(c());
    const unread = () => props.unreadByGroup?.[c().groupId] ?? 0;
    const timeLabel = () => formatListTime(c().lastMessageAtMs);
    const expired = () => inviteExpired(c(), props.nowMs ?? Date.now());
    const gone = () => c().kind === "group" && c().removed !== 0;
    const active = () => c().groupId === props.activeGroupId;
    return (
      <button
        type="button"
        onContextMenu={onRowContextMenu(c())}
        onClick={() => props.onSelect(c().groupId)}
        class={`flex w-full items-center gap-3 rounded-[12px] px-2.5 py-2.5 text-left transition ${
          active() ? ROW_ACTIVE : "cursor-pointer hover:bg-[var(--bg-hover)]"
        }`}
      >
        <div class="relative flex-shrink-0">
          <ConversationAvatar conversation={c()} name={name()} group={c().kind === "group"} />
          {/* A group this side is out of has no "online" to show (spec §6.5). */}
          <span
            class={`absolute -bottom-0.5 -right-0.5 h-2.5 w-2.5 rounded-full border-2 ${active() ? "border-[var(--bg-row-active)]" : "border-[var(--bg-panel)]"} ${
              gone()
                ? active()
                  ? "bg-[rgba(255,255,255,0.55)]"
                  : "bg-[var(--text-muted)]"
                : c().pendingPeer
                  ? "bg-[var(--warning)]"
                  : "bg-[var(--success)]"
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
                <span
                  data-testid="conversation-badge"
                  class={`flex-shrink-0 rounded px-1.5 py-px text-[10px] font-semibold ${
                    active() ? BADGE_ON_ACTIVE : "bg-amber-500/[0.16] text-[var(--warning)]"
                  }`}
                >
                  {t(expired() ? "chats.expiredBadge" : "chats.pendingBadge")}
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
              <span class={`flex h-[18px] min-w-[18px] flex-shrink-0 items-center justify-center rounded-full px-1.5 text-[10.5px] font-bold ${active() ? BADGE_ON_ACTIVE : "bg-[var(--accent)] text-[var(--accent-text)]"}`}>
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

/** The composer card (V1.3.1 §2.1): writing area on top, tools under it, the same shape while recording. */
const COMPOSER_CARD =
  "rounded-[16px] border border-[var(--border)] bg-[var(--bg-composer)] shadow-[0_2px_10px_rgba(15,23,42,0.04)] transition-shadow focus-within:border-[var(--accent)] focus-within:ring-2 focus-within:ring-[var(--accent-soft)]";
const TOOL =
  "flex h-8 w-8 flex-shrink-0 cursor-pointer items-center justify-center rounded-lg transition disabled:cursor-not-allowed disabled:opacity-45";
const TOOL_IDLE = "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]";
const TOOL_ON = "bg-[var(--accent-soft)] text-[var(--accent)]";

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
  /** A pending invite was removed; the owner clears the selection if it was open. */
  onRemoved?: (groupId: string) => void;
  /** Own user id, or null before the identity was read. */
  selfId: string | null;
}) {
  const [timeline, setTimeline] = createSignal<TimelineItemDto[]>([]);
  // The timeline comes in pages, the newest read first and the rows of
  // every page oldest first (2026-12-06). Only the two loaders below and
  // the scroll handler read this state, so they are plain variables.
  /** The oldest row of the newest part; the rows before it are older pages. */
  let tailFloor: number | null = null;
  let hasOlder = false;
  let loadingOlder = false;
  /** Bumped on every switch: a reply asked for during the visit before is dropped. */
  let visit = 0;
  /** The scrolling message area, once the panel is rendered. */
  let area: HTMLDivElement | undefined;
  const [resolving, setResolving] = createSignal(false);
  const [draft, setDraft] = createSignal("");
  const [error, setError] = createSignal("");
  // True while the composer offers the LAN direct transfer switch under its
  // error line: a file past the relay limit was picked with the switch off.
  const [lanHint, setLanHint] = createSignal(false);
  // A send refused with ticket_expired latches the expired line for that
  // group until the app restarts (ruling P13).
  const [rejectedIn, setRejectedIn] = createSignal<string | null>(null);
  const expired = () => active()?.ticketExpired === true || rejectedIn() === props.activeGroupId;

  // V1.2 spec §6.5: 1 = kicked, 2 = dissolved by the owner. Either way the
  // panel keeps the history and takes no input.
  const removed = () => active()?.removed ?? 0;

  /** True when `e` is a refusal because the ticket ran out: the line is
   * latched for `id` and the raw code and message stay in the console. */
  const ticketRefused = (e: unknown, id: string, what: string): boolean => {
    if (errorCode(e) !== "ticket_expired") return false;
    // Two-tier copy: the code and the raw message stay in the console.
    console.warn(`${what} failed: code=ticket_expired`, e);
    setRejectedIn(id);
    setError("");
    return true;
  };
  const [drawerOpen, setDrawerOpen] = createSignal(false);
  const [emojiOpen, setEmojiOpen] = createSignal(false);
  let emojiButton: HTMLButtonElement | undefined;
  const [remarkDraft, setRemarkDraft] = createSignal("");
  const [remarkSaved, setRemarkSaved] = createSignal(false);

  const now = useNow();

  // A row off the chats list is never the open panel: the owner has closed it by other means (ruling: defence in depth).
  const active = () =>
    props.conversations.find((c) => c.groupId === props.activeGroupId && !c.hidden) ?? null;

  /** A page that leaves the area unscrollable fires no scroll event: the next one is asked for here. */
  const fillArea = () => {
    if (hasOlder && area && area.clientHeight > 0 && area.scrollHeight <= area.clientHeight + 160) void loadOlder();
  };

  // Timeline reads out right now, and whether a transfer report (docs/15
  // §6.5) landed while one was out: its answer may be a snapshot older than
  // the report, so the page reads once more when it lands.
  let timelineReads = 0;
  let reread = false;

  /**
   * Read the open conversation's newest part again — a message arrived, a
   * row changed — leaving the older pages as they are. `all` reads every
   * row on screen again, as one page: the change may sit in an older page
   * (an invite card's status, a resolved gap, the history cleared).
   */
  const reloadTimeline = async (all = false) => {
    const id = props.activeGroupId;
    if (!id) return;
    const floor = tailFloor;
    const come = visit;
    const shown = timeline();
    const loaded = all ? shown.filter((it) => it.localSeq >= 0).length : shown.filter((it) => it.localSeq >= (floor ?? 0)).length;
    const limit = Math.max(TIMELINE_PAGE, loaded);
    timelineReads += 1;
    try {
      const items = await cmd.timeline(id, null, limit);
      if (props.activeGroupId !== id || visit !== come) return;
      tailFloor = items[0]?.localSeq ?? null;
      // A full page leaves rows older than it unread.
      if (all || floor === null || items.length === 0) hasOlder = items.length >= Math.min(limit, TIMELINE_PAGE_MAX);
      setTimeline((current) => {
        if (all || floor === null || items.length === 0) return items;
        // The older pages stay ahead; a row still being sent (its seq is negative) stays last.
        return [
          ...current.filter((it) => it.localSeq >= 0 && it.localSeq < floor),
          ...items,
          ...current.filter((it) => it.localSeq < 0),
        ];
      });
      fillArea();
    } catch (e) {
      if (props.activeGroupId === id && visit === come) setError(errorMessage(e));
    } finally {
      timelineReads -= 1;
      if (reread && timelineReads === 0 && props.activeGroupId === id) {
        reread = false;
        void reloadTimeline();
      }
    }
  };

  /** The page before the oldest loaded row; the view keeps its distance from the bottom. */
  const loadOlder = async () => {
    const id = props.activeGroupId;
    const from = timeline()[0]?.localSeq;
    if (!id || from === undefined || from < 0) return;
    const come = visit;
    loadingOlder = true;
    try {
      const older = await cmd.timeline(id, from, TIMELINE_PAGE);
      if (props.activeGroupId !== id || visit !== come) return;
      hasOlder = older.length >= TIMELINE_PAGE;
      const height = area?.scrollHeight ?? 0;
      // The rows went in above the ones on screen (a seq of `from` or up).
      setTimeline((shown) => [...older, ...shown.filter((it) => it.localSeq < 0 || it.localSeq >= from)]);
      queueMicrotask(() => {
        if (!area) return;
        area.scrollTop += area.scrollHeight - height;
        fillArea();
      });
    } catch (e) {
      if (props.activeGroupId === id && visit === come) setError(errorMessage(e));
    } finally {
      if (visit === come) loadingOlder = false;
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
        // Inline media (V1.3): what belonged to the conversation just left goes with it. The
        // rows go first, so no row is left holding a url when the urls are released.
        setTimeline([]);
        visit += 1;
        tailFloor = null;
        hasOlder = false;
        loadingOlder = false;
        setPaste(null);
        setViewer(null);
        setViewerError(null);
        setMediaMenu(null);
        setNotice("");
        // A take whose stop was already pressed still goes out (header ruling 17):
        // a switch neither cancels nor drops it. The lock screen cancels everything.
        if (finishing() !== recording()?.session) cancelRecording();
        stopVoicePlayback();
        releaseMediaUrls();
        if (id === null) {
          setTimeline([]);
          setRemarkDraft("");
          return;
        }
        const conv = props.conversations.find((c) => c.groupId === id);
        // The box is the remark alone (spec §11.3): the shown name may be
        // the contact's synced nickname, which a save would freeze into a remark.
        setRemarkDraft(conv?.remark ?? "");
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
      } else if (e.type === "attachment_state" && e.groupId === open) {
        // A transfer report (docs/15 §6.5): the card is patched in place, never re-read — except that a read already out gets one more after it.
        if (timelineReads > 0) reread = true;
        setTimeline((items) =>
          items.map((it) => (it.localSeq === e.localSeq ? withAttachmentState(it, e.state, e.transferredBytes, e.failCode) : it)),
        );
      } else if (e.type === "direct_state" && e.groupId === open) {
        // A LAN direct transfer report (spec 2026-12-12 §8): bytes and who has the file, patched in place.
        if (timelineReads > 0) reread = true;
        setTimeline((items) => items.map((it) => (it.localSeq === e.localSeq ? withDirectState(it, e.transferredBytes, e.receivedBy) : it)));
      } else if (e.type === "ack_count" && e.groupId === open) {
        // The counter moves on its own row; nothing else was written.
        setTimeline((items) =>
          items.map((it) => (it.localSeq === e.localSeq ? { ...it, acks: e.acks } : it)),
        );
      } else if (
        (e.type === "message_new" || e.type === "contact_joined" || e.type === "invite_accepted") &&
        e.groupId === open
      ) {
        void reloadTimeline();
      } else if (e.type === "group_updated" && e.groupId === open) {
        // A kick or a rename wrote a system line into the open group.
        void reloadTimeline();
      } else if (e.type === "group_invite_changed" && e.dmGroupId === open) {
        // An invite card on this DM changed status (V1.2 spec §4.3 / §4.4).
        void reloadTimeline(true);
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
  let textareaEl: HTMLTextAreaElement | undefined;
  let lastGroup: string | null = null;
  let stickyBottom = true;
  let forceScrollBottom = false;

  const onTimelineScroll = () => {
    if (!area) return;
    const distFromBottom = area.scrollHeight - area.scrollTop - area.clientHeight;
    stickyBottom = distFromBottom < 80;
    // Near the top: the page before the oldest row, unless already asked for.
    if (area.scrollTop < 160 && hasOlder && !loadingOlder) void loadOlder();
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
    textareaEl.style.height = `${Math.min(textareaEl.scrollHeight, 160)}px`;
  };

  let optimisticSeq = -1;

  const send = async () => {
    const id = props.activeGroupId;
    const text = draft().trim();
    if (!id || text === "" || active()?.pendingPeer || expired() || removed() !== 0) return;
    const tempSeq = optimisticSeq--;
    forceScrollBottom = true;
    setTimeline((items) => [
      ...items,
      { localSeq: tempSeq, kind: "chat", body: text, inbound: false, state: 0, acks: 0, media: null, attachment: null, senderUserId: props.selfId, senderName: null, senderAvatarUpdatedAtMs: null, groupInvite: null, systemEvent: null, actorUserId: null, actorName: null, fromName: null, newName: null, createdAtMs: Date.now() },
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
      if (!ticketRefused(e, id, "send message")) setError(errorMessage(e));
    }
  };

  /** A failed message goes again in place; the shell reports the round on the timeline. */
  const retry = async (item: TimelineItemDto) => {
    if (!props.activeGroupId) return;
    try {
      setError("");
      await cmd.retryMessage(item.localSeq);
    } catch (e) {
      setError(retryErrorCopy(errorCode(e), errorMessage(e)));
      return;
    }
    await reloadTimeline();
    props.onConversationsChanged?.();
  };

  const insertEmoji = (emoji: string) => {
    setDraft((d) => d + emoji);
    queueMicrotask(() => {
      resizeTextarea();
      textareaEl?.focus();
    });
  };

  // --- Inline media (V1.3 spec §3) ---
  const [pictureBusy, setPictureBusy] = createSignal(false);
  // One line above the composer: "Processing the picture…", "Added to stickers", "Saved…".
  const [notice, setNotice] = createSignal("");
  // A pasted picture waiting for Enter; `groupId` is where it was pasted.
  const [paste, setPaste] = createSignal<{ picture: CompressedImage; groupId: string } | null>(null);
  // The take in progress; null when not recording.
  const [recording, setRecording] = createSignal<{ session: VoiceSession; groupId: string } | null>(null);
  // The take whose stop was already pressed and is being read out: a
  // conversation switch does not cancel it (header ruling 17).
  const [finishing, setFinishing] = createSignal<VoiceSession | null>(null);
  const [recordMs, setRecordMs] = createSignal(0);
  const [mediaMenu, setMediaMenu] = createSignal<{ item: TimelineItemDto; x: number; y: number } | null>(null);
  const [viewer, setViewer] = createSignal<{ url: string; item: TimelineItemDto } | null>(null);
  // A refused save panel's reason, said inside the viewer that covers the composer.
  const [viewerError, setViewerError] = createSignal<string | null>(null);
  let recordTick: ReturnType<typeof setInterval> | undefined;
  let pictureInput: HTMLInputElement | undefined;

  /** What a media send needs — the same as a text send. */
  const sendable = () =>
    props.activeGroupId !== null && active()?.pendingPeer !== true && !expired() && removed() === 0;

  /** Compresses with the "processing" line up. Null means nothing can be sent, and the error line already says why. */
  const compress = async (file: Blob): Promise<CompressedImage | null> => {
    setPictureBusy(true);
    setError("");
    setNotice(t("media.notice.compressing"));
    try {
      const picture = await compressImageFile(file);
      if (picture === null) setError(mediaErrorCopy("media_too_large", ""));
      return picture;
    } catch (err) {
      console.warn("picture could not be compressed", err);
      setError(
        err instanceof UnreadablePictureError
          ? mediaErrorCopy("image_unreadable", "")
          : mediaErrorCopy("compress_failed", String(err)),
      );
      return null;
    } finally {
      setPictureBusy(false);
      setNotice("");
    }
  };

  /** The optimistic row of a media send of ours; `body` is empty, the shape rides `media`. */
  const mediaRow = (localSeq: number, media: MediaMetaDto): TimelineItemDto => ({
    localSeq,
    kind: "chat",
    body: "",
    inbound: false,
    state: 0,
    acks: 0,
    senderUserId: props.selfId,
    senderName: null,
    senderAvatarUpdatedAtMs: null,
    groupInvite: null,
    systemEvent: null,
    actorUserId: null,
    actorName: null,
    fromName: null,
    newName: null,
    createdAtMs: Date.now(),
    media,
    attachment: null,
  });

  /** The row goes up at once when `groupId` is the open conversation; otherwise nothing is shown for it here. */
  const offerMediaRow = (groupId: string, media: MediaMetaDto): number | null => {
    if (props.activeGroupId !== groupId) return null;
    const tempSeq = optimisticSeq--;
    forceScrollBottom = true;
    setTimeline((items) => [...items, mediaRow(tempSeq, media)]);
    return tempSeq;
  };

  /** A media send (V1.3 spec §8.1): never the text path. The optimistic row gets its real
   *  sequence number, or goes away with a line saying why; a ticket refusal latches like `send()`'s. */
  const deliverMedia = async (groupId: string, tempSeq: number | null, send: () => Promise<number>, what: string) => {
    try {
      setError("");
      setNotice("");
      const localSeq = await send();
      if (tempSeq !== null) {
        setTimeline((items) =>
          items.map((it) => (it.localSeq === tempSeq ? { ...it, localSeq, createdAtMs: Date.now() } : it)),
        );
      }
      if (props.activeGroupId === groupId) await reloadTimeline();
      props.onConversationsChanged?.();
    } catch (e) {
      console.warn(`${what} failed`, e);
      if (tempSeq !== null) setTimeline((items) => items.filter((it) => it.localSeq !== tempSeq));
      if (!ticketRefused(e, groupId, what) && props.activeGroupId === groupId) {
        setError(mediaErrorCopy(errorCode(e), errorMessage(e)));
      }
    }
  };

  /** A picture chosen in the panel: compressed, shown as its own row at once, sent as bytes. */
  const sendPictureFile = async (file: File) => {
    const groupId = props.activeGroupId;
    if (groupId === null || pictureBusy()) return;
    const picture = await compress(file);
    if (picture === null) return;
    // The user may have moved on while it compressed: it still goes where it was chosen.
    const tempSeq = offerMediaRow(groupId, {
      kind: "image",
      mime: picture.mime,
      width: picture.width,
      height: picture.height,
      durationMs: null,
    });
    await deliverMedia(groupId, tempSeq, () => sendPicture(groupId, picture), "send picture");
  };

  /** A file chosen in the panel (docs/15 §8.1): sent from its path, a picture as its original. There is no optimistic row —
   *  the shell answers with the row's sequence number and the timeline is read again. */
  const sendAttachmentFile = async () => {
    const groupId = props.activeGroupId;
    if (groupId === null || !sendable() || pictureBusy()) return;
    let path: string | null;
    try {
      path = await cmd.pickAttachment();
    } catch (e) {
      console.warn("attachment: the file picker failed", e);
      setError(t("chat.attach.pickFailed"));
      return;
    }
    if (path === null) return;
    setPictureBusy(true);
    setNotice(t("chat.attach.preparing"));
    let picked: Awaited<ReturnType<typeof prepareAttachment>>;
    try {
      picked = await prepareAttachment(path);
    } catch (e) {
      console.warn("attachment: could not be prepared", e);
      setError(mediaErrorCopy(errorCode(e), errorMessage(e)));
      return;
    } finally {
      setPictureBusy(false);
      setNotice("");
    }
    if (picked === "tooLarge") {
      setError(mediaErrorCopy("attachment_too_large", ""));
      return;
    }
    if (picked === "needsLanDirect") {
      setError(mediaErrorCopy("attachment_needs_lan_direct", ""));
      setLanHint(true);
      return;
    }
    setLanHint(false);
    const file = picked;
    // The user may have moved on while the thumb was made: it still goes where it was chosen.
    await deliverMedia(groupId, null, () => sendAttachment(groupId, file), "send file");
  };

  /** The composer's way to the switch (spec 2026-12-12 §8): turn it on
   *  here, then the user picks the file again. The copy stays two-tier. */
  const turnOnLanDirect = async () => {
    try {
      await cmd.setLanDirect(true);
      setLanHint(false);
      setError(t("chat.attach.lanDirectOn"));
    } catch (e) {
      setError(lanErrorCopy(errorCode(e), errorMessage(e)));
    }
  };

  /** A picture in the clipboard waits above the composer; everything else keeps the browser's paste. */
  const onPaste = async (e: ClipboardEvent) => {
    const item = Array.from(e.clipboardData?.items ?? []).find((i) => i.type.startsWith("image/"));
    if (item === undefined) return;
    e.preventDefault();
    const groupId = props.activeGroupId;
    if (groupId === null || !sendable() || pictureBusy()) return;
    const file = item.getAsFile();
    if (file === null) return;
    const picture = await compress(file);
    // The user may have moved on while it compressed: the clipboard picture
    // belonged to the conversation it was pasted in, so here it is dropped.
    if (picture !== null && props.activeGroupId === groupId) setPaste({ picture, groupId });
  };

  const sendPastedPicture = async () => {
    const held = paste();
    if (held === null || pictureBusy()) return;
    setPaste(null);
    const tempSeq = offerMediaRow(held.groupId, {
      kind: "image",
      mime: held.picture.mime,
      width: held.picture.width,
      height: held.picture.height,
      durationMs: null,
    });
    await deliverMedia(held.groupId, tempSeq, () => sendPicture(held.groupId, held.picture), "send picture");
  };

  /** A sticker of the library goes out as a message of its own, never into the draft. The
   *  panel stays open: a run of stickers sends without reopening it (the quick emoji too). */
  const sendStickerRow = async (sticker: StickerInfoDto) => {
    const groupId = props.activeGroupId;
    if (groupId === null || !sendable()) return;
    const tempSeq = offerMediaRow(groupId, {
      kind: "sticker",
      mime: sticker.mime,
      width: sticker.width,
      height: sticker.height,
      durationMs: null,
    });
    await deliverMedia(groupId, tempSeq, () => cmd.sendSticker(groupId, sticker.stickerId), "send sticker");
  };

  const startRecording = () => {
    const groupId = props.activeGroupId;
    if (groupId === null || !sendable() || recording() !== null) return;
    let session: VoiceSession;
    try {
      session = startVoice({
        // The 60 s limit: the take ends and goes out on its own.
        onMaxed: () => {
          const held = recording();
          if (held !== null) void finishRecording(held);
        },
      });
    } catch (err) {
      console.warn("voice: cannot record", err);
      // A non-VoiceError (a webview without getUserMedia, say) still says something.
      setError(voiceErrorCopy(err instanceof VoiceError ? err.code : "failed"));
      return;
    }
    setEmojiOpen(false);
    setRecordMs(0);
    setRecording({ session, groupId });
    // The elapsed line follows the recorder's own clock.
    recordTick = setInterval(() => setRecordMs(session.elapsedMs()), 250);
  };

  /** A cancelled take, or one another replaced, is not this call's business. */
  const takeFailed = (held: { session: VoiceSession; groupId: string }, err: unknown) => {
    if (recording()?.session !== held.session) return;
    setRecording(null);
    if (!(err instanceof VoiceError)) {
      console.warn("voice: take failed", err);
      return;
    }
    // A cancelled take says nothing.
    const line = voiceErrorCopy(err.code);
    if (line !== "") setError(line);
  };

  /** "Stop and send": the recorder stops, the take goes out as bytes with its length. */
  const finishRecording = async (held: { session: VoiceSession; groupId: string }) => {
    if (recording()?.session !== held.session) return;
    clearInterval(recordTick);
    setRecordMs(held.session.elapsedMs());
    // The stop was the user's choice: from here the take is delivered even if
    // the conversation is switched while the bytes are read out.
    setFinishing(held.session);
    let take: VoiceTake;
    try {
      take = await held.session.finish();
    } catch (err) {
      setFinishing(null);
      takeFailed(held, err);
      return;
    }
    setFinishing(null);
    if (recording()?.session !== held.session) return;
    setRecording(null);
    const tempSeq = offerMediaRow(held.groupId, {
      kind: "voice",
      mime: take.mime,
      width: null,
      height: null,
      durationMs: take.durationMs,
    });
    await deliverMedia(held.groupId, tempSeq, () => sendVoice(held.groupId, take), "send voice");
  };

  /** Leaving the conversation, locking or closing the page: the microphone goes back and nothing
   *  is sent. A take already being read out is only dropped by force — the lock screen. */
  const cancelRecording = (force = false) => {
    const held = recording();
    if (held === null) return;
    if (!force && finishing() === held.session) return;
    clearInterval(recordTick);
    held.session.cancel();
    setRecording(null);
  };
  // A page switch unmounts this page too (App.tsx's <Switch>): the take is
  // cancelled, the player — a module singleton that would outlive the page —
  // is stopped, and the urls are released (spec §3.3).
  onCleanup(() => {
    cancelRecording(true);
    stopVoicePlayback();
    releaseMediaUrls();
  });

  /** A right-click on a picture, a sticker or a voice note (the policy decides; same as the list's rows). */
  const openMediaMenu = (e: MouseEvent, item: TimelineItemDto) => {
    if (contextMenuDecision(contextMenuFacts(e), import.meta.env.DEV) !== "mute") return;
    e.preventDefault();
    setMediaMenu({ item, x: e.clientX, y: e.clientY });
  };

  /** A picture or a sticker can be collected; media and a file card can be saved — the card only once it is on this device (docs/15 §8.1). */
  const mediaEntries = (): MenuEntry[] => {
    const item = mediaMenu()?.item;
    if (item === undefined) return [];
    // An original sent as a file is collected like a picture, from its thumb.
    const media = item.media;
    const collectable = media?.kind === "image" || media?.kind === "sticker" || item.attachment?.kind === "image";
    const saveable = item.attachment === null ? media !== null : item.attachment.state === "ready";
    if (!collectable && !saveable) return [];
    const entries: MenuEntry[] = [];
    if (collectable) {
      entries.push({
        id: "collect-sticker",
        label: t("contextMenu.collectSticker"),
        onSelect: () => {
          setMediaMenu(null);
          void collect(item);
        },
      });
    }
    entries.push({
      id: "save-media",
      label: t("contextMenu.saveMedia"),
      onSelect: () => {
        setMediaMenu(null);
        void saveAs(item);
      },
    });
    return entries;
  };

  const collect = async (item: TimelineItemDto) => {
    let outcome: CollectOutcome;
    try {
      outcome = await collectSticker(item);
    } catch (e) {
      console.warn("collect sticker failed", e);
      setError(mediaErrorCopy(errorCode(e), errorMessage(e)));
      return;
    }
    setError("");
    switch (outcome.kind) {
      case "added":
        setNotice(t("media.notice.stickerAdded"));
        return;
      case "exists":
        setNotice(t("media.notice.stickerExists"));
        return;
      case "tooLarge":
        setError(mediaErrorCopy("sticker_too_large", ""));
        return;
      case "unreadable":
        setError(mediaErrorCopy("image_unreadable", ""));
        return;
      case "gone":
        setError(mediaErrorCopy("not_found", ""));
        return;
    }
  };

  /** The viewer closes either way; a cancelled panel or a refused one says
   *  what happened (the refused panel keeps the picture open). */
  const saveAs = async (item: TimelineItemDto) => {
    let outcome: SaveOutcome;
    try {
      outcome = await saveMediaAs(item);
    } catch (e) {
      console.warn("save media failed", e);
      const line = mediaErrorCopy(errorCode(e), errorMessage(e));
      // The viewer covers the composer: the refused panel's reason is said in
      // the viewer too, so the user sees it (the viewer stays open).
      setError(line);
      setViewerError(line);
      return;
    }
    setViewer(null);
    if (outcome === "saved") {
      setError("");
      setNotice(t("media.notice.saved"));
      return;
    }
    if (outcome !== "cancelled") setError(mediaErrorCopy(outcome, ""));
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
      console.warn("rename conversation failed:", e);
      setError(t("drawer.remarkFailed"));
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
      await reloadTimeline(true);
    } catch (e) {
      // An expired conversation refuses the resolve too (V1.1-C spec §7).
      if (!ticketRefused(e, id, "resolve gap")) setError(errorMessage(e));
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
        nowMs={now()}
        onSelect={props.onSelect}
        onAddContact={props.onAddContact}
        listFilter={(c) => !c.hidden}
        onHistoryCleared={(groupId) => {
          releaseMediaUrls();
          stopVoicePlayback();
          if (groupId === props.activeGroupId) void reloadTimeline(true);
        }}
        onChanged={() => props.onConversationsChanged?.()}
        onRemoved={props.onRemoved}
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
            const isGroup = () => conv().kind === "group";
            return (
              <div class="flex h-full min-w-0 flex-1">
                <div class="flex h-full min-w-0 flex-1 flex-col">
                  <header class="flex h-14 flex-shrink-0 items-center justify-between border-b border-[var(--border)] bg-[var(--bg-panel)] px-6">
                    <div class="flex min-w-0 items-center gap-3">
                      <ConversationAvatar conversation={conv()} name={peerName()} group={isGroup()} />
                      <div class="min-w-0">
                        <h2 class="flex items-center gap-2 truncate text-[15px] font-semibold">
                          <span class="truncate">{conversationTitle(conv())}</span>
                          <Show when={!conv().pendingPeer}>
                            <span
                              data-testid={isGroup() ? "group-e2ee-badge" : "e2ee-badge"}
                              class="inline-flex flex-shrink-0 items-center gap-1 rounded-full bg-[var(--accent-soft)] px-2 py-0.5 text-[11px] font-medium text-[var(--accent)]"
                            >
                              {t(isGroup() ? "group.header.e2ee" : "chats.e2eeBadge")}
                            </span>
                          </Show>
                        </h2>
                      </div>
                    </div>

                    <div class="flex flex-shrink-0 items-center gap-2">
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
                      <PendingInviteCard
                        conversation={conv()}
                        nowMs={now()}
                        onChanged={() => props.onConversationsChanged?.()}
                        onRemoved={(groupId) => {
                          // App.tsx's onRemoved refreshes the list itself,
                          // and the backend's conversation_updated event
                          // refreshes it again — no third read here.
                          props.onRemoved?.(groupId);
                        }}
                      />
                    }
                  >
                    <div
                      ref={area}
                      onScroll={onTimelineScroll}
                      class="flex flex-1 flex-col gap-4 overflow-y-auto px-14 py-6 [overflow-anchor:none]"
                    >
                      <div class="self-center rounded-full border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-1 text-[11.5px] text-[var(--text-muted)]">
                        {t(isGroup() ? "group.header.e2ee" : "chats.e2eeBanner")}
                      </div>
                      <For each={timeline()}>
                        {(item, i) => {
                          const prev = () => (i() > 0 ? timeline()[i() - 1] : null);
                          const next = () => (i() < timeline().length - 1 ? timeline()[i() + 1] : null);
                          // The "invite accepted" line, a system line and a group invite card carry no time divider of their own: centered lines.
                          const notice = () => item.kind !== "chat";
                          const showTime = () =>
                            !notice() && startsTimeGroup(item.createdAtMs, prev()?.createdAtMs ?? null);
                          // Same sender, under two minutes: the row continues a block (V1.3.1 §2.3.4).
                          const grouped = () => continuesGroup(item, prev());
                          // … and the block's last row carries the delivery state.
                          const continued = () => {
                            const nextItem = next();
                            return nextItem !== null && continuesGroup(nextItem, item);
                          };
                          return (
                            <>
                              <Show when={showTime()}>
                                <div
                                  data-testid="time-divider"
                                  class="my-1 flex items-center gap-3 self-stretch"
                                >
                                  <div class="h-px flex-1 bg-[var(--border)]" />
                                  <span class="text-[11px] font-medium text-[var(--text-muted)]">
                                    {dividerLabel(item.createdAtMs)}
                                  </span>
                                  <div class="h-px flex-1 bg-[var(--border)]" />
                                </div>
                              </Show>
                              <Show
                                when={notice()}
                                fallback={
                                  <MessageBubble
                                    item={item}
                                    conversation={conv()}
                                    peerName={peerName()}
                                    selfId={props.selfId}
                                    inGroup={isGroup()}
                                    grouped={grouped()}
                                    continued={continued()}
                                    // Nothing this side sends gets through once removed (spec §6.5).
                                    onRetry={expired() || removed() !== 0 ? undefined : retry}
                                    onOpenImage={(url, item) => {
                                      setViewerError(null);
                                      setViewer({ url, item });
                                    }}
                                    onMediaMenu={openMediaMenu}
                                    onSave={(item) => void saveAs(item)}
                                  />
                                }
                              >
                                <Show
                                  when={item.groupInvite}
                                  keyed
                                  fallback={
                                    <Show
                                      when={item.kind === "system"}
                                      fallback={
                                        <div
                                          data-testid="invite-accepted-line"
                                          class="self-center rounded-full border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-1 text-[11.5px] text-[var(--text-muted)]"
                                        >
                                          {t(item.inbound ? "chats.inviteAccepted.inbound" : "chats.inviteAccepted.outbound")}
                                        </div>
                                      }
                                    >
                                      <SystemLine item={item} selfId={props.selfId} />
                                    </Show>
                                  }
                                >
                                  {(invite) => (
                                    <GroupInviteCard
                                      invite={invite}
                                      onChanged={() => void reloadTimeline(true)}
                                      onOpen={(targetGroupId) => void props.onSelect(targetGroupId)}
                                    />
                                  )}
                                </Show>
                              </Show>
                            </>
                          );
                        }}
                      </For>
                    </div>

                    <Show
                      when={removed() === 0}
                      fallback={
                        <div class="px-6 pb-5 pt-3.5">
                          <div
                            data-testid="group-removed-banner"
                            class="flex items-center justify-center rounded-[12px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-3 text-[12.5px] text-[var(--text-secondary)]"
                          >
                            {t(removed() === REMOVED.dissolved ? "group.removed.dissolved" : "group.removed.kicked")}
                          </div>
                        </div>
                      }
                    >
                      <div class="px-5 pb-4 pt-2">
                        <Show when={expired()}>
                          <div class="mb-2 flex items-center justify-between gap-3 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2">
                            <div data-testid="ticket-expired" class="text-[12px] leading-relaxed text-[var(--text-secondary)]">
                              {t("chats.ticketExpired")}
                            </div>
                            <button
                              type="button"
                              data-testid="ticket-expired-action"
                              onClick={() => props.onAddContact?.()}
                              class="flex-shrink-0 cursor-pointer rounded-lg bg-[var(--accent)] px-3 py-1.5 text-[12px] font-semibold text-[var(--accent-text)]"
                            >
                              {t("chats.ticketExpiredAction")}
                            </button>
                          </div>
                        </Show>
                        <Show when={notice()}>
                          <div data-testid="media-notice" class="mb-2 text-[12px] text-[var(--text-secondary)]">
                            {notice()}
                          </div>
                        </Show>
                        <Show when={error()}>
                          <div data-testid="composer-error" class="mb-2 text-[12px] text-[var(--danger)]">
                            {error()}
                          </div>
                        </Show>
                        <Show when={lanHint()}>
                          <button
                            type="button"
                            data-testid="lan-direct-turn-on"
                            class="mb-2 text-[12px] font-medium text-[var(--accent)] hover:underline"
                            onClick={() => void turnOnLanDirect()}
                          >
                            {t("chat.attach.turnOnLanDirect")}
                          </button>
                        </Show>
                        <Show when={paste()}>
                          {(held) => (
                            <PastePreview
                              picture={held().picture}
                              onSend={() => void sendPastedPicture()}
                              onCancel={() => setPaste(null)}
                            />
                          )}
                        </Show>
                        <div class="relative">
                          <Show when={emojiOpen()}>
                            <StickerPanel
                              onPick={insertEmoji}
                              onSendSticker={sendStickerRow}
                              onClose={() => setEmojiOpen(false)}
                              ignore={() => emojiButton}
                            />
                          </Show>
                          <Show
                            when={recording()}
                            fallback={
                              <div class={COMPOSER_CARD}>
                                <textarea
                                  ref={(el) => {
                                    textareaEl = el;
                                    // A recording's end remounts this card: fit
                                    // the draft again once its value has landed.
                                    queueMicrotask(resizeTextarea);
                                  }}
                                  rows={1}
                                  placeholder={t("chats.inputPlaceholder")}
                                  value={draft()}
                                  onInput={(e) => {
                                    setDraft(e.currentTarget.value);
                                    resizeTextarea();
                                  }}
                                  onPaste={(e) => void onPaste(e)}
                                  onKeyDown={(e) => {
                                    // A pasted picture: Esc drops it and touches nothing else.
                                    if (e.key === "Escape" && paste() !== null) {
                                      e.preventDefault();
                                      setPaste(null);
                                      return;
                                    }
                                    if (e.key === "Enter" && !e.shiftKey && !e.isComposing && e.keyCode !== 229) {
                                      e.preventDefault();
                                      // The pasted picture goes first; the draft stays.
                                      void (paste() === null ? send() : sendPastedPicture());
                                    }
                                  }}
                                  class="min-h-[56px] max-h-[160px] w-full resize-none bg-transparent px-4 pb-1.5 pt-3.5 text-sm leading-relaxed text-[var(--text-primary)] outline-none"
                                />
                                <div class="flex items-center justify-between px-2.5 pb-2 pt-1">
                                  <div class="flex items-center gap-1">
                                    <button
                                      ref={emojiButton}
                                      type="button"
                                      onClick={() => setEmojiOpen((v) => !v)}
                                      title={t("chats.emojiTooltip")}
                                      aria-label={t("chats.emojiTooltip")}
                                      class={`${TOOL} ${emojiOpen() ? TOOL_ON : TOOL_IDLE}`}
                                    >
                                      <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round">
                                        <circle cx="12" cy="12" r="10" />
                                        <path d="M8 14s1.5 2 4 2 4-2 4-2" />
                                        <line x1="9" y1="9" x2="9.01" y2="9" />
                                        <line x1="15" y1="9" x2="15.01" y2="9" />
                                      </svg>
                                    </button>
                                    {/* The file panel opens from the button; the input itself is never shown. */}
                                    <input
                                      ref={pictureInput}
                                      type="file"
                                      accept="image/*"
                                      data-testid="picture-input"
                                      class="hidden"
                                      onChange={(e) => {
                                        const file = e.currentTarget.files?.[0];
                                        // The same file can be chosen again later.
                                        e.currentTarget.value = "";
                                        if (file !== undefined) void sendPictureFile(file);
                                      }}
                                    />
                                    <button
                                      type="button"
                                      data-testid="picture-button"
                                      title={t("chats.pictureTooltip")}
                                      aria-label={t("chats.pictureTooltip")}
                                      disabled={!sendable() || pictureBusy()}
                                      onClick={() => pictureInput?.click()}
                                      class={`${TOOL} ${TOOL_IDLE}`}
                                    >
                                      <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round">
                                        <rect x="3" y="3" width="18" height="18" rx="2" ry="2" />
                                        <circle cx="8.5" cy="8.5" r="1.5" />
                                        <polyline points="21 15 16 10 5 21" />
                                      </svg>
                                    </button>
                                    <button
                                      type="button"
                                      data-testid="attach-button"
                                      title={t("chat.attach.tooltip")}
                                      aria-label={t("chat.attach.tooltip")}
                                      disabled={!sendable() || pictureBusy()}
                                      onClick={() => void sendAttachmentFile()}
                                      class={`${TOOL} ${TOOL_IDLE}`}
                                    >
                                      <PaperclipIcon />
                                    </button>
                                    <button
                                      type="button"
                                      data-testid="mic-button"
                                      title={voiceSupported() ? t("chats.micTooltip") : t("voice.error.unsupported")}
                                      aria-label={voiceSupported() ? t("chats.micTooltip") : t("voice.error.unsupported")}
                                      disabled={!sendable() || !voiceSupported() || pictureBusy()}
                                      onClick={startRecording}
                                      class={`${TOOL} ${TOOL_IDLE}`}
                                    >
                                      <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round">
                                        <path d="M12 1a3 3 0 0 0-3 3v8a3 3 0 0 0 6 0V4a3 3 0 0 0-3-3z" />
                                        <path d="M19 10v2a7 7 0 0 1-14 0v-2" />
                                        <line x1="12" y1="19" x2="12" y2="23" />
                                        <line x1="8" y1="23" x2="16" y2="23" />
                                      </svg>
                                    </button>
                                  </div>
                                  <button
                                    type="button"
                                    disabled={(draft().trim() === "" && paste() === null) || expired()}
                                    onClick={() => void (paste() === null ? send() : sendPastedPicture())}
                                    class={`h-8 flex-shrink-0 cursor-pointer rounded-lg px-4 text-[13px] font-medium transition-colors disabled:cursor-not-allowed ${
                                      (draft().trim() === "" && paste() === null) || expired()
                                        ? "bg-[var(--bg-surface)] text-[var(--text-muted)]"
                                        : "bg-[var(--accent)] text-[var(--accent-text)]"
                                    }`}
                                  >
                                    {t("chats.send")}
                                  </button>
                                </div>
                              </div>
                            }
                          >
                            {(held) => (
                              <div
                                data-testid="voice-bar"
                                class={`${COMPOSER_CARD} flex items-center gap-3 px-3.5 py-3`}
                              >
                                <span class="h-2.5 w-2.5 animate-pulse rounded-full bg-[var(--danger)]" />
                                <span class="text-[12.5px] text-[var(--text-primary)]">{t("chats.recording")}</span>
                                <VoiceLevel read={() => held().session.level()} />
                                <span data-testid="voice-elapsed" class="font-mono text-[12px] text-[var(--text-muted)]">
                                  {voiceClock(recordMs())}
                                </span>
                                <button
                                  type="button"
                                  data-testid="voice-cancel"
                                  onClick={() => cancelRecording()}
                                  class="ml-auto cursor-pointer rounded-lg px-2.5 py-1 text-[12px] font-medium text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
                                >
                                  {t("voice.cancel")}
                                </button>
                                <button
                                  type="button"
                                  data-testid="mic-button"
                                  title={t("chats.micStopTooltip")}
                                  aria-label={t("chats.micStopTooltip")}
                                  onClick={() => void finishRecording(held())}
                                  class="flex h-8 w-8 cursor-pointer items-center justify-center rounded-full bg-[var(--danger)]"
                                >
                                  <span class="h-3 w-3 rounded-[2px] bg-white" />
                                </button>
                              </div>
                            )}
                          </Show>
                        </div>
                        <Show when={mediaMenu()}>
                          {(menu) => (
                            <ContextMenu
                              state={{ x: menu().x, y: menu().y }}
                              entries={mediaEntries()}
                              onClose={() => setMediaMenu(null)}
                            />
                          )}
                        </Show>
                        <Show when={viewer()}>
                          {(open) => (
                            <ImageViewer
                              url={open().url}
                              error={viewerError()}
                              onClose={() => setViewer(null)}
                              onSave={() => void saveAs(open().item)}
                            />
                          )}
                        </Show>
                      </div>
                    </Show>
                  </Show>
                </div>

                {/* Right-side drawer: a group's details, or a contact's (V1.2 spec §7.3) */}
                <Show when={drawerOpen()}>
                  <Show
                    when={isGroup()}
                    fallback={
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
                          <ConversationAvatar conversation={conv()} name={peerName()} size={56} round />
                          <div class="max-w-full truncate text-[15px] font-semibold">{peerName()}</div>
                          <div
                            class={`text-[11.5px] ${
                              conv().pendingPeer ? "text-[var(--warning)]" : "text-[var(--success)]"
                            }`}
                          >
                            {conv().pendingPeer ? t("drawer.statusPending") : t("drawer.statusOnline")}
                          </div>
                        </div>

                        <div class="flex flex-col gap-1.5">
                          <label class="text-[12px] font-medium text-[var(--text-secondary)]">
                            {t("chats.sessionId")}
                          </label>
                          <div
                            data-testid="drawer-session-id"
                            class="break-all font-mono text-[12px] leading-relaxed text-[var(--text-muted)]"
                          >
                            {conv().groupId}
                          </div>
                        </div>

                        <div class="flex flex-col gap-2">
                          <label class="text-[12px] font-medium text-[var(--text-secondary)]">
                            {t("drawer.remarkLabel")}
                          </label>
                          <div class="flex gap-2">
                            <input
                              type="text"
                              data-testid="drawer-remark"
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

                        <FingerprintBlock groupId={conv().groupId} pending={conv().pendingPeer} />
                      </aside>
                    }
                  >
                    <GroupDetailsDrawer
                      conversation={conv()}
                      conversations={props.conversations}
                      selfId={props.selfId}
                      onChanged={() => props.onConversationsChanged?.()}
                      onHistoryCleared={() => {
                        releaseMediaUrls();
                        stopVoicePlayback();
                        void reloadTimeline(true);
                        props.onConversationsChanged?.();
                      }}
                      onLeft={(groupId) => props.onRemoved?.(groupId)}
                      onClose={() => setDrawerOpen(false)}
                    />
                  </Show>
                </Show>
              </div>
            );
          }}
        </Show>
      </main>
    </div>
  );
}
