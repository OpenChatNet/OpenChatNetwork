import { For, Show, createEffect, createSignal, on, onCleanup, onMount } from "solid-js";
import {
  cmd,
  errorMessage,
  onChatEvent,
  type ConversationDto,
  type TimelineItemDto,
} from "../bindings";
import { shortHex } from "../mapping";
import GapBar from "../components/GapBar";
import MessageBubble from "../components/MessageBubble";

// --- Shared conversation sidebar (prototype .sidebar) --------------------

/** Conversation rows for both the chats and contacts pages. */
export function ConversationList(props: {
  conversations: ConversationDto[];
  activeGroupId: string | null;
  mode: "chats" | "contacts";
  onSelect: (groupId: string) => void;
}) {
  const [query, setQuery] = createSignal("");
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

  // ConversationDto carries no last-message preview; the id stands in
  // until Task 7 or later adds one.
  const preview = (c: ConversationDto) =>
    c.pendingPeer ? "Welcome 已投递 · 待对方入群" : `GroupID: ${shortHex(c.groupId)}`;

  return (
    <section class="flex w-[300px] flex-shrink-0 flex-col border-r border-[var(--border)] bg-[var(--bg-panel)]">
      <div class="flex flex-col gap-3 px-4 pb-3 pt-[18px]">
        <span class="text-base font-semibold tracking-tight">
          {props.mode === "chats" ? "单聊会话" : "联系人"}
        </span>
        <input
          type="text"
          placeholder="搜索昵称或 UserID hex..."
          value={query()}
          onInput={(e) => setQuery(e.currentTarget.value)}
          class="w-full rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 text-[13px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
        />
      </div>
      <div class="flex flex-1 flex-col gap-1 overflow-y-auto px-2.5 pb-4 pt-1.5">
        <Show when={pending().length > 0}>
          <div class="px-2.5 pb-1 pt-2.5 text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
            等待对方确认 (pending_peer)
          </div>
          <For each={pending()}>{(c) => <Row conversation={c} />}</For>
          <div class="px-2.5 pb-1 pt-2.5 text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
            已建立会话
          </div>
        </Show>
        <For each={established()}>{(c) => <Row conversation={c} />}</For>
      </div>
    </section>
  );

  function Row(props2: { conversation: ConversationDto }) {
    const c = () => props2.conversation;
    const name = () => c().displayName ?? shortHex(c().groupId);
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
          <div class="mb-0.5 flex items-center gap-1.5">
            <span
              class={`truncate text-sm font-medium ${
                c().pendingPeer ? "text-[var(--text-secondary)]" : ""
              }`}
            >
              {name()}
            </span>
            <Show when={c().pendingPeer}>
              <span class="rounded bg-amber-500/[0.16] px-1.5 py-px text-[10px] font-semibold text-[var(--warning)]">
                待对方入群
              </span>
            </Show>
          </div>
          <div class="truncate text-[12.5px] text-[var(--text-secondary)]">
            {preview(c())}
          </div>
        </div>
      </button>
    );
  }
}

// --- Chats page: sidebar + open conversation -----------------------------

export default function Chats(props: {
  conversations: ConversationDto[];
  activeGroupId: string | null;
  onSelect: (groupId: string) => void;
}) {
  const [timeline, setTimeline] = createSignal<TimelineItemDto[]>([]);
  const [gapThrough, setGapThrough] = createSignal<number | null>(null);
  const [resolving, setResolving] = createSignal(false);
  const [draft, setDraft] = createSignal("");
  const [error, setError] = createSignal("");

  const active = () =>
    props.conversations.find((c) => c.groupId === props.activeGroupId) ?? null;

  const reloadTimeline = async () => {
    const id = props.activeGroupId;
    if (!id) return;
    try {
      const items = await cmd.timeline(id);
      // Stale-response guard: switching groups while the invoke was in
      // flight must not clobber the newer group's view.
      if (props.activeGroupId !== id) return;
      setTimeline(items);
    } catch (e) {
      if (props.activeGroupId === id) setError(errorMessage(e));
    }
  };

  // Load the timeline whenever the open conversation changes.
  createEffect(
    on(
      () => props.activeGroupId,
      (id) => {
        setGapThrough(null);
        setError("");
        if (id === null) {
          setTimeline([]);
          return;
        }
        void reloadTimeline();
      },
    ),
  );

  onMount(() => {
    let unlisten: (() => void) | undefined;
    onChatEvent((e) => {
      const open = props.activeGroupId;
      if (e.type === "message_state" && e.groupId === open) {
        // Update the open timeline's badges in place (spec §3).
        setTimeline((items) =>
          items.map((it) => (it.localSeq === e.localSeq ? { ...it, state: e.state } : it)),
        );
      } else if (e.type === "ack_count" && e.groupId === open) {
        // The timeline rows carry per-message ack counts; reload so
        // the open view's ×N counters and badges land.
        void reloadTimeline();
      } else if (
        (e.type === "message_new" || e.type === "contact_joined") &&
        e.groupId === open
      ) {
        void reloadTimeline();
      } else if (e.type === "gap_detected" && e.groupId === open) {
        setGapThrough(e.throughSequence);
      }
    }).then((u) => {
      unlisten = u;
    });
    onCleanup(() => unlisten?.());
  });

  // Keep the message area pinned to the newest item.
  let area: HTMLDivElement | undefined;
  createEffect(() => {
    void timeline().length;
    queueMicrotask(() => area?.scrollTo(0, area.scrollHeight));
  });

  // Optimistic R0 display (spec §3): the bubble appears immediately
  // with a temporary negative localSeq, is re-keyed to the real seq
  // when the send reply lands, and reconciles with the store row on
  // the follow-up reload (keyed by localSeq — no duplicates).
  let optimisticSeq = -1;

  const send = async () => {
    const id = props.activeGroupId;
    const text = draft().trim();
    if (!id || text === "" || active()?.pendingPeer) return;
    const tempSeq = optimisticSeq--;
    setTimeline((items) => [
      ...items,
      { localSeq: tempSeq, body: text, inbound: false, state: 0, acks: 0, createdAtMs: Date.now() },
    ]);
    setDraft("");
    try {
      setError("");
      const localSeq = await cmd.sendMessage(id, text);
      setTimeline((items) =>
        items.map((it) =>
          it.localSeq === tempSeq ? { ...it, localSeq, createdAtMs: Date.now() } : it,
        ),
      );
      await reloadTimeline();
    } catch (e) {
      // Drop the optimistic bubble; the message never left.
      setTimeline((items) => items.filter((it) => it.localSeq !== tempSeq));
      setError(errorMessage(e));
    }
  };

  const resolveGap = async () => {
    const id = props.activeGroupId;
    if (!id) return;
    try {
      setResolving(true);
      const summary = await cmd.resolveGap(id);
      if (!summary.gapsRemaining) setGapThrough(null);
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
        mode="chats"
        onSelect={props.onSelect}
      />

      <main class="relative flex min-w-0 flex-1 flex-col bg-[var(--bg-app)]">
        <Show
          when={active()}
          fallback={
            <div class="flex flex-1 items-center justify-center text-sm text-[var(--text-muted)]">
              选择一个会话，或在联系人页扫码添加
            </div>
          }
        >
          {(conv) => (
            <div class="flex h-full flex-col">
              <header class="flex h-16 items-center justify-between border-b border-[var(--border)] bg-[var(--bg-panel)] px-6">
                <div class="flex items-center gap-3">
                  <div class="flex h-[42px] w-[42px] items-center justify-center rounded-xl border border-[var(--border-strong)] bg-[var(--bg-surface)] text-sm font-semibold text-[var(--text-secondary)]">
                    {(conv().displayName ?? shortHex(conv().groupId)).slice(0, 1).toUpperCase()}
                  </div>
                  <div>
                    <h2 class="flex items-center gap-2 text-[15px] font-semibold">
                      {conv().displayName ?? shortHex(conv().groupId)}
                      <Show when={!conv().pendingPeer}>
                        <span class="inline-flex items-center gap-1 rounded-full bg-[var(--accent-soft)] px-2 py-0.5 font-mono text-[11px] font-medium text-[var(--accent)]">
                          E2EE · 多中继
                        </span>
                      </Show>
                    </h2>
                    <div class="mt-0.5 font-mono text-[11.5px] text-[var(--text-muted)]">
                      GroupID: {shortHex(conv().groupId)}
                    </div>
                  </div>
                </div>
              </header>

              <GapBar
                throughSequence={gapThrough()}
                busy={resolving()}
                onResolve={() => void resolveGap()}
              />

              <Show
                when={!conv().pendingPeer}
                fallback={
                  <div class="mx-auto mt-6 flex max-w-[440px] flex-col items-center gap-2.5 rounded-[14px] border border-amber-500/35 bg-[var(--bg-panel)] p-5 text-center">
                    <div class="text-[15px] font-semibold text-[var(--warning)]">
                      等待对方节点确认 (pending_peer)
                    </div>
                    <div class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
                      已提交 Welcome 并等待对方上线接收 ContactJoined 事件。
                      <br />
                      可在联系人页手动重发邀请。
                    </div>
                  </div>
                }
              >
                <div ref={area} class="flex flex-1 flex-col gap-4 overflow-y-auto p-6">
                  <div class="self-center rounded-full border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-1 font-mono text-[11.5px] text-[var(--text-muted)]">
                    MLS 端到端加密 · 经由多中继路由
                  </div>
                  <For each={timeline()}>{(item) => <MessageBubble item={item} />}</For>
                </div>

                <div class="px-6 pb-5 pt-3.5">
                  <Show when={error()}>
                    <div class="mb-2 text-[12px] text-[var(--danger)]">{error()}</div>
                  </Show>
                  <div class="flex items-end gap-2 rounded-[14px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2.5 focus-within:border-[var(--accent)]">
                    <textarea
                      rows={1}
                      placeholder="输入 MLS 加密消息... (Enter 发送，将实时演进 R0→R1→R2→R4)"
                      value={draft()}
                      onInput={(e) => setDraft(e.currentTarget.value)}
                      onKeyDown={(e) => {
                        if (e.key === "Enter" && !e.shiftKey) {
                          e.preventDefault();
                          void send();
                        }
                      }}
                      class="max-h-[120px] flex-1 resize-none bg-transparent py-1 text-sm leading-relaxed text-[var(--text-primary)] outline-none"
                    />
                    <button
                      type="button"
                      onClick={() => void send()}
                      class="h-[34px] cursor-pointer rounded-lg bg-[var(--accent)] px-3.5 text-[13px] font-semibold text-[var(--accent-text)]"
                    >
                      发送
                    </button>
                  </div>
                </div>
              </Show>
            </div>
          )}
        </Show>
      </main>
    </div>
  );
}
