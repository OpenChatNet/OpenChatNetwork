import { createSignal, For, onMount, Show } from "solid-js";
import { cmd, type ChatStorageDto, type ConversationDto } from "../bindings";
import { formatBytes } from "../bytes";
import { clearBody, deleteBody, storageSummary, totalUsage, type Usage } from "../history";
import { t } from "../i18n";
import { shortHex } from "../mapping";
import ConfirmDialog from "./ConfirmDialog";
import ConversationAvatar from "./ConversationAvatar";
import { historyFailed, type HistoryKind } from "./HistoryActions";
import Modal from "./Modal";

interface ManagerRow {
  conversation: ConversationDto;
  usage: Usage;
}

/** One pending batch action: the ids as the shell will get them, and what they take. */
interface BatchRequest {
  kind: HistoryKind;
  ids: string[];
  usage: Usage;
}

const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";
const DANGER_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--danger)] px-3.5 py-2 text-[12.5px] font-semibold text-white disabled:cursor-not-allowed disabled:opacity-50";
const LINK_BTN = "cursor-pointer text-[11.5px] font-medium text-[var(--accent)] hover:underline";

/**
 * The batch dialog (spec 2026-11-28 §3.3): every established conversation
 * that has history, largest first (ruling P19), a checkbox each, and
 * Clear / Delete over the checked ones. The usage is read when the
 * dialog opens and again after each action (spec §3.4). Done hands the
 * close back to the page.
 */
export default function HistoryManager(props: {
  conversations: ConversationDto[];
  onClose: () => void;
  onChanged: () => void;
  /** After a successful delete: the ids that left the chats list, so the shell closes and unmutes them (a clear keeps the conversation). */
  onRemoved?: (groupIds: string[]) => void;
}) {
  const [storage, setStorage] = createSignal<ChatStorageDto | null>(null);
  const [selected, setSelected] = createSignal<ReadonlySet<string>>(new Set());
  const [busy, setBusy] = createSignal<HistoryKind | null>(null);
  const [request, setRequest] = createSignal<BatchRequest | null>(null);
  const [failed, setFailed] = createSignal(false);
  const [result, setResult] = createSignal("");

  const read = () => {
    cmd
      .chatStorage()
      .then((answer) => {
        setStorage(answer);
        setFailed(false);
      })
      .catch((err: unknown) => {
        historyFailed("chat_storage", err);
        setFailed(true);
      });
  };
  onMount(read);

  const name = (c: ConversationDto) => c.displayName ?? shortHex(c.groupId);
  /**
   * The shell's order is largest first: one row per entry it listed. A
   * conversation that is still pending (never established) has no history
   * to manage; an entry the list does not know yet (not re-read) still
   * shows, by its short id. A removed conversation is not an entry at all
   * (the shell leaves it out), so it leaves this list with the delete.
   */
  const rows = (): ManagerRow[] =>
    (storage()?.entries ?? []).flatMap((entry) => {
      const known = props.conversations.find((c) => c.groupId === entry.groupId);
      if (known?.pendingPeer) return [];
      const conversation =
        known ??
        ({
          groupId: entry.groupId,
          kind: "dm",
          displayName: null,
          remark: null,
          pendingPeer: false,
          lastMessagePreview: null,
          lastMessageAtMs: null,
          inviteExpiresAtMs: null,
          peerUserId: null,
          profileUpdatedAtMs: null,
          localAvatarUpdatedAtMs: null,
          ticketExpired: false,
          hidden: false,
        } as ConversationDto);
      return [{ conversation, usage: { messages: entry.messages, bytes: entry.bytes } }];
    });

  const toggle = (groupId: string) =>
    setSelected((prev) => {
      const next = new Set(prev);
      if (!next.delete(groupId)) next.add(groupId);
      return next;
    });
  const allSelected = () => rows().length > 0 && rows().every((r) => selected().has(r.conversation.groupId));
  const toggleAll = () =>
    setSelected(allSelected() ? new Set<string>() : new Set(rows().map((r) => r.conversation.groupId)));
  const selectedUsage = () =>
    totalUsage(rows().filter((r) => selected().has(r.conversation.groupId)).map((r) => r.usage));

  const ask = (kind: HistoryKind) => {
    const picked = rows().filter((r) => selected().has(r.conversation.groupId));
    setFailed(false);
    setResult("");
    setRequest({
      kind,
      ids: picked.map((r) => r.conversation.groupId),
      usage: totalUsage(picked.map((r) => r.usage)),
    });
  };

  /** Ruling P17: the confirm closes at once; the busy button and the result line live in the dialog. */
  const confirm = () => {
    const pending = request();
    if (!pending) return;
    setRequest(null);
    setBusy(pending.kind);
    const run =
      pending.kind === "clear" ? cmd.clearHistory(pending.ids) : cmd.deleteConversations(pending.ids);
    run
      .then((reply) => {
        setResult(
          t(
            pending.kind === "clear" ? "history.manage.cleared" : "history.manage.deleted",
            { conversations: reply.conversations, size: formatBytes(reply.bytes) },
          ),
        );
        setSelected(new Set<string>());
        if (pending.kind === "delete") props.onRemoved?.(pending.ids);
        props.onChanged();
        read();
      })
      .catch((err: unknown) => {
        historyFailed(pending.kind, err);
        setFailed(true);
      })
      .finally(() => setBusy(null));
  };

  return (
    <>
      <Modal title={t("history.manage.title")}>
        <p data-testid="history-summary" class="text-[12.5px] text-[var(--text-secondary)]">
          {storage() ? storageSummary(storage()!) : ""}
        </p>

        <Show
          // The empty line is a successful read's answer: without a read (or after a failed one) it would only sit next to the failure line.
          when={rows().length > 0 || !storage() || failed()}
          fallback={
            <p data-testid="history-empty" class="mt-4 text-center text-[12.5px] text-[var(--text-muted)]">
              {t("history.manage.empty")}
            </p>
          }
        >
          <div class="mt-3 flex items-center justify-between">
            <span class="text-[12px] text-[var(--text-secondary)]">
              {t("history.manage.selected", { conversations: selected().size, size: formatBytes(selectedUsage().bytes) })}
            </span>
            <button type="button" data-testid="history-toggle-all" class={LINK_BTN} onClick={toggleAll}>
              {t(allSelected() ? "history.manage.selectNone" : "history.manage.selectAll")}
            </button>
          </div>
          <div class="mt-2 flex max-h-[320px] flex-col gap-1 overflow-y-auto">
            <For each={rows()}>
              {(row) => (
                <label
                  data-testid="history-row"
                  class="flex cursor-pointer items-center gap-3 rounded-[10px] px-2 py-2 hover:bg-[var(--bg-hover)]"
                >
                  <input
                    type="checkbox"
                    data-testid="history-check"
                    checked={selected().has(row.conversation.groupId)}
                    onChange={() => toggle(row.conversation.groupId)}
                    class="h-4 w-4 cursor-pointer accent-[var(--accent)]"
                  />
                  <ConversationAvatar conversation={row.conversation} name={name(row.conversation)} />
                  <span class="min-w-0 flex-1 truncate text-[13px] text-[var(--text-primary)]">
                    {name(row.conversation)}
                  </span>
                  <span class="text-[12px] text-[var(--text-secondary)]">
                    {t("history.manage.count", { count: row.usage.messages })}
                  </span>
                  <span class="w-[64px] text-right text-[12px] tabular-nums text-[var(--text-secondary)]">
                    {formatBytes(row.usage.bytes)}
                  </span>
                </label>
              )}
            </For>
          </div>
        </Show>

        <div class="mt-4 flex justify-end gap-2">
          <button
            type="button"
            data-testid="history-clear"
            disabled={selected().size === 0 || busy() !== null}
            onClick={() => ask("clear")}
            class={QUIET_BTN}
          >
            {t(busy() === "clear" ? "history.manage.clearing" : "history.manage.clearSelected")}
          </button>
          <button
            type="button"
            data-testid="history-delete"
            disabled={selected().size === 0 || busy() !== null}
            onClick={() => ask("delete")}
            class={DANGER_BTN}
          >
            {t(busy() === "delete" ? "history.manage.deleting" : "history.manage.deleteSelected")}
          </button>
        </div>
        <p data-testid="history-selected" class="mt-2 text-right text-[12px] text-[var(--text-secondary)]">
          {t("history.manage.selected", { conversations: selected().size, size: formatBytes(selectedUsage().bytes) })}
        </p>
        <div class="mt-3 flex justify-end">
          <button type="button" data-testid="history-close" class={LINK_BTN} onClick={() => props.onClose()}>
            {t("settings.close")}
          </button>
        </div>
        <Show when={result()}>
          <p data-testid="history-result" class="mt-2 text-[12.5px] text-[var(--success)]">{result()}</p>
        </Show>
        <Show when={failed()}>
          <p data-testid="history-failed" class="mt-2 text-[12.5px] text-[var(--danger)]">
            {t("history.failed")}
          </p>
        </Show>
      </Modal>

      <Show when={request()}>
        {(pending) => (
          <ConfirmDialog
            title={t(pending().kind === "clear" ? "history.clear.title" : "history.delete.title")}
            body={
              pending().kind === "clear"
                ? clearBody({ conversations: pending().ids.length }, pending().usage)
                : deleteBody({ conversations: pending().ids.length }, pending().usage)
            }
            confirmLabel={t(pending().kind === "clear" ? "history.clear.confirm" : "history.delete.confirm")}
            danger={pending().kind === "delete"}
            onConfirm={confirm}
            onCancel={() => setRequest(null)}
          />
        )}
      </Show>
    </>
  );
}
