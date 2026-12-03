import { createSignal } from "solid-js";
import { cmd, errorCode, errorMessage, type ConversationDto } from "../bindings";
import { shortHex } from "../mapping";
import { NO_USAGE, clearBody, deleteBody, usageOf, type Usage } from "../history";
import { t } from "../i18n";
import ConfirmDialog from "./ConfirmDialog";

export type HistoryKind = "clear" | "delete";

/** One row's pending action: which, and on which conversation. */
export interface HistoryRequest {
  kind: HistoryKind;
  conversation: ConversationDto;
}

/**
 * Two-tier error copy: the raw code and message go to the console, never
 * on screen.
 */
export function historyFailed(what: string, err: unknown): void {
  console.warn(`[history] ${what} failed: code=${errorCode(err) || "none"} message=${errorMessage(err)}`);
}

/**
 * One row's Clear / Delete (spec §3.1 / §3.2): the confirm, the command,
 * and the report back. The shell is asked for the conversation's size
 * once, when the dialog opens (ruling P8).
 */
export default function HistoryActions(props: {
  request: HistoryRequest;
  onClose: () => void;
  onDone: (kind: HistoryKind, groupId: string) => void;
}) {
  const [usage, setUsage] = createSignal<Usage>(NO_USAGE);
  const [busy, setBusy] = createSignal(false);
  const [failed, setFailed] = createSignal(false);
  const kind = () => props.request.kind;
  const groupId = () => props.request.conversation.groupId;
  const name = () => props.request.conversation.displayName ?? shortHex(groupId());

  void cmd
    .chatStorage()
    .then((storage) => setUsage(usageOf(storage, groupId())))
    .catch((err: unknown) => historyFailed("chat_storage", err));

  const clearing = () => kind() === "clear";
  const nothingToClear = () => clearing() && usage().messages === 0;
  const body = () =>
    nothingToClear()
      ? t("history.clear.empty", { name: name() })
      : clearing()
        ? clearBody({ name: name() }, usage())
        : deleteBody({ name: name(), group: props.request.conversation.kind === "group" }, usage());

  const confirm = () => {
    setBusy(true);
    const run = clearing() ? cmd.clearHistory([groupId()]) : cmd.deleteConversations([groupId()]);
    run
      .then(() => props.onDone(kind(), groupId()))
      .catch((err: unknown) => {
        historyFailed(kind(), err);
        setFailed(true);
        setBusy(false);
      });
  };

  return (
    <ConfirmDialog
      title={t(clearing() ? "history.clear.title" : "history.delete.title")}
      body={body()}
      confirmLabel={t(clearing() ? "history.clear.confirm" : "history.delete.confirm")}
      danger={!clearing()}
      confirmDisabled={nothingToClear() || busy()}
      cancelDisabled={busy()}
      error={failed() ? t("history.failed") : undefined}
      onConfirm={confirm}
      onCancel={() => props.onClose()}
    />
  );
}
