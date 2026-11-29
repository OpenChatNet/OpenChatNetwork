import type { ChatStorageDto } from "./bindings";
import { formatBytes } from "./bytes";
import { t } from "./i18n";

/** Rows and body bytes: of one conversation, or of a selection. */
export interface Usage {
  messages: number;
  bytes: number;
}

export const NO_USAGE: Usage = { messages: 0, bytes: 0 };

/** What one conversation takes per the shell's last `chat_storage` answer; one it did not list has no history. */
export function usageOf(storage: ChatStorageDto | null, groupId: string): Usage {
  const entry = storage?.entries.find((e) => e.groupId === groupId);
  return entry ? { messages: entry.messages, bytes: entry.bytes } : NO_USAGE;
}

export function totalUsage(usages: Usage[]): Usage {
  return usages.reduce((sum, u) => ({ messages: sum.messages + u.messages, bytes: sum.bytes + u.bytes }), NO_USAGE);
}

/** The manager's first line (spec §3.3): the database half only when the shell has a size. */
export function storageSummary(storage: ChatStorageDto): string {
  const size = formatBytes(storage.chatBytes);
  return storage.dbBytes === null
    ? t("history.manage.summary", { size })
    : t("history.manage.summaryDb", { size, db: formatBytes(storage.dbBytes) });
}

/** One named conversation, or a selection of `conversations` of them. */
export type HistoryScope = { name: string } | { conversations: number };

export function clearBody(scope: HistoryScope, usage: Usage): string {
  const size = formatBytes(usage.bytes);
  return "name" in scope
    ? t("history.clear.body", { name: scope.name, count: usage.messages, size })
    : t("history.clearBatch.body", { conversations: scope.conversations, count: usage.messages, size });
}

/** The delete line drops its count half when there are no messages (spec §3.2 item 2). */
export function deleteBody(scope: HistoryScope, usage: Usage): string {
  const size = formatBytes(usage.bytes);
  if ("name" in scope) {
    return usage.messages === 0
      ? t("history.delete.bodyEmpty", { name: scope.name })
      : t("history.delete.body", { name: scope.name, count: usage.messages, size });
  }
  return usage.messages === 0
    ? t("history.deleteBatch.bodyEmpty", { conversations: scope.conversations })
    : t("history.deleteBatch.body", { conversations: scope.conversations, count: usage.messages, size });
}
