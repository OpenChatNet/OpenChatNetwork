import type { TimelineItemDto } from "./bindings";

/** Messages of one sender closer than this read as a block (V1.3.1 §2.3.4). */
export const MESSAGE_GROUP_GAP_MS = 2 * 60 * 1000;

/**
 * True when `item` continues the block `prev` started: both are chat rows,
 * of one side (and, inbound, of one sender), less than `MESSAGE_GROUP_GAP_MS`
 * apart. A system line or an invite card breaks a block; so does a row
 * stamped before the one above it (another member's clock runs behind).
 */
export function continuesGroup(item: TimelineItemDto, prev: TimelineItemDto | null): boolean {
  if (prev === null || item.kind !== "chat" || prev.kind !== "chat") return false;
  if (item.inbound !== prev.inbound) return false;
  if (item.inbound && item.senderUserId !== prev.senderUserId) return false;
  const gap = item.createdAtMs - prev.createdAtMs;
  return gap >= 0 && gap < MESSAGE_GROUP_GAP_MS;
}
