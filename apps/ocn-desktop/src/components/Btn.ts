/**
 * The button classes of the V1.2 group UI, each shared by two or more
 * of the group files. The strings are byte-for-byte what those files
 * rendered inline before — hoisted so the bundle carries one copy.
 */
export const BTN =
  "cursor-pointer rounded-[10px] px-3.5 py-1.5 text-[12.5px] font-semibold disabled:cursor-not-allowed disabled:opacity-50";
export const QUIET = `${BTN} border border-[var(--border-strong)] bg-[var(--bg-surface)] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]`;
export const DANGER = `${BTN} border border-[var(--danger)]/40 bg-[var(--bg-surface)] text-[var(--danger)] hover:bg-[var(--danger)]/10`;
export const ACCENT = `${BTN} bg-[var(--accent)] text-[var(--accent-text)]`;
export const GHOST =
  "cursor-pointer rounded-[10px] px-4 py-2 text-[13px] font-medium text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]";
export const SOLID =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-default disabled:opacity-50";

/** A copy of `set` with `userId` ticked or unticked (the checklist toggle). */
export function toggleInSet(set: ReadonlySet<string>, userId: string): Set<string> {
  const next = new Set(set);
  if (next.has(userId)) next.delete(userId);
  else next.add(userId);
  return next;
}
