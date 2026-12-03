import { For, Show } from "solid-js";
import type { ConversationDto } from "../bindings";
import { shortHex } from "../mapping";
import ConversationAvatar from "./ConversationAvatar";

/** One contact to tick when building or extending a group. */
export interface PickCandidate {
  userId: string;
  name: string;
  conversation: ConversationDto;
}

/** The established DMs a group can be built from (V1.2 spec §7.3): no pending invites, no groups, and none of `exclude` (the members already in). */
export function pickCandidates(conversations: ConversationDto[], exclude: string[] = []): PickCandidate[] {
  return conversations
    .filter((c) => c.kind === "dm" && !c.pendingPeer && c.peerUserId !== null && !exclude.includes(c.peerUserId))
    .map((c) => ({ userId: c.peerUserId as string, name: c.displayName ?? shortHex(c.peerUserId as string), conversation: c }));
}

/** A tick list of contacts: one button per person, `aria-pressed` while ticked. */
export default function ContactChecklist(props: {
  candidates: PickCandidate[];
  emptyText: string;
  selected: ReadonlySet<string>;
  onToggle: (userId: string) => void;
}) {
  return (
    <Show
      when={props.candidates.length > 0}
      fallback={
        <div data-testid="pick-empty" class="rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-4 text-center text-[12.5px] text-[var(--text-muted)]">
          {props.emptyText}
        </div>
      }
    >
      <div class="flex max-h-[260px] flex-col gap-1 overflow-y-auto">
        <For each={props.candidates}>
          {(c) => (
            <button
              type="button"
              data-testid={`pick-${c.userId}`}
              aria-pressed={props.selected.has(c.userId)}
              onClick={() => props.onToggle(c.userId)}
              class={`flex w-full cursor-pointer items-center gap-3 rounded-[10px] px-2.5 py-2 text-left transition ${
                props.selected.has(c.userId) ? "bg-[var(--accent-soft)]" : "hover:bg-[var(--bg-hover)]"
              }`}
            >
              <ConversationAvatar conversation={c.conversation} name={c.name} size={32} />
              <span class="min-w-0 flex-1 truncate text-[13px] text-[var(--text-primary)]">{c.name}</span>
              <span class={`flex h-4 w-4 flex-shrink-0 items-center justify-center rounded border text-[11px] ${props.selected.has(c.userId) ? "border-[var(--accent)] bg-[var(--accent)] text-[var(--accent-text)]" : "border-[var(--border-strong)]"}`}>
                {props.selected.has(c.userId) ? "✓" : ""}
              </span>
            </button>
          )}
        </For>
      </div>
    </Show>
  );
}
