import { Show } from "solid-js";
import type { TimelineItemDto } from "../bindings";
import { systemLineCopy } from "../mapping";

/**
 * One system line on a group's timeline (V1.2 spec §6.2): a centered
 * capsule like the "invite accepted" line, worded as who did what; no
 * time divider of its own. An event this build does not know draws
 * nothing rather than a blank capsule.
 */
export default function SystemLine(props: { item: TimelineItemDto; selfId: string | null }) {
  const text = () => systemLineCopy(props.item, props.selfId);
  return (
    <Show when={text() !== ""}>
      <div
        data-testid="system-line"
        class="self-center rounded-full border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-1 text-[11.5px] text-[var(--text-muted)]"
      >
        {text()}
      </div>
    </Show>
  );
}
