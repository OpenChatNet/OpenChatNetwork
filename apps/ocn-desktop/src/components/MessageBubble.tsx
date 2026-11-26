import { Show } from "solid-js";
import type { TimelineItemDto } from "../bindings";
import { t } from "../i18n";
import StateBadge from "./StateBadge";

/** One timeline message row (prototype .msg-row / .msg-bubble). */
export default function MessageBubble(props: {
  item: TimelineItemDto;
  peerInitial?: string;
}) {
  const mine = () => !props.item.inbound;
  return (
    <div
      class={`flex max-w-[72%] gap-2.5 ${mine() ? "self-end flex-row-reverse" : ""}`}
    >
      <div class="mt-0.5 flex h-[34px] w-[34px] flex-shrink-0 items-center justify-center rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] text-xs font-semibold text-[var(--text-secondary)]">
        {mine() ? t("chats.meAvatar") : (props.peerInitial || t("chats.peerAvatar"))}
      </div>
      <div class={`flex flex-col gap-1 ${mine() ? "items-end" : ""}`}>
        <div
          class={`whitespace-pre-wrap break-words rounded-[14px] border px-3.5 py-2.5 text-sm leading-relaxed ${
            mine()
              ? "border-transparent bg-[var(--accent)] font-medium text-[var(--accent-text)]"
              : "border-[var(--border)] bg-[var(--bg-bubble-other)] text-[var(--text-primary)]"
          }`}
        >
          {props.item.body}
        </div>
        {/* The time sits in the timeline's divider (../timeDivider), not per bubble. */}
        <Show when={mine()}>
          <div class="flex items-center gap-1.5 px-0.5 font-mono text-[10.5px] text-[var(--text-muted)]">
            <StateBadge state={props.item.state} />
            {props.item.acks > 0 ? (
              <span title={t("chats.acksTooltip")} class="text-[var(--accent)]">
                ✓
              </span>
            ) : null}
          </div>
        </Show>
      </div>
    </div>
  );
}
