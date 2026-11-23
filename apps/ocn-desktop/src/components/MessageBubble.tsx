import type { TimelineItemDto } from "../bindings";
import { t } from "../i18n";
import StateBadge from "./StateBadge";

// Presentation-only time format: "14:22" from epoch milliseconds.
function clockText(ms: number): string {
  const d = new Date(ms);
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  return `${hh}:${mm}`;
}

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
        <div class="flex items-center gap-1.5 px-0.5 font-mono text-[10.5px] text-[var(--text-muted)]">
          <span>{clockText(props.item.createdAtMs)}</span>
          {mine() ? <StateBadge state={props.item.state} /> : null}
          {mine() && props.item.acks > 0 ? (
            <span title={t("chats.acksTooltip")} class="text-[var(--accent)]">
              ✓
            </span>
          ) : null}
        </div>
      </div>
    </div>
  );
}
