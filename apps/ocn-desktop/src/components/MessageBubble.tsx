import { Show, createSignal } from "solid-js";
import type { ConversationDto, TimelineItemDto } from "../bindings";
import { t } from "../i18n";
import { selfName, selfProfile } from "../profile";
import { conversationSource, NO_PICTURE, ownSource, usePicture } from "../pictures";
import Avatar from "./Avatar";
import StateBadge from "./StateBadge";

/**
 * One timeline message row (prototype .msg-row / .msg-bubble). The copy
 * button sits outside the bubble, shows on hover or keyboard focus, and
 * says "copied" only once the clipboard took the text.
 */
export default function MessageBubble(props: {
  item: TimelineItemDto;
  /** The open conversation: the key and stamps of the peer's picture. */
  conversation: ConversationDto;
  peerName: string;
  /** Own user id, or null before the identity was read. */
  selfId: string | null;
  /** Send a failed message of ours again; absent while nothing this side
   *  sends gets through (the expired line). */
  onRetry?: (item: TimelineItemDto) => void;
}) {
  const mine = () => !props.item.inbound;
  const failed = () => mine() && props.item.state === 3;
  const [copied, setCopied] = createSignal(false);
  const peerUrl = usePicture(() => conversationSource(props.conversation));
  // No user id: nothing is asked of the shell (the placeholder id "self"
  // only picks a tone).
  const ownUrl = usePicture(() =>
    props.selfId === null ? NO_PICTURE : ownSource(selfProfile()?.updatedAtMs ?? null),
  );

  const copy = async () => {
    if (!navigator.clipboard) return;
    try {
      await navigator.clipboard.writeText(props.item.body);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 2000);
    } catch {
      // A refused write is not a copy.
    }
  };

  return (
    <div
      data-testid="message"
      class={`group relative flex max-w-[72%] gap-2.5 ${mine() ? "self-end flex-row-reverse" : ""}`}
    >
      <Avatar
        id={mine() ? (props.selfId ?? "self") : props.conversation.groupId}
        name={mine() ? selfName() : props.peerName}
        size={34}
        pictureUrl={mine() ? ownUrl() : peerUrl()}
      />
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
            <Show when={failed() && props.onRetry}>
              <button
                type="button"
                data-testid="retry-message"
                title={t("state.3.tip")}
                onClick={() => props.onRetry?.(props.item)}
                class="cursor-pointer rounded px-1.5 py-px text-[10.5px] font-semibold text-[var(--accent)] hover:underline"
              >
                {t("chats.retry")}
              </button>
            </Show>
          </div>
        </Show>
      </div>
      <button
        type="button"
        data-testid="copy-message"
        title={t("chats.copyMsg")}
        aria-label={t("chats.copyMsg")}
        onClick={() => void copy()}
        class={`absolute top-0 cursor-pointer rounded-md border border-[var(--border)] bg-[var(--bg-surface)] px-1.5 py-0.5 text-[10.5px] text-[var(--text-secondary)] opacity-0 transition hover:border-[var(--accent)] hover:text-[var(--text-primary)] group-hover:opacity-100 focus:opacity-100 ${
          mine() ? "-left-14" : "-right-14"
        }`}
      >
        {copied() ? t("chats.copiedMsg") : t("chats.copyMsg")}
      </button>
    </div>
  );
}
