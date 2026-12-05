import { Show, createSignal } from "solid-js";
import type { ConversationDto, TimelineItemDto } from "../bindings";
import { t } from "../i18n";
import { saveMediaAs } from "../mediaActions";
import { selfName, selfProfile } from "../profile";
import { conversationSource, NO_PICTURE, ownSource, usePicture, userSource } from "../pictures";
import Avatar from "./Avatar";
import ImageMessage from "./ImageMessage";
import ImageViewer from "./ImageViewer";
import StateBadge from "./StateBadge";
import VoiceMessage from "./VoiceMessage";

/** The bubble's chrome: a picture or a voice note keeps it, a sticker goes without (spec §3.2). */
const BUBBLE = "whitespace-pre-wrap break-words rounded-[14px] border text-sm leading-relaxed";

/**
 * One timeline message row (prototype .msg-row / .msg-bubble). The copy
 * button sits outside the bubble, shows on hover or keyboard focus, and
 * says "copied" only once the clipboard took the text. A media row (V1.3)
 * shows the picture, the sticker or the voice player instead of text, and
 * has no copy button.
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
  /** A group's timeline (V1.2 spec §6.2): an inbound bubble names its
   *  sender above the bubble and carries that member's picture, by the
   *  row's `senderUserId`. Own bubbles are unchanged. */
  inGroup?: boolean;
  /** A picture was clicked: the page opens the viewer. */
  onOpenImage?: (url: string, item: TimelineItemDto) => void;
  /** A right-click on a picture, a sticker or a voice note (the page checks the context-menu policy). */
  onMediaMenu?: (e: MouseEvent, item: TimelineItemDto) => void;
}) {
  const mine = () => !props.item.inbound;
  const failed = () => mine() && props.item.state === 3;
  const [copied, setCopied] = createSignal(false);
  const senderId = () => props.item.senderUserId;
  const senderName = () => props.item.senderName ?? props.peerName;
  // A group reads the sender's own picture; a DM the contact's.
  const peerUrl = usePicture(() =>
    props.inGroup && senderId() !== null
      ? userSource(senderId()!, props.item.senderAvatarUpdatedAtMs)
      : conversationSource(props.conversation),
  );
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

  const bubbleClass = () =>
    `${BUBBLE} ${
      mine()
        ? "border-transparent bg-[var(--accent)] font-medium text-[var(--accent-text)]"
        : "border-[var(--border)] bg-[var(--bg-bubble-other)] text-[var(--text-primary)]"
    }`;
  // The page hosts the viewer once it passes `onOpenImage`; before that the
  // bubble keeps a plain one so a picture stays openable (V1.3 spec §3.1).
  const [viewerUrl, setViewerUrl] = createSignal<string | null>(null);
  const openImage = (url: string) => {
    if (props.onOpenImage) props.onOpenImage(url, props.item);
    else setViewerUrl(url);
  };
  const saveOpenViewer = async () => {
    const outcome = await saveMediaAs(props.item);
    if (outcome === "saved" || outcome === "cancelled") setViewerUrl(null);
    else console.warn(`media: save failed (${outcome})`);
  };
  const mediaMenu = (e: MouseEvent) => props.onMediaMenu?.(e, props.item);

  return (
    <div
      data-testid="message"
      class={`group relative flex max-w-[72%] gap-2.5 ${mine() ? "self-end flex-row-reverse" : ""}`}
    >
      <Avatar
        id={mine() ? (props.selfId ?? "self") : props.inGroup ? (senderId() ?? props.conversation.groupId) : props.conversation.groupId}
        name={mine() ? selfName() : props.inGroup ? senderName() : props.peerName}
        size={34}
        pictureUrl={mine() ? ownUrl() : peerUrl()}
      />
      <div class={`flex flex-col gap-1 ${mine() ? "items-end" : ""}`}>
        <Show when={props.inGroup && !mine()}>
          <div data-testid="sender-name" class="px-1 text-[11px] font-medium text-[var(--text-muted)]">
            {senderName()}
          </div>
        </Show>
        <Show
          when={props.item.media}
          fallback={
            <div class={`${bubbleClass()} px-3.5 py-2.5`}>{props.item.body}</div>
          }
        >
          {(media) => (
            <Show
              when={media().kind === "sticker"}
              fallback={
                <Show
                  when={media().kind === "voice"}
                  fallback={
                    <div class={`${bubbleClass()} px-1.5 py-1.5`}>
                      <ImageMessage item={props.item} onOpen={openImage} onContextMenu={mediaMenu} />
                    </div>
                  }
                >
                  <div class={`${bubbleClass()} px-2.5 py-1.5`}>
                    <VoiceMessage item={props.item} onContextMenu={mediaMenu} />
                  </div>
                </Show>
              }
            >
              <ImageMessage item={props.item} onOpen={openImage} onContextMenu={mediaMenu} />
            </Show>
          )}
        </Show>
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
      <Show when={!props.item.media}>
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
      </Show>
      <Show when={viewerUrl()}>
        {(url) => <ImageViewer url={url()} onClose={() => setViewerUrl(null)} onSave={() => void saveOpenViewer()} />}
      </Show>
    </div>
  );
}
