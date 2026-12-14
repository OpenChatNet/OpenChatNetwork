import { Show, createEffect, createSignal } from "solid-js";
import type { TimelineItemDto } from "../bindings";
import { formatBytes } from "../bytes";
import { t } from "../i18n";
import { attachmentFailCopy, attachmentRetryable } from "../mapping";
import { createPullRate, DIRECT_WAIT_SENDER, directStatus } from "./fileDirectStatus";
import { useMediaUrl, useOriginalUrl, useSeen } from "../mediaUrls";

/** A text button inside the card. */
const LINK = "cursor-pointer font-medium text-[var(--accent)] hover:underline";

/** The attachment's mark: the composer's button and a plain file's card share it. */
export const PaperclipIcon = () => (
  <svg
    width="18"
    height="18"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    stroke-width="1.75"
    stroke-linecap="round"
    stroke-linejoin="round"
    class="flex-shrink-0"
  >
    <path d="M21.4 11.05l-9.19 9.19a6 6 0 0 1-8.49-8.49l9.19-9.19a4 4 0 0 1 5.66 5.66l-9.2 9.19a2 2 0 0 1-2.83-2.83l8.49-8.48" />
  </svg>
);

/** The card's line for a state that is neither failed nor on this device. */
const STATUS_KEY: Record<string, string> = {
  uploading: "chat.file.uploading",
  // A row waiting for its turn in the download queue reads as downloading: it is being fetched.
  remote: "chat.file.downloading",
  downloading: "chat.file.downloading",
  ready: "chat.file.ready",
  expired: "chat.file.expired",
};

/**
 * A file, or a picture sent as its original, in the timeline (docs/15
 * §8.1). The card is its own frame: it says where the transfer is, saves a
 * file that is on this device, and opens an original in the viewer. The
 * bar carries the progress alone — no percentage, no byte counts.
 */
export default function FileMessage(props: {
  item: TimelineItemDto;
  /** A failed transfer goes again; absent while nothing this side sends gets through. */
  onRetry?: (item: TimelineItemDto) => void;
  onSave: (item: TimelineItemDto) => void;
  /** An original that is on this device was clicked: the page opens the viewer. */
  onOpen: (url: string, item: TimelineItemDto) => void;
  /** A right-click; only an original has the picture's menu. */
  onContextMenu?: (e: MouseEvent, item: TimelineItemDto) => void;
}) {
  const attachment = () => props.item.attachment!;
  const state = () => attachment().state;
  const picture = () => attachment().kind === "image" && attachment().thumbMime !== null;
  const moving = () => state() === "uploading" || state() === "downloading";
  // 0 to 100 of the file that is there; an empty file is all there.
  const percent = () => Math.min(100, Math.floor((100 * attachment().transferredBytes) / (attachment().plainSize || 1)));
  // A file that travels by LAN direct transfer has its own lines; the pull's
  // rate is read off the byte count's reports.
  const bytesPerSec = createPullRate(() => attachment().transferredBytes);
  const status = () =>
    state() === "failed"
      ? attachmentFailCopy(attachment().failCode)
      : (directStatus(attachment(), props.item.inbound, bytesPerSec()) ?? t(STATUS_KEY[state()] ?? "chat.file.ready"));
  // A receiver waiting for the sender to join the LAN asks again from the card.
  const retryable = () =>
    (state() === "failed" || (state() === "remote" && attachment().directOnly && attachment().failCode === DIRECT_WAIT_SENDER)) &&
    attachmentRetryable(attachment().failCode) &&
    Boolean(props.onRetry);

  let frame: HTMLDivElement | undefined;
  const seen = useSeen(() => frame);
  const thumb = useMediaUrl(() => props.item.localSeq, () => attachment().thumbMime ?? "", () => seen() && picture());
  // The original is asked for once it was clicked: 20 MB is not read for every row in view.
  const [wanted, setWanted] = createSignal(false);
  const original = useOriginalUrl(() => props.item.localSeq, () => attachment().mime, wanted);
  createEffect(() => {
    const url = original();
    if (url === null) return;
    setWanted(false);
    props.onOpen(url, props.item);
  });

  return (
    <div
      ref={frame}
      data-testid="file-message"
      data-kind={attachment().kind}
      data-state={state()}
      class="w-[240px] overflow-hidden rounded-[14px] border border-[var(--border)] bg-[var(--bg-surface)]"
      onContextMenu={(e) => picture() && props.onContextMenu?.(e, props.item)}
    >
      <Show
        when={picture()}
        fallback={
          <div class="flex items-center gap-2 px-3 pt-3 text-[var(--text-muted)]">
            <PaperclipIcon />
            <div class="min-w-0">
              <div data-testid="file-name" class="truncate text-[13px] font-medium text-[var(--text-primary)]">
                {attachment().name}
              </div>
              <div class="text-[11.5px]">{formatBytes(attachment().plainSize)}</div>
            </div>
          </div>
        }
      >
        {/* Only the picture opens the viewer; the buttons below act on their own. */}
        <div
          class={`relative h-[150px] bg-[var(--bg-hover)] ${state() === "ready" ? "cursor-pointer" : ""}`}
          onClick={() => state() === "ready" && setWanted(true)}
        >
          <Show when={thumb()} fallback={<div class="h-full animate-pulse" />}>
            {(url) => <img src={url()} alt="" draggable={false} class="h-full w-full object-cover" />}
          </Show>
          <div class="absolute inset-x-0 bottom-0 flex gap-1.5 bg-black/55 px-2 py-1 text-[11.5px] text-white">
            <span class="truncate">{attachment().name}</span>
            <span class="opacity-80">{formatBytes(attachment().plainSize)}</span>
          </div>
        </div>
      </Show>
      <Show when={moving()}>
        <div class="mx-3 mb-2 h-1 rounded-full bg-[var(--bg-hover)]">
          <div data-testid="file-progress" class="h-full rounded-full bg-[var(--accent)]" style={{ width: `${percent()}%` }} />
        </div>
      </Show>
      <div class="flex gap-2 px-3 py-2 text-[11.5px]">
        <span
          data-testid="file-status"
          class={`flex-1 truncate ${state() === "failed" ? "text-[var(--danger)]" : "text-[var(--text-muted)]"}`}
        >
          {status()}
        </span>
        <Show when={state() === "ready"}>
          <button type="button" data-testid="file-save" class={LINK} onClick={() => props.onSave(props.item)}>
            {t("contextMenu.saveMedia")}
          </button>
        </Show>
        <Show when={retryable()}>
          <button type="button" data-testid="file-retry" class={LINK} onClick={() => props.onRetry?.(props.item)}>
            {t("chats.retry")}
          </button>
        </Show>
      </div>
    </div>
  );
}
