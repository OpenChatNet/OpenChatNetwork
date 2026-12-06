import { Show } from "solid-js";
import type { TimelineItemDto } from "../bindings";
import { t } from "../i18n";
import { useMediaGone, useMediaUrl, useSeen } from "../mediaUrls";

/**
 * A picture or a sticker in the timeline (V1.3 spec §3.1, §3.2). The bytes
 * are asked for once the row is in view, and their url belongs to the
 * cache, not to this component: the timeline rebuilds its rows on every
 * refresh. An optimistic row (a negative sequence number) shows the
 * placeholder and asks for nothing.
 */
export default function ImageMessage(props: {
  item: TimelineItemDto;
  /** A picture was clicked: the page opens the viewer. A sticker never opens one. */
  onOpen: (url: string, item: TimelineItemDto) => void;
  onContextMenu: (e: MouseEvent, item: TimelineItemDto) => void;
}) {
  let frame: HTMLDivElement | undefined;
  const seen = useSeen(() => frame);
  const enabled = () => seen() && props.item.localSeq > 0;
  const url = useMediaUrl(() => props.item.localSeq, () => props.item.media?.mime ?? "", enabled);
  const gone = useMediaGone(() => props.item.localSeq, enabled);
  // A sticker is shown at its own size, never enlarged (spec §3.2).
  const sticker = () => props.item.media?.kind === "sticker";

  return (
    <div
      ref={frame}
      data-testid={sticker() ? "media-sticker" : "media-image"}
      class={`block max-w-[300px] overflow-hidden rounded-[14px] ${sticker() ? "" : "cursor-pointer"}`}
      onClick={() => {
        const made = url();
        if (made !== null && !sticker() && !gone()) props.onOpen(made, props.item);
      }}
      onContextMenu={(e) => props.onContextMenu(e, props.item)}
    >
      <Show
        when={url()}
        fallback={
          <div
            class={`flex h-[120px] w-[200px] items-center justify-center bg-[var(--bg-hover)] text-[12px] text-[var(--text-muted)] ${
              gone() ? "" : "animate-pulse"
            }`}
          >
            {gone() ? t("media.placeholder.gone") : ""}
          </div>
        }
      >
        {(made) => (
          <img
            src={made()}
            alt=""
            draggable={false}
            class={sticker() ? "max-h-[128px] max-w-[128px]" : "max-h-[300px] max-w-[300px]"}
          />
        )}
      </Show>
    </div>
  );
}
