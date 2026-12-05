import { onCleanup } from "solid-js";
import { t } from "../i18n";
import type { CompressedImage } from "../media";

/**
 * A pasted picture waiting above the composer (V1.3 spec §3.1). The bar
 * only shows the picture and offers a way out: Enter sends and Esc drops
 * are the composer's keys (pages/Chats.tsx). The thumbnail's url belongs
 * to this bar alone and is revoked when the bar goes.
 */
export default function PastePreview(props: {
  picture: CompressedImage;
  onSend: () => void;
  onCancel: () => void;
}) {
  const url = URL.createObjectURL(new Blob([new Uint8Array(props.picture.bytes)], { type: props.picture.mime }));
  onCleanup(() => URL.revokeObjectURL(url));
  return (
    <div
      data-testid="paste-preview"
      class="mb-2 flex items-center gap-3 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2"
    >
      <img src={url} alt="" class="h-12 w-12 rounded-lg object-cover" />
      <div class="flex-1 text-[12px] leading-relaxed text-[var(--text-muted)]">{t("paste.hint")}</div>
      <button
        type="button"
        data-testid="paste-cancel"
        onClick={props.onCancel}
        class="flex-shrink-0 cursor-pointer rounded-lg px-3 py-1.5 text-[12px] font-medium text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
      >
        {t("paste.cancel")}
      </button>
    </div>
  );
}
