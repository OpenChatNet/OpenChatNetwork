import { Show, onCleanup, onMount } from "solid-js";
import { t } from "../i18n";

/**
 * A picture at full size over everything (V1.3 spec §3.1). Clicking the
 * dark backdrop, Esc or the close button leaves it; the buttons sit above
 * the backdrop and never close it by bubbling. `error` is a refused save
 * panel's reason: the viewer covers the composer, so it is said in here.
 */
export default function ImageViewer(props: { url: string; error?: string | null; onClose: () => void; onSave: () => void }) {
  onMount(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") props.onClose();
    };
    window.addEventListener("keydown", onKey);
    onCleanup(() => window.removeEventListener("keydown", onKey));
  });

  return (
    <div
      data-testid="image-viewer"
      class="fixed inset-0 z-[110] flex flex-col items-center justify-center gap-4 bg-black/80 p-6"
      onClick={props.onClose}
    >
      <img
        src={props.url}
        alt=""
        class="max-h-[85vh] max-w-[85vw] rounded-lg shadow-2xl"
        onClick={(e) => e.stopPropagation()}
      />
      <Show when={props.error}>
        {(line) => (
          <div
            data-testid="viewer-error"
            class="max-w-[85vw] rounded-lg bg-black/50 px-3.5 py-1.5 text-[12.5px] text-[var(--danger)]"
          >
            {line()}
          </div>
        )}
      </Show>
      <div class="flex gap-2" onClick={(e) => e.stopPropagation()}>
        <button
          type="button"
          data-testid="viewer-save"
          onClick={() => props.onSave()}
          class="cursor-pointer rounded-lg bg-[var(--bg-surface)] px-3.5 py-1.5 text-[12.5px] font-medium text-[var(--text-primary)] hover:bg-[var(--bg-hover)]"
        >
          {t("viewer.saveAs")}
        </button>
        <button
          type="button"
          data-testid="viewer-close"
          onClick={() => props.onClose()}
          class="cursor-pointer rounded-lg bg-white/15 px-3.5 py-1.5 text-[12.5px] font-medium text-white hover:bg-white/25"
        >
          {t("viewer.close")}
        </button>
      </div>
    </div>
  );
}
