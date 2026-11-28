// The crop preview of a picked avatar picture (acceptance 2026-11-28).
// The picture shows in a round window the way the avatar will; a drag
// moves it, the wheel or the slider zooms it. No rotation.
import { Show, createSignal, onCleanup, onMount } from "solid-js";
import { ZOOM_MAX, ZOOM_MIN, initialCrop, panned, zoomed, type Crop } from "../avatarCrop";
import { t } from "../i18n";

export const PREVIEW_SIZE = 240;
/** A wheel notch of 100px zooms by 1.22; a touch pad sends many small notches. */
const WHEEL_SENSITIVITY = 500;

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)]";
const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)]";

/** A picked file, as the preview needs it: the picture itself as an object URL and its pixel size. */
export interface CropSource {
  file: Blob;
  url: string;
  width: number;
  height: number;
}

export default function AvatarCropModal(props: {
  source: CropSource | null;
  onCancel: () => void;
  onUse: (crop: Crop) => void;
}) {
  return (
    <Show when={props.source}>
      {(source) => <CropDialog source={source()} onCancel={props.onCancel} onUse={props.onUse} />}
    </Show>
  );
}

/** One per picked picture: the crop starts over every time the dialog opens. */
function CropDialog(props: { source: CropSource; onCancel: () => void; onUse: (crop: Crop) => void }) {
  const [crop, setCrop] = createSignal(initialCrop());
  let preview: HTMLDivElement | undefined;

  /** A pan in preview pixels, to a tenth: whole numbers stay whole in the style. */
  const px = (share: number) => `${Math.round(share * PREVIEW_SIZE * 10) / 10}px`;
  const setZoom = (zoom: number) =>
    setCrop((c) => zoomed(props.source, c, Math.round(zoom * 100) / 100));

  onMount(() => {
    // Bound by hand: a passive listener (what Solid's `onWheel` adds)
    // cannot keep the page under the dialog from scrolling.
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      setZoom(crop().zoom * Math.exp(-e.deltaY / WHEEL_SENSITIVITY));
    };
    preview?.addEventListener("wheel", onWheel, { passive: false });
    onCleanup(() => preview?.removeEventListener("wheel", onWheel));
  });

  const startDrag = (e: PointerEvent) => {
    e.preventDefault();
    const startX = e.clientX;
    const startY = e.clientY;
    const from = crop();
    document.body.style.cursor = "grabbing";
    document.body.style.userSelect = "none";
    const onMove = (ev: PointerEvent) =>
      setCrop(
        panned(props.source, from, (ev.clientX - startX) / PREVIEW_SIZE, (ev.clientY - startY) / PREVIEW_SIZE),
      );
    const onUp = () => {
      document.body.style.cursor = "";
      document.body.style.userSelect = "";
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
    };
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
  };

  return (
    <div
      class="fixed inset-0 z-[100] flex items-center justify-center bg-black/60 backdrop-blur-sm"
      onClick={(e) => {
        if (e.target === e.currentTarget) props.onCancel();
      }}
    >
      <div
        data-testid="avatar-crop"
        class="w-[360px] max-w-[92vw] rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-panel)] p-6 shadow-2xl"
      >
        <div class="mb-4 flex items-center justify-between">
          <h3 data-testid="avatar-crop-title" class="text-base font-semibold text-[var(--text-primary)]">
            {t("me.avatar.crop.title")}
          </h3>
          <button
            type="button"
            aria-label={t("me.avatar.crop.cancel")}
            data-testid="avatar-crop-close"
            onClick={() => props.onCancel()}
            class="flex h-7 w-7 cursor-pointer items-center justify-center rounded-lg text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
          >
            ✕
          </button>
        </div>
        <div
          data-testid="avatar-crop-frame"
          class="mx-auto h-[240px] w-[240px] overflow-hidden rounded-full border border-[var(--border-strong)] bg-[var(--bg-surface)]"
        >
          {/* The picture fills the window as `cover` does: its centre on the window's, its shorter side across. */}
          <div
            ref={preview}
            data-testid="avatar-crop-preview"
            class="h-full w-full cursor-grab touch-none select-none bg-cover bg-center"
            style={{
              "background-image": `url("${props.source.url}")`,
              transform: `translate(${px(crop().x)}, ${px(crop().y)}) scale(${crop().zoom})`,
            }}
            onPointerDown={startDrag}
          />
        </div>
        <div class="mt-5 flex items-center gap-3">
          <span class="text-[12px] text-[var(--text-secondary)]">{t("me.avatar.crop.zoom")}</span>
          <input
            type="range"
            data-testid="avatar-crop-zoom"
            aria-label={t("me.avatar.crop.zoom")}
            min={ZOOM_MIN}
            max={ZOOM_MAX}
            step="0.01"
            value={crop().zoom}
            onInput={(e) => setZoom(Number(e.currentTarget.value))}
            class="flex-1 accent-[var(--accent)]"
          />
        </div>
        <div class="mt-5 flex justify-end gap-2.5">
          <button type="button" data-testid="avatar-crop-cancel" onClick={() => props.onCancel()} class={QUIET_BTN}>
            {t("me.avatar.crop.cancel")}
          </button>
          <button type="button" data-testid="avatar-crop-use" onClick={() => props.onUse(crop())} class={PRIMARY_BTN}>
            {t("me.avatar.crop.use")}
          </button>
        </div>
      </div>
    </div>
  );
}
