import { createSignal, For, onCleanup, onMount, Show } from "solid-js";
import { cmd, errorCode, errorMessage, type StickerInfoDto } from "../bindings";
import { contextMenuDecision, contextMenuFacts } from "../contextMenuPolicy";
import { t } from "../i18n";
import { mediaErrorCopy } from "../mapping";
import { useSeen, useStickerUrl } from "../mediaUrls";
import ConfirmDialog from "./ConfirmDialog";
import ContextMenu from "./ContextMenu";

/** The quick row of the default tab: 24 emoji, in this order. */
const QUICK_EMOJIS = [
  "😀", "😂", "🥰", "😎", "🤔", "😅", "🙏", "👍",
  "👏", "🎉", "🔥", "❤️", "✨", "🤝", "👌", "🚀",
  "😊", "😢", "😮", "🤩", "💯", "✅", "☕", "🌙",
];

const TILE =
  "flex h-9 w-9 cursor-pointer items-center justify-center rounded-lg text-lg transition hover:bg-[var(--bg-hover)]";

/**
 * A sticker of the library, asked for once it is in view (V1.3 spec §3.2).
 * Its url belongs to the shared cache: the panel may be closed and opened
 * again while the timeline shows the same sticker.
 */
function StickerTile(props: { sticker: StickerInfoDto; onSend: () => void; onMenu: (e: MouseEvent) => void }) {
  let ref: HTMLButtonElement | undefined;
  const seen = useSeen(() => ref);
  const url = useStickerUrl(() => props.sticker.stickerId, () => props.sticker.mime, seen);
  return (
    <button
      ref={ref}
      type="button"
      data-testid="sticker-tile"
      onClick={props.onSend}
      onContextMenu={props.onMenu}
      class={TILE}
    >
      <Show when={url()} fallback={<div class="h-6 w-6 animate-pulse rounded bg-[var(--bg-hover)]" />}>
        {(made) => <img src={made()} alt="" draggable={false} class="max-h-8 max-w-8" />}
      </Show>
    </button>
  );
}

/**
 * What the emoji button opens (V1.3 spec §3.2): "default" holds the quick
 * emoji and feeds the draft; "custom" holds the user's own stickers and
 * sends one as a message. A right-click on a custom sticker offers Remove,
 * which asks first: a removed sticker cannot be brought back.
 */
export default function StickerPanel(props: {
  /** An emoji of the default tab goes into the draft. */
  onPick: (emoji: string) => void;
  /** A custom sticker goes out as a message of its own. */
  onSendSticker: (sticker: StickerInfoDto) => void;
  /** A pointerdown anywhere outside the panel closes it. */
  onClose: () => void;
  /** Clicks inside this element (the button that opens the panel) are not "outside". */
  ignore?: () => HTMLElement | undefined;
}) {
  let ref: HTMLDivElement | undefined;
  // The menu and the dialog the panel opens render inside `ref`, so using
  // them does not close it.
  onMount(() => {
    const onDown = (e: Event) => {
      if (!(e.target instanceof Node)) return;
      if (ref?.contains(e.target) || props.ignore?.()?.contains(e.target)) return;
      props.onClose();
    };
    document.addEventListener("pointerdown", onDown);
    onCleanup(() => document.removeEventListener("pointerdown", onDown));
  });
  const [tab, setTab] = createSignal<"default" | "custom">("default");
  const [stickers, setStickers] = createSignal<StickerInfoDto[]>([]);
  const [loadError, setLoadError] = createSignal("");
  const [menu, setMenu] = createSignal<{ x: number; y: number; sticker: StickerInfoDto } | null>(null);
  const [removing, setRemoving] = createSignal<StickerInfoDto | null>(null);
  const [removeError, setRemoveError] = createSignal("");
  const [pending, setPending] = createSignal(false);

  // The library is read when the panel opens; an answer that lands after it
  // closed writes nothing.
  onMount(() => {
    let disposed = false;
    cmd.stickerList()
      .then((list) => {
        if (!disposed) setStickers(list);
      })
      .catch((e) => {
        if (disposed) return;
        console.warn("stickers: list failed", e);
        setLoadError(mediaErrorCopy(errorCode(e), errorMessage(e)));
      });
    onCleanup(() => {
      disposed = true;
    });
  });

  const openMenu = (sticker: StickerInfoDto) => (e: MouseEvent) => {
    // The context-menu policy (spec 2026-11-28 §3.5): only a plain right-click opens the app's own menu.
    if (contextMenuDecision(contextMenuFacts(e), import.meta.env.DEV) !== "mute") return;
    e.preventDefault();
    setRemoveError("");
    setMenu({ x: e.clientX, y: e.clientY, sticker });
  };

  const remove = async (sticker: StickerInfoDto) => {
    setRemoveError("");
    setPending(true);
    try {
      await cmd.stickerRemove(sticker.stickerId);
    } catch (e) {
      console.warn("stickers: remove failed", e);
      setRemoveError(mediaErrorCopy(errorCode(e), errorMessage(e)));
      setPending(false);
      return;
    }
    setPending(false);
    setStickers((list) => list.filter((s) => s.stickerId !== sticker.stickerId));
    setRemoving(null);
  };

  const tabClass = (name: "default" | "custom") =>
    `cursor-pointer rounded-lg px-3 py-1 text-[12.5px] font-medium transition ${
      tab() === name
        ? "bg-[var(--accent-soft)] text-[var(--accent)]"
        : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
    }`;

  return (
    <div
      ref={ref}
      data-testid="sticker-panel"
      class="absolute bottom-full left-0 mb-2 z-20 w-[304px] rounded-xl border border-[var(--border-strong)] bg-[var(--bg-panel)] p-2.5 shadow-xl"
    >
      <div class="mb-2 flex gap-1 border-b border-[var(--border)] pb-2">
        <For each={["default", "custom"] as const}>
          {(name) => (
            <button type="button" data-testid={`stickers-tab-${name}`} onClick={() => setTab(name)} class={tabClass(name)}>
              {t(`stickers.tab.${name}`)}
            </button>
          )}
        </For>
      </div>
      <Show
        when={tab() === "default"}
        fallback={
          <Show
            when={loadError() === ""}
            fallback={
              <div data-testid="stickers-error" class="px-1 py-3 text-[12px] leading-relaxed text-[var(--danger)]">
                {loadError()}
              </div>
            }
          >
            <Show
              when={stickers().length > 0}
              fallback={
                <div data-testid="stickers-empty" class="px-1 py-3 text-[12px] leading-relaxed text-[var(--text-muted)]">
                  {t("stickers.empty")}
                </div>
              }
            >
              <div class="grid grid-cols-8 gap-1">
                <For each={stickers()}>
                  {(sticker) => (
                    <StickerTile sticker={sticker} onSend={() => props.onSendSticker(sticker)} onMenu={openMenu(sticker)} />
                  )}
                </For>
              </div>
            </Show>
          </Show>
        }
      >
        <div class="grid grid-cols-8 gap-1">
          <For each={QUICK_EMOJIS}>
            {(emoji) => (
              <button
                type="button"
                data-testid="emoji-tile"
                onClick={() => props.onPick(emoji)}
                class="flex h-8 w-8 cursor-pointer items-center justify-center rounded-lg text-lg transition hover:bg-[var(--bg-hover)]"
              >
                {emoji}
              </button>
            )}
          </For>
        </div>
      </Show>
      <Show when={menu()}>
        {(opened) => {
          // Read the target at render time: the menu's own click closes the
          // menu first, and a closed Show's accessor is stale.
          const target = opened().sticker;
          return (
            <ContextMenu
              state={{ x: opened().x, y: opened().y }}
              entries={[
                {
                  id: "remove-sticker",
                  label: t("stickers.remove"),
                  onSelect: () => {
                    setRemoveError("");
                    setRemoving(target);
                    setMenu(null);
                  },
                },
              ]}
              onClose={() => setMenu(null)}
            />
          );
        }}
      </Show>
      <Show when={removing()}>
        {(sticker) => (
          <ConfirmDialog
            title={t("stickers.removeTitle")}
            body={t("stickers.removeBody")}
            confirmLabel={t("stickers.remove")}
            danger
            confirmDisabled={pending()}
            error={removeError()}
            onConfirm={() => void remove(sticker())}
            onCancel={() => {
              setRemoveError("");
              setRemoving(null);
            }}
          />
        )}
      </Show>
    </div>
  );
}
