import { For, onCleanup, onMount } from "solid-js";

export interface MenuEntry {
  /** The test id suffix: `context-menu-${id}`. */
  id: string;
  label: string;
  onSelect: () => void;
}

/** Where the pointer was when the menu opened. */
export interface MenuState {
  x: number;
  y: number;
}

// What a two-entry menu measures; jsdom has no layout, so the clamp is arithmetic.
const WIDTH = 180;
const HEIGHT = 96;
const MARGIN = 8;

/** The menu's top-left corner: at the pointer, pulled back inside the window when it would hang over an edge. */
export function menuPosition(
  state: MenuState,
  width: number = window.innerWidth,
  height: number = window.innerHeight,
): { left: number; top: number } {
  return {
    left: Math.max(MARGIN, Math.min(state.x, width - WIDTH - MARGIN)),
    top: Math.max(MARGIN, Math.min(state.y, height - HEIGHT - MARGIN)),
  };
}

/** The state for a menu opened from a button rather than the pointer (the contact card's ···): below it, right edges aligned. */
export function anchoredMenu(anchor: { right: number; bottom: number }): MenuState {
  return { x: anchor.right - WIDTH, y: anchor.bottom + 6 };
}

/**
 * A right-click menu (spec 2026-11-28 §3.5): at the pointer, inside the
 * window. Rendered inline, like Modal, with `position: fixed`. Closes on a
 * pointerdown elsewhere, on Escape, and when the window loses focus.
 */
export default function ContextMenu(props: {
  state: MenuState;
  entries: MenuEntry[];
  onClose: () => void;
}) {
  let ref: HTMLDivElement | undefined;
  const pos = () => menuPosition(props.state);
  onMount(() => {
    const onDown = (e: Event) => {
      if (e.target instanceof Node && ref?.contains(e.target)) return;
      props.onClose();
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") props.onClose();
    };
    const onBlur = () => props.onClose();
    document.addEventListener("pointerdown", onDown);
    document.addEventListener("keydown", onKey);
    window.addEventListener("blur", onBlur);
    onCleanup(() => {
      document.removeEventListener("pointerdown", onDown);
      document.removeEventListener("keydown", onKey);
      window.removeEventListener("blur", onBlur);
    });
  });
  return (
    <div
      ref={ref}
      role="menu"
      data-testid="context-menu"
      class="fixed z-[120] flex min-w-[180px] flex-col rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-panel)] p-1 shadow-xl"
      style={{ left: `${pos().left}px`, top: `${pos().top}px` }}
    >
      <For each={props.entries}>
        {(entry) => (
          <button
            type="button"
            role="menuitem"
            data-testid={`context-menu-${entry.id}`}
            class="cursor-pointer rounded-lg px-3 py-2 text-left text-[13px] text-[var(--text-primary)] hover:bg-[var(--bg-hover)]"
            onClick={() => {
              props.onClose();
              entry.onSelect();
            }}
          >
            {entry.label}
          </button>
        )}
      </For>
    </div>
  );
}
