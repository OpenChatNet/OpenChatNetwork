// The right-click policy (spec 2026-11-28 §3.5): the app has its own menus,
// so the webview's is muted everywhere except where the user needs the
// system one — a text field or a text selection. In development Shift +
// right-click reaches the system menu anywhere (inspect element).

/** What the policy needs to know about one right-click. */
export interface ContextMenuFacts {
  shiftKey: boolean;
  /** The event target sits inside an input, a textarea or a contenteditable. */
  inEditable: boolean;
  /** Some text is selected anywhere on the page. */
  hasSelection: boolean;
}

/** True when the system context menu stays. Judged in this order, the first hit wins. */
export function systemMenuWins(facts: ContextMenuFacts, dev: boolean): boolean {
  return facts.hasSelection || facts.inEditable || (dev && facts.shiftKey);
}

const EDITABLE = "input, textarea, [contenteditable]";

export function contextMenuFacts(e: MouseEvent): ContextMenuFacts {
  const target = e.target instanceof Element ? e.target : null;
  return {
    shiftKey: e.shiftKey,
    inEditable: target !== null && target.closest(EDITABLE) !== null,
    hasSelection: (window.getSelection()?.toString() ?? "").trim() !== "",
  };
}

/**
 * Mute the system menu wherever `systemMenuWins` says it loses: one
 * `contextmenu` listener on the document. Answers the uninstall.
 */
export function installContextMenuPolicy(dev: boolean = import.meta.env.DEV): () => void {
  const handler = (e: MouseEvent) => {
    if (!systemMenuWins(contextMenuFacts(e), dev)) e.preventDefault();
  };
  document.addEventListener("contextmenu", handler);
  return () => document.removeEventListener("contextmenu", handler);
}
