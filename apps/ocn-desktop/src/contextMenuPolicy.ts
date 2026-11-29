// The right-click policy (spec 2026-11-28 §3.5, erratum 2026-11-29): the
// app has its own menus, so the webview's is muted everywhere except in a
// text field, where the system one has Cut and Paste as well. With text
// selected on the page the app's own menu opens with one entry, Copy. In
// development Shift + right-click reaches the system menu anywhere
// (inspect element).

/** What the policy needs to know about one right-click. */
export interface ContextMenuFacts {
  shiftKey: boolean;
  /** The event target sits inside an input, a textarea or a contenteditable. */
  inEditable: boolean;
  /** Some text is selected anywhere on the page. */
  hasSelection: boolean;
}

/**
 * - `system`: the webview's menu stays.
 * - `copy`: muted, and the Copy menu opens for the selection.
 * - `mute`: muted, nothing opens.
 */
export type ContextMenuDecision = "system" | "copy" | "mute";

/** What happens on a right-click. Judged in this order, the first hit wins. */
export function contextMenuDecision(facts: ContextMenuFacts, dev: boolean): ContextMenuDecision {
  if (dev && facts.shiftKey) return "system";
  if (facts.inEditable) return "system";
  if (facts.hasSelection) return "copy";
  return "mute";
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

/** A Copy menu to open: where the pointer was, and what is selected. */
export interface CopyMenuRequest {
  x: number;
  y: number;
  text: string;
}

/**
 * Carry out the policy on every right-click: one `contextmenu` listener
 * on the document. `onCopy` is asked to open the Copy menu when the
 * decision is `copy`. Answers the uninstall.
 */
export function installContextMenuPolicy(
  dev: boolean = import.meta.env.DEV,
  onCopy: (request: CopyMenuRequest) => void = () => {},
): () => void {
  const handler = (e: MouseEvent) => {
    const decision = contextMenuDecision(contextMenuFacts(e), dev);
    if (decision === "system") return;
    e.preventDefault();
    if (decision === "copy") {
      onCopy({ x: e.clientX, y: e.clientY, text: window.getSelection()?.toString() ?? "" });
    }
  };
  document.addEventListener("contextmenu", handler);
  return () => document.removeEventListener("contextmenu", handler);
}
