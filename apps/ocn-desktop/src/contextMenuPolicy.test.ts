// @vitest-environment jsdom
// The policy reads the DOM (the event target's ancestors, the selection),
// so it runs under jsdom; the judgement itself is a pure function.
import { afterEach, describe, expect, it } from "vitest";
import { contextMenuFacts, installContextMenuPolicy, systemMenuWins } from "./contextMenuPolicy";

const plain = { shiftKey: false, inEditable: false, hasSelection: false };

/** A bubbling, cancelable right-click on `target`; answers the event so `defaultPrevented` can be read. */
function fire(target: EventTarget, init: MouseEventInit = {}): MouseEvent {
  const e = new MouseEvent("contextmenu", { bubbles: true, cancelable: true, ...init });
  target.dispatchEvent(e);
  return e;
}

describe("systemMenuWins", () => {
  it("lets the system menu through for a selection, an editable, or Shift in development", () => {
    expect(systemMenuWins(plain, false)).toBe(false);
    expect(systemMenuWins({ ...plain, hasSelection: true }, false)).toBe(true);
    expect(systemMenuWins({ ...plain, inEditable: true }, false)).toBe(true);
    expect(systemMenuWins({ ...plain, shiftKey: true }, true)).toBe(true);
    expect(systemMenuWins({ ...plain, shiftKey: true }, false)).toBe(false);
  });
});

describe("contextMenuFacts", () => {
  afterEach(() => document.body.replaceChildren());

  it("sees an editable ancestor, a contenteditable, and a selection; Shift alone is not enough", () => {
    const wrap = document.createElement("div");
    const input = document.createElement("input");
    wrap.append(input);
    document.body.append(wrap);
    expect(contextMenuFacts(fire(input)).inEditable).toBe(true);

    const editor = document.createElement("div");
    editor.setAttribute("contenteditable", "true");
    document.body.append(editor);
    expect(contextMenuFacts(fire(editor)).inEditable).toBe(true);

    const blank = document.createElement("p");
    document.body.append(blank);
    expect(contextMenuFacts(fire(blank))).toEqual(plain);

    blank.textContent = "drag over me";
    const range = document.createRange();
    range.selectNodeContents(blank);
    const selection = window.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);
    expect(contextMenuFacts(fire(blank)).hasSelection).toBe(true);
    selection.removeAllRanges();
    expect(contextMenuFacts(fire(blank)).hasSelection).toBe(false);

    expect(contextMenuFacts(fire(blank, { shiftKey: true })).shiftKey).toBe(true);
  });
});

describe("installContextMenuPolicy", () => {
  afterEach(() => document.body.replaceChildren());

  it("blocks everywhere except where the system menu wins, and uninstalls", () => {
    const blank = document.createElement("p");
    const input = document.createElement("input");
    document.body.append(blank, input);

    const uninstall = installContextMenuPolicy(true);
    expect(fire(blank).defaultPrevented).toBe(true);
    expect(fire(input).defaultPrevented).toBe(false);
    expect(fire(blank, { shiftKey: true }).defaultPrevented).toBe(false);

    uninstall();
    // uninstalled: the system menu again
    expect(fire(blank).defaultPrevented).toBe(false);
  });

  it("is strict in production: Shift is blocked like the rest", () => {
    const blank = document.createElement("p");
    document.body.append(blank);
    const uninstall = installContextMenuPolicy(false);
    expect(fire(blank, { shiftKey: true }).defaultPrevented).toBe(true);
    uninstall();
  });
});
