// @vitest-environment jsdom
// The policy reads the DOM (the event target's ancestors, the selection),
// so it runs under jsdom; the judgement itself is a pure function.
import { afterEach, describe, expect, it } from "vitest";
import { contextMenuDecision, contextMenuFacts, installContextMenuPolicy } from "./contextMenuPolicy";

const plain = { shiftKey: false, inEditable: false, hasSelection: false };

/** A bubbling, cancelable right-click on `target`; answers the event so `defaultPrevented` can be read. */
function fire(target: EventTarget, init: MouseEventInit = {}): MouseEvent {
  const e = new MouseEvent("contextmenu", { bubbles: true, cancelable: true, ...init });
  target.dispatchEvent(e);
  return e;
}

/** Selects `el`'s text; answers a function that clears it. */
function select(el: Node): () => void {
  const range = document.createRange();
  range.selectNodeContents(el);
  const selection = window.getSelection()!;
  selection.removeAllRanges();
  selection.addRange(range);
  return () => selection.removeAllRanges();
}

describe("contextMenuDecision", () => {
  it("keeps the system menu for an editable or Shift in development, and answers a selection with the Copy menu", () => {
    expect(contextMenuDecision(plain, false)).toBe("mute");
    expect(contextMenuDecision({ ...plain, hasSelection: true }, false)).toBe("copy");
    expect(contextMenuDecision({ ...plain, inEditable: true }, false)).toBe("system");
    expect(contextMenuDecision({ ...plain, shiftKey: true }, true)).toBe("system");
    expect(contextMenuDecision({ ...plain, shiftKey: true }, false)).toBe("mute");
    // An input's own menu has Copy too, and Cut and Paste: it wins over the selection.
    expect(contextMenuDecision({ ...plain, inEditable: true, hasSelection: true }, false)).toBe("system");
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
    const clear = select(blank);
    expect(contextMenuFacts(fire(blank)).hasSelection).toBe(true);
    clear();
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

  it("with text selected: no system menu, and the Copy menu is asked for at the pointer with the text", () => {
    const blank = document.createElement("p");
    blank.textContent = "drag over me";
    document.body.append(blank);
    const clear = select(blank);
    const asked: unknown[] = [];

    const uninstall = installContextMenuPolicy(false, (request) => asked.push(request));
    expect(fire(blank, { clientX: 40, clientY: 90 }).defaultPrevented).toBe(true);
    expect(asked).toEqual([{ x: 40, y: 90, text: "drag over me" }]);

    // The input's own menu: nothing asked.
    const input = document.createElement("input");
    document.body.append(input);
    fire(input);
    expect(asked).toHaveLength(1);

    clear();
    uninstall();
  });

  it("is strict in production: Shift is blocked like the rest", () => {
    const blank = document.createElement("p");
    document.body.append(blank);
    const uninstall = installContextMenuPolicy(false);
    expect(fire(blank, { shiftKey: true }).defaultPrevented).toBe(true);
    uninstall();
  });
});
