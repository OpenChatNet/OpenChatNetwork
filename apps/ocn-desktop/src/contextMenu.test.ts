// @vitest-environment jsdom
// Component test: which rows offer a menu and which entries it has, are
// rendering outcomes.
import { describe, expect, it } from "vitest";
import type { ConversationDto } from "./bindings";
import { t } from "./i18n";
import { buttonNamed, CONVERSATION, disposeApps, flush, flushUntil, GROUP, installDomStubs, mountApp, stubClipboard, titledButton } from "./testShell";
import { anchoredMenu, menuPosition } from "./components/ContextMenu";

installDomStubs();

const OTHER = "ef".repeat(32);
const conversation = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...CONVERSATION, ...over });
/** The row is rendered: the boolean form of `buttonNamed`, for `flushUntil`. */
const rowShown = (root: HTMLElement, text = "Peer") =>
  [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes(text));
const item = (id: string) => document.querySelector<HTMLButtonElement>(`[data-testid="context-menu-${id}"]`);
const menu = () => document.querySelector('[data-testid="context-menu"]');
const rightClick = (el: Element) =>
  el.dispatchEvent(new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 40, clientY: 90 }));

describe("a row's right-click menu", () => {
  it("opens at the pointer and stays inside the window", () => {
    expect(menuPosition({ x: 10, y: 20 })).toEqual({ left: 10, top: 20 });
    // Pulled back from the corner.
    expect(menuPosition({ x: 1000, y: 760 })).toEqual({ left: 836, top: 664 });
    expect(menuPosition({ x: 0, y: 0 })).toEqual({ left: 8, top: 8 });
  });

  it("a menu opened from a button hangs below it, right edges aligned", () => {
    expect(anchoredMenu({ right: 400, bottom: 50 })).toEqual({ x: 220, y: 56 });
  });

  it("offers Clear and Delete on an established conversation, nothing on a pending invite", async () => {
    const { root } = await mountApp({
      conversations: () => [conversation(), conversation({ groupId: OTHER, displayName: "Robin", pendingPeer: true })],
    });
    await flushUntil(() => rowShown(root));

    rightClick(buttonNamed(root, "Peer"));
    await flush();
    expect(item("clear")?.textContent).toBe(t("contextMenu.clearHistory"));
    expect(item("delete")?.textContent).toBe(t("contextMenu.deleteConversation"));
    expect(document.querySelectorAll('[role="menuitem"]')).toHaveLength(2);

    // A pointerdown elsewhere closes it.
    document.body.dispatchEvent(new MouseEvent("pointerdown", { bubbles: true }));
    await flush();
    expect(menu()).toBeNull();

    rightClick(buttonNamed(root, "Peer"));
    await flush();
    expect(menu()).not.toBeNull();
    document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    await flush();
    expect(menu()).toBeNull();

    // A pending invite has no history: no custom menu at all.
    rightClick(buttonNamed(root, "Robin"));
    await flush();
    expect(menu()).toBeNull();
  });

  it("on Contacts, a conversation that is off the chats list shows and only offers Clear", async () => {
    const { root } = await mountApp({ conversations: () => [conversation({ hidden: true })] });
    await flush();
    expect([...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"))).toBe(false);

    titledButton(root, t("nav.contacts")).click();
    await flushUntil(() => rowShown(root));

    rightClick(buttonNamed(root, "Peer"));
    await flush();
    expect(item("clear")).not.toBeNull();
    expect(item("delete")).toBeNull();
  });

  it("steps aside when text is selected: one menu, the Copy menu", async () => {
    const { root } = await mountApp();
    await flushUntil(() => rowShown(root));
    const note = document.createElement("p");
    note.textContent = "drag over me";
    document.body.append(note);
    const range = document.createRange();
    range.selectNodeContents(note);
    const selection = window.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);

    const e = new MouseEvent("contextmenu", { bubbles: true, cancelable: true });
    buttonNamed(root, "Peer").dispatchEvent(e);
    await flush();

    expect(e.defaultPrevented).toBe(true);
    expect(item("clear")).toBeNull();
    expect(item("delete")).toBeNull();
    expect(item("copy")?.textContent).toBe(t("contextMenu.copy"));
    expect(document.querySelectorAll('[role="menuitem"]')).toHaveLength(1);
    selection.removeAllRanges();
    note.remove();
  });
});

describe("the Copy menu", () => {
  /** Selects `note`'s text; answers a function that clears it. */
  const select = (el: Node) => {
    const range = document.createRange();
    range.selectNodeContents(el);
    const selection = window.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);
    return () => selection.removeAllRanges();
  };
  const rightClick = (el: EventTarget) =>
    el.dispatchEvent(new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 40, clientY: 90 }));

  it("opens on a right-click anywhere while text is selected, and Copy puts the selection on the clipboard", async () => {
    const { writes } = stubClipboard();
    const { root } = await mountApp();
    await flushUntil(() => rowShown(root));
    const note = document.createElement("p");
    note.textContent = "drag over me";
    document.body.append(note);
    const clear = select(note);

    // On a row: the row's own menu does not open, the Copy menu does.
    rightClick(buttonNamed(root, "Peer"));
    await flush();
    expect(item("clear")).toBeNull();
    expect(item("copy")?.textContent).toBe(t("contextMenu.copy"));
    expect(document.querySelectorAll('[role="menuitem"]')).toHaveLength(1);

    // Elsewhere on the page too.
    document.body.dispatchEvent(new MouseEvent("pointerdown", { bubbles: true }));
    await flush();
    expect(menu()).toBeNull();
    rightClick(document.body);
    await flush();
    expect(item("copy")).not.toBeNull();
    expect(document.querySelectorAll('[role="menuitem"]')).toHaveLength(1);

    item("copy")!.click();
    await flush();
    expect(writes).toEqual(["drag over me"]);
    expect(menu()).toBeNull();

    // Nothing selected: no menu at all, the system one included.
    clear();
    note.remove();
    rightClick(document.body);
    await flush();
    expect(menu()).toBeNull();
  });

  it("leaves an input's own menu alone", async () => {
    await mountApp();
    const note = document.createElement("p");
    note.textContent = "drag over me";
    document.body.append(note);
    const clear = select(note);
    const input = document.createElement("input");
    document.body.append(input);

    const e = new MouseEvent("contextmenu", { bubbles: true, cancelable: true });
    input.dispatchEvent(e);
    await flush();
    expect(e.defaultPrevented).toBe(false);
    expect(menu()).toBeNull();

    clear();
    note.remove();
    input.remove();
  });
});

describe("the global right-click policy", () => {
  const fire = (el: EventTarget, init: MouseEventInit = {}) => {
    const e = new MouseEvent("contextmenu", { bubbles: true, cancelable: true, ...init });
    el.dispatchEvent(e);
    return e.defaultPrevented;
  };
  const note = document.createElement("p");

  it("mutes the system menu on the page, and steps aside for an input and for Shift under DEV", async () => {
    const { root } = await mountApp();
    await flushUntil(() => rowShown(root));
    expect(fire(root)).toBe(true);
    expect(fire(document.body)).toBe(true);

    const input = document.createElement("input");
    document.body.append(input);
    expect(fire(input)).toBe(false);
    input.remove();

    note.textContent = "drag over me";
    document.body.append(note);
    const range = document.createRange();
    range.selectNodeContents(note);
    const selection = window.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);
    expect(fire(root)).toBe(true);
    selection.removeAllRanges();
    note.remove();

    // `import.meta.env.DEV` is true under vitest.
    expect(fire(root, { shiftKey: true })).toBe(false);
  });

  it("is gone once the app unmounts", async () => {
    await mountApp();
    expect(fire(document.body)).toBe(true);
    disposeApps();
    expect(fire(document.body)).toBe(false);
  });
});
