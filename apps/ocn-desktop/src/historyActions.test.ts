// @vitest-environment jsdom
// Component test: what the confirm says, which command goes with which
// arguments, and what the page looks like afterwards.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ChatStorageDto, ConversationDto } from "./bindings";
import { t } from "./i18n";
import { buttonNamed, CONVERSATION, flush, flushUntil, GROUP, installDomStubs, mountApp, titledButton, type CommandTable } from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const conversation = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...CONVERSATION, ...over });
/** The row is rendered: the boolean form of `buttonNamed`, for `flushUntil`. */
const rowShown = (root: HTMLElement, text = "Peer") =>
  [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes(text));
const storage = (messages: number, bytes: number, dbBytes: number | null = 38_100_000): ChatStorageDto => ({
  entries: [{ groupId: GROUP, messages, bytes }],
  chatBytes: bytes,
  dbBytes,
});
const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;
const dialog = (root: HTMLElement) => byId(root, "confirm-dialog");
const item = (id: string) => byId(document.body, `context-menu-${id}`);
const rightClick = (el: Element) =>
  el.dispatchEvent(new MouseEvent("contextmenu", { bubbles: true, cancelable: true }));
const ask = async (root: HTMLElement, entry: "clear" | "delete") => {
  rightClick(buttonNamed(root, "Peer"));
  await flush();
  item(entry)!.click();
  await flush();
};

/** Mount, then open the one conversation. */
async function openChat(commands: CommandTable) {
  const app = await mountApp(commands);
  await flushUntil(() => rowShown(app.root));
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app;
}

describe("clear from a row", () => {
  it("Cancel sends nothing; confirm clears and reads the open timeline again", async () => {
    const calls: unknown[] = [];
    let timelines = 0;
    const { root } = await openChat({
      chat_storage: () => storage(12, 4_200_000),
      timeline: () => {
        timelines += 1;
        return [];
      },
      clear_history: (args) => {
        calls.push(args);
        return { conversations: 1, messages: 12, bytes: 4_200_000 };
      },
    });

    await ask(root, "clear");
    expect(dialog(root)?.textContent).toContain(t("history.clear.title"));
    expect(dialog(root)?.textContent).toContain(t("history.clear.body", { name: "Peer", count: 12, size: "4 MB" }));

    byId(root, "confirm-cancel")!.click();
    await flush();
    expect(calls).toEqual([]);
    expect(dialog(root)).toBeNull();

    await ask(root, "clear");
    const before = timelines;
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => dialog(root) === null);
    await flush();

    expect(calls).toEqual([{ groupIds: [GROUP] }]);
    // The open timeline is read again.
    expect(timelines).toBeGreaterThan(before);
  });

  it("with no history: the confirm says so and is disabled", async () => {
    const { root } = await openChat({ chat_storage: () => storage(0, 0) });
    await ask(root, "clear");
    expect(dialog(root)?.textContent).toContain(t("history.clear.empty", { name: "Peer" }));
    expect((byId(root, "confirm-ok") as HTMLButtonElement).disabled).toBe(true);
  });
});

describe("delete from a row", () => {
  it("an open conversation goes: the page shows the empty state and the row is gone", async () => {
    let deleted = false;
    const calls: unknown[] = [];
    const { root } = await openChat({
      conversations: () => (deleted ? [] : [conversation()]),
      chat_storage: () => storage(3, 2_000),
      delete_conversations: (args) => {
        calls.push(args);
        deleted = true;
        return { conversations: 1, messages: 3, bytes: 2_000 };
      },
    });
    expect(root.textContent).not.toContain(t("chats.emptyHint"));

    await ask(root, "delete");
    expect(dialog(root)?.textContent).toContain(t("history.delete.body", { name: "Peer", count: 3, size: "2 KB" }));
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => dialog(root) === null);
    await flush();

    expect(calls).toEqual([{ groupIds: [GROUP] }]);
    expect(root.textContent).toContain(t("chats.emptyHint"));
    expect([...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"))).toBe(false);
  });

  it("a conversation that is not open takes its unread count with it", async () => {
    let deleted = false;
    const { root, emit } = await mountApp({
      conversations: () => (deleted ? [] : [conversation()]),
      chat_storage: () => storage(0, 0),
      delete_conversations: () => {
        deleted = true;
        return { conversations: 1, messages: 0, bytes: 0 };
      },
    });
    await flushUntil(() => rowShown(root));
    emit("chat://event", { type: "message_new", groupId: GROUP, localSeq: 1, inbound: true });
    await flush();
    const chatsNav = () => titledButton(root, t("nav.chats"));
    expect(chatsNav().querySelector("span")).not.toBeNull();

    await ask(root, "delete");
    expect(dialog(root)?.textContent).toContain(t("history.delete.bodyEmpty", { name: "Peer" }));
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => dialog(root) === null);
    await flush();

    expect(chatsNav().querySelector("span")).toBeNull();
  });
});

describe("failures and the way back", () => {
  it("a failed action stays in the dialog with one friendly line; the raw message stays in the console", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat({
      chat_storage: () => storage(3, 2_000),
      delete_conversations: () => {
        throw { code: "store", message: "sqlite error: disk I/O error" };
      },
    });
    await ask(root, "delete");
    byId(root, "confirm-ok")!.click();
    await flush();

    expect(dialog(root)).not.toBeNull();
    expect(dialog(root)?.textContent).toContain(t("history.failed"));
    expect(root.textContent).not.toContain("disk I/O");
    expect(warn.mock.calls.some((c) => String(c[0]).includes("code=store"))).toBe(true);
  });

  it("Send a Message on a conversation that is off the chats list puts it back first", async () => {
    const calls: unknown[] = [];
    let shown = false;
    const { root } = await mountApp({
      conversations: () => [conversation({ hidden: !shown })],
      show_conversation: (args) => {
        calls.push(args);
        shown = true;
      },
    });
    await flush();
    titledButton(root, t("nav.contacts")).click();
    await flushUntil(() => rowShown(root));
    buttonNamed(root, "Peer").click();
    await flushUntil(() => rowShown(root, t("contacts.sendMessage")));
    buttonNamed(root, t("contacts.sendMessage")).click();
    await flushUntil(() => shown);
    await flush();

    expect(calls).toEqual([{ groupId: GROUP }]);
    // Back on the chats page, and listed there again.
    expect(root.textContent).not.toContain(t("contacts.sendMessage"));
    expect(buttonNamed(root, "Peer")).toBeTruthy();
  });
});
