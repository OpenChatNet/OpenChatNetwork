// @vitest-environment jsdom
// Component test: the page, its sections, and the manager's calls.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ChatStorageDto, ConversationDto } from "./bindings";
import { setLocalePref, t } from "./i18n";
import { ACCENT_PRESETS, getAccentId, getThemeMode, setAccentId, setThemeMode } from "./theme";
import { buttonNamed, CONVERSATION, disposeApps, flush, flushUntil, GROUP, installDomStubs, mountApp, titledButton } from "./testShell";

installDomStubs();

const OTHER = "ef".repeat(32);
const conversation = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...CONVERSATION, ...over });
const GRACE = conversation({ groupId: OTHER, displayName: "Grace", peerUserId: "12".repeat(32) });
const ROBIN = conversation({ groupId: "34".repeat(32), displayName: "Robin", pendingPeer: true });
const storage = (entries: ChatStorageDto["entries"], dbBytes: number | null = 38_100_000): ChatStorageDto => ({
  entries,
  chatBytes: entries.reduce((sum, e) => sum + e.bytes, 0),
  dbBytes,
});
const PEER_FIRST = [
  { groupId: GROUP, messages: 1516, bytes: 12_600_000 },
  { groupId: OTHER, messages: 204, bytes: 4_200_000 },
];
const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;
const rows = (root: HTMLElement) => [...root.querySelectorAll('[data-testid="history-row"]')];
/** The chats row is rendered: the boolean form of `buttonNamed`, for `flushUntil`. */
const rowShown = (root: HTMLElement) =>
  [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"));

async function openSettings(commands: Parameters<typeof mountApp>[0] = {}) {
  const app = await mountApp(commands);
  await flushUntil(() => rowShown(app.root));
  titledButton(app.root, t("nav.settings")).click();
  await flush();
  return app;
}

/** Settings page, then the manager. */
async function openManager(commands: Parameters<typeof mountApp>[0] = {}) {
  const app = await openSettings(commands);
  byId(app.root, "settings-manage")!.click();
  // The summary line exists before the shell's answer lands: wait for the text.
  await flushUntil(() => (byId(app.root, "history-summary")?.textContent ?? "") !== "");
  return app;
}

afterEach(() => {
  setLocalePref("auto");
  setThemeMode("dark");
  setAccentId(ACCENT_PRESETS[0].id);
  vi.restoreAllMocks();
});

describe("the Settings page", () => {
  it("is the fifth page: the gear navigates to it, the rail marks it, three sections", async () => {
    const { root } = await openSettings();
    expect(root.textContent).toContain(t("settings.title"));
    expect(root.textContent).not.toContain(t("chats.emptyHint"));
    expect(titledButton(root, t("nav.settings")).className).toContain("bg-[var(--accent-soft)]");
    expect(titledButton(root, t("nav.chats")).className).not.toContain("bg-[var(--accent-soft)]");
    for (const id of ["settings-appearance", "settings-language", "settings-history"]) {
      expect(byId(root, id), id).not.toBeNull();
    }
  });

  it("still switches theme, accent, and language", async () => {
    setLocalePref("zh-CN");
    const { root } = await openSettings();
    expect(root.querySelector("h2")?.textContent).toBe("设置");

    buttonNamed(root, t("settings.themeLight")).click();
    expect(getThemeMode()).toBe("light");
    root.querySelector<HTMLButtonElement>('button[aria-label="blue"]')!.click();
    expect(getAccentId()).toBe("blue");
    buttonNamed(root, "English").click();
    await flush();
    expect(root.querySelector("h2")?.textContent).toBe(t("settings.title"));
    expect(t("settings.title")).toBe("Settings");
  });

  it("shows the usage line, and no database half without a file size", async () => {
    const { root } = await openSettings({
      chat_storage: () => storage([{ groupId: GROUP, messages: 12, bytes: 4_200_000 }]),
    });
    await flushUntil(() => byId(root, "settings-history-summary")?.textContent !== "");
    expect(byId(root, "settings-history-summary")?.textContent).toBe(t("history.manage.summaryDb", { size: "4 MB", db: "36.3 MB" }));
    expect(root.textContent).toContain(t("settings.history.hint"));

    // A shell without a database file answers `dbBytes: null`: no database half.
    disposeApps();
    const again = await openSettings({ chat_storage: () => storage([], null) });
    await flushUntil(() => byId(again.root, "settings-history-summary")?.textContent !== "");
    expect(byId(again.root, "settings-history-summary")?.textContent).toBe(t("history.manage.summary", { size: "0 B" }));
  });
});

describe("the history manager", () => {
  it("lists what has history, largest first; a pending invite is not there", async () => {
    const { root } = await openManager({
      conversations: () => [GRACE, ROBIN, conversation()],
      chat_storage: () => storage(PEER_FIRST),
    });
    expect(rows(root).map((r) => r.querySelector("span.flex-1")?.textContent)).toEqual(["Peer", "Grace"]);
    expect(root.textContent).toContain(t("history.manage.count", { count: 1516 }));
    expect(root.textContent).toContain("12 MB");
    expect(byId(root, "history-summary")?.textContent).toBe(t("history.manage.summaryDb", { size: "16 MB", db: "36.3 MB" }));
    expect(root.textContent).not.toContain("Robin");
  });

  it("select all and none; nothing selected means both buttons disabled", async () => {
    const { root } = await openManager({ chat_storage: () => storage(PEER_FIRST) });
    expect((byId(root, "history-clear") as HTMLButtonElement).disabled).toBe(true);
    expect((byId(root, "history-delete") as HTMLButtonElement).disabled).toBe(true);

    byId(root, "history-toggle-all")!.click();
    await flush();
    expect(byId(root, "history-selected")?.textContent).toBe(t("history.manage.selected", { conversations: 2, size: "16 MB" }));
    expect((byId(root, "history-clear") as HTMLButtonElement).disabled).toBe(false);

    byId(root, "history-toggle-all")!.click();
    await flush();
    expect(byId(root, "history-selected")?.textContent).toBe(t("history.manage.selected", { conversations: 0, size: "0 B" }));
    expect((byId(root, "history-delete") as HTMLButtonElement).disabled).toBe(true);
  });

  it("clear: the confirm, the command with every selected id, the result line, and a reset", async () => {
    const calls: unknown[] = [];
    let listReads = 0;
    const { root } = await openManager({
      conversations: () => {
        listReads += 1;
        return [GRACE, conversation()];
      },
      chat_storage: () => storage(PEER_FIRST),
      clear_history: (args) => {
        calls.push(args);
        return { conversations: 2, messages: 1720, bytes: 16_800_000 };
      },
    });
    await flush();
    const readsBefore = listReads;
    byId(root, "history-toggle-all")!.click();
    await flush();
    byId(root, "history-clear")!.click();
    await flush();

    expect(byId(root, "confirm-dialog")?.textContent).toContain(t("history.clearBatch.body", { conversations: 2, count: 1720, size: "16 MB" }));
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => byId(root, "history-result") !== null);
    await flush();

    expect(calls).toEqual([{ groupIds: [GROUP, OTHER] }]);
    expect(byId(root, "history-result")?.textContent).toBe(t("history.manage.cleared", { conversations: 2, size: "16 MB" }));
    expect(byId(root, "confirm-dialog")).toBeNull();
    expect((byId(root, "history-clear") as HTMLButtonElement).disabled).toBe(true);
    expect(listReads, "the conversation list is read again").toBeGreaterThan(readsBefore);
  });

  it("delete: the confirm, the command, the result line", async () => {
    const calls: unknown[] = [];
    const { root } = await openManager({
      chat_storage: () => storage(PEER_FIRST),
      delete_conversations: (args) => {
        calls.push(args);
        return { conversations: 2, messages: 1720, bytes: 16_800_000 };
      },
    });
    byId(root, "history-toggle-all")!.click();
    await flush();
    byId(root, "history-delete")!.click();
    await flush();
    expect(byId(root, "confirm-dialog")?.textContent).toContain(t("history.deleteBatch.body", { conversations: 2, count: 1720, size: "16 MB" }));
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => byId(root, "history-result") !== null);

    expect(calls).toEqual([{ groupIds: [GROUP, OTHER] }]);
    expect(byId(root, "history-result")?.textContent).toBe(t("history.manage.deleted", { conversations: 2, size: "16 MB" }));
  });

  it("a deleted conversation leaves the list once the shell's answer no longer has it", async () => {
    let deleted = false;
    const { root } = await mountApp({
      conversations: () => (deleted ? [{ ...CONVERSATION, hidden: true }, GRACE] : [CONVERSATION, GRACE]),
      // The shell lists a removed conversation nowhere (spec §3.3 erratum): only Grace is left.
      chat_storage: () => storage(deleted ? [PEER_FIRST[1]] : PEER_FIRST),
      delete_conversations: () => {
        deleted = true;
        return { conversations: 1, messages: 1516, bytes: 12_600_000 };
      },
    });
    await flushUntil(() => rowShown(root));
    titledButton(root, t("nav.settings")).click();
    await flush();
    byId(root, "settings-manage")!.click();
    await flushUntil(() => rows(root).length === 2);
    const peerRow = () => rows(root).find((r) => (r.textContent ?? "").includes("Peer"));
    expect(peerRow()).toBeDefined();

    peerRow()!.querySelector<HTMLInputElement>('[data-testid="history-check"]')!.click();
    await flush();
    expect(byId(root, "history-delete")?.hasAttribute("disabled")).toBe(false);
    byId(root, "history-delete")!.click();
    await flush();
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => byId(root, "history-result") !== null);
    await flush();

    expect(rows(root)).toHaveLength(1);
    expect(rows(root)[0].textContent).toContain("Grace");
    expect(peerRow()).toBeUndefined();
  });

  it("delete closes the open conversation and its unread badge goes with it", async () => {
    let deleted = false;
    const { root, emit } = await mountApp({
      conversations: () => (deleted ? [{ ...CONVERSATION, hidden: true }] : [CONVERSATION]),
      chat_storage: () => storage([{ groupId: GROUP, messages: 12, bytes: 4_200_000 }]),
      delete_conversations: () => {
        deleted = true;
        return { conversations: 1, messages: 12, bytes: 4_200_000 };
      },
    });
    await flushUntil(() => rowShown(root));
    buttonNamed(root, "Peer").click();
    await flush();

    titledButton(root, t("nav.settings")).click();
    await flush();
    // A message lands while Settings is showing: the rail starts counting it.
    emit("chat://event", { type: "message_new", groupId: GROUP, localSeq: 1, inbound: true });
    await flush();
    expect(titledButton(root, t("nav.chats")).querySelector("span"), "the badge is on").not.toBeNull();

    byId(root, "settings-manage")!.click();
    await flushUntil(() => (byId(root, "history-summary")?.textContent ?? "") !== "");
    byId(root, "history-toggle-all")!.click();
    await flush();
    byId(root, "history-delete")!.click();
    await flush();
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => byId(root, "history-result") !== null);
    await flush();

    expect(titledButton(root, t("nav.chats")).querySelector("span"), "the badge goes with the conversation").toBeNull();
    titledButton(root, t("nav.chats")).click();
    await flush();
    await flush();
    expect(root.textContent).toContain(t("chats.emptyHint"));
    expect(root.textContent).not.toContain("Peer");
  });

  it("shows the empty line when nothing has history, and Done closes the manager", async () => {
    let storageReads = 0;
    const { root } = await openManager({
      chat_storage: () => {
        storageReads += 1;
        return storage([]);
      },
    });
    expect(byId(root, "history-empty")?.textContent).toBe(t("history.manage.empty"));
    expect(rows(root)).toHaveLength(0);
    expect((byId(root, "history-clear") as HTMLButtonElement).disabled).toBe(true);

    // Done closes the manager; the page behind it reads the usage again.
    const readsBefore = storageReads;
    byId(root, "history-close")!.click();
    await flush();
    await flush();
    expect(byId(root, "history-summary")).toBeNull();
    expect(storageReads).toBeGreaterThan(readsBefore);
  });

  it("a failed action leaves the dialog, and shows one friendly line", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openManager({
      chat_storage: () => storage(PEER_FIRST),
      delete_conversations: () => {
        throw { code: "store", message: "sqlite error: database is locked" };
      },
    });
    byId(root, "history-toggle-all")!.click();
    await flush();
    byId(root, "history-delete")!.click();
    await flush();
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => byId(root, "history-failed") !== null);

    expect(byId(root, "confirm-dialog")).toBeNull();
    expect(byId(root, "history-failed")?.textContent).toBe(t("history.failed"));
    expect(root.textContent).not.toContain("database is locked");
    expect(warn.mock.calls.some((c) => String(c[0]).includes("code=store"))).toBe(true);
  });
});
