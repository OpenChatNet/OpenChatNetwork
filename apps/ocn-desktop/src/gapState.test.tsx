// @vitest-environment jsdom
// Component test (see vite.config.ts): whether the gap bar is on screen
// when the app opens is a rendering outcome.
import { afterEach, describe, expect, it, vi } from "vitest";
import { CONVERSATION, GROUP, buttonNamed, flush, flushUntil, installDomStubs, mountApp } from "./testShell";
import { t } from "./i18n";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const OTHER = "cd".repeat(32);
const OTHER_CONVERSATION = { ...CONVERSATION, groupId: OTHER, displayName: "Other", peerUserId: "ef".repeat(32) };

const peerShown = (root: HTMLElement, name = "Peer") =>
  [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes(name));

/** Opens the app with the conversation list already loaded. */
async function mountOpen(commands: Parameters<typeof mountApp>[0] = {}) {
  const app = await mountApp(commands);
  await flushUntil(() => peerShown(app.root));
  return app;
}

describe("the gap bar after a start or an unlock", () => {
  it("is on screen from the store's state, with no gap_detected event", async () => {
    // The pump's first sync pass emits the event once, often before the
    // webview listens (or while locked, when emits are gated): the bar
    // then waited for the next 30 s tick. The state is in the store.
    const app = await mountOpen({ gap_state: () => ({ gaps: [{ groupId: GROUP, throughSequence: 833 }] }) });
    buttonNamed(app.root, "Peer").click();
    await flush();
    expect(app.root.textContent).toContain(t("gap.notice"));
  });

  it("stays away when the store carries no gap", async () => {
    const app = await mountOpen({ gap_state: () => ({ gaps: [] }) });
    buttonNamed(app.root, "Peer").click();
    await flush();
    expect(app.root.textContent).not.toContain(t("gap.notice"));
  });

  it("merges with an event that arrived before the reply, never replacing it", async () => {
    // Commands queue behind the sync pass, so an event heard before the
    // reply is at least as new as the reply: it must survive it.
    let answer: (value: { gaps: { groupId: string; throughSequence: number }[] }) => void = () => {};
    const app = await mountOpen({
      conversations: () => [CONVERSATION, OTHER_CONVERSATION],
      gap_state: () => new Promise<{ gaps: { groupId: string; throughSequence: number }[] }>((resolve) => { answer = resolve; }),
    });
    app.emit("chat://event", { type: "gap_detected", groupId: GROUP, throughSequence: 900 });
    await flush();
    answer({ gaps: [{ groupId: OTHER, throughSequence: 5 }] });
    await flush();

    buttonNamed(app.root, "Peer").click();
    await flush();
    expect(app.root.textContent).toContain(t("gap.notice"));
    buttonNamed(app.root, "Other").click();
    await flush();
    expect(app.root.textContent).toContain(t("gap.notice"));
  });

  it("opens the app all the same when the read fails, and keeps the detail in the console", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const app = await mountOpen({
      gap_state: () => {
        throw { code: "service_down", message: "raw detail that must stay in the console" };
      },
    });
    expect(peerShown(app.root)).toBe(true);
    buttonNamed(app.root, "Peer").click();
    await flush();
    expect(app.root.textContent).not.toContain("raw detail");
    expect(app.root.textContent).not.toContain("service_down");
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0])).toContain("service_down");
    expect(String(warn.mock.calls[0])).toContain("raw detail");
  });
});

describe("the gap bar after an unlock", () => {
  it("comes back from the store: the lock cleared the latch, no event will", async () => {
    let reads = 0;
    const app = await mountOpen({
      gap_state: () => {
        reads++;
        return { gaps: [{ groupId: GROUP, throughSequence: 833 }] };
      },
    });
    buttonNamed(app.root, "Peer").click();
    await flush();
    expect(app.root.textContent).toContain(t("gap.notice"));

    // Locked: the latch goes with the chats (defence in depth, §4.5).
    app.emit("app://locked", { reason: "idle" });
    await flush();
    expect(app.root.textContent).not.toContain(t("gap.notice"));
    expect(reads).toBe(1);

    // Unlocked: the same load path as a start, no gap_detected involved.
    app.emit("app://unlocked");
    // The unlock runs the same load as a start, its reads together; wait
    // for the gap state and for the list that brings the row back.
    await flushUntil(() => reads === 2 && peerShown(app.root));
    expect(reads).toBe(2);
    buttonNamed(app.root, "Peer").click();
    await flush();
    expect(app.root.textContent).toContain(t("gap.notice"));
  });
});
