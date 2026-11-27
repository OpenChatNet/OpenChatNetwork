// @vitest-environment jsdom
// Component test (the one deliberate exception to the node-only strategy,
// see vite.config.ts): the gap bar's visibility is a rendering outcome, and
// the defect it guards — a bar that never appears — is invisible to any
// pure-function test.
import { afterEach, describe, expect, it } from "vitest";
import { buttonNamed, flush, flushUntil, GROUP, installDomStubs, mountApp } from "./testShell";
import { setLocalePref, t } from "./i18n";

installDomStubs();

afterEach(() => setLocalePref("auto"));

const peerShown = (root: HTMLElement) =>
  [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"));

async function mountWithConversation(commands: Parameters<typeof mountApp>[0] = {}) {
  const app = await mountApp(commands);
  // The startup probe is a chain of IPC round trips; wait for the list.
  await flushUntil(() => peerShown(app.root));
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app;
}

describe("gap notice", () => {
  it("appears when the gap is detected while the conversation is already open", async () => {
    const { root, emit } = await mountWithConversation();
    expect(root.textContent).not.toContain(t("gap.notice"));

    emit("chat://event", { type: "gap_detected", groupId: GROUP, throughSequence: 833 });
    await flush();

    expect(root.textContent).toContain(t("gap.notice"));
  });

  it("clears once resolve reports the gap gone", async () => {
    const resolved: string[] = [];
    const { root, emit } = await mountWithConversation({
      resolve_gap: () => {
        resolved.push("resolve_gap");
        return { merged: 0, gapsRemaining: false };
      },
    });
    emit("chat://event", { type: "gap_detected", groupId: GROUP, throughSequence: 833 });
    await flush();
    expect(root.textContent).toContain(t("gap.notice"));

    buttonNamed(root, t("gap.resolve")).click();
    await flush();

    expect(resolved).toEqual(["resolve_gap"]);
    expect(root.textContent).not.toContain(t("gap.notice"));
  });

  it("keeps the notice and its button apart in a narrow window", async () => {
    // jsdom has no layout, so the spacing is pinned as the classes that produce it.
    const { root, emit } = await mountWithConversation();
    emit("chat://event", { type: "gap_detected", groupId: GROUP, throughSequence: 833 });
    await flush();
    const text = [...root.querySelectorAll("span")].find((s) => s.textContent === t("gap.notice"));
    expect(text?.parentElement?.className).toMatch(/\bgap-3\b/);
    expect(buttonNamed(root, t("gap.resolve")).className).toMatch(/\bflex-shrink-0\b/);
  });
});

describe("gap copy", () => {
  // The bar appears exactly when a relay no longer holds messages the
  // client never scanned: after a long offline time and after restoring
  // an old backup alike. The copy must say so for both, and the button
  // must not promise to fetch what is gone.
  it("names both causes and does not promise to fetch the missing messages", () => {
    setLocalePref("zh-CN");
    expect(t("gap.notice")).toContain("备份");
    expect(t("gap.notice")).toContain("缺失");
    expect(t("gap.resolve")).not.toContain("补齐");
    setLocalePref("en");
    expect(t("gap.notice")).toContain("backup");
    expect(t("gap.resolve")).not.toMatch(/fetch|missing messages/i);
  });
});
