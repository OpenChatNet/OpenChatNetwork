// @vitest-environment jsdom
// Component test: the list's top is one row as tall as the chat header, and
// the selected conversation is a solid card whose text reads on it (V1.3.1 §2.2, §2.3.3).
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto } from "./bindings";
import { t } from "./i18n";
import { buttonNamed, CONVERSATION, flush, installDomStubs, mountApp, titledButton } from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const rows = (root: HTMLElement, name: string) =>
  [...root.querySelectorAll("button")].filter(
    (b) => (b.textContent ?? "").includes(name) && b.className.includes("rounded-[12px]"),
  );

async function openChats(conversations: ConversationDto[]) {
  const app = await mountApp({ conversations: () => conversations, timeline: () => [] });
  await flush();
  return app;
}

describe("the conversation list", () => {
  it("search and add sit in one row with nothing above them", async () => {
    const { root } = await openChats([CONVERSATION]);
    const input = root.querySelector('input[type="text"]')! as HTMLInputElement;
    const top = input.parentElement!;
    expect(top.className).toContain("h-14");
    expect(top.className).toContain("border-b");
    expect(top.firstElementChild, "the search field opens the row").toBe(input);
    expect(top.contains(titledButton(root, t("chats.addContact")))).toBe(true);
  });

  it("the selected conversation is a solid card with white text; an unselected one is plain", async () => {
    const { root } = await openChats([CONVERSATION]);
    buttonNamed(root, "Peer").click();
    await flush();
    const row = rows(root, "Peer")[0];
    expect(row.className).toContain("bg-[var(--bg-row-active)]");
    expect(row.className).toContain("[--text-primary:#ffffff]");
    expect(row.className).not.toContain("bg-[var(--accent-soft)]");
    expect(row.querySelector("span.absolute")!.className).toContain("border-[var(--bg-row-active)]");
  });

  it("the waiting badge of a selected pending contact turns white on the solid row", async () => {
    const { root } = await openChats([{ ...CONVERSATION, pendingPeer: true }]);
    buttonNamed(root, "Peer").click();
    await flush();
    const badge = rows(root, "Peer")[0].querySelector('[data-testid="conversation-badge"]')!;
    expect(badge.className).toContain("bg-white");
    expect(badge.className).toContain("text-[var(--bg-row-active)]");
  });
});
