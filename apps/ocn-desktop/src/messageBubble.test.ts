// @vitest-environment jsdom
// Component test: the copy button is a rendering outcome (it is per
// bubble, and what it says depends on whether the clipboard took it).
import { afterEach, describe, expect, it, vi } from "vitest";
import type { TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import {
  buttonNamed,
  flush,
  flushUntil,
  installDomStubs,
  mountApp,
  stubClipboard,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const item = (over: Partial<TimelineItemDto> = {}): TimelineItemDto => ({
  localSeq: 1,
  body: "hello there",
  inbound: true,
  state: 4,
  acks: 0,
  createdAtMs: 1,
  ...over,
});

async function openChat(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() =>
    [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")),
  );
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app.root;
}

const copyButtons = (root: HTMLElement) =>
  [...root.querySelectorAll('[data-testid="copy-message"]')] as HTMLButtonElement[];

describe("message bubble", () => {
  it("copies the body of its message from the button that appears on hover", async () => {
    const clipboard = stubClipboard();
    const root = await openChat({ timeline: () => [item()] });
    const [copy] = copyButtons(root);
    expect(copy.getAttribute("aria-label")).toBe(t("chats.copyMsg"));
    copy.click();
    await flush();
    expect(clipboard.writes).toEqual(["hello there"]);
    expect(copy.textContent).toBe(t("chats.copiedMsg"));
  });

  it("does not claim a copy without a clipboard", async () => {
    // jsdom has no navigator.clipboard.
    const root = await openChat({ timeline: () => [item()] });
    copyButtons(root)[0].click();
    await flush();
    expect(copyButtons(root)[0].textContent).toBe(t("chats.copyMsg"));
  });

  it("shows each side with its own avatar", async () => {
    const root = await openChat({
      timeline: () => [item(), item({ localSeq: 2, body: "hi back", inbound: false })],
    });
    const avatars = [...root.querySelectorAll('[data-testid="message"] [data-testid="avatar"]')];
    expect(avatars.map((a) => a.getAttribute("aria-label"))).toEqual(["Peer", t("me.defaultNickname")]);
    expect(avatars[0].className).toContain("av-tone-3");
    expect(copyButtons(root)).toHaveLength(2);
  });
});
