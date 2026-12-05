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
  kind: "chat",
  body: "hello there",
  inbound: true,
  state: 4,
  acks: 0,
  media: null,
  createdAtMs: 1,
  senderUserId: null,
  senderName: null,
  senderAvatarUpdatedAtMs: null,
  groupInvite: null,
  systemEvent: null,
  actorUserId: null,
  actorName: null,
  fromName: null,
  newName: null,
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

  it("reads a failed send as failed and offers a retry on its own bubbles only", async () => {
    // Acceptance 2026-11-28: "sending" for ever confused everyone; a send
    // every relay refused reads as failed, and the retry sits on the bubble.
    const retried: number[] = [];
    const root = await openChat({
      timeline: () => [
        item({ localSeq: 7, body: "never left", inbound: false, state: 3 }),
        item({ localSeq: 8, body: "theirs", inbound: true, state: 3 }),
      ],
      retry_message: (args) => {
        retried.push(Number(args?.localSeq));
        return 7;
      },
    });
    const bubbles = [...root.querySelectorAll('[data-testid="message"]')];
    expect(bubbles[0].textContent).toContain(t("state.3"));
    const retries = [...root.querySelectorAll('[data-testid="retry-message"]')] as HTMLButtonElement[];
    expect(retries).toHaveLength(1);
    expect(retries[0].textContent).toBe(t("chats.retry"));
    retries[0].click();
    await flush();
    expect(retried).toEqual([7]);
  });

  it("offers no retry on a bubble that is sending, stored or delivered", async () => {
    const root = await openChat({
      timeline: () => [
        item({ localSeq: 1, inbound: false, state: 0 }),
        item({ localSeq: 2, inbound: false, state: 2 }),
        item({ localSeq: 3, inbound: false, state: 4 }),
      ],
      retry_message: () => 1,
    });
    expect(root.querySelector('[data-testid="retry-message"]')).toBeNull();
    expect(root.textContent).not.toContain(t("state.3"));
  });
});
