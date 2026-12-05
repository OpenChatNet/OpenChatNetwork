// @vitest-environment jsdom
// Component test: the composer is a two-tier card (V1.3.1 §2.1): the writing
// area alone on top, the tools under it, the panels anchored to the card.
import { afterEach, describe, expect, it, vi } from "vitest";
import { t } from "./i18n";
import {
  buttonNamed,
  CONVERSATION,
  flush,
  installDomStubs,
  mountApp,
  stubVoice,
  titledButton,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

async function openChat() {
  const app = await mountApp({ conversations: () => [CONVERSATION], timeline: () => [] });
  await flush();
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app.root;
}

const byId = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

const type = (root: HTMLElement, text: string) => {
  const textarea = root.querySelector("textarea")!;
  textarea.value = text;
  textarea.dispatchEvent(new Event("input", { bubbles: true }));
};

/** The card: the textarea's parent. */
const card = (root: HTMLElement) => root.querySelector("textarea")!.parentElement!;
const sendButton = (root: HTMLElement) =>
  card(root).lastElementChild!.lastElementChild as HTMLButtonElement;

describe("the composer dock", () => {
  it("the writing area sits alone above a toolbar ordered emoji, picture, voice, send", async () => {
    const root = await openChat();
    const textarea = root.querySelector("textarea")!;
    expect(textarea.previousElementSibling, "nothing squeezes the writing area").toBeNull();
    const toolbar = textarea.nextElementSibling!;
    expect(toolbar.className).toContain("justify-between");
    const tools = [...toolbar.querySelectorAll('[data-testid="picture-button"], [data-testid="mic-button"]')];
    expect(tools.map((b) => b.getAttribute("data-testid"))).toEqual(["picture-button", "mic-button"]);
    // The file input is display:none: no tab stop between the tools.
    expect(root.querySelector('[data-testid="picture-input"]')!.className).toContain("hidden");
    expect(sendButton(root).textContent?.trim()).toBe(t("chats.send"));
    expect(card(root).className).toContain("rounded-[16px]");
    expect(card(root).className).toContain("focus-within:ring-2");
    expect(textarea.className).toContain("min-h-[56px]");
  });

  it("the send button is quiet on an empty draft and takes the accent once there is something to send", async () => {
    const root = await openChat();
    expect(sendButton(root).disabled).toBe(true);
    expect(sendButton(root).className).toContain("bg-[var(--bg-surface)]");
    type(root, "hi");
    await flush();
    expect(sendButton(root).disabled).toBe(false);
    expect(sendButton(root).className).toContain("bg-[var(--accent)]");
    expect(sendButton(root).className).not.toContain("bg-[var(--bg-surface)]");
  });

  it("the sticker panel hangs directly above the card, whatever the card's height", async () => {
    const root = await openChat();
    type(root, "one\ntwo\nthree\nfour\nfive\nsix");
    await flush();
    titledButton(root, t("chats.emojiTooltip")).click();
    await flush();
    const panel = root.querySelector('[data-testid="sticker-panel"]')!;
    expect(panel.className).toContain("bottom-full");
    expect(panel.parentElement).toBe(card(root).parentElement);
  });

  it("the recording bar lives in the same card shape", async () => {
    const voice = stubVoice();
    const root = await openChat();
    byId(root, "mic-button")!.click();
    await flush();
    voice.grant();
    await flush();
    const bar = byId(root, "voice-bar")!;
    expect(bar.className).toContain("rounded-[16px]");
    expect(bar.className).toContain("bg-[var(--bg-composer)]");
  });
});
