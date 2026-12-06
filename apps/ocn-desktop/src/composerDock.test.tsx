// @vitest-environment jsdom
// Component test: the composer is a two-tier card (V1.3.1 §2.1): the writing
// area alone on top, the tools under it, the panels anchored to the card.
import { afterEach, describe, expect, it, vi } from "vitest";
import { t } from "./i18n";
import {
  buttonNamed,
  CONVERSATION,
  eventually,
  flush,
  installDomStubs,
  mountApp,
  stubVoice,
  titledButton,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

async function openChat(commands: Parameters<typeof mountApp>[0] = {}) {
  const app = await mountApp({ conversations: () => [CONVERSATION], timeline: () => [], ...commands });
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

  it("a pointerdown outside the sticker panel closes it; the panel and the button that opened it do not", async () => {
    const root = await openChat();
    const emoji = titledButton(root, t("chats.emojiTooltip"));
    emoji.click();
    await flush();
    const panel = () => byId(root, "sticker-panel");
    const down = (el: Element) => el.dispatchEvent(new MouseEvent("pointerdown", { bubbles: true }));
    expect(panel()).not.toBeNull();
    down(panel()!);
    await flush();
    expect(panel()).not.toBeNull();
    // The writing area is outside the panel: a click there closes it.
    down(root.querySelector("textarea")!);
    await flush();
    expect(panel()).toBeNull();
    // The button that opens the panel toggles it; its own pointerdown must not close it first.
    emoji.click();
    await flush();
    expect(panel()).not.toBeNull();
    down(emoji);
    await flush();
    expect(panel()).not.toBeNull();
    emoji.click();
    await flush();
    expect(panel()).toBeNull();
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

  it("the recording bar shows what the microphone hears", async () => {
    const voice = stubVoice();
    const root = await openChat();
    byId(root, "mic-button")!.click();
    await flush();
    voice.grant();
    await flush();
    // The meter is drawn on its next animation frame.
    await eventually(() => byId(root, "voice-level") !== null);
    const meter = byId(root, "voice-level")!;
    expect(meter.getAttribute("data-level"), "a quiet room").toBe("0");
    voice.loud(0.9);
    await eventually(() => Number(meter.getAttribute("data-level")) >= 70);
  });

  it("a meter that does not listen draws nothing and says so in the shell's log", async () => {
    const lines: string[] = [];
    const voice = stubVoice();
    voice.meterState("suspended");
    const root = await openChat({ page_log: (args) => void lines.push(String(args?.message)) });
    byId(root, "mic-button")!.click();
    await flush();
    voice.grant();
    await flush();
    await eventually(() => lines.length > 0);
    expect(byId(root, "voice-level"), "still bars would read as no sound").toBeNull();
    expect(lines).toEqual(["voice: the meter does not listen (suspended)"]);
  });
});
