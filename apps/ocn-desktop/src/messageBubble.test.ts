// @vitest-environment jsdom
// Component test: the copy button is a rendering outcome (it is per
// bubble, and what it says depends on whether the clipboard took it).
import { afterEach, describe, expect, it, vi } from "vitest";
import type { TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import { SYSTEM_EVENT } from "./mapping";
import {
  buttonNamed,
  flush,
  flushUntil,
  installDomStubs,
  mountApp,
  stubClipboard,
  stubObjectUrls,
  stubPlugin,
  stubTauri,
  systemLine,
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
  attachment: null,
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

  it("an own bubble is the accent's soft tone with a dark text, an other bubble is white with a shadow, each with one corner turned to its avatar", async () => {
    const root = await openChat({
      timeline: () => [item(), item({ localSeq: 2, body: "hi back", inbound: false })],
    });
    const rows = [...root.querySelectorAll('[data-testid="message"]')];
    const bubble = (i: number) => rows[i].children[1].firstElementChild as HTMLElement;
    expect(bubble(0).className).toContain("rounded-tl-[4px]");
    expect(bubble(0).className).toContain("bg-[var(--bg-bubble-other)]");
    expect(bubble(0).className).toContain("shadow-sm");
    expect(bubble(1).className).toContain("rounded-tr-[4px]");
    expect(bubble(1).className).toContain("bg-[var(--bg-bubble-mine)]");
    expect(bubble(1).className).toContain("text-[var(--text-bubble-mine)]");
    expect(bubble(1).className).not.toContain("bg-[var(--accent)]");
  });

  it("a picture has no padded shell around it (V1.3.1 §2.3.2)", async () => {
    const root = await openChat({
      timeline: () => [
        item({
          localSeq: 3,
          body: "",
          media: { kind: "image", mime: "image/webp", width: 300, height: 200, durationMs: null },
        }),
        item({
          localSeq: 4,
          body: "",
          inbound: false,
          media: { kind: "image", mime: "image/webp", width: 300, height: 200, durationMs: null },
        }),
      ],
      // No bytes: the shells render regardless, which is all this test reads.
      media_data: () => new Uint8Array(),
    });
    const rows = [...root.querySelectorAll('[data-testid="message"]')];
    const shell = (i: number) =>
      rows[i].querySelector('[data-testid="media-image"]')!.parentElement as HTMLElement;
    const frame = rows[0].querySelector('[data-testid="media-image"]')! as HTMLElement;
    // The image frame itself keeps the clipping; the shell around it stays unpadded.
    expect(frame.className).toContain("rounded-[14px]");
    expect(frame.className).toContain("overflow-hidden");
    expect(shell(0).className).not.toContain("px-1.5");
    // A picture is its own frame on both sides (V1.3.1 §2.3.2): a white own
    // picture keeps an edge on the light canvas.
    expect(shell(1).className).toContain("border-[var(--border)]");
    expect(shell(1).className).not.toContain("px-1.5");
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

  it("messages of one sender inside two minutes read as a block: no repeated avatar, and an own block shows its state only on the last row", async () => {
    const root = await openChat({
      timeline: () => [
        item({ localSeq: 1, createdAtMs: 1_000_000 }),
        item({ localSeq: 2, body: "and this", createdAtMs: 1_030_000 }),
        item({ localSeq: 3, body: "much later", createdAtMs: 1_150_000 }),
        item({ localSeq: 4, body: "never left", inbound: false, state: 3, createdAtMs: 1_160_000 }),
        item({ localSeq: 5, body: "ours, delivered", inbound: false, state: 4, createdAtMs: 1_170_000 }),
        item({ localSeq: 6, body: "ours, delivered last", inbound: false, state: 4, createdAtMs: 1_180_000 }),
      ],
    });
    const rows = [...root.querySelectorAll('[data-testid="message"]')];
    expect(rows).toHaveLength(6);
    const tight = rows.map((r) => r.className.includes("-mt-2.5"));
    const hiddenAvatar = rows.map((r) => r.querySelector('[data-testid="avatar"]')!.className.includes("invisible"));
    expect(tight).toEqual([false, true, false, false, true, true]);
    expect(hiddenAvatar).toEqual([false, true, false, false, true, true]);
    // The failed row keeps its retry although it is not the last of its block.
    expect(rows[3].querySelector('[data-testid="retry-message"]')).not.toBeNull();
    // An earlier delivered row of the block leaves the state to the last row; the last one shows it.
    expect(rows[4].textContent).not.toContain(t("state.4"));
    expect(rows[5].textContent).toContain(t("state.4"));
    // The last row of the earlier inbound block still shows nothing (an inbound row never has a state row).
    expect(rows[2].querySelector('[data-testid="retry-message"]')).toBeNull();
  });

  it("an own delivered row followed by the peer's reply keeps its state", async () => {
    // The state row hides only when a row of the SAME block follows; the
    // other side's reply ends the block, so the delivered state stays.
    const root = await openChat({
      timeline: () => [
        item({ localSeq: 1, body: "ours", inbound: false, state: 4, createdAtMs: 1_000_000 }),
        item({ localSeq: 2, createdAtMs: 1_030_000 }),
      ],
    });
    const rows = [...root.querySelectorAll('[data-testid="message"]')];
    expect(rows).toHaveLength(2);
    expect(rows[0].textContent).toContain(t("state.4"));
    expect(rows[1].className).not.toContain("-mt-2.5");
  });

  it("a notice between two messages of one sender breaks the block", async () => {
    const root = await openChat({
      timeline: () => [
        item({ localSeq: 1, createdAtMs: 1_000_000 }),
        systemLine(SYSTEM_EVENT.created),
        item({ localSeq: 3, body: "after the line", createdAtMs: 1_020_000 }),
      ],
    });
    const rows = [...root.querySelectorAll('[data-testid="message"]')];
    expect(rows).toHaveLength(2);
    expect(rows[1].className).not.toContain("-mt-2.5");
  });
});

describe("media rows", () => {
  const mediaRow = (localSeq: number, kind: "image" | "sticker" | "voice", inbound = true): TimelineItemDto => ({
    ...item({ localSeq, body: "", inbound }),
    media: {
      kind,
      mime: kind === "voice" ? "audio/mp4" : "image/webp",
      width: kind === "voice" ? null : 64,
      height: kind === "voice" ? null : 64,
      durationMs: kind === "voice" ? 65_000 : null,
    },
  });
  const frame = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

  it("shows a picture, a sticker and a voice note, and no copy button on them", async () => {
    stubObjectUrls();
    const root = await openChat({
      timeline: () => [mediaRow(1, "image"), mediaRow(2, "sticker"), mediaRow(3, "voice")],
      media_data: () => new Uint8Array([1, 2, 3]),
    });
    await flush();
    expect(frame(root, "media-image")).not.toBeNull();
    expect(frame(root, "media-sticker")).not.toBeNull();
    expect(frame(root, "voice-message")).not.toBeNull();
    expect(frame(root, "media-image")!.querySelector("img")).not.toBeNull();
    expect(frame(root, "media-sticker")!.querySelector("img")).not.toBeNull();
    expect(frame(root, "voice-message")!.textContent).toContain("1:05");
    expect(copyButtons(root)).toHaveLength(0);
    expect(root.querySelectorAll('[data-testid="message"]')).toHaveLength(3);
  });

  it("an_optimistic_media_row_shows_the_placeholder_and_asks_for_no_bytes", async () => {
    const asked: number[] = [];
    const root = await openChat({
      timeline: () => [mediaRow(-5, "image", false)],
      media_data: (args) => {
        asked.push(Number(args?.localSeq));
        return new Uint8Array([1]);
      },
    });
    expect(frame(root, "media-image")).not.toBeNull();
    expect(frame(root, "media-image")!.querySelector("img")).toBeNull();
    expect(frame(root, "media-image")!.textContent).toBe("");
    expect(asked).toEqual([]);
  });

  it("a_row_whose_bytes_are_gone_says_so", async () => {
    const root = await openChat({ timeline: () => [mediaRow(7, "image")], media_data: () => new Uint8Array() });
    await flush();
    expect(frame(root, "media-image")!.textContent).toBe(t("media.placeholder.gone"));
  });

  it("clicking_a_picture_opens_the_viewer_and_its_save_button_reaches_the_shell", async () => {
    stubObjectUrls();
    const saved: unknown[] = [];
    const root = await openChat({
      timeline: () => [mediaRow(9, "image")],
      media_data: () => new Uint8Array([1]),
      save_media: (args) => saved.push(args),
    });
    await flush();
    const picks = stubPlugin("plugin:dialog|save", () => "/tmp/pic.webp");
    frame(root, "media-image")!.click();
    await flush();
    expect(frame(root, "image-viewer")).not.toBeNull();
    frame(root, "viewer-save")!.click();
    await flush();
    expect(picks[0][1]).toEqual({ options: { defaultPath: "image-9.webp" } });
    expect(saved).toEqual([{ localSeq: 9, outPath: "/tmp/pic.webp" }]);
    expect(frame(root, "image-viewer")).toBeNull();
  });

  it("escape_closes_the_viewer_without_saving", async () => {
    stubObjectUrls();
    const root = await openChat({ timeline: () => [mediaRow(9, "image")], media_data: () => new Uint8Array([1]) });
    await flush();
    const picks = stubPlugin("plugin:dialog|save", () => "/tmp/pic.webp");
    frame(root, "media-image")!.click();
    await flush();
    expect(frame(root, "image-viewer")).not.toBeNull();
    window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape" }));
    await flush();
    expect(frame(root, "image-viewer")).toBeNull();
    expect(picks).toHaveLength(0);
  });

  it("a_sticker_does_not_open_the_viewer", async () => {
    stubObjectUrls();
    const root = await openChat({ timeline: () => [mediaRow(9, "sticker")], media_data: () => new Uint8Array([1]) });
    await flush();
    frame(root, "media-sticker")!.click();
    await flush();
    expect(frame(root, "image-viewer")).toBeNull();
  });
});
