// @vitest-environment jsdom
// The chat page's media flows (V1.3 spec §3): a picked or pasted picture
// goes out as bytes with its shape as headers, a sticker as a message, a
// voice note as a take; and what belongs to a conversation is dropped
// when the user leaves it or the app locks.
import { afterEach, describe, expect, it, vi } from "vitest";
import { setVoicePlayerFactory } from "./components/VoiceMessage";
import { currentVoicePort } from "./voiceRecorder";
import type { InvokeRaw } from "./testShell";
import type { MediaMetaDto, TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import {
  buttonNamed,
  CONVERSATION,
  disposeApps,
  eventually,
  flush,
  flushUntil,
  GROUP,
  GROUP_CONVERSATION,
  installDomStubs,
  MESSAGE,
  mountApp,
  settlePicture,
  stubCanvas,
  stubObjectUrls,
  stubPictureSource,
  stubPlugin,
  stubVoice,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const byId = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

async function openChat(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() =>
    [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")),
  );
  buttonNamed(app.root, "Peer").click();
  await flush();
  return { app, root: app.root };
}

const mediaItem = (localSeq: number, media: MediaMetaDto, inbound: boolean): TimelineItemDto => ({
  ...MESSAGE,
  localSeq,
  body: "",
  inbound,
  state: inbound ? 4 : 2,
  media,
});

const PICTURE: MediaMetaDto = { kind: "image", mime: "image/webp", width: 300, height: 200, durationMs: null };

const VOICE_NOTE: MediaMetaDto = { kind: "voice", mime: "audio/mp4", width: null, height: null, durationMs: 5_000 };

/** A chosen file in the hidden input, then its change event. */
function pick(root: HTMLElement, file: File) {
  const input = byId(root, "picture-input") as HTMLInputElement;
  Object.defineProperty(input, "files", { value: [file], configurable: true });
  input.dispatchEvent(new Event("change"));
}

/** A paste event carrying `items` on the composer, cancelable like the real one. */
function paste(root: HTMLElement, items: { type: string; file?: File }[]): Event {
  const textarea = root.querySelector("textarea")!;
  const event = new Event("paste", { bubbles: true, cancelable: true });
  Object.defineProperty(event, "clipboardData", {
    value: { items: items.map((i) => ({ type: i.type, getAsFile: () => i.file ?? null })) },
  });
  textarea.dispatchEvent(event);
  return event;
}

const key = (root: HTMLElement, name: string) =>
  root.querySelector("textarea")!.dispatchEvent(new KeyboardEvent("keydown", { key: name, bubbles: true, cancelable: true }));

const type = (root: HTMLElement, text: string) => {
  const textarea = root.querySelector("textarea")!;
  textarea.value = text;
  textarea.dispatchEvent(new Event("input", { bubbles: true }));
};

describe("chat page media", () => {
  it("a_picked_picture_goes_out_as_bytes_with_its_shape_as_headers", async () => {
    const sent: InvokeRaw[] = [];
    const asked: number[] = [];
    stubPictureSource(300, 200);
    stubCanvas(300_000);
    stubObjectUrls();
    const { root } = await openChat({
      send_media: (_args, raw) => {
        sent.push(raw!);
        return 41;
      },
      media_data: (args) => {
        asked.push(Number(args?.localSeq));
        return new Uint8Array([1, 2, 3]);
      },
      timeline: () => (sent.length > 0 ? [mediaItem(41, PICTURE, false)] : []),
    });
    pick(root, new File([new Uint8Array(1_000)], "a.png", { type: "image/png" }));
    await eventually(() => sent.length === 1);
    expect(sent[0].bytes.byteLength).toBe(300_000);
    expect(sent[0].headers).toEqual({
      "x-ocn-group-id": GROUP,
      "x-ocn-kind": "1",
      "x-ocn-mime": "image/webp",
      "x-ocn-width": "300",
      "x-ocn-height": "200",
    });
    await eventually(() => byId(root, "media-image")?.querySelector("img") != null);
    // The optimistic row (a negative sequence number) asked for nothing; the real row asked once.
    expect(asked).toEqual([41]);
  });

  it("a_picture_refused_by_the_shell_takes_its_row_back_and_says_why", async () => {
    stubPictureSource(300, 200);
    stubCanvas(300_000);
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat({
      send_media: () => Promise.reject({ code: "media_too_large", message: "ImageMedia(TooLarge)" }),
    });
    pick(root, new File([new Uint8Array(1_000)], "a.png", { type: "image/png" }));
    await eventually(() => (byId(root, "composer-error")?.textContent ?? "") !== "");
    expect(byId(root, "composer-error")!.textContent).toBe(t("media.error.tooLarge"));
    expect(byId(root, "composer-error")!.textContent).not.toContain("ImageMedia");
    expect(root.querySelector('[data-testid="message"]')).toBeNull();
  });

  it("a_pasted_picture_waits_for_enter_and_esc_drops_it_without_touching_the_draft", async () => {
    stubPictureSource(300, 200);
    stubCanvas(20_000);
    stubObjectUrls();
    const texts: string[] = [];
    const sent: InvokeRaw[] = [];
    const { root } = await openChat({
      send_media: (_args, raw) => {
        sent.push(raw!);
        return 42;
      },
      sendMessage: (args) => texts.push(String(args?.body)) as unknown as number,
    });
    type(root, "note");
    const pasted = () => paste(root, [{ type: "image/png", file: new File([new Uint8Array(500)], "p.png", { type: "image/png" }) }]);
    pasted();
    await eventually(() => byId(root, "paste-preview") !== null);
    expect(root.querySelector("textarea")!.value).toBe("note");
    key(root, "Escape");
    await flush();
    expect(byId(root, "paste-preview")).toBeNull();
    expect(texts).toEqual([]);
    expect(sent).toEqual([]);
    expect(root.querySelector("textarea")!.value).toBe("note");

    pasted();
    await eventually(() => byId(root, "paste-preview") !== null);
    key(root, "Enter");
    await eventually(() => sent.length === 1);
    expect(sent[0].headers["x-ocn-kind"]).toBe("1");
    await eventually(() => byId(root, "paste-preview") === null);
    // Enter sent the picture, not the draft.
    expect(texts).toEqual([]);
    expect(root.querySelector("textarea")!.value).toBe("note");
  });

  it("a_non_image_paste_keeps_the_default_behaviour", async () => {
    const { root } = await openChat();
    const event = paste(root, [{ type: "text/plain" }]);
    await flush();
    expect(event.defaultPrevented).toBe(false);
    expect(byId(root, "paste-preview")).toBeNull();
  });

  it("a_custom_sticker_goes_out_as_a_sticker_message", async () => {
    const sent: unknown[] = [];
    const { root } = await openChat({
      sticker_list: () => [{ stickerId: 5, mime: "image/webp", width: 128, height: 64, addedAtMs: 10 }],
      send_sticker: (args) => {
        sent.push(args);
        return 43;
      },
    });
    titledButton(root, t("chats.emojiTooltip")).click();
    await flush();
    byId(root, "stickers-tab-custom")!.click();
    await flush();
    byId(root, "sticker-tile")!.click();
    await eventually(() => sent.length === 1);
    expect(sent).toEqual([{ groupId: GROUP, stickerId: 5 }]);
    // The panel stays open: a run of stickers sends without reopening it.
    expect(byId(root, "sticker-panel")).not.toBeNull();
    byId(root, "sticker-tile")!.click();
    await eventually(() => sent.length === 2);
  });

  it("collecting_a_picture_twice_says_added_then_already_there", async () => {
    stubPictureSource(300, 200);
    stubCanvas(20_000);
    stubObjectUrls();
    const added: InvokeRaw[] = [];
    const { root } = await openChat({
      timeline: () => [mediaItem(9, PICTURE, true)],
      media_data: () => new Uint8Array(1_000),
      sticker_add: (_args, raw) => {
        added.push(raw!);
        return { stickerId: 3, added: added.length === 1 };
      },
    });
    await eventually(() => byId(root, "media-image")?.querySelector("img") != null);
    byId(root, "media-image")!.dispatchEvent(
      new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 40, clientY: 60 }),
    );
    await flush();
    expect(byId(root, "context-menu-save-media")).not.toBeNull();
    byId(root, "context-menu-collect-sticker")!.click();
    await eventually(() => (byId(root, "media-notice")?.textContent ?? "") === t("media.notice.stickerAdded"));
    expect(added[0].bytes.byteLength).toBe(20_000);
    expect(added[0].headers).toEqual({ "x-ocn-mime": "image/webp", "x-ocn-width": "256", "x-ocn-height": "171" });
    byId(root, "media-image")!.dispatchEvent(
      new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 40, clientY: 60 }),
    );
    await flush();
    byId(root, "context-menu-collect-sticker")!.click();
    await eventually(() => (byId(root, "media-notice")?.textContent ?? "") === t("media.notice.stickerExists"));
    expect(added).toHaveLength(2);
  });

  it("a_voice_start_that_throws_something_else_says_the_generic_line", async () => {
    stubVoice();
    // An old webview without getUserMedia: the port throws a plain TypeError before any session exists.
    currentVoicePort()!.getUserMedia = () => {
      throw new Error("getUserMedia is not a function");
    };
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat({ timeline: () => [] });
    byId(root, "mic-button")!.click();
    await flush();
    const line = byId(root, "composer-error")?.textContent ?? "";
    expect(line).toBe(t("voice.error.failed"));
    expect(line).not.toBe("");
    expect(line).not.toContain("getUserMedia");
  });

  it("a_microphone_granted_after_leaving_the_conversation_records_nothing", async () => {
    const voice = stubVoice();
    const { root } = await openChat({ conversations: () => [CONVERSATION, GROUP_CONVERSATION], timeline: () => [] });
    byId(root, "mic-button")!.click();
    await flush();
    expect(voice.recorders).toHaveLength(0); // the permission prompt is still open
    buttonNamed(root, "Plans").click();
    await flush();
    voice.grant();
    await flush();
    expect(voice.recorders).toHaveLength(0);
    expect(voice.tracks[0].stopped).toBe(true);
    expect(byId(root, "voice-bar")).toBeNull();
  });

  it("locking_while_recording_discards_the_take", async () => {
    const voice = stubVoice();
    const sent: InvokeRaw[] = [];
    const { app, root } = await openChat({
      send_media: (_args, raw) => {
        sent.push(raw!);
        return 44;
      },
    });
    byId(root, "mic-button")!.click();
    await flush();
    voice.grant();
    await flush();
    expect(byId(root, "voice-bar")).not.toBeNull();
    expect(voice.recorders).toHaveLength(1);
    app.emit("app://locked", { reason: "manual" });
    await flush();
    voice.stopped();
    await flush();
    expect(voice.recorders[0].stopped).toBe(true);
    expect(voice.tracks[0].stopped).toBe(true);
    expect(sent).toEqual([]);
    expect(root.querySelector('[data-testid="voice-bar"]')).toBeNull();
  });

  it("stopping_a_take_sends_it_with_its_length", async () => {
    const voice = stubVoice();
    const sent: InvokeRaw[] = [];
    const { root } = await openChat({
      send_media: (_args, raw) => {
        sent.push(raw!);
        return 44;
      },
    });
    byId(root, "mic-button")!.click();
    await flush();
    voice.grant();
    await flush();
    voice.clock.set(5_000);
    voice.chunk(10);
    voice.chunk(20);
    byId(root, "mic-button")!.click(); // the red stop button of the recording bar
    expect(voice.recorders[0].stopped).toBe(true);
    voice.stopped();
    await eventually(() => sent.length === 1);
    expect(sent[0].bytes.byteLength).toBe(30);
    expect(sent[0].headers).toEqual({
      "x-ocn-group-id": GROUP,
      "x-ocn-kind": "3",
      "x-ocn-mime": "audio/mp4",
      "x-ocn-width": "0",
      "x-ocn-height": "0",
      "x-ocn-duration-ms": "5000",
    });
  });

  it("leaving_the_page_stops_a_playing_note_and_releases_its_urls", async () => {
    const urls = stubObjectUrls();
    const log: string[] = [];
    setVoicePlayerFactory(() => ({
      play: async () => void log.push("play"),
      pause: () => void log.push("pause"),
      progress: () => 0.25,
      onEnded: () => {},
    }));
    const { app, root } = await openChat({
      timeline: () => [mediaItem(11, VOICE_NOTE, true)],
      media_data: () => new Uint8Array([1, 2, 3]),
    });
    const toggle = () => byId(root, "voice-toggle") as HTMLButtonElement;
    await eventually(() => toggle() !== null && !toggle().disabled);
    toggle().click();
    await flush();
    expect(log).toEqual(["play"]);
    // A page switch unmounts Chats (App.tsx's <Switch>): nothing may keep talking over Contacts.
    disposeApps();
    await flush();
    expect(log).toEqual(["play", "pause"]);
    expect(urls.revoked).toEqual([urls.created[0]]);
  });

  it("locking_revokes_every_media_url", async () => {
    const urls = stubObjectUrls();
    const { app, root } = await openChat({
      timeline: () => [mediaItem(7, PICTURE, true)],
      media_data: () => new Uint8Array([1, 2, 3]),
    });
    await eventually(() => urls.created.length === 1);
    app.emit("app://locked", { reason: "manual" });
    await flush();
    expect(urls.revoked).toEqual([urls.created[0]]);
  });

  it("a_take_whose_stop_was_pressed_still_goes_out_after_a_switch", async () => {
    const voice = stubVoice();
    const sent: InvokeRaw[] = [];
    const { root } = await openChat({
      conversations: () => [CONVERSATION, GROUP_CONVERSATION],
      send_media: (_args, raw) => {
        sent.push(raw!);
        return 45;
      },
      timeline: () => [],
    });
    byId(root, "mic-button")!.click();
    await flush();
    voice.grant();
    await flush();
    voice.clock.set(6_000);
    voice.chunk(7);
    byId(root, "mic-button")!.click(); // stop and send
    expect(voice.recorders[0].stopped).toBe(true);
    // The take is still settling when the user moves to another conversation.
    buttonNamed(root, "Plans").click();
    await flush();
    voice.stopped();
    await eventually(() => sent.length === 1);
    // It goes where it was recorded, not where the user now is.
    expect(sent[0].headers["x-ocn-group-id"]).toBe(GROUP);
    expect(sent[0].headers["x-ocn-kind"]).toBe("3");
  });

  it("a_paste_still_compressing_when_the_user_moves_on_is_dropped", async () => {
    stubPictureSource(300, 200);
    stubCanvas(20_000);
    stubObjectUrls();
    const sent: InvokeRaw[] = [];
    const { root } = await openChat({
      conversations: () => [CONVERSATION, GROUP_CONVERSATION],
      send_media: (_args, raw) => {
        sent.push(raw!);
        return 46;
      },
    });
    paste(root, [{ type: "image/png", file: new File([new Uint8Array(500)], "p.png", { type: "image/png" }) }]);
    // The compression is still out when the user lands in another conversation.
    buttonNamed(root, "Plans").click();
    await flush();
    await settlePicture();
    await flush();
    expect(byId(root, "paste-preview")).toBeNull();
    expect(sent).toEqual([]);
  });

  it("a_failed_save_says_why", async () => {
    stubObjectUrls();
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat({
      timeline: () => [mediaItem(9, PICTURE, true)],
      media_data: () => new Uint8Array([1]),
      save_media: () => Promise.reject({ code: "save_failed", message: "SaveMedia(Io)" }),
    });
    await eventually(() => byId(root, "media-image")?.querySelector("img") != null);
    stubPlugin("plugin:dialog|save", () => "/tmp/pic.webp");
    byId(root, "media-image")!.click();
    await flush();
    byId(root, "viewer-save")!.click();
    await eventually(() => (byId(root, "composer-error")?.textContent ?? "") !== "");
    expect(byId(root, "composer-error")!.textContent).toBe(t("media.error.saveFailed"));
    expect(byId(root, "composer-error")!.textContent).not.toContain("SaveMedia");
  });

  it("a_refused_save_panel_says_why_and_keeps_the_viewer_open", async () => {
    stubObjectUrls();
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat({
      timeline: () => [mediaItem(9, PICTURE, true)],
      media_data: () => new Uint8Array([1]),
    });
    await eventually(() => byId(root, "media-image")?.querySelector("img") != null);
    const picks = stubPlugin("plugin:dialog|save", () =>
      Promise.reject({ code: "invalid_path", message: "Dialog(Refused)" }),
    );
    byId(root, "media-image")!.click();
    await flush();
    byId(root, "viewer-save")!.click();
    await eventually(() => (byId(root, "composer-error")?.textContent ?? "") !== "");
    expect(byId(root, "composer-error")!.textContent).toBe(t("media.error.invalidPath"));
    expect(byId(root, "composer-error")!.textContent).not.toContain("Dialog");
    expect(byId(root, "image-viewer")).not.toBeNull();
    // The viewer covers the composer: the reason is said inside the viewer, where the user is looking.
    expect(byId(root, "viewer-error")!.textContent).toBe(t("media.error.invalidPath"));
    expect(byId(root, "viewer-error")!.textContent).not.toContain("Dialog");
    expect(picks).toHaveLength(1);
  });
});
