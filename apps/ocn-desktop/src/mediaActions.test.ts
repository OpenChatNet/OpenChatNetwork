// @vitest-environment jsdom
// What the chat page does with a media row (V1.3 spec §3.1, §3.2): the
// bytes travel as the body, the shape as headers; a picture becomes a
// sticker; the bytes are saved where the user asked.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { TimelineItemDto } from "./bindings";
import type { CompressedImage } from "./media";
import { setMediaDecoder } from "./media";
import { collectSticker, mediaFileName, saveMediaAs, sendPicture, sendVoice } from "./mediaActions";
import {
  installDomStubs,
  MESSAGE,
  stubCanvas,
  stubPlugin,
  stubPictureSource,
  stubTauri,
  type CommandTable,
  type InvokeRaw,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

function row(
  localSeq: number,
  kind: "image" | "sticker" | "voice",
  mime = "image/webp",
  width: number | null = 800,
  height: number | null = 600,
): TimelineItemDto {
  return { ...MESSAGE, localSeq, body: "", media: { kind, mime, width, height, durationMs: kind === "voice" ? 5_000 : null } };
}

const picture: CompressedImage = { mime: "image/webp", bytes: new Uint8Array([1, 2]), width: 300, height: 200 };

/** Installs `over`; every raw body handed to `send_media` or `sticker_add` is recorded under its command name. */
function table(over: CommandTable = {}): Record<string, InvokeRaw[]> {
  const raw: Record<string, InvokeRaw[]> = {};
  const commands: CommandTable = {};
  for (const [name, answer] of Object.entries(over)) {
    commands[name] = (args, body) => {
      if (body !== undefined) (raw[name] ??= []).push(body);
      return answer(args, body);
    };
  }
  stubTauri(commands);
  return raw;
}

describe("media actions", () => {
  it("names_the_file_after_the_row", () => {
    expect(mediaFileName(row(9, "image", "image/jpeg"))).toBe("image-9.jpg");
    expect(mediaFileName(row(10, "image"))).toBe("image-10.webp");
    expect(mediaFileName(row(11, "voice"))).toBe("voice-11.m4a");
  });

  it("sends_a_picture_and_a_voice_note_with_their_shape_as_headers", async () => {
    const raw = table({
      send_media: () => 41,
      sticker_add: () => ({ stickerId: 3, added: true }),
    });
    expect(await sendPicture("ab", picture)).toBe(41);
    expect([...raw.send_media[0].bytes]).toEqual([1, 2]);
    expect(raw.send_media[0].headers).toEqual({
      "x-ocn-group-id": "ab",
      "x-ocn-kind": "1",
      "x-ocn-mime": "image/webp",
      "x-ocn-width": "300",
      "x-ocn-height": "200",
    });
    expect(
      await sendVoice("ab", { mime: "audio/mp4", bytes: new Uint8Array([9]), durationMs: 5_000 }),
    ).toBe(41);
    expect(raw.send_media).toHaveLength(2);
    expect(raw.send_media[1].headers).toEqual({
      "x-ocn-group-id": "ab",
      "x-ocn-kind": "3",
      "x-ocn-mime": "audio/mp4",
      "x-ocn-width": "0",
      "x-ocn-height": "0",
      "x-ocn-duration-ms": "5000",
    });
  });

  it("collects_a_sticker_row_exactly_as_it_is", async () => {
    const raw = table({ sticker_add: () => ({ stickerId: 3, added: true }), media_data: () => new Uint8Array(1000) });
    expect(await collectSticker(row(9, "sticker", "image/webp", 128, 64))).toEqual({ kind: "added", stickerId: 3 });
    expect(raw.sticker_add[0].bytes.byteLength).toBe(1000);
    expect(raw.sticker_add[0].headers).toEqual({ "x-ocn-mime": "image/webp", "x-ocn-width": "128", "x-ocn-height": "64" });
  });

  it("collects_a_picture_compressed_to_sticker_size", async () => {
    stubPictureSource(800, 600);
    stubCanvas(40_000);
    const raw = table({ sticker_add: () => ({ stickerId: 4, added: true }), media_data: () => new Uint8Array(1000) });
    expect(await collectSticker(row(9, "image"))).toEqual({ kind: "added", stickerId: 4 });
    expect(raw.sticker_add[0].bytes.byteLength).toBe(40_000);
    expect(raw.sticker_add[0].headers).toEqual({ "x-ocn-mime": "image/webp", "x-ocn-width": "256", "x-ocn-height": "192" });
  });

  it("a_picture_the_library_already_holds_is_exists", async () => {
    table({ sticker_add: () => ({ stickerId: 7, added: false }), media_data: () => new Uint8Array(1000) });
    expect(await collectSticker(row(9, "sticker", "image/webp", 64, 64))).toEqual({ kind: "exists", stickerId: 7 });
  });

  it("a_picture_that_will_not_shrink_to_48_kb_is_too_large", async () => {
    stubPictureSource(800, 600);
    stubCanvas(60_000);
    const add = vi.fn(() => ({ stickerId: 1, added: true }));
    table({ sticker_add: add, media_data: () => new Uint8Array(1000) });
    expect(await collectSticker(row(9, "image"))).toEqual({ kind: "tooLarge" });
    expect(add).not.toHaveBeenCalled();
  });

  it("a_picture_that_cannot_be_decoded_is_unreadable", async () => {
    setMediaDecoder({
      size: () => Promise.reject(new Error("not a picture")),
      decode: async () => {
        throw new Error("never reached");
      },
    });
    table({ media_data: () => new Uint8Array(1000) });
    expect(await collectSticker(row(9, "image"))).toEqual({ kind: "unreadable" });
  });

  it("a_row_whose_bytes_are_gone_is_gone", async () => {
    table({ media_data: () => new Uint8Array() });
    expect(await collectSticker(row(9, "image"))).toEqual({ kind: "gone" });
    expect(await collectSticker(row(9, "voice"))).toEqual({ kind: "gone" });
  });

  it("saves_to_the_picked_path", async () => {
    const saves: unknown[] = [];
    stubTauri({ save_media: (args) => saves.push(args) });
    const picks = stubPlugin("plugin:dialog|save", () => "/tmp/pic.webp");
    expect(await saveMediaAs(row(9, "image"))).toBe("saved");
    expect(picks[0][1]).toEqual({ options: { defaultPath: "image-9.webp" } });
    expect(saves).toEqual([{ localSeq: 9, outPath: "/tmp/pic.webp" }]);
  });

  it("a_cancelled_panel_saves_nothing", async () => {
    const saves: unknown[] = [];
    stubTauri({ save_media: (args) => saves.push(args) });
    stubPlugin("plugin:dialog|save", () => null);
    expect(await saveMediaAs(row(9, "voice"))).toBe("cancelled");
    expect(saves).toEqual([]);
  });

  it("a_failed_save_hands_back_its_code", async () => {
    stubTauri({ save_media: () => Promise.reject({ code: "save_failed", message: "disk full" }) });
    stubPlugin("plugin:dialog|save", () => "/tmp/pic.webp");
    expect(await saveMediaAs(row(9, "image"))).toBe("save_failed");
  });
});
