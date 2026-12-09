// @vitest-environment jsdom
// What this side sends for a file (docs/15 §8.1): a picture that yields a
// thumb goes as its original, anything else as a plain file; only a path
// crosses to the shell, and what crosses back is patched into the row.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AttachmentDto, TimelineItemDto } from "./bindings";
import { prepareAttachment, sendAttachment, withAttachmentState, type PickedFile } from "./attachments";
import { setMediaDecoder } from "./media";
import { GROUP, installDomStubs, MESSAGE, stubCanvas, stubPictureSource, stubTauri } from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const PREVIEW = new Uint8Array(1_000);

const info = (over: Record<string, unknown> = {}) => ({ name: "notes.txt", mime: "text/plain", size: 12, ...over });

const NOTES: AttachmentDto = {
  name: "notes.txt",
  mime: "text/plain",
  plainSize: 12,
  kind: "file",
  state: "uploading",
  transferredBytes: 0,
  expiresAtMs: 0,
  failCode: 0,
  thumbMime: null,
};

describe("attachments", () => {
  it("a_plain_file_goes_as_it_is_and_is_never_previewed", async () => {
    let previews = 0;
    stubTauri({
      attachment_info: () => info(),
      attachment_preview: () => {
        previews += 1;
        return PREVIEW;
      },
    });
    expect(await prepareAttachment("/tmp/notes.txt")).toEqual({
      path: "/tmp/notes.txt",
      name: "notes.txt",
      mime: "text/plain",
      image: false,
      thumb: null,
    });
    expect(previews).toBe(0);
  });

  it("a_picture_that_decodes_goes_as_its_original_with_a_320_px_thumb", async () => {
    stubPictureSource(3_000, 2_000);
    stubCanvas(10_000);
    stubTauri({
      attachment_info: () => info({ name: "holiday.jpg", mime: "image/jpeg", size: 4_000_000 }),
      attachment_preview: () => PREVIEW,
    });
    expect(await prepareAttachment("/tmp/holiday.jpg")).toEqual({
      path: "/tmp/holiday.jpg",
      name: "holiday.jpg",
      mime: "image/jpeg",
      image: true,
      thumb: { mime: "image/webp", bytes: new Uint8Array(10_000), width: 320, height: 213 },
    });
  });

  it("a_picture_that_does_not_decode_is_a_plain_file", async () => {
    setMediaDecoder({
      size: () => Promise.reject(new Error("not a picture")),
      decode: async () => {
        throw new Error("never reached");
      },
    });
    stubTauri({
      attachment_info: () => info({ name: "broken.png", mime: "image/png" }),
      attachment_preview: () => PREVIEW,
    });
    expect(await prepareAttachment("/tmp/broken.png")).toMatchObject({ image: false, thumb: null, name: "broken.png" });
  });

  it("a_picture_whose_thumb_does_not_fit_16_kb_is_a_plain_file", async () => {
    stubPictureSource(3_000, 2_000);
    stubCanvas(20_000);
    stubTauri({
      attachment_info: () => info({ name: "grain.png", mime: "image/png", size: 900_000 }),
      attachment_preview: () => PREVIEW,
    });
    expect(await prepareAttachment("/tmp/grain.png")).toMatchObject({ image: false, thumb: null });
  });

  it("a_picture_the_shell_answers_nothing_for_is_a_plain_file", async () => {
    stubTauri({
      attachment_info: () => info({ name: "a.png", mime: "image/png" }),
      attachment_preview: () => new Uint8Array(),
    });
    expect(await prepareAttachment("/tmp/a.png")).toMatchObject({ image: false, thumb: null });
  });

  it("a_file_over_20_mb_is_too_large", async () => {
    let previews = 0;
    stubTauri({
      attachment_info: () => info({ mime: "image/png", size: 20 * 1024 * 1024 + 1 }),
      attachment_preview: () => {
        previews += 1;
        return PREVIEW;
      },
    });
    expect(await prepareAttachment("/tmp/big.png")).toBe("tooLarge");
    expect(previews).toBe(0);
  });

  it("the_thumb_is_the_body_and_the_rest_headers_with_the_path_and_the_name_encoded", async () => {
    const sent: { bytes: Uint8Array; headers: Record<string, string> }[] = [];
    stubTauri({
      send_attachment: (_args, raw) => {
        sent.push(raw!);
        return 41;
      },
    });
    const plain: PickedFile = { path: "/tmp/notes.txt", name: "notes.txt", mime: "text/plain", image: false, thumb: null };
    expect(await sendAttachment(GROUP, plain)).toBe(41);
    expect(sent[0].bytes.byteLength).toBe(0);
    expect(sent[0].headers).toEqual({
      "x-ocn-group-id": GROUP,
      "x-ocn-path": "%2Ftmp%2Fnotes.txt",
      "x-ocn-name": "notes.txt",
      "x-ocn-mime": "text/plain",
      "x-ocn-kind": "1",
    });
    const original: PickedFile = {
      path: "/Users/me/Pictures/Résumé.jpg",
      name: "Résumé.jpg",
      mime: "image/jpeg",
      image: true,
      thumb: { mime: "image/webp", bytes: new Uint8Array([7, 7]), width: 320, height: 213 },
    };
    expect(await sendAttachment(GROUP, original)).toBe(41);
    expect([...sent[1].bytes]).toEqual([7, 7]);
    // A header is ASCII only: the path and the name travel percent-encoded.
    expect(sent[1].headers["x-ocn-path"]).toBe(encodeURIComponent("/Users/me/Pictures/Résumé.jpg"));
    expect(decodeURIComponent(sent[1].headers["x-ocn-name"])).toBe("Résumé.jpg");
    expect(sent[1].headers["x-ocn-kind"]).toBe("2");
    expect(sent[1].headers["x-ocn-thumb-mime"]).toBe("image/webp");
  });

  it("a_transfer_report_patches_the_row_and_leaves_an_expired_one_alone", () => {
    const row: TimelineItemDto = { ...MESSAGE, body: "", attachment: NOTES };
    expect(withAttachmentState(row, 3, 12, 0).attachment).toMatchObject({ state: "ready", transferredBytes: 12 });
    expect(withAttachmentState(row, 4, 5, 5004).attachment).toMatchObject({ state: "failed", failCode: 5004 });
    // A state this page does not know is a failure, not a stuck card.
    expect(withAttachmentState(row, 9, 5, 0).attachment?.state).toBe("failed");
    expect(withAttachmentState({ ...row, attachment: null }, 3, 12, 0).attachment).toBeNull();
    const expired: TimelineItemDto = { ...row, attachment: { ...NOTES, state: "expired" } };
    expect(withAttachmentState(expired, 3, 12, 0)).toBe(expired);
  });
});
