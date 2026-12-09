// What the chat page does with a media row beyond showing it (V1.3 spec
// §3.1, §3.2): send the bytes of a picture or a voice note, collect a
// picture as a sticker, save the bytes to a file the user picked.
import { cmd, errorCode, invokeRaw, type StickerAddedDto, type TimelineItemDto } from "./bindings";
import { makeSticker, UnreadablePictureError, type CompressedImage } from "./media";
import { readMedia } from "./mediaUrls";
import type { VoiceTake } from "./voiceRecorder";

/** `media_kind` on the wire (spec §4): a sticker message goes through send_sticker, never here. */
const KIND = { image: "1", voice: "3" } as const;

/** ASCII only: the file system behind the save panel may not be friendly to other names. */
export function mediaFileName(item: TimelineItemDto): string {
  const media = item.media;
  if (media?.kind === "voice") return `voice-${item.localSeq}.m4a`;
  return `image-${item.localSeq}.${media?.mime === "image/jpeg" ? "jpg" : "webp"}`;
}

/** A compressed picture as a message: the bytes are the body, its shape the headers. */
export function sendPicture(groupId: string, picture: CompressedImage): Promise<number> {
  return invokeRaw<number>("send_media", picture.bytes, {
    "x-ocn-group-id": groupId,
    "x-ocn-kind": KIND.image,
    "x-ocn-mime": picture.mime,
    "x-ocn-width": String(picture.width),
    "x-ocn-height": String(picture.height),
  });
}

export function sendVoice(groupId: string, take: VoiceTake): Promise<number> {
  return invokeRaw<number>("send_media", take.bytes, {
    "x-ocn-group-id": groupId,
    "x-ocn-kind": KIND.voice,
    "x-ocn-mime": take.mime,
    // The two size headers are required by the shell; a voice note has neither.
    "x-ocn-width": "0",
    "x-ocn-height": "0",
    "x-ocn-duration-ms": String(take.durationMs),
  });
}

export type CollectOutcome =
  | { kind: "added" | "exists"; stickerId: number }
  | { kind: "tooLarge" | "unreadable" | "gone" };

/** A picture in the timeline as a custom sticker; a sticker row is collected exactly as it
 *  is, and so is an original sent as a file (docs/15 §8.1) — from its thumb. */
export async function collectSticker(item: TimelineItemDto): Promise<CollectOutcome> {
  const media = item.media;
  const mime =
    media !== null && media.kind !== "voice"
      ? media.mime
      : item.attachment?.kind === "image"
        ? item.attachment.thumbMime
        : null;
  if (mime === null) return { kind: "gone" };
  const bytes = await readMedia(item.localSeq);
  if (bytes === null) return { kind: "gone" };
  let sticker: CompressedImage;
  if (media?.kind === "sticker") {
    sticker = {
      mime: media.mime === "image/jpeg" ? "image/jpeg" : "image/webp",
      bytes,
      width: media.width ?? 0,
      height: media.height ?? 0,
    };
  } else {
    let made: CompressedImage | null;
    try {
      made = await makeSticker(new Blob([new Uint8Array(bytes)], { type: mime }));
    } catch (err) {
      if (err instanceof UnreadablePictureError) return { kind: "unreadable" };
      throw err;
    }
    if (made === null) return { kind: "tooLarge" };
    sticker = made;
  }
  const added = await invokeRaw<StickerAddedDto>("sticker_add", sticker.bytes, {
    "x-ocn-mime": sticker.mime,
    "x-ocn-width": String(sticker.width),
    "x-ocn-height": String(sticker.height),
  });
  return { kind: added.added ? "added" : "exists", stickerId: added.stickerId };
}

/** "saved" | "cancelled" | the error code of a failed save. */
export type SaveOutcome = "saved" | "cancelled" | string;

export async function saveMediaAs(item: TimelineItemDto): Promise<SaveOutcome> {
  // A file card saves under its own name — a name, not a path (docs/15 §8.1).
  const attachment = item.attachment;
  const outPath = await cmd.pickBackupLocation(attachment === null ? mediaFileName(item) : attachment.name.replace(/[\\/]/g, "_"));
  if (outPath === null) return "cancelled";
  try {
    await (attachment === null ? cmd.saveMedia(item.localSeq, outPath) : cmd.saveAttachment(item.localSeq, outPath));
    return "saved";
  } catch (err) {
    return errorCode(err);
  }
}
