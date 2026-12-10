// Files and original pictures in the chat (docs/15 §8.1). Only a path
// crosses to the shell, never the file: the page names it through
// `attachment_info`, and reads it here once — for the thumb, when it is a
// picture that decodes.
import { cmd, invokeBytes, invokeRaw, type TimelineItemDto } from "./bindings";
import { makeThumb, UnreadablePictureError, type CompressedImage } from "./media";

/** What this side sends (docs/15 §2): the chat layer refuses more. */
export const ATTACHMENT_MAX_BYTES = 20 * 1024 * 1024;

/** `attachment_kind` on the wire: a plain file, or a picture as its original. */
const KIND = { file: "1", image: "2" } as const;

/** The card's words for `ATTACHMENT_*` (ocn-client store), as a report carries them. */
const STATES = ["uploading", "remote", "downloading", "ready", "failed"] as const;

/** Its row after a transfer report: patched in place, never read again. A row past its expiry stays so. */
export function withAttachmentState(
  item: TimelineItemDto,
  state: number,
  transferredBytes: number,
  failCode: number,
): TimelineItemDto {
  const attachment = item.attachment;
  if (attachment === null || attachment.state === "expired") return item;
  return { ...item, attachment: { ...attachment, state: STATES[state] ?? "failed", transferredBytes, failCode } };
}

/** A picked file as this side sends it: `thumb` is set only for a picture that goes as its original. */
export interface PickedFile {
  path: string;
  name: string;
  mime: string;
  image: boolean;
  thumb: CompressedImage | null;
}

/**
 * The file at `path` (an absolute path the open panel answered): a picture
 * that yields a thumb is sent as its original, anything else as a plain
 * file — a picture that does not decode, or whose thumb does not fit in
 * 16 KiB, is a plain file too. "tooLarge" past the cap.
 */
export async function prepareAttachment(path: string): Promise<PickedFile | "tooLarge"> {
  const info = await cmd.attachmentInfo(path);
  if (info.size > ATTACHMENT_MAX_BYTES) return "tooLarge";
  const picked: PickedFile = { path, name: info.name, mime: info.mime, image: false, thumb: null };
  if (info.mime.startsWith("image/")) {
    const bytes = await invokeBytes("attachment_preview", { path });
    if (bytes.byteLength > 0) {
      let thumb: CompressedImage | null;
      try {
        thumb = await makeThumb(new Blob([new Uint8Array(bytes)], { type: info.mime }));
      } catch (err) {
        if (!(err instanceof UnreadablePictureError)) throw err;
        thumb = null;
      }
      if (thumb !== null) {
        picked.image = true;
        picked.thumb = thumb;
      }
    }
  }
  return picked;
}

/** A file as a message: the thumb's bytes are the body (empty for a plain file), the rest is headers. */
export function sendAttachment(groupId: string, file: PickedFile): Promise<number> {
  const headers: Record<string, string> = {
    "x-ocn-group-id": groupId,
    // A header is ASCII only: the user's path and name travel percent-encoded (docs/15 §7.1).
    "x-ocn-path": encodeURIComponent(file.path),
    "x-ocn-name": encodeURIComponent(file.name),
    "x-ocn-mime": file.mime,
    "x-ocn-kind": file.image ? KIND.image : KIND.file,
  };
  if (file.thumb !== null) headers["x-ocn-thumb-mime"] = file.thumb.mime;
  return invokeRaw<number>("send_attachment", file.thumb?.bytes ?? new Uint8Array(), headers);
}
