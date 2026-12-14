// Files and original pictures in the chat (docs/15 §8.1). Only a path
// crosses to the shell, never the file: the page names it through
// `attachment_info`, and reads it here once — for the thumb, when it is a
// picture that decodes.
import { cmd, invokeBytes, invokeRaw, type TimelineItemDto } from "./bindings";
import { makeThumb, UnreadablePictureError, type CompressedImage } from "./media";

/** The largest file this app sends at all, switches or not (spec 2026-12-12 §0 ruling 4). */
export const ATTACHMENT_MAX_BYTES = 4 * 1024 * 1024 * 1024;
/** What goes over the relays; past it a file only travels by LAN direct transfer. */
export const ATTACHMENT_RELAY_MAX_BYTES = 20 * 1024 * 1024;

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

/** A LAN direct transfer report on a row: the byte count and, on a row this
 *  device sent, how many peers have the file (spec 2026-12-12 §8). The
 *  state does not move here: a row being pulled stays `remote` until it is
 *  verified and on disk. */
export function withDirectState(
  item: TimelineItemDto,
  transferredBytes: number,
  receivedBy: number,
): TimelineItemDto {
  if (!item.attachment) return item;
  return { ...item, attachment: { ...item.attachment, transferredBytes, receivedBy } };
}

/** A byte count as `12.3 MB` (binary units, letters shared by every UI language). */
export function rateText(bytesPerSec: number): string {
  const units = ["B", "KB", "MB", "GB"];
  let value = Math.max(0, bytesPerSec);
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${unit === 0 ? value : value.toFixed(1)} ${units[unit]}`;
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
 * 16 KiB, is a plain file too. "tooLarge" past the cap. "needsLanDirect":
 *  over the relay limit while LAN direct transfer is off (spec 2026-12-12
 *  §8 "picking a file").
 */
export type PreparedAttachment = PickedFile | "tooLarge" | "needsLanDirect";

export async function prepareAttachment(path: string): Promise<PreparedAttachment> {
  const info = await cmd.attachmentInfo(path);
  if (info.size > ATTACHMENT_MAX_BYTES) return "tooLarge";
  if (info.size > ATTACHMENT_RELAY_MAX_BYTES && !(await cmd.serviceStatus()).lanDirect) return "needsLanDirect";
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
