// What a file card says while the file travels by LAN direct transfer
// (spec 2026-12-12 §1.2). Pure wording: the card owns nothing but the call.
import { createEffect, createSignal } from "solid-js";
import type { AttachmentDto } from "../bindings";
import { rateText } from "../attachments";
import { t } from "../i18n";

/** A `remote` row's wait reasons while the pull has not started (spec §6). */
export const DIRECT_WAIT_SENDER = 9007;
export const DIRECT_WAIT_NOT_ON_LAN = 9008;

/** A rate is claimed only over this much of a pull: one report says nothing about speed. */
const RATE_SPAN_MS = 1_000;

/**
 * Bytes a second of a pull, from the reports that moved `transferredBytes`.
 * Measured from the first report of the pull; a count back at 0 starts a
 * new one. 0 until a whole second was seen, so none is made up.
 */
export function createPullRate(transferredBytes: () => number): () => number {
  const [bytesPerSec, setBytesPerSec] = createSignal(0);
  let origin: { bytes: number; atMs: number } | null = null;
  createEffect(() => {
    const bytes = transferredBytes();
    const now = Date.now();
    if (bytes === 0) origin = null;
    if (origin === null) origin = { bytes, atMs: now };
    const spanMs = now - origin.atMs;
    setBytesPerSec(spanMs >= RATE_SPAN_MS ? Math.max(0, ((bytes - origin.bytes) * 1000) / spanMs) : 0);
  });
  return bytesPerSec;
}

/** What is left of a pull, in the unit its length calls for. */
function leftText(remainingBytes: number, bytesPerSec: number): string {
  const seconds = Math.ceil(remainingBytes / bytesPerSec);
  if (seconds < 60) return t("chat.file.leftSeconds", { n: seconds });
  if (seconds < 3600) return t("chat.file.leftMinutes", { n: Math.ceil(seconds / 60) });
  return t("chat.file.leftHours", { n: Math.ceil(seconds / 3600) });
}

const receivedCount = (received: number, total: number) => t("chat.file.receivedCount", { received, total });

/** The receiver's line: the row stays `remote` while it is pulled. */
function receivedStatus(attachment: AttachmentDto, bytesPerSec: number): string | null {
  if (attachment.state !== "remote") return null;
  if (attachment.failCode === DIRECT_WAIT_SENDER) return t("chat.file.waitingSender");
  if (attachment.failCode === DIRECT_WAIT_NOT_ON_LAN) return t("chat.file.notOnLan");
  if (attachment.transferredBytes === 0 || bytesPerSec <= 0) return t("chat.file.receivingPlain");
  return t("chat.file.receiving", {
    speed: rateText(bytesPerSec),
    left: leftText(attachment.plainSize - attachment.transferredBytes, bytesPerSec),
  });
}

/** The sender's line: who has the file, out of the group's other members. */
function sentStatus(attachment: AttachmentDto): string | null {
  if (attachment.state !== "ready") return null;
  if (attachment.failCode === DIRECT_WAIT_SENDER) return t("chat.file.senderWaiting");
  // One recipient says "received"; a group counts, and a count starts at 0/N.
  if (attachment.memberCount > 1) return receivedCount(attachment.receivedBy, attachment.memberCount);
  if (attachment.receivedBy > 0) return t("chat.file.received");
  // "Receiving" only while a pull is under way: bytes moved, and not the whole file yet.
  const pulling = attachment.transferredBytes > 0 && attachment.transferredBytes < attachment.plainSize;
  return pulling ? t("chat.file.sending") : t("chat.file.sentDirect");
}

/** The card's line for a direct-only row; null where the ordinary line stands
 *  (a failure, a small file, a state these rules do not cover). */
export function directStatus(attachment: AttachmentDto, inbound: boolean, bytesPerSec: number): string | null {
  if (!attachment.directOnly || attachment.state === "failed") return null;
  return inbound ? receivedStatus(attachment, bytesPerSec) : sentStatus(attachment);
}
