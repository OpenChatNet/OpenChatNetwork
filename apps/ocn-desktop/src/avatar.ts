// Avatars (desktop UI round, 2026-11-27). Without the picture a contact
// chose, the tile is a tone derived from the id plus the first character
// of the name. A picture the user picks is cropped and encoded on a
// canvas and handed to the shell (V1.1-B); nothing is kept here. The
// square comes from the crop preview (avatarCrop.ts): the centred one
// until the user moves it.
import { createSignal } from "solid-js";
import { cropWindow, initialCrop, type Crop } from "./avatarCrop";

export const AVATAR_SIZE = 128;
/** The ceiling a 128px picture has to fit: a data url of about 20 000 chars. */
export const AVATAR_MAX_BYTES = 15 * 1024;
const QUALITY_STEPS = [0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2];
/** WebP first (smaller); JPEG where a canvas does not really encode WebP. */
export type PictureType = "image/webp" | "image/jpeg";
const FORMATS: readonly PictureType[] = ["image/webp", "image/jpeg"];

/** FNV-1a over the UTF-8 bytes, unsigned. Cheap and stable across sessions. */
export function hashId(id: string): number {
  let hash = 2166136261;
  for (const byte of new TextEncoder().encode(id)) {
    hash ^= byte;
    hash = Math.imul(hash, 167776196);
  }
  return hash >>> 0;
}

/** 0..7, the index of the tone. The finalizer spreads the low bits FNV leaves clustered. */
export function avatarTone(id: string): number {
  let h = hashId(id);
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return (h >>> 0) % 8;
}

/** The first character, uppercased; a name without one shows "#". */
export function initialOf(name: string): string {
  const first = Array.from(name.trim())[0] ?? "";
  return first === "" ? "#" : first.toUpperCase();
}

/** A square of the source, in source pixels. */
export interface SourceWindow {
  sx: number;
  sy: number;
  size: number;
}

/** The largest centred square of the image, in source pixels. */
export function cropBox(img: { width: number; height: number }): SourceWindow {
  const size = Math.min(img.width, img.height);
  return { sx: Math.floor((img.width - size) / 2), sy: Math.floor((img.height - size) / 2), size };
}

/** What a canvas gives us; a test supplies its own. `S` is the drawn source. */
export interface AvatarSurface<S = CanvasImageSource> {
  draw(source: S, sx: number, sy: number, size: number): void;
  encode(type: PictureType, quality: number): Promise<Blob | null>;
}

/**
 * Draw the centred square (or the one `window` names) at 128px and
 * encode it, stepping the quality down until it fits the limit. WebP first; a canvas that answers a WebP
 * request with another type (macOS WKWebView falls back to PNG silently)
 * moves on to JPEG at once — a lower quality changes nothing there — and
 * so does a WebP that fits at no quality. JPEG has no alpha, which a
 * photo crop does not need. Null when nothing fits or the image has no
 * pixels.
 */
export async function encodeAvatar<S extends { width: number; height: number }>(
  source: S,
  surface: AvatarSurface<S>,
  window?: SourceWindow,
): Promise<Blob | null> {
  const { sx, sy, size } = window ?? cropBox(source);
  if (size <= 0 || sx < 0 || sy < 0 || sx + size > source.width || sy + size > source.height) return null;
  surface.draw(source, sx, sy, size);
  for (const type of FORMATS) {
    for (const quality of QUALITY_STEPS) {
      const blob = await surface.encode(type, quality);
      // A blob of another type is the canvas's silent fallback, not a
      // smaller picture: the rest of this format's ladder cannot differ.
      if (blob && blob.type !== type) break;
      if (blob && blob.size > 0 && blob.size <= AVATAR_MAX_BYTES) return blob;
    }
  }
  return null;
}

function canvasSurface(canvas: HTMLCanvasElement): AvatarSurface<ImageBitmap> {
  const ctx = canvas.getContext("2d");
  return {
    draw: (source, sx, sy, size) => ctx?.drawImage(source, sx, sy, size, size, 0, 0, AVATAR_SIZE, AVATAR_SIZE),
    encode: (type, quality) =>
      new Promise((resolve) => canvas.toBlob(resolve, type, quality)),
  };
}

/** The pixel size of a picked file; rejects when it is not an image the browser can decode. */
export async function avatarImageSize(file: Blob): Promise<{ width: number; height: number }> {
  const bitmap = await createImageBitmap(file);
  try {
    return { width: bitmap.width, height: bitmap.height };
  } finally {
    bitmap.close();
  }
}

/**
 * Turn a picked image file into a small WebP (or JPEG) blob of the square
 * `crop` names (the centred one by default). Null when the picture cannot
 * be made small enough in either; rejects when the file is not an image
 * the browser can decode.
 */
export async function pickAvatarImage(file: Blob, crop: Crop = initialCrop()): Promise<Blob | null> {
  const bitmap = await createImageBitmap(file);
  try {
    const canvas = document.createElement("canvas");
    canvas.width = AVATAR_SIZE;
    canvas.height = AVATAR_SIZE;
    return encodeAvatar(bitmap, canvasSurface(canvas), cropWindow(bitmap, crop));
  } finally {
    bitmap.close();
  }
}
