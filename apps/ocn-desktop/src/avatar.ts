// Avatars, local only (desktop UI round, 2026-11-27). Without the picture
// a contact chose, the tile is a tone derived from the id plus the first
// character of the name. A picture the user picks is cropped and encoded
// on a canvas and kept in localStorage; nothing leaves the device until
// profile sync ships with V1.1-B.
import { createSignal } from "solid-js";

export const AVATAR_SIZE = 128;
/** The ceiling a 128px picture has to fit: a data url of about 20 000 chars. */
export const AVATAR_MAX_BYTES = 15 * 1024;
const STORAGE_PREFIX = "ocn.avatar.";
const QUALITY_STEPS = [0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2];
/** WebP first (smaller); JPEG where a canvas does not really encode WebP. */
export type PictureType = "image/webp" | "image/jpeg";
const FORMATS: readonly PictureType[] = ["image/webp", "image/jpeg"];
const DATA_URL = /^data:image\/(webp|png|jpeg);base64,[A-Za-z0-9+/=]+$/;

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

/** The largest centred square of the image, in source pixels. */
export function cropBox(img: { width: number; height: number }): { sx: number; sy: number; size: number } {
  const size = Math.min(img.width, img.height);
  return { sx: Math.floor((img.width - size) / 2), sy: Math.floor((img.height - size) / 2), size };
}

/** What a canvas gives us; a test supplies its own. `S` is the drawn source. */
export interface AvatarSurface<S = CanvasImageSource> {
  draw(source: S, sx: number, sy: number, size: number): void;
  encode(type: PictureType, quality: number): Promise<Blob | null>;
}

/**
 * Draw the centred square at 128px and encode it, stepping the quality
 * down until it fits the limit. WebP first; a canvas that answers a WebP
 * request with another type (macOS WKWebView falls back to PNG silently)
 * moves on to JPEG at once — a lower quality changes nothing there — and
 * so does a WebP that fits at no quality. JPEG has no alpha, which a
 * photo crop does not need. Null when nothing fits or the image has no
 * pixels.
 */
export async function encodeAvatar<S extends { width: number; height: number }>(
  source: S,
  surface: AvatarSurface<S>,
): Promise<Blob | null> {
  const { sx, sy, size } = cropBox(source);
  if (size <= 0) return null;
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

function blobToDataUrl(blob: Blob): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result));
    reader.onerror = () => reject(reader.error ?? new Error("read failed"));
    reader.readAsDataURL(blob);
  });
}

/**
 * Turn a picked image file into a small WebP (or JPEG) data url. Null
 * when the picture cannot be made small enough in either; rejects when
 * the file is not an image the browser can decode.
 */
export async function pickAvatarImage(file: Blob): Promise<string | null> {
  const bitmap = await createImageBitmap(file);
  try {
    const canvas = document.createElement("canvas");
    canvas.width = AVATAR_SIZE;
    canvas.height = AVATAR_SIZE;
    const blob = await encodeAvatar(bitmap, canvasSurface(canvas));
    return blob ? await blobToDataUrl(blob) : null;
  } finally {
    bitmap.close();
  }
}

const [pictures, setPictures] = createSignal<ReadonlyMap<string, string> | null>(null);

function readStorage(): Map<string, string> {
  const map = new Map<string, string>();
  try {
    for (let i = 0; i < localStorage.length; i += 1) {
      const key = localStorage.key(i);
      if (!key || !key.startsWith(STORAGE_PREFIX)) continue;
      const value = localStorage.getItem(key);
      if (value && DATA_URL.test(value)) map.set(key.slice(STORAGE_PREFIX.length), value);
    }
  } catch {
    // No storage (or none allowed): every avatar is a tone.
  }
  return map;
}

const current = () => pictures() ?? setPictures(readStorage());

/** The picture stored for this id, or null: then the tone is shown. */
export function avatarPicture(id: string): string | null {
  return current().get(id) ?? null;
}

/** False when storage refused the write: nothing changes on screen then. */
export function setAvatar(id: string, dataUrl: string): boolean {
  if (!DATA_URL.test(dataUrl)) return false;
  try {
    localStorage.setItem(STORAGE_PREFIX + id, dataUrl);
  } catch {
    console.warn("avatar picture not stored: storage refused the write");
    return false;
  }
  setPictures(new Map(current()).set(id, dataUrl));
  return true;
}

export function clearAvatar(id: string): void {
  try {
    localStorage.removeItem(STORAGE_PREFIX + id);
  } catch {
    // Nothing to clear where nothing could be stored.
  }
  const next = new Map(current());
  next.delete(id);
  setPictures(next);
}
