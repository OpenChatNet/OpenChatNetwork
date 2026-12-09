// Pictures in the chat (V1.3 spec §3.1, §3.2). A picked or pasted file is
// decoded once, upright, and drawn on a canvas at each candidate size —
// that is what drops the EXIF, the animation and the megapixels — and the
// shell checks the file header of what comes out. The decoder and the
// canvas are injectable: jsdom decodes nothing.
import type { PictureType } from "./avatar";

/** What a sent picture may take (spec §5: the shell refuses more). */
export const IMAGE_MAX_BYTES = 512 * 1024;
export const STICKER_MAX_BYTES = 48 * 1024;
export const STICKER_MAX_DIM = 256;
/** The shell refuses a bigger thumb (docs/15 §3.2). */
export const ATTACHMENT_THUMB_MAX_BYTES = 16 * 1024;
/** More pixels than this is not decoded at all (spec §3.1). */
export const MAX_PIXELS = 100_000_000;
/** The long edge, tried in turn; each gets the whole quality ladder, per format. */
const IMAGE_EDGES = [1600, 1200, 900, 640];
const STICKER_EDGES = [STICKER_MAX_DIM];
const QUALITY_STEPS = [0.8, 0.7, 0.6, 0.5, 0.4, 0.3];
/** WebP first (smaller, keeps transparency); JPEG where a canvas does not really encode WebP. */
const FORMATS: readonly PictureType[] = ["image/webp", "image/jpeg"];

export interface CompressedImage {
  mime: PictureType;
  bytes: Uint8Array;
  /** The picture as sent — upright, whatever the file's EXIF says. */
  width: number;
  height: number;
}

/** A decoded picture at full size; `close` frees the bitmap. */
export interface DecodedPicture {
  width: number;
  height: number;
  close(): void;
}

export interface MediaDecoder {
  /** The stored size, from the file header alone: the megapixel guard runs before any decode. */
  size(file: Blob): Promise<{ width: number; height: number }>;
  /** The picture the right way up (the EXIF orientation applied). */
  decode(file: Blob): Promise<DecodedPicture>;
}

/** What is drawn on and read back, for one decoded picture. */
export interface MediaSurface<S> {
  draw(source: S, width: number, height: number, matte: boolean): void;
  encode(type: PictureType, quality: number): Promise<Blob | null>;
}

export interface MediaDeps {
  /** Null means "nothing can decode here": every file is unreadable. Undefined = the one set with setMediaDecoder. */
  decoder?: MediaDecoder | null;
  /** Makes the canvas for one decoded picture; the default draws on a real canvas. */
  surface?: (source: DecodedPicture) => MediaSurface<DecodedPicture>;
}

/** The file is not a picture this engine can read (or is absurdly large). */
export class UnreadablePictureError extends Error {
  constructor(cause?: unknown) {
    super("the picture could not be read");
    this.cause = cause;
  }
}

export const BROWSER_DECODER: MediaDecoder = {
  size: (file) => {
    const url = URL.createObjectURL(file);
    return new Promise<{ width: number; height: number }>((resolve, reject) => {
      const image = new Image();
      image.onload = () => resolve({ width: image.naturalWidth, height: image.naturalHeight });
      image.onerror = () => reject(new Error("the browser could not load the image header"));
      image.src = url;
    }).finally(() => URL.revokeObjectURL(url));
  },
  decode: async (file) => {
    try {
      return await createImageBitmap(file, { imageOrientation: "from-image" });
    } catch {
      // An engine without the option decodes the plain way.
      return await createImageBitmap(file);
    }
  },
};

let currentDecoder: MediaDecoder | null = BROWSER_DECODER;

/** The test seam: jsdom's Image never loads, so tests answer the size and the decode themselves. */
export function setMediaDecoder(decoder: MediaDecoder | null): void {
  currentDecoder = decoder;
}

/** The size of a `width`×`height` picture whose long edge is at most `edge`; never enlarged. */
export function fitInside(width: number, height: number, edge: number): { width: number; height: number } {
  const longest = Math.max(width, height);
  const scale = longest > edge ? edge / longest : 1;
  return { width: Math.max(1, Math.round(width * scale)), height: Math.max(1, Math.round(height * scale)) };
}

/** Node 18+ (the test runner) has Blob.arrayBuffer(); jsdom 25 does not and reads through FileReader. */
export function blobBytes(blob: Blob): Promise<Uint8Array> {
  if (typeof blob.arrayBuffer === "function") {
    return blob.arrayBuffer().then((buffer) => new Uint8Array(buffer));
  }
  const reader = new FileReader();
  return new Promise((resolve, reject) => {
    reader.onload = () => resolve(new Uint8Array(reader.result as ArrayBuffer));
    reader.onerror = () => reject(reader.error ?? new Error("could not read a Blob"));
    reader.readAsArrayBuffer(blob);
  });
}

/** One size, both formats, the quality ladder: the first encode that fits wins. */
async function encodeEdge(
  source: DecodedPicture,
  width: number,
  height: number,
  surface: MediaSurface<DecodedPicture>,
  limit: number,
): Promise<{ mime: PictureType; bytes: Uint8Array } | null> {
  for (const type of FORMATS) {
    // White under JPEG (no alpha channel); nothing under WebP.
    surface.draw(source, width, height, type === "image/jpeg");
    for (const quality of QUALITY_STEPS) {
      const blob = await surface.encode(type, quality);
      // A canvas that does not really encode WebP hands back a PNG (avatar.ts meets the same): the ladder is over for this format.
      if (blob && blob.type !== "" && blob.type !== type) break;
      if (blob && blob.size > 0 && blob.size <= limit) {
        const bytes = await blobBytes(blob);
        if (bytes.byteLength <= limit) return { mime: type, bytes };
      }
    }
  }
  return null;
}

async function encodePicture(file: Blob, edges: readonly number[], limit: number, deps: MediaDeps): Promise<CompressedImage | null> {
  const decoder = deps.decoder === undefined ? currentDecoder : deps.decoder;
  if (decoder === null) throw new UnreadablePictureError();
  const stored = await decoder.size(file).catch((err: unknown) => {
    throw new UnreadablePictureError(err);
  });
  if (stored.width <= 0 || stored.height <= 0 || stored.width * stored.height > MAX_PIXELS) {
    throw new UnreadablePictureError();
  }
  const picture = await decoder.decode(file).catch((err: unknown) => {
    throw new UnreadablePictureError(err);
  });
  const makeSurface = deps.surface ?? canvasSurface;
  try {
    const surface = makeSurface(picture);
    for (const edge of edges) {
      const { width, height } = fitInside(picture.width, picture.height, edge);
      // One upright decode; the canvas does the scaling to every smaller edge (spec §3.1).
      const fit = await encodeEdge(picture, width, height, surface, limit);
      if (fit) return { ...fit, width, height };
    }
    return null;
  } finally {
    picture.close();
  }
}

/** A picture for a message: null when no size and quality gets under 512 KiB. */
export function compressImageFile(file: Blob, deps: MediaDeps = {}): Promise<CompressedImage | null> {
  return encodePicture(file, IMAGE_EDGES, IMAGE_MAX_BYTES, deps);
}

/** A custom sticker: at most 256 px on the long edge and 48 KiB. */
export function makeSticker(file: Blob, deps: MediaDeps = {}): Promise<CompressedImage | null> {
  return encodePicture(file, STICKER_EDGES, STICKER_MAX_BYTES, deps);
}

/** The thumb of a picture sent as its original (docs/15 §8.1): 320 px on the long edge, 16 KiB. */
export function makeThumb(file: Blob, deps: MediaDeps = {}): Promise<CompressedImage | null> {
  return encodePicture(file, [320], ATTACHMENT_THUMB_MAX_BYTES, deps);
}

/** A real canvas; `draw` sets its size, so one canvas serves every step of the ladder. */
export function canvasSurface(): MediaSurface<DecodedPicture> {
  const canvas = document.createElement("canvas");
  const context = canvas.getContext("2d");
  if (context === null) throw new UnreadablePictureError(new Error("no 2d canvas context"));
  return {
    draw: (source, width, height, matte) => {
      canvas.width = width;
      canvas.height = height;
      if (matte) {
        context.fillStyle = "#fff";
        context.fillRect(0, 0, width, height);
      }
      context.drawImage(source as CanvasImageSource, 0, 0, width, height);
    },
    encode: (type, quality) =>
      new Promise((resolve) => canvas.toBlob((blob) => resolve(blob), type, quality)),
  };
}
