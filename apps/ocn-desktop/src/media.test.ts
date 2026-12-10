import { afterEach, describe, expect, it, vi } from "vitest";
import {
  BROWSER_DECODER,
  MAX_PIXELS,
  UnreadablePictureError,
  blobBytes,
  compressImageFile,
  fitInside,
  makeSticker,
  makeThumb,
  setMediaDecoder,
  type DecodedPicture,
  type MediaDecoder,
  type MediaSurface,
} from "./media";

const FILE = new Blob(["pretend this is a phone photo"], { type: "image/jpeg" });

afterEach(() => {
  setMediaDecoder(BROWSER_DECODER);
  vi.restoreAllMocks();
});

/** A decoder for a file stored as `stored` that decodes upright as `upright` (an EXIF-rotated phone photo); logs what was asked of it. */
function decoder(stored: [number, number], upright: [number, number], log: unknown[]): MediaDecoder {
  return {
    size: async () => {
      log.push("size");
      return { width: stored[0], height: stored[1] };
    },
    decode: async () => {
      log.push("decode");
      return { width: upright[0], height: upright[1], close: () => log.push("close") };
    },
  };
}

/** A canvas whose every encode answers a blob of `answer(type, quality, width)` bytes (0 = null), typed as `serves` says; logs its calls. */
function surface(
  answer: (type: string, quality: number, width: number) => number,
  log: unknown[],
  serves: (type: string) => string = (type) => type,
): () => MediaSurface<DecodedPicture> {
  let width = 0;
  return () => ({
    draw: (_source, w, height, matte) => {
      width = w;
      log.push(["draw", w, height, matte]);
    },
    encode: async (type, quality) => {
      log.push(["encode", type, quality]);
      const bytes = answer(type, quality, width);
      return bytes === 0 ? null : new Blob([new Uint8Array(bytes)], { type: serves(type) });
    },
  });
}

async function failure(promise: Promise<unknown>): Promise<unknown> {
  try {
    await promise;
  } catch (err) {
    return err;
  }
  throw new Error("expected a rejection");
}

describe("fitInside", () => {
  it("never_enlarges_and_keeps_a_one_pixel_minimum", () => {
    expect(fitInside(4000, 3000, 1600)).toEqual({ width: 1600, height: 1200 });
    expect(fitInside(3000, 4000, 1600)).toEqual({ width: 1200, height: 1600 });
    expect(fitInside(300, 200, 1600)).toEqual({ width: 300, height: 200 });
    expect(fitInside(1, 5000, 256)).toEqual({ width: 1, height: 256 });
  });
});

describe("compressImageFile", () => {
  it("takes_the_first_quality_that_fits_and_closes_the_picture", async () => {
    const log: unknown[] = [];
    setMediaDecoder(decoder([1600, 1200], [1600, 1200], log));
    const picture = await compressImageFile(FILE, {
      surface: surface((_type, quality) => (quality >= 0.8 ? 600_000 : 400_000), log),
    });
    expect(picture).toEqual({ mime: "image/webp", bytes: expect.any(Uint8Array), width: 1600, height: 1200 });
    expect(picture!.bytes.byteLength).toBe(400_000);
    expect(log).toEqual(["size", "decode", ["draw", 1600, 1200, false], ["encode", "image/webp", 0.8], ["encode", "image/webp", 0.7], "close"]);
  });

  it("falls_back_to_jpeg_at_once_when_the_canvas_answers_a_png", async () => {
    const log: unknown[] = [];
    setMediaDecoder(decoder([1600, 1200], [1600, 1200], log));
    const picture = await compressImageFile(FILE, {
      surface: surface(
        (type, quality) => (type === "image/webp" ? 100 : quality >= 0.8 ? 90_000 : 0),
        log,
        (type) => (type === "image/webp" ? "image/png" : type),
      ),
    });
    expect(picture).toMatchObject({ mime: "image/jpeg", width: 1600, height: 1200 });
    expect(log).toEqual([
      "size",
      "decode",
      ["draw", 1600, 1200, false],
      ["encode", "image/webp", 0.8],
      ["draw", 1600, 1200, true],
      ["encode", "image/jpeg", 0.8],
      "close",
    ]);
  });

  it("steps_the_edge_down_when_no_quality_fits", async () => {
    const log: unknown[] = [];
    setMediaDecoder(decoder([4000, 3000], [4000, 3000], log));
    const picture = await compressImageFile(FILE, {
      surface: surface((_type, _quality, width) => (width <= 900 ? 100_000 : 600_000), log),
    });
    expect(picture).toMatchObject({ mime: "image/webp", width: 900, height: 675 });
    expect(log.filter((entry): entry is unknown[] => Array.isArray(entry) && entry[0] === "draw").map((entry) => entry[1])).toEqual([1600, 1600, 1200, 1200, 900]);
  });

  it("gives_null_when_nothing_fits_and_still_closes_the_picture", async () => {
    const log: unknown[] = [];
    setMediaDecoder(decoder([4000, 3000], [4000, 3000], log));
    expect(await compressImageFile(FILE, { surface: surface(() => 600_000, log) })).toBeNull();
    expect(log.filter((entry) => entry === "decode")).toHaveLength(1);
    expect(log.at(-1)).toBe("close");
  });

  it("never_enlarges_a_small_picture", async () => {
    setMediaDecoder(decoder([300, 200], [300, 200], []));
    const picture = await compressImageFile(FILE, { surface: surface(() => 1000, []) });
    expect(picture).toMatchObject({ width: 300, height: 200 });
  });

  it("reported_dimensions_are_the_upright_ones_not_the_stored_ones", async () => {
    const log: string[] = [];
    setMediaDecoder(decoder([4000, 3000], [3000, 4000], log));
    const picture = await compressImageFile(FILE, { surface: surface(() => 1000, []) });
    expect(picture).toMatchObject({ width: 1200, height: 1600 });
    expect(log.filter((entry) => entry === "decode")).toHaveLength(1);
  });

  it("refuses_more_than_a_hundred_megapixels_before_decoding", async () => {
    const log: string[] = [];
    setMediaDecoder(decoder([12_000, 10_000], [12_000, 10_000], log));
    const err = await failure(compressImageFile(FILE));
    expect(err).toBeInstanceOf(UnreadablePictureError);
    expect(log).toEqual(["size"]);
    expect(MAX_PIXELS).toBe(100_000_000);
  });

  it("an_undecodable_file_is_unreadable", async () => {
    setMediaDecoder({
      size: () => Promise.reject(new Error("not an image")),
      decode: async () => {
        throw new Error("never reached");
      },
    });
    expect(await failure(compressImageFile(FILE))).toBeInstanceOf(UnreadablePictureError);
    setMediaDecoder({
      size: async () => ({ width: 0, height: 0 }),
      decode: async () => {
        throw new Error("never reached");
      },
    });
    expect(await failure(compressImageFile(FILE))).toBeInstanceOf(UnreadablePictureError);
    setMediaDecoder(null);
    expect(await failure(compressImageFile(FILE))).toBeInstanceOf(UnreadablePictureError);
  });
});

describe("makeSticker", () => {
  it("fits_inside_256_px_and_48_kb", async () => {
    setMediaDecoder(decoder([1000, 500], [1000, 500], []));
    const small = await makeSticker(FILE, { surface: surface((_type, quality) => (quality <= 0.5 ? 40_000 : 60_000), []) });
    expect(small).toMatchObject({ mime: "image/webp", width: 256, height: 128 });
    expect(small!.bytes.byteLength).toBe(40_000);
    expect(await makeSticker(FILE, { surface: surface(() => 50_000, []) })).toBeNull();
  });
});

describe("makeThumb", () => {
  it("fits_inside_320_px_and_16_kb", async () => {
    setMediaDecoder(decoder([3_000, 2_000], [3_000, 2_000], []));
    const small = await makeThumb(FILE, { surface: surface((_type, quality) => (quality <= 0.5 ? 8_000 : 20_000), []) });
    expect(small).toMatchObject({ mime: "image/webp", width: 320, height: 213 });
    expect(small!.bytes.byteLength).toBe(8_000);
    expect(await makeThumb(FILE, { surface: surface(() => 17_000, []) })).toBeNull();
  });
});

describe("blobBytes", () => {
  it("reads_a_blob", async () => {
    expect([...(await blobBytes(new Blob([new Uint8Array([1, 2, 3])])))]).toEqual([1, 2, 3]);
  });
});
