import { describe, expect, it } from "vitest";
import {
  AVATAR_MAX_BYTES,
  AVATAR_SIZE,
  avatarTone,
  cropBox,
  encodeAvatar,
  hashId,
  initialOf,
  type AvatarSurface,
  type PictureType,
} from "./avatar";
describe("avatar tone and initial", () => {
  it("derives one tone out of eight from the id, the same every time, and spreads ids over the tones", () => {
    expect(hashId("ab".repeat(32))).toBe(1956877720);
    expect(avatarTone("ab".repeat(32))).toBe(3);
    for (const id of ["", "x", "cd".repeat(32), "ef".repeat(32)]) {
      expect(avatarTone(id)).toBeGreaterThanOrEqual(0);
      expect(avatarTone(id)).toBeLessThan(8);
      expect(avatarTone(id)).toBe(avatarTone(id));
    }
    const tones = new Set("abcdefghijklmnop".split("").map(avatarTone));
    expect(tones.size).toBeGreaterThan(4);
  });

  it("takes the first character of the name, uppercased; # when there is none", () => {
    expect(initialOf("alice")).toBe("A");
    expect(initialOf("王小明")).toBe("王");
    expect(initialOf("  ")).toBe("#");
    expect(initialOf("")).toBe("#");
  });
});

describe("picture encoding", () => {
  /**
   * A surface that logs every call and answers each `type quality` with a
   * blob of the given size, typed as asked. `answers` overrides the type a
   * request comes back as (the PNG fallback of a canvas without WebP).
   */
  function surfaceReporting(
    sizes: Record<string, number>,
    log: string[],
    answers: Partial<Record<PictureType, string>> = {},
  ): AvatarSurface<{ width: number; height: number }> {
    return {
      draw: (_source, sx, sy, size) => void log.push(`draw ${sx},${sy} ${size}`),
      encode: async (type, quality) => {
        log.push(`encode ${type} ${quality}`);
        const bytes = sizes[`${type} ${quality}`] ?? sizes[String(quality)] ?? 0;
        return bytes === 0 ? null : new Blob([new Uint8Array(bytes)], { type: answers[type] ?? type });
      },
    };
  }

  it("crops the largest centred square", () => {
    expect(cropBox({ width: 300, height: 200 })).toEqual({ sx: 50, sy: 0, size: 200 });
    expect(cropBox({ width: 120, height: 400 })).toEqual({ sx: 0, sy: 140, size: 120 });
    expect(cropBox({ width: 128, height: 128 })).toEqual({ sx: 0, sy: 0, size: 128 });
  });

  it("steps the quality down until the picture fits the size limit", async () => {
    const log: string[] = [];
    const blob = await encodeAvatar(
      { width: 300, height: 200 },
      surfaceReporting({ "0.9": 16000, "0.8": 16000, "0.7": 9000 }, log),
    );
    expect(blob?.size).toBe(9000);
    expect(blob?.type).toBe("image/webp");
    expect(log).toEqual(["draw 50,0 200", "encode image/webp 0.9", "encode image/webp 0.8", "encode image/webp 0.7"]);
    expect(AVATAR_MAX_BYTES).toBe(15 * 1024);
    expect(AVATAR_SIZE).toBe(128);
  });

  it("keeps the first quality that fits", async () => {
    const log: string[] = [];
    const blob = await encodeAvatar({ width: 128, height: 128 }, surfaceReporting({ "0.9": 4000 }, log));
    expect(blob?.size).toBe(4000);
    expect(log).toEqual(["draw 0,0 128", "encode image/webp 0.9"]);
  });

  it("falls back to JPEG at once when the canvas answers WebP with a PNG", async () => {
    // macOS WKWebView without WebP encoding hands back a PNG whatever the
    // quality: no lower quality will change that, so the rest of the WebP
    // ladder is skipped and JPEG starts at the top.
    const log: string[] = [];
    const blob = await encodeAvatar(
      { width: 128, height: 128 },
      surfaceReporting({ "0.9": 30000, "image/jpeg 0.9": 12000 }, log, { "image/webp": "image/png" }),
    );
    expect(blob?.type).toBe("image/jpeg");
    expect(blob?.size).toBe(12000);
    expect(log).toEqual(["draw 0,0 128", "encode image/webp 0.9", "encode image/jpeg 0.9"]);
  });

  it("falls back to JPEG and steps its quality down when no WebP quality fits", async () => {
    const log: string[] = [];
    const blob = await encodeAvatar(
      { width: 128, height: 128 },
      surfaceReporting({ "0.9": 16000, "0.8": 16000, "image/jpeg 0.7": 8000 }, log),
    );
    expect(blob?.type).toBe("image/jpeg");
    expect(blob?.size).toBe(8000);
    expect(log.filter((l) => l.includes("image/webp"))).toHaveLength(8);
    expect(log.slice(-3)).toEqual(["encode image/jpeg 0.9", "encode image/jpeg 0.8", "encode image/jpeg 0.7"]);
  });

  it("gives up when neither format fits", async () => {
    const log: string[] = [];
    expect(await encodeAvatar({ width: 128, height: 128 }, surfaceReporting({}, log))).toBeNull();
    expect(log.filter((l) => l.startsWith("encode"))).toHaveLength(16);
  });

  it("refuses an image without pixels before touching the canvas", async () => {
    const log: string[] = [];
    expect(await encodeAvatar({ width: 0, height: 10 }, surfaceReporting({}, log))).toBeNull();
    expect(log).toEqual([]);
  });

  it("draws the square chosen in the crop preview instead of the centred one", async () => {
    const log: string[] = [];
    const blob = await encodeAvatar(
      { width: 300, height: 200 },
      surfaceReporting({ "0.9": 4000 }, log),
      { sx: 75, sy: 50, size: 100 },
    );
    expect(blob?.size).toBe(4000);
    expect(log).toEqual(["draw 75,50 100", "encode image/webp 0.9"]);
  });

  it("refuses a chosen square that is not inside the picture before touching the canvas", async () => {
    const log: string[] = [];
    for (const window of [
      { sx: -1, sy: 0, size: 10 },
      { sx: 0, sy: 190, size: 11 },
      { sx: 0, sy: 0, size: 0 },
    ]) {
      expect(await encodeAvatar({ width: 300, height: 200 }, surfaceReporting({}, log), window)).toBeNull();
    }
    expect(log).toEqual([]);
  });
});
