// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { pickAvatarImage } from "./avatar";
import { initialCrop, panned, zoomed } from "./avatarCrop";

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const FILE = new Blob(["pretend this is a jpeg"], { type: "image/jpeg" });

/**
 * A canvas that answers every encode with a blob of `sizes[quality]` bytes
 * typed as asked, and logs its calls. `serves` makes a request for one
 * type come back as another (the PNG fallback).
 */
function stubCanvas(
  sizes: Record<string, number>,
  log: unknown[][],
  serves: (type: string) => string = (type) => type,
) {
  const ctx = { drawImage: (...args: unknown[]) => void log.push(args) };
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(ctx as unknown as CanvasRenderingContext2D);
  vi.spyOn(HTMLCanvasElement.prototype, "toBlob").mockImplementation((callback, type, quality) => {
    const served = serves(String(type));
    log.push([`encode ${type} ${quality}`]);
    const bytes = sizes[String(quality)] ?? 0;
    callback?.(bytes === 0 ? null : new Blob([new Uint8Array(bytes)], { type: served }));
  });
}

function stubDecodableImage(width: number, height: number, closed: () => void) {
  vi.stubGlobal("createImageBitmap", async () => ({ width, height, close: closed }));
}

describe("picking a picture", () => {
  it("crops to a centred 128 square, steps the quality down, and answers a webp blob", async () => {
    const log: unknown[][] = [];
    stubCanvas({ "0.9": 16000, "0.8": 9000 }, log);
    let closed = false;
    stubDecodableImage(300, 200, () => void (closed = true));

    const blob = await pickAvatarImage(FILE);

    expect(blob).toBeInstanceOf(Blob);
    expect(blob?.type).toBe("image/webp");
    expect(blob?.size).toBe(9000);
    expect(log[0]).toEqual([expect.anything(), 50, 0, 200, 200, 0, 0, 128, 128]);
    expect(log).toContainEqual(["encode image/webp 0.9"]);
    expect(closed).toBe(true);
  });

  it("draws the square the crop preview chose", async () => {
    const log: unknown[][] = [];
    stubCanvas({ "0.9": 4000 }, log);
    stubDecodableImage(300, 200, () => {});

    // Zoomed to 2 and dragged a quarter box to the left: a 100px square at 75,50.
    const blob = await pickAvatarImage(FILE, panned({ width: 300, height: 200 }, zoomed({ width: 300, height: 200 }, initialCrop(), 2), -0.25, 0));

    expect(blob?.size).toBe(4000);
    expect(log[0]).toEqual([expect.anything(), 75, 50, 100, 100, 0, 0, 128, 128]);
  });

  it("answers a JPEG when the canvas answers WebP with a PNG", async () => {
    const log: unknown[][] = [];
    stubCanvas({ "0.9": 11000 }, log, (type) => (type === "image/webp" ? "image/png" : type));
    stubDecodableImage(300, 200, () => {});

    const blob = await pickAvatarImage(FILE);

    expect(blob?.type).toBe("image/jpeg");
    expect(log).toContainEqual(["encode image/jpeg 0.9"]);
  });

  it("answers null when the picture cannot be made small enough, and still closes the bitmap", async () => {
    const log: unknown[][] = [];
    stubCanvas({}, log);
    let closed = false;
    stubDecodableImage(300, 200, () => void (closed = true));

    expect(await pickAvatarImage(FILE)).toBeNull();
    expect(closed).toBe(true);
  });

  it("rejects a file that is not an image", async () => {
    vi.stubGlobal(
      "createImageBitmap",
      async () => {
        throw new DOMException("The source image could not be decoded.", "InvalidStateError");
      },
    );

    await expect(pickAvatarImage(FILE)).rejects.toThrow("could not be decoded");
  });
});
