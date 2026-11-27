// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { pickAvatarImage } from "./avatar";
import { memoryStorage } from "./testStorage";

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
  it("crops to a centred 128 square, steps the quality down, and keeps a webp data url", async () => {
    vi.stubGlobal("localStorage", memoryStorage());
    const log: unknown[][] = [];
    stubCanvas({ "0.9": 16000, "0.8": 9000 }, log);
    let closed = false;
    stubDecodableImage(300, 200, () => void (closed = true));

    const url = await pickAvatarImage(FILE);

    expect(url).toMatch(/^data:image\/webp;base64,/);
    expect(log[0]).toEqual([expect.anything(), 50, 0, 200, 200, 0, 0, 128, 128]);
    expect(log).toContainEqual(["encode image/webp 0.9"]);
    expect(closed).toBe(true);
  });

  it("stores a JPEG when the canvas answers WebP with a PNG", async () => {
    vi.stubGlobal("localStorage", memoryStorage());
    const log: unknown[][] = [];
    stubCanvas({ "0.9": 11000 }, log, (type) => (type === "image/webp" ? "image/png" : type));
    stubDecodableImage(300, 200, () => {});

    const url = await pickAvatarImage(FILE);

    expect(url).toMatch(/^data:image\/jpeg;base64,/);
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
