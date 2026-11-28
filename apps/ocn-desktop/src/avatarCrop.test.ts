import { describe, expect, it } from "vitest";
import { cropBox } from "./avatar";
import { ZOOM_MAX, cropWindow, initialCrop, panned, zoomed } from "./avatarCrop";

const IMG = { width: 300, height: 200 };
/** Crop maths runs in floating point; a window may touch the edge by a rounding hair. */
const HAIR = 1e-9;

describe("crop geometry", () => {
  it("starts on the largest centred square, whatever the picture", () => {
    expect(initialCrop()).toEqual({ zoom: 1, x: 0, y: 0 });
    expect(cropWindow(IMG, initialCrop())).toEqual(cropBox(IMG));
    expect(cropWindow({ width: 120, height: 400 }, initialCrop())).toEqual(cropBox({ width: 120, height: 400 }));
  });

  it("zooms in about the middle of the picture, and never below 1 or above 8", () => {
    expect(zoomed(IMG, initialCrop(), 2.5)).toEqual({ zoom: 2.5, x: 0, y: 0 });
    expect(zoomed(IMG, initialCrop(), 0.5).zoom).toBe(1);
    expect(zoomed(IMG, initialCrop(), 99).zoom).toBe(ZOOM_MAX);
    expect(ZOOM_MAX).toBe(8);
    expect(cropWindow(IMG, zoomed(IMG, initialCrop(), 2))).toEqual({ sx: 100, sy: 50, size: 100 });
  });

  it("pans by a share of the preview box and stops at the picture's edge", () => {
    // 300×200 at zoom 1: a quarter box of extra width either side, no height.
    expect(panned(IMG, initialCrop(), 0.3, 0.2)).toEqual({ zoom: 1, x: 0.25, y: 0 });
    expect(panned(IMG, initialCrop(), -9, 9)).toEqual({ zoom: 1, x: -0.25, y: 0 });
    // Zoomed in, there is room on both axes.
    const corner = panned(IMG, zoomed(IMG, initialCrop(), 2), -9, -9);
    expect(corner).toEqual({ zoom: 2, x: -1, y: -0.5 });
    expect(cropWindow(IMG, corner)).toEqual({ sx: 0, sy: 0, size: 100 });
  });

  it("zooming out pulls a panned window back inside the picture", () => {
    const far = panned(IMG, zoomed(IMG, initialCrop(), 2), 1, 0.5);
    expect(far).toEqual({ zoom: 2, x: 1, y: 0.5 });
    expect(zoomed(IMG, far, 1)).toEqual({ zoom: 1, x: 0.25, y: 0 });
  });

  it("keeps the window a square inside the picture at every zoom and pan", () => {
    for (const img of [{ width: 1, height: 1 }, { width: 4000, height: 3000 }, { width: 120, height: 2000 }]) {
      for (let zoom = 1; zoom <= ZOOM_MAX; zoom += 0.5) {
        for (const [dx, dy] of [[-9, -9], [9, 9], [-9, 9], [0.1, -0.4]]) {
          const window = cropWindow(img, panned(img, zoomed(img, initialCrop(), zoom), dx, dy));
          expect(window.sx).toBeGreaterThanOrEqual(-HAIR);
          expect(window.sy).toBeGreaterThanOrEqual(-HAIR);
          expect(window.sx + window.size).toBeLessThanOrEqual(img.width + HAIR);
          expect(window.sy + window.size).toBeLessThanOrEqual(img.height + HAIR);
          // Whole pixels, so a window may be a hair under the exact side.
          const side = Math.min(img.width, img.height) / zoom;
          expect(window.size).toBeLessThanOrEqual(side);
          expect(window.size).toBeGreaterThan(side - 1);
        }
      }
    }
  });
});
