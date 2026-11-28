// The crop of a picked avatar picture (acceptance 2026-11-28): a square
// window over the source, placed by the user in a round preview. Pure
// maths, so the preview (CSS) and the canvas (drawImage) agree on what
// the avatar will show.
export const ZOOM_MIN = 1;
export const ZOOM_MAX = 8;

/**
 * `zoom` 1 shows the whole shorter side; `x` and `y` move the picture's
 * centre off the box centre, each as a share of the box side.
 */
export interface Crop {
  zoom: number;
  x: number;
  y: number;
}

export function initialCrop(): Crop {
  return { zoom: 1, x: 0, y: 0 };
}

type Size = { width: number; height: number };

/** How far the centre may move on each axis before the box shows past the picture's edge. */
function reach(img: Size, zoom: number): { x: number; y: number } {
  const side = Math.min(img.width, img.height) / zoom;
  return { x: (img.width / side - 1) / 2, y: (img.height / side - 1) / 2 };
}

function clamp(img: Size, crop: Crop): Crop {
  const zoom = Math.min(ZOOM_MAX, Math.max(ZOOM_MIN, crop.zoom));
  const limit = reach(img, zoom);
  return {
    zoom,
    x: Math.min(limit.x, Math.max(-limit.x, crop.x)),
    y: Math.min(limit.y, Math.max(-limit.y, crop.y)),
  };
}

/** The window about the middle of the picture: a zoom keeps the pan, clamped to the new room. */
export function zoomed(img: Size, crop: Crop, zoom: number): Crop {
  return clamp(img, { zoom, x: crop.x, y: crop.y });
}

/** Dragging the picture by `dx`/`dy` box sides moves the window with it. */
export function panned(img: Size, crop: Crop, dx: number, dy: number): Crop {
  return clamp(img, { zoom: crop.zoom, x: crop.x + dx, y: crop.y + dy });
}

/**
 * The square to draw, in whole source pixels, inside the picture. The
 * pan is clamped again here: a window pushed to the edge sits a
 * rounding hair outside in floating point.
 */
export function cropWindow(img: Size, crop: Crop): { sx: number; sy: number; size: number } {
  const { zoom, x, y } = clamp(img, crop);
  const side = Math.min(img.width, img.height) / zoom;
  const size = Math.floor(side);
  const cx = img.width / 2 + x * side;
  const cy = img.height / 2 + y * side;
  return {
    sx: Math.min(img.width - size, Math.max(0, Math.round(cx - size / 2))),
    sy: Math.min(img.height - size, Math.max(0, Math.round(cy - size / 2))),
    size,
  };
}
