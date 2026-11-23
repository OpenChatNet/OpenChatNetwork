import { createEffect } from "solid-js";
import type { QrMatrixDto } from "../bindings";

/**
 * Renders a QR matrix onto a single <canvas> instead of thousands of <div>
 * grid cells, avoiding layout/unmount jank when switching tabs or closing modals.
 */
export default function QrCanvas(props: { qr: QrMatrixDto; class?: string }) {
  let canvas: HTMLCanvasElement | undefined;

  createEffect(() => {
    const q = props.qr;
    if (!canvas || q.size <= 0) return;
    const size = q.size;
    canvas.width = size;
    canvas.height = size;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.fillStyle = "#ffffff";
    ctx.fillRect(0, 0, size, size);
    ctx.fillStyle = "#090b0f";
    for (let y = 0; y < size; y++) {
      const rowOffset = y * size;
      for (let x = 0; x < size; x++) {
        if (q.cells[rowOffset + x]) {
          ctx.fillRect(x, y, 1, 1);
        }
      }
    }
  });

  return (
    <canvas
      ref={canvas}
      class={props.class ?? "h-full w-full"}
      style={{ "image-rendering": "pixelated" }}
    />
  );
}
