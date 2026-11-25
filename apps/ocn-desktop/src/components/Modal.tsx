import type { JSX } from "solid-js";

/** Shared modal chrome (block overlay, one panel, a title). */
export default function Modal(props: { title: string; children: JSX.Element }) {
  return (
    <div class="fixed inset-0 z-[100] flex items-center justify-center bg-black/65 backdrop-blur-sm">
      <div class="max-h-[92vh] w-[430px] max-w-[92vw] overflow-y-auto rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-panel)] p-[22px]">
        <h3 class="mb-4 text-base font-semibold">{props.title}</h3>
        {props.children}
      </div>
    </div>
  );
}
