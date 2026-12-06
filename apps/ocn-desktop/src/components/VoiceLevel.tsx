// The recording bar's level meter (V1.3 spec §3.3): bars rise with the
// microphone's loudness, so the speaker sees that the sound arrives. A
// quick rise, a slow fall; nothing here is user-facing copy. `read`
// answers null while nothing listens, and then no meter is drawn at all:
// still bars would read as "no sound".
import { For, Show, createSignal, onCleanup, onMount } from "solid-js";

/** Each bar's share of the loudness: a hump with a dip in the middle, like a waveform. */
const WEIGHTS = [0.35, 0.6, 0.85, 1, 0.7, 1, 0.85, 0.6, 0.35];
const IDLE = 4;
const RANGE = 16;

export default function VoiceLevel(props: { read: () => number | null }) {
  const [heights, setHeights] = createSignal(WEIGHTS.map(() => IDLE));
  const [level, setLevel] = createSignal(0);
  const [listening, setListening] = createSignal(false);
  let shown = 0;
  let frame = 0;
  const draw = () => {
    const heard = props.read();
    setListening(heard !== null);
    const target = heard ?? 0;
    shown = Math.max(target, shown - 0.08);
    const now = performance.now();
    setLevel(Math.round(shown * 100));
    setHeights(
      WEIGHTS.map((weight, i) => {
        const wave = 0.55 + 0.45 * Math.abs(Math.sin(now / 90 + i * 1.7));
        return IDLE + shown * RANGE * weight * wave;
      }),
    );
  };
  onMount(() => {
    const loop = () => {
      draw();
      frame = requestAnimationFrame(loop);
    };
    loop();
  });
  onCleanup(() => cancelAnimationFrame(frame));
  return (
    <Show when={listening()}>
      <span data-testid="voice-level" data-level={level()} aria-hidden="true" class="flex h-6 items-center gap-[3px]">
        <For each={heights()}>{(height) => <span class="w-[3px] rounded-full bg-[var(--accent)]" style={{ height: `${height}px` }} />}</For>
      </span>
    </Show>
  );
}
