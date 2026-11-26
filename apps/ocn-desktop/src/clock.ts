import { createSignal, onCleanup, onMount } from "solid-js";

/**
 * The device clock (ms) as a signal that advances once a second while the
 * component that took it is mounted, so an invite's expiry shows up
 * without a reload. The interval belongs to the component.
 */
export function useNow(): () => number {
  const [now, setNow] = createSignal(Date.now());
  onMount(() => {
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    onCleanup(() => clearInterval(timer));
  });
  return now;
}
