import { createEffect, createSignal, onCleanup } from "solid-js";
import type { TimelineItemDto } from "../bindings";
import { t } from "../i18n";
import { useMediaUrl, useSeen } from "../mediaUrls";

export interface VoicePlayer {
  play(): Promise<void>;
  pause(): void;
  /** 0..1. */
  progress(): number;
  onEnded(handler: () => void): void;
}

/**
 * One take at a time for the whole app, kept at module level: the timeline
 * rebuilds every row on each refresh, so what is playing cannot live in a
 * component (spec §3.3). A rebuilt row reads `playingSeq` and goes on.
 */
let player: VoicePlayer | null = null;
const [playingSeq, setPlayingSeq] = createSignal<number | null>(null);

let makePlayer: ((url: string) => VoicePlayer) | null = (url) => {
  const audio = new Audio(url);
  return {
    play: () => audio.play(),
    pause: () => audio.pause(),
    progress: () => (audio.duration > 0 ? audio.currentTime / audio.duration : 0),
    onEnded: (handler) => {
      audio.onended = handler;
    },
  };
};

/** The test seam (jsdom has no Audio); null = nothing can play. */
export function setVoicePlayerFactory(factory: ((url: string) => VoicePlayer) | null): void {
  makePlayer = factory;
}

/** Leaving the conversation or locking stops the take. */
export function stopVoicePlayback(): void {
  player?.pause();
  player = null;
  setPlayingSeq(null);
}

/** 65 000 ms reads "1:05". */
export function voiceClock(ms: number): string {
  const seconds = Math.max(0, Math.round(ms / 1000));
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}

/** A voice note in the timeline (V1.3 spec §3.3): play / stop, a progress bar, the length. */
export default function VoiceMessage(props: {
  item: TimelineItemDto;
  onContextMenu: (e: MouseEvent, item: TimelineItemDto) => void;
}) {
  let frame: HTMLDivElement | undefined;
  const seen = useSeen(() => frame);
  const localSeq = () => props.item.localSeq;
  const url = useMediaUrl(localSeq, () => props.item.media?.mime ?? "audio/mp4", () => seen() && localSeq() > 0);
  const [progress, setProgress] = createSignal(0);
  const mine = () => playingSeq() === localSeq();
  const own = () => !props.item.inbound;

  const toggle = () => {
    const made = url();
    if (makePlayer === null || made === null) return;
    if (mine() && player !== null) {
      stopVoicePlayback();
      return;
    }
    // Another row's take stops first.
    stopVoicePlayback();
    const next = makePlayer(made);
    player = next;
    setPlayingSeq(localSeq());
    next.onEnded(() => {
      if (player === next) stopVoicePlayback();
    });
    next.play().catch((err: unknown) => {
      console.warn("voice: playback refused", err);
      if (player === next) stopVoicePlayback();
    });
  };

  // Only the playing row follows the take; every way a take ends goes
  // through `setPlayingSeq(null)`, and the bar goes back to its start.
  createEffect(() => {
    if (!mine()) {
      setProgress(0);
      return;
    }
    const timer = window.setInterval(() => setProgress(player?.progress() ?? 0), 200);
    onCleanup(() => {
      window.clearInterval(timer);
      setProgress(0);
    });
  });

  return (
    <div
      ref={frame}
      data-testid="voice-message"
      class="flex w-[220px] items-center gap-2.5 py-0.5"
      onContextMenu={(e) => props.onContextMenu(e, props.item)}
    >
      <button
        type="button"
        data-testid="voice-toggle"
        data-playing={mine() ? "true" : "false"}
        disabled={url() === null}
        onClick={toggle}
        title={t(mine() ? "voice.pause" : "voice.play")}
        aria-label={t(mine() ? "voice.pause" : "voice.play")}
        class={`flex h-8 w-8 flex-shrink-0 cursor-pointer items-center justify-center rounded-full text-[12px] disabled:cursor-not-allowed disabled:opacity-45 ${
          own() ? "bg-[var(--text-bubble-mine)] text-[var(--bg-bubble-mine)]" : "bg-[var(--accent)] text-[var(--accent-text)]"
        }`}
      >
        {mine() ? "❚❚" : "▶"}
      </button>
      <div class="flex-1">
        <div data-testid="voice-progress" class="h-1 rounded-full bg-[var(--border)]">
          <div
            class={`h-1 rounded-full ${own() ? "bg-[var(--text-bubble-mine)]" : "bg-[var(--accent)]"}`}
            style={`width: ${Math.round(progress() * 100)}%`}
          />
        </div>
        <div class={`mt-1 font-mono text-[11px] ${own() ? "text-[var(--text-bubble-mine)]" : "text-[var(--text-muted)]"}`}>
          {voiceClock(props.item.media?.durationMs ?? 0)}
        </div>
      </div>
    </div>
  );
}
