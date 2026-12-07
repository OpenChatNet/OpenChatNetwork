// @vitest-environment jsdom
// The voice row's player lives at module level (V1.3 spec §3.3): a
// timeline refresh rebuilds the row and must not start a second take.
import { afterEach, describe, expect, it } from "vitest";
import VoiceMessage, { setVoicePlayerFactory, stopVoicePlayback, voiceClock } from "./components/VoiceMessage";
import VoiceLevel from "./components/VoiceLevel";
import { setLocalePref } from "./i18n";
import { disposeApps, eventually, flush, installDomStubs, MESSAGE, mountComponent, stubObjectUrls, stubTauri } from "./testShell";

installDomStubs();

afterEach(() => setLocalePref("auto"));

const voice = (localSeq: number, durationMs = 65_000) => ({
  ...MESSAGE,
  localSeq,
  body: "",
  media: { kind: "voice" as const, mime: "audio/mp4", width: null, height: null, durationMs },
});

/** A player that logs its calls and never ends by itself; `onEnded` is
 *  handed to the test through `ended`, which ends the take when it wants. */
function stubPlayer(ended?: { handler: (() => void) | null }): string[] {
  const log: string[] = [];
  setVoicePlayerFactory(() => ({
    play: async () => void log.push("play"),
    pause: () => void log.push("pause"),
    progress: () => 0.25,
    onEnded: (handler) => {
      if (ended) ended.handler = handler;
    },
  }));
  return log;
}

const toggle = (root: HTMLElement) => root.querySelector('[data-testid="voice-toggle"]') as HTMLButtonElement;

describe("voice message", () => {
  it("the level meter rises with the loudness and sinks back on silence", async () => {
    let loud: number | null = null;
    const root = mountComponent(() => <VoiceLevel read={() => loud} />);
    // Nothing listens yet: no bars at all, since still bars would read as "no sound".
    expect(root.querySelector('[data-testid="voice-level"]')).toBeNull();
    loud = 0;
    await eventually(() => root.querySelector('[data-testid="voice-level"]') !== null);
    const meter = root.firstElementChild!;
    const bars = () => [...meter.children] as HTMLElement[];
    const tallest = () => Math.max(...bars().map((bar) => parseFloat(bar.style.height)));
    expect(bars()).toHaveLength(9);
    const idle = tallest();
    loud = 0.8;
    await eventually(() => meter.getAttribute("data-level") === "80");
    expect(tallest(), "a loud voice lifts the bars").toBeGreaterThan(idle + 10);
    loud = 0;
    await eventually(() => meter.getAttribute("data-level") === "0");
    expect(tallest(), "silence brings them back").toBeLessThan(idle + 0.01);
  });

  it("reads_the_clock", () => {
    expect(voiceClock(0)).toBe("0:00");
    expect(voiceClock(5_000)).toBe("0:05");
    expect(voiceClock(65_000)).toBe("1:05");
    expect(voiceClock(600_000)).toBe("10:00");
  });

  it("playback_survives_a_remount_and_stops_on_request", async () => {
    const log = stubPlayer();
    stubObjectUrls();
    stubTauri({ media_data: () => new Uint8Array([1, 2, 3]) });
    const mount = () => mountComponent(() => <VoiceMessage item={voice(5)} onContextMenu={() => {}} />);
    const first = mount();
    await flush();
    expect(first.textContent).toContain("1:05");
    toggle(first).click();
    await flush();
    expect(log).toEqual(["play"]);
    // A timeline refresh: every row goes and comes back.
    disposeApps();
    const again = mount();
    await flush();
    expect(log).toEqual(["play"]);
    expect(toggle(again).dataset.playing).toBe("true");
    stopVoicePlayback();
    expect(log).toEqual(["play", "pause"]);
    expect(toggle(again).dataset.playing).toBe("false");
  });

  // A second press stops the take (the next one replays from 0), so the label
  // says "Stop" while it plays, "Play" when idle (both locales).
  it("the_toggle_reads_stop_while_playing_and_play_when_idle", async () => {
    stubPlayer();
    stubObjectUrls();
    stubTauri({ media_data: () => new Uint8Array([1, 2, 3]) });
    for (const [locale, stop, play] of [
      ["en", "Stop", "Play"],
      ["zh-CN", "停止", "播放"],
    ] as const) {
      // The player lives at module level: the last iteration's take is still going.
      stopVoicePlayback();
      setLocalePref(locale);
      const root = mountComponent(() => <VoiceMessage item={voice(7)} onContextMenu={() => {}} />);
      await flush();
      expect(toggle(root).getAttribute("aria-label")).toBe(play);
      expect(toggle(root).getAttribute("title")).toBe(play);
      toggle(root).click();
      await flush();
      expect(toggle(root).getAttribute("aria-label")).toBe(stop);
      expect(toggle(root).getAttribute("title")).toBe(stop);
      disposeApps();
    }
  });

  it("the progress bar returns to its start when the take ends or is stopped", async () => {
    const ended = { handler: null as (() => void) | null };
    stubPlayer(ended);
    stubObjectUrls();
    stubTauri({ media_data: () => new Uint8Array([1, 2, 3]) });
    const root = mountComponent(() => <VoiceMessage item={voice(5)} onContextMenu={() => {}} />);
    await flush();
    const bar = () => (root.querySelector('[data-testid="voice-progress"] > div') as HTMLElement).style.width;
    toggle(root).click();
    await eventually(() => bar() === "25%");
    ended.handler!();
    await flush();
    expect(bar(), "the end of the take brings the bar back").toBe("0%");
    toggle(root).click();
    await eventually(() => bar() === "25%");
    stopVoicePlayback();
    await flush();
    expect(bar(), "so does a take stopped by hand").toBe("0%");
    disposeApps();
  });

  it("an_own_note_is_drawn_in_the_own_bubble_colours", async () => {
    const root = mountComponent(() => (
      <VoiceMessage item={{ ...voice(9), inbound: false }} onContextMenu={() => {}} />
    ));
    await flush();
    expect(toggle(root).className).toContain("bg-[var(--text-bubble-mine)]");
    expect(toggle(root).className).toContain("text-[var(--bg-bubble-mine)]");
    expect(root.querySelector('[data-testid="voice-progress"] > div')!.className).toContain(
      "bg-[var(--text-bubble-mine)]",
    );
  });
});
