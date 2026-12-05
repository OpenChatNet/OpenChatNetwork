// @vitest-environment jsdom
// The voice row's player lives at module level (V1.3 spec §3.3): a
// timeline refresh rebuilds the row and must not start a second take.
import { describe, expect, it } from "vitest";
import VoiceMessage, { setVoicePlayerFactory, stopVoicePlayback, voiceClock } from "./components/VoiceMessage";
import { disposeApps, flush, installDomStubs, MESSAGE, mountComponent, stubObjectUrls, stubTauri } from "./testShell";

installDomStubs();

const voice = (localSeq: number, durationMs = 65_000) => ({
  ...MESSAGE,
  localSeq,
  body: "",
  media: { kind: "voice" as const, mime: "audio/mp4", width: null, height: null, durationMs },
});

/** A player that logs its calls and never ends by itself. */
function stubPlayer(): string[] {
  const log: string[] = [];
  setVoicePlayerFactory(() => ({
    play: async () => void log.push("play"),
    pause: () => void log.push("pause"),
    progress: () => 0.25,
    onEnded: () => {},
  }));
  return log;
}

const toggle = (root: HTMLElement) => root.querySelector('[data-testid="voice-toggle"]') as HTMLButtonElement;

describe("voice message", () => {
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
});
