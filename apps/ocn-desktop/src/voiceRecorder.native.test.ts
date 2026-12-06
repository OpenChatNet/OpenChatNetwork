// Node environment: inside the macOS shell the take is recorded by the shell
// itself (`AVAudioRecorder`), so this path talks to the Tauri bridge alone —
// no webview recorder, no AudioContext, no microphone.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { BROWSER_PORT, startVoice, voiceSupported } from "./voiceRecorder";
import type { VoiceErrorCode } from "./voiceRecorder";

/** An MP4 file's first box: what the chat layer's gate reads. */
const MP4_HEAD = new Uint8Array([0, 0, 0, 24, 0x66, 0x74, 0x79, 0x70, 0x4d, 0x34, 0x41, 0x20]);

type Answer = (args?: Record<string, unknown>) => unknown;
type Table = Record<string, Answer | undefined>;

/** The macOS shell as the page sees it: every command answered from a table, every call recorded by name. */
function macShell(table: Table = {}) {
  const calls: string[] = [];
  const answers: Table = { voice_start: () => undefined, voice_level: () => null, voice_cancel: () => undefined, ...table };
  vi.stubGlobal("window", {
    __TAURI__: {
      core: {
        invoke: async (name: string, args?: Record<string, unknown>) => {
          calls.push(name);
          return answers[name]?.(args);
        },
      },
    },
  });
  vi.stubGlobal("navigator", { platform: "MacIntel" });
  return calls;
}

/** A rejection shaped like the shell's `CommandError`. */
const refused = (code: string) => ({ code, message: code });

let clock = 0;
beforeEach(() => {
  vi.useFakeTimers();
  clock = 0;
  vi.spyOn(BROWSER_PORT, "now").mockImplementation(() => clock);
});
afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

/** A refusal that rejects with its code, or the answer of `finish()`. */
async function codeOf(take: Promise<unknown>): Promise<VoiceErrorCode | "took"> {
  try {
    await take;
    return "took";
  } catch (err) {
    return (err as { code: VoiceErrorCode }).code;
  }
}

describe("voice notes in the macOS shell", () => {
  it("the_microphone_is_offered_without_a_webview_recorder", () => {
    // Node has neither MediaRecorder nor a codec to offer: the shell records.
    macShell();
    expect(voiceSupported(BROWSER_PORT)).toBe(true);
  });

  it("a_take_is_recorded_and_levelled_by_the_shell", async () => {
    const lines: string[] = [];
    const bytes = new Uint8Array(30);
    bytes.set(MP4_HEAD);
    const calls = macShell({
      voice_level: () => -20,
      voice_stop: () => bytes,
      page_log: (args) => void lines.push(String(args?.message)),
    });
    const session = startVoice({});
    expect(session.level(), "the shell has not started yet").toBeNull();
    await vi.advanceTimersByTimeAsync(0);
    await vi.advanceTimersByTimeAsync(100);
    expect(session.level(), "ordinary speech").toBeGreaterThan(0.7);
    clock = 3_200;
    expect(session.elapsedMs()).toBe(3_200);
    const take = session.finish();
    await expect(take).resolves.toMatchObject({ mime: "audio/mp4", durationMs: 3_200 });
    expect((await take).bytes.byteLength).toBe(30);
    expect(calls[0]).toBe("voice_start");
    expect(calls).toContain("voice_level");
    expect(calls[calls.length - 2]).toBe("voice_stop");
    expect(calls, "nothing to discard").not.toContain("voice_cancel");
    expect(lines[0]).toMatch(/^voice: native take #\d+ bytes=30 ms=3200 /);
    expect(session.level(), "nothing is heard after the take").toBeNull();
  });

  it("a_take_under_one_second_is_discarded", async () => {
    const calls = macShell();
    const session = startVoice({});
    await vi.advanceTimersByTimeAsync(0);
    clock = 900;
    await expect(session.finish()).rejects.toMatchObject({ code: "tooShort" });
    expect(calls).toContain("voice_cancel");
    expect(calls).not.toContain("voice_stop");
  });

  it("leaving_while_the_microphone_prompt_is_open_discards_the_late_recording", async () => {
    const late: (() => void)[] = [];
    const calls = macShell({ voice_start: () => new Promise<void>((resolve) => void late.push(resolve)) });
    const session = startVoice({});
    await vi.advanceTimersByTimeAsync(0);
    session.cancel();
    await expect(session.finish()).rejects.toMatchObject({ code: "cancelled" });
    expect(calls, "the shell is told at once, though nothing runs yet").toEqual(["voice_start", "voice_cancel"]);
    late[0]?.();
    await vi.advanceTimersByTimeAsync(0);
    expect(calls, "the recording that started late is thrown away, not left running").toEqual([
      "voice_start",
      "voice_cancel",
      "voice_cancel",
    ]);
  });

  it("leaving_mid_take_hands_the_microphone_back", async () => {
    const calls = macShell();
    const session = startVoice({});
    await vi.advanceTimersByTimeAsync(0);
    clock = 2_000;
    session.cancel();
    await expect(session.finish()).rejects.toMatchObject({ code: "cancelled" });
    expect(calls).toContain("voice_cancel");
    expect(calls).not.toContain("voice_stop");
  });

  it("a_refusal_keeps_its_code", async () => {
    macShell({ voice_start: () => Promise.reject(refused("denied")) });
    const denied = startVoice({});
    await vi.advanceTimersByTimeAsync(0);
    expect(await codeOf(denied.finish())).toBe("denied");

    macShell({ voice_start: () => Promise.reject(refused("locked")) });
    const locked = startVoice({});
    await vi.advanceTimersByTimeAsync(0);
    expect(await codeOf(locked.finish())).toBe("failed");
  });

  it("a_take_that_came_out_unusable_fails_and_is_logged_with_its_head", async () => {
    const lines: string[] = [];
    macShell({
      voice_stop: () => new Uint8Array([0xff, 0xf1, 0x50, 0x80, 0x00]),
      page_log: (args) => void lines.push(String(args?.message)),
    });
    const session = startVoice({});
    await vi.advanceTimersByTimeAsync(0);
    clock = 3_200;
    await expect(session.finish()).rejects.toMatchObject({ code: "failed" });
    expect(lines[0]).toContain("bytes=5");
    expect(lines[0]).toContain("head=ff f1 50 80 00");
  });
});
