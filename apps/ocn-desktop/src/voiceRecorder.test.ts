import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  BROWSER_PORT,
  VOICE_MAX_MS,
  VoiceError,
  setVoicePort,
  startVoice,
  voiceMime,
  voiceSupported,
  type VoicePort,
} from "./voiceRecorder";

const TICK = 200;

beforeEach(() => vi.useFakeTimers());
afterEach(() => {
  setVoicePort(BROWSER_PORT);
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

type FakeRecorder = { mimeType: string; startCalls: number[]; stopped: boolean; data: (chunk: Blob) => void; stopHandler: () => void };

/** A microphone nobody granted yet: the test lets it through with `grant()`, or refuses it with `refuse()`. */
function fakePort() {
  const recorders: FakeRecorder[] = [];
  const tracks: { stopped: boolean }[] = [];
  let clock = 0;
  let grant: ((stream: MediaStream) => void) | null = null;
  let refuse: ((err: unknown) => void) | null = null;
  // The meter the port hands out: the test sets its loudness and reads what was done to it.
  const meter = { state: "running", loud: 0, attached: 0, closed: 0 };
  const port: VoicePort = {
    isTypeSupported: (mime) => mime.startsWith("audio/mp4"),
    createMeter: () => ({
      get state() {
        return meter.state;
      },
      attach: () => void meter.attached++,
      level: () => meter.loud,
      close: () => void meter.closed++,
    }),
    getUserMedia: () => {
      return new Promise<MediaStream>((resolve, reject) => {
        grant = resolve;
        refuse = reject;
      });
    },
    createRecorder: (_stream, mime) => {
      const index = recorders.length;
      recorders.push({ mimeType: mime, startCalls: [], stopped: false, data: () => {}, stopHandler: () => {} });
      return {
        mimeType: mime,
        start: (timesliceMs) => void recorders[index].startCalls.push(timesliceMs),
        stop: () => void (recorders[index].stopped = true),
        onData: (handler) => void (recorders[index].data = handler),
        onStop: (handler) => void (recorders[index].stopHandler = handler),
      };
    },
    now: () => clock,
  };
  return {
    port,
    recorders,
    tracks,
    meter,
    clock: {
      set(at: number) {
        clock = at;
      },
    },
    grant(withTrack = true) {
      const track = { stopped: false, stop() { this.stopped = true; } };
      if (withTrack) tracks.push(track);
      grant?.({ getAudioTracks: () => (withTrack ? [track] : []) } as unknown as MediaStream);
    },
    refuse(err: unknown) {
      refuse?.(err);
    },
    chunk(bytes: number) {
      for (const recorder of recorders) recorder.data(new Blob([new Uint8Array(bytes)]));
    },
    stopped() {
      for (const recorder of recorders) recorder.stopHandler();
    },
  };
}

function thrown(run: () => unknown): VoiceError {
  try {
    run();
  } catch (err) {
    return err as VoiceError;
  }
  throw new Error("expected startVoice to throw");
}

describe("voice notes", () => {
  it("picks_the_codec_form_first", () => {
    const world = fakePort();
    // Node has no navigator: stand in the webview part the check asks for.
    vi.stubGlobal("navigator", { mediaDevices: { getUserMedia: () => Promise.reject(new Error("no microphone in tests")) } });
    expect(voiceSupported(world.port)).toBe(true);
    expect(voiceMime(world.port)).toBe("audio/mp4;codecs=mp4a.40.2");
    const bare = fakePort();
    bare.port.isTypeSupported = (mime) => mime === "audio/mp4";
    expect(voiceMime(bare.port)).toBe("audio/mp4");
    setVoicePort(null);
    expect(voiceSupported()).toBe(false);
  });

  it("a_webview_without_getUserMedia_cannot_record", () => {
    const world = fakePort();
    vi.stubGlobal("navigator", { mediaDevices: {} });
    expect(voiceSupported(world.port)).toBe(false);
    vi.stubGlobal("navigator", {
      mediaDevices: { getUserMedia: () => Promise.reject(new Error("no microphone in tests")) },
    });
    expect(voiceSupported(world.port)).toBe(true);
  });

  it("an_unsupported_system_refuses_before_asking_for_the_microphone", () => {
    const world = fakePort();
    world.port.isTypeSupported = () => false;
    const err = thrown(() => startVoice({}, world.port));
    expect(err.code).toBe("unsupported");
    expect(world.recorders).toHaveLength(0);
  });

  it("a_take_under_one_second_is_dropped_and_the_track_stopped", async () => {
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    world.clock.set(500);
    const take = session.finish();
    world.stopped();
    await expect(take).rejects.toMatchObject({ code: "tooShort" });
    expect(world.tracks[0].stopped).toBe(true);
    expect(world.recorders[0].startCalls).toEqual([250]);
  });

  it("hands_back_the_chunks_with_the_elapsed_time", async () => {
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    expect(session.elapsedMs()).toBe(0);
    world.clock.set(5_000);
    expect(session.elapsedMs()).toBe(5_000);
    world.chunk(10);
    world.chunk(20);
    const take = session.finish();
    expect(world.recorders[0].stopped).toBe(true);
    world.stopped();
    await expect(take).resolves.toMatchObject({ mime: "audio/mp4", durationMs: 5_000 });
    expect((await take).bytes.byteLength).toBe(30);
  });

  it("a_take_that_came_out_empty_fails_and_returns_the_microphone", async () => {
    // WebKit writes nothing until the first audio sample reaches the
    // recorder: a track that stays silent hands back zero bytes.
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    world.clock.set(3_200);
    world.meter.loud = 0.5;
    expect(session.level()).toBe(0.5);
    expect(world.meter.state, "the engine listens").toBe("running");
    const take = session.finish();
    world.stopped();
    await expect(take).rejects.toMatchObject({ code: "failed" });
    expect(world.tracks[0].stopped).toBe(true);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0][0]).toContain('bytes=0 chunks=0 mime="audio/mp4;codecs=mp4a.40.2" tracks=');
    expect(warn.mock.calls[0][0]).toContain("meter=running peak=0.50");
    expect(world.meter.closed).toBe(1);
  });

  it("the_meter_opens_in_the_click_and_follows_the_microphone", async () => {
    const world = fakePort();
    expect(world.meter.attached, "nothing to listen to before the grant").toBe(0);
    const session = startVoice({}, world.port);
    expect(session.level(), "not recording yet").toBeNull();
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    expect(world.meter.attached).toBe(1);
    world.meter.loud = 0.7;
    expect(session.level()).toBe(0.7);
    world.chunk(20);
    world.clock.set(3_200);
    const take = session.finish();
    world.stopped();
    await take;
    expect(world.meter.closed).toBe(1);
    expect(session.level(), "nothing is heard after the take").toBeNull();
  });

  it("a_meter_that_is_not_running_hears_nothing_and_the_take_still_records", async () => {
    const world = fakePort();
    world.meter.state = "suspended";
    const session = startVoice({}, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    world.chunk(20);
    world.clock.set(3_200);
    const take = session.finish();
    world.stopped();
    await expect(take).resolves.toMatchObject({ durationMs: 3_200 });
    expect(world.meter.closed).toBe(1);
  });

  it("a_refused_microphone_and_a_cancelled_prompt_both_close_the_meter", async () => {
    const refused = fakePort();
    const first = startVoice({}, refused.port);
    refused.refuse(new DOMException("no", "NotAllowedError"));
    await expect(first.finish()).rejects.toMatchObject({ code: "denied" });
    expect(refused.meter.closed).toBe(1);

    const cancelled = fakePort();
    const second = startVoice({}, cancelled.port);
    second.cancel();
    await expect(second.finish()).rejects.toMatchObject({ code: "cancelled" });
    expect(cancelled.meter.closed).toBe(1);
  });

  it("a_take_without_an_mp4_head_is_sent_on_but_logged_with_its_head_bytes", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    world.clock.set(3_200);
    world.recorders[0].data(new Blob([new Uint8Array([0xff, 0xf1, 0x50, 0x80, 0x00])]));
    const take = session.finish();
    world.stopped();
    expect((await take).bytes.byteLength).toBe(5);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0][0]).toContain("bytes=5 chunks=1");
    expect(warn.mock.calls[0][0]).toContain("head=ff f1 50 80 00");
  });

  it("a_take_with_an_mp4_head_logs_nothing", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    world.clock.set(3_200);
    world.recorders[0].data(new Blob([new Uint8Array([0, 0, 0, 24, 0x66, 0x74, 0x79, 0x70, 0x4d, 0x34, 0x41, 0x20])]));
    const take = session.finish();
    world.stopped();
    expect((await take).bytes.byteLength).toBe(12);
    expect(warn).not.toHaveBeenCalled();
  });

  it("a_full_sixty_seconds_is_clamped_to_the_limit_and_stops_by_itself", async () => {
    // The timer fires late: 60 015 ms measured must not become a take the shell rejects.
    const world = fakePort();
    const onMaxed = vi.fn();
    const session = startVoice({ onMaxed }, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    world.clock.set(VOICE_MAX_MS + 15);
    await vi.advanceTimersByTimeAsync(TICK);
    await vi.advanceTimersByTimeAsync(TICK);
    expect(onMaxed).toHaveBeenCalledTimes(1);
    expect(world.recorders[0].stopped).toBe(true);
    world.chunk(40);
    world.stopped();
    const take = await session.finish();
    expect(take.durationMs).toBe(VOICE_MAX_MS);
  });

  it("cancel_stops_the_recorder_and_rejects", async () => {
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    session.cancel();
    expect(world.recorders[0].stopped).toBe(true);
    world.stopped();
    await expect(session.finish()).rejects.toMatchObject({ code: "cancelled" });
    expect(world.tracks[0].stopped).toBe(true);
  });

  it.each([
    ["NotAllowedError", "denied"],
    ["NotFoundError", "noDevice"],
    ["TypeError", "unsupported"],
    ["AbortError", "failed"],
  ])("maps_%s_to_%s", async (name, code) => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.refuse(Object.assign(new Error("no microphone"), { name }));
    await expect(session.finish()).rejects.toMatchObject({ code });
    expect(world.recorders).toHaveLength(0);
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it("a_microphone_granted_after_cancel_records_nothing", async () => {
    const world = fakePort();
    const session = startVoice({}, world.port);
    session.cancel();
    world.grant();
    await vi.advanceTimersByTimeAsync(0);
    expect(world.recorders).toHaveLength(0);
    expect(world.tracks[0].stopped).toBe(true);
    await expect(session.finish()).rejects.toMatchObject({ code: "cancelled" });
  });

  it("cancel_while_the_prompt_is_open_settles_at_once", async () => {
    const world = fakePort();
    const session = startVoice({}, world.port);
    session.cancel();
    await expect(session.finish()).rejects.toMatchObject({ code: "cancelled" });
  });

  it("a_finish_called_in_the_same_tick_as_the_grant_stops_the_recording", async () => {
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant();
    const take = session.finish();
    // The grant handler ran first (the session is recording), then finish's deferred stop.
    await vi.advanceTimersByTimeAsync(0);
    expect(world.recorders[0].startCalls).toEqual([250]);
    expect(world.recorders[0].stopped).toBe(true);
    world.clock.set(5_000);
    world.chunk(40);
    world.stopped();
    await expect(take).resolves.toMatchObject({ mime: "audio/mp4", durationMs: 5_000 });
    expect(world.tracks[0].stopped).toBe(true);
  });

  it("a_recorder_that_cannot_start_fails_and_returns_the_track", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = fakePort();
    const original = world.port.createRecorder;
    world.port.createRecorder = (stream, mime, bitsPerSecond) => {
      const handle = original(stream, mime, bitsPerSecond);
      return { ...handle, start: () => { throw new Error("boom"); } };
    };
    const session = startVoice({}, world.port);
    world.grant();
    await expect(session.finish()).rejects.toMatchObject({ code: "failed" });
    expect(world.tracks[0].stopped).toBe(true);
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it("a_stream_without_an_audio_track_is_no_device", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = fakePort();
    const session = startVoice({}, world.port);
    world.grant(false);
    await expect(session.finish()).rejects.toMatchObject({ code: "noDevice" });
    expect(world.recorders).toHaveLength(0);
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it("a_recorder_that_cannot_be_created_fails", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = fakePort();
    world.port.createRecorder = () => {
      throw new Error("boom");
    };
    const session = startVoice({}, world.port);
    world.grant();
    await expect(session.finish()).rejects.toMatchObject({ code: "failed" });
    expect(world.tracks[0].stopped).toBe(true);
    expect(warn).toHaveBeenCalledTimes(1);
  });
});
