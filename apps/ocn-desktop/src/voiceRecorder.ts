// Voice notes (V1.3 spec §3.3): a small state machine over injected browser
// interfaces — getUserMedia, MediaRecorder, the clock — so that tests never
// touch a microphone or a timer. Every way out is a VoiceError code:
// startVoice throws it when the system cannot record at all; finish()
// rejects with it when a take was refused, too short or cancelled.
import { cmd, errorCode } from "./bindings";
import { blobBytes } from "./media";

export const VOICE_MIME = "audio/mp4";
/** Tried in turn; the codec form first so the engine does not pick another codec silently. */
export const VOICE_MIME_TYPES = ["audio/mp4;codecs=mp4a.40.2", "audio/mp4"];
export const VOICE_MAX_MS = 60_000;
/** Shorter takes are dropped (spec §3.3). */
export const VOICE_MIN_MS = 1_000;
const VOICE_CHUNK_MS = 250;
const VOICE_BITRATE = 48_000;
/** How often the native macOS recorder's hardware level is polled (ms). */
const NATIVE_LEVEL_MS = 80;
/** How often the 60 s limit is checked. */
const TICK_MS = 200;
/** How long a stopped recorder may take to hand out its last chunk before the take goes on without it. */
const STOP_GRACE_MS = 1_500;
/** A room's noise floor, in dB: quieter reads as silence, so idle bars stand still. */
const NOISE_FLOOR_DB = -40;
/** Ordinary speech near the microphone, in dB: this reads as full scale. */
const SPEECH_DB = -12;
/** Counts the takes of this page, so the shell's log shows which take in a row failed. */
let takes = 0;

/** 0 for a quiet room (at or under the noise floor), 1 for speech, in between proportionally. */
export function loudness(db: number): number {
  return Math.min(1, Math.max(0, (db - NOISE_FLOOR_DB) / (SPEECH_DB - NOISE_FLOOR_DB)));
}

export type VoiceErrorCode = "unsupported" | "denied" | "noDevice" | "failed" | "tooShort" | "cancelled";

export class VoiceError extends Error {
  constructor(readonly code: VoiceErrorCode) {
    super(code);
  }
}

export interface VoiceTake {
  mime: string;
  bytes: Uint8Array;
  durationMs: number;
}

export interface RecorderHandle {
  readonly mimeType: string;
  start(timesliceMs: number): void;
  stop(): void;
  onData(handler: (chunk: Blob) => void): void;
  onStop(handler: () => void): void;
}

/** What the page hears while the recorder runs: 0 is silence, 1 is loud speech. */
export interface VoiceMeter {
  /** The engine's word for its own state; `running` is the only one that hears anything. */
  readonly state: string;
  attach(stream: MediaStream): void;
  /**
   * What it hears, handed out as a stream Web Audio produces — a recorder that
   * cannot hear a captured track can record this one; null where it cannot.
   */
  route?(): MediaStream | null;
  /** The quietest and the loudest moment read so far, in dB; `none` before anything was read. */
  readonly spanDb?: string;
  level(): number;
  close(): void;
}

export interface VoicePort {
  isTypeSupported(mime: string): boolean;
  getUserMedia(constraints: MediaStreamConstraints): Promise<MediaStream>;
  createRecorder(stream: MediaStream, mime: string, bitsPerSecond: number): RecorderHandle;
  /** Opened at the mic button's click, before the microphone is asked for; null where there is no meter. */
  createMeter?(): VoiceMeter | null;
  now(): number;
}

export const BROWSER_PORT: VoicePort = {
  isTypeSupported: (mime) => typeof MediaRecorder !== "undefined" && MediaRecorder.isTypeSupported(mime),
  getUserMedia: (constraints) => navigator.mediaDevices.getUserMedia(constraints),
  createRecorder: (stream, mime, bitsPerSecond) => {
    const recorder = new MediaRecorder(stream, { mimeType: mime, audioBitsPerSecond: bitsPerSecond });
    return {
      mimeType: recorder.mimeType,
      start: (timesliceMs) => recorder.start(timesliceMs),
      stop: () => recorder.stop(),
      // Empty chunks come out of some engines at the end of a take; they add nothing.
      onData: (handler) => {
        recorder.ondataavailable = (event) => {
          if (event.data.size > 0) handler(event.data);
        };
      },
      onStop: (handler) => {
        recorder.onstop = handler;
      },
    };
  },
  createMeter: () => {
    if (typeof AudioContext === "undefined") return null;
    const context = new AudioContext();
    const analyser = context.createAnalyser();
    analyser.fftSize = 1024;
    const samples = new Float32Array(1024);
    let source: MediaStreamAudioSourceNode | null = null;
    let quietest: number | null = null;
    let loudest = -Infinity;
    // Safari opens a context suspended, a click included: this click is its one chance to start.
    if (context.state !== "running") void context.resume().catch(() => {});
    return {
      get state() {
        return context.state;
      },
      attach: (stream) => {
        source = context.createMediaStreamSource(stream);
        source.connect(analyser);
      },
      route: () => {
        // Needs the stream `attach` heard: the microphone's, not a fresh empty one.
        if (source === null) return null;
        const sink = context.createMediaStreamDestination();
        sink.channelCount = 1;
        sink.channelCountMode = "explicit";
        source.connect(sink);
        return sink.stream;
      },
      get spanDb() {
        return quietest === null ? "none" : `${Math.round(quietest)}..${Math.round(loudest)}`;
      },
      level: () => {
        analyser.getFloatTimeDomainData(samples);
        let power = 0;
        for (const sample of samples) power += sample * sample;
        const db = 10 * Math.log10(power / samples.length + 1e-10);
        quietest = quietest === null ? db : Math.min(quietest, db);
        loudest = Math.max(loudest, db);
        return loudness(db);
      },
      close: () => void context.close(),
    };
  },
  now: () => performance.now(),
};

let currentPort: VoicePort | null = BROWSER_PORT;

/** The test seam: a fake port answers by hand, null means "this system cannot record". */
export function setVoicePort(port: VoicePort | null): void {
  currentPort = port;
}

export function currentVoicePort(): VoicePort | null {
  return currentPort;
}

export function voiceMime(port: VoicePort | null = currentPort): string | null {
  if (port === null) return null;
  return VOICE_MIME_TYPES.find((mime) => port.isTypeSupported(mime)) ?? null;
}

/** True inside the macOS Tauri shell where native AVAudioRecorder bypasses WKWebView's broken MediaRecorder. */
function isMacShell(): boolean {
  return (
    typeof window !== "undefined" &&
    window.__TAURI__ !== undefined &&
    typeof navigator !== "undefined" &&
    /Mac/i.test(navigator.platform || navigator.userAgent)
  );
}

/** The mic button's gate (spec §3.3): native on macOS shell, otherwise a codec + getUserMedia. */
export function voiceSupported(port: VoicePort | null = currentPort): boolean {
  if (port === BROWSER_PORT && isMacShell()) return true;
  return (
    voiceMime(port) !== null &&
    typeof navigator !== "undefined" &&
    navigator.mediaDevices?.getUserMedia !== undefined
  );
}

/** The bytes the chat layer's gate reads: an MP4 file starts with a box length and `ftyp`. */
function isMp4(bytes: Uint8Array): boolean {
  return bytes.length >= 12 && String.fromCharCode(...bytes.subarray(4, 8)) === "ftyp";
}

/** Bytes the chat layer's gate can read: some, and an MP4 file. */
function usable(bytes: Uint8Array): boolean {
  return bytes.length > 0 && isMp4(bytes);
}

/** The first 16 bytes as hex, for the log line of an unusable take. */
function headHex(bytes: Uint8Array): string {
  return Array.from(bytes.subarray(0, 16), (byte) => byte.toString(16).padStart(2, "0")).join(" ");
}

/** A line a diagnosis reads in the shell's log: the webview's own console never reaches `tauri dev`. */
function report(line: string): void {
  console.warn(line);
  try {
    void cmd.pageLog(line).catch(() => {});
  } catch {
    // No shell to log to (a test, a plain page): the console has the line.
  }
}

function codeOf(err: unknown): VoiceErrorCode {
  const name = err instanceof Error ? err.name : "";
  if (name === "NotAllowedError" || name === "SecurityError" || name === "PermissionDeniedError") return "denied";
  if (name === "NotFoundError" || name === "DevicesNotFoundError" || name === "OverconstrainedError") return "noDevice";
  if (name === "TypeError") return "unsupported";
  return "failed";
}

export interface StartVoiceOptions {
  /** The 60 s limit was reached and the recording stopped by itself. */
  onMaxed?(): void;
}

export interface VoiceSession {
  /** 0 before the microphone was granted. */
  elapsedMs(): number;
  /** Resolves with the take; rejects with VoiceError. */
  finish(): Promise<VoiceTake>;
  /** How loud the microphone is right now, 0 to 1; null while nothing listens (no meter, or one not running). */
  level(): number | null;
  /** Works at any point — also while the permission prompt is still open. */
  cancel(): void;
}

function nativeErrorCode(err: unknown): VoiceErrorCode {
  const code = errorCode(err);
  if (code === "denied" || code === "noDevice" || code === "unsupported") return code;
  return "failed";
}

function startNativeVoice(options: StartVoiceOptions, now: () => number): VoiceSession {
  let phase: "asking" | "recording" | "done" = "asking";
  let cancelled = false;
  let stopAsked = false;
  let startedAt = 0;
  let latestLevel: number | null = null;
  let peak = 0;
  let tick: ReturnType<typeof setInterval> | undefined;
  let levelPoll: ReturnType<typeof setInterval> | undefined;
  const takeNo = ++takes;

  let settle!: (take: VoiceTake) => void;
  let fail!: (err: VoiceError) => void;
  const done = new Promise<VoiceTake>((resolve, reject) => {
    settle = resolve;
    fail = reject;
  });
  done.catch(() => {});

  const clearTimers = () => {
    if (tick !== undefined) clearInterval(tick);
    if (levelPoll !== undefined) clearInterval(levelPoll);
  };

  const stopNative = () => {
    if (stopAsked || phase === "done") return;
    stopAsked = true;
    phase = "done";
    clearTimers();
    if (cancelled) {
      void cmd.voiceCancel().catch(() => {});
      fail(new VoiceError("cancelled"));
      return;
    }
    const elapsed = now() - startedAt;
    if (elapsed < VOICE_MIN_MS) {
      void cmd.voiceCancel().catch(() => {});
      fail(new VoiceError("tooShort"));
      return;
    }
    void cmd
      .voiceStop()
      .then((bytes) => {
        report(
          `voice: native take #${takeNo} bytes=${bytes.length} ms=${Math.round(elapsed)} peak=${peak.toFixed(2)} head=${headHex(bytes)}`,
        );
        if (!usable(bytes)) {
          fail(new VoiceError("failed"));
          return;
        }
        settle({ mime: VOICE_MIME, bytes, durationMs: Math.min(Math.round(elapsed), VOICE_MAX_MS) });
      })
      .catch((err: unknown) => {
        console.warn("voice: native stop failed", err);
        fail(new VoiceError(nativeErrorCode(err)));
      });
  };

  const cancel = () => {
    cancelled = true;
    if (phase === "done") return;
    phase = "done";
    clearTimers();
    void cmd.voiceCancel().catch(() => {});
    fail(new VoiceError("cancelled"));
  };

  void cmd.voiceStart().then(
    () => {
      if (phase === "done") {
        void cmd.voiceCancel().catch(() => {});
        return;
      }
      startedAt = now();
      phase = "recording";
      latestLevel = 0;
      const pollLevel = () => {
        if (phase !== "recording") return;
        void cmd
          .voiceLevel()
          .then((db) => {
            if (phase !== "recording" || db === null) return;
            const heard = loudness(db);
            peak = Math.max(peak, heard);
            latestLevel = heard;
          })
          .catch(() => {});
      };
      pollLevel();
      levelPoll = setInterval(pollLevel, NATIVE_LEVEL_MS);
      tick = setInterval(() => {
        if (stopAsked || now() - startedAt < VOICE_MAX_MS) return;
        stopNative();
        options.onMaxed?.();
      }, TICK_MS);
    },
    (err: unknown) => {
      if (phase === "done") return;
      phase = "done";
      clearTimers();
      console.warn("voice: native start failed", err);
      fail(new VoiceError(nativeErrorCode(err)));
    },
  );

  return {
    elapsedMs: () => (phase === "recording" ? now() - startedAt : 0),
    level: () => (phase === "recording" ? latestLevel : null),
    finish: () => {
      if (phase === "asking") {
        void Promise.resolve().then(() => {
          if (phase === "asking") cancel();
          else if (phase === "recording") stopNative();
        });
      } else {
        stopNative();
      }
      return done;
    },
    cancel,
  };
}

export function startVoice(options: StartVoiceOptions = {}, port: VoicePort | null = currentPort): VoiceSession {
  if (port === BROWSER_PORT && isMacShell()) {
    return startNativeVoice(options, port.now);
  }
  const mime = voiceMime(port);
  if (port === null || mime === null) throw new VoiceError("unsupported");
  let phase: "asking" | "recording" | "done" = "asking";
  let cancelled = false;
  let stopAsked = false;
  let startedAt = 0;
  let recorder: RecorderHandle | null = null;
  // The same take once more through the meter. WebKit on macOS was seen handing
  // back not one byte for a captured track the page could hear, while it does
  // record a stream Web Audio produces: whichever recorder has the take is used.
  let routed: RecorderHandle | null = null;
  const routedChunks: Blob[] = [];
  let stopping = 0;
  let tracks: MediaStreamTrack[] = [];
  let tick: ReturnType<typeof setInterval> | undefined;
  const chunks: Blob[] = [];
  // Opened here, inside the click: WebKit does not start an AudioContext
  // from the grant that lands later. The meter is a convenience — without
  // one the take still records.
  let meter: VoiceMeter | null = null;
  try {
    meter = port.createMeter?.() ?? null;
  } catch {
    meter = null;
  }
  let peak = 0;
  const takeNo = ++takes;

  let settle!: (take: VoiceTake) => void;
  let fail!: (err: VoiceError) => void;
  const done = new Promise<VoiceTake>((resolve, reject) => {
    settle = resolve;
    fail = reject;
  });
  // Until finish() is awaited nobody handles this; a cancelled take must not look unhandled.
  done.catch(() => {});

  const stopTracks = () => {
    for (const track of tracks) track.stop();
  };

  const onStopped = () => {
    if (phase === "done") return;
    phase = "done";
    if (tick !== undefined) clearInterval(tick);
    stopping = 0;
    // Read the tracks before they end: `stop()` turns "live" into "ended"
    // and hides what the take actually heard.
    const heard = tracks.map((track) => `${track.readyState}${track.muted ? " muted" : ""}`).join(" ") || "none";
    const heardBy = meter?.state ?? "none";
    meter?.close();
    // The microphone goes back the moment the recorder stops, however the take ends.
    stopTracks();
    if (cancelled) {
      fail(new VoiceError("cancelled"));
      return;
    }
    const elapsed = port.now() - startedAt;
    if (elapsed < VOICE_MIN_MS) {
      fail(new VoiceError("tooShort"));
      return;
    }
    const recorded = `${routedChunks.reduce((sum, chunk) => sum + chunk.size, 0)}/${routedChunks.length}`;
    void blobBytes(new Blob(chunks, { type: recorder?.mimeType || mime }))
      .then(async (bytes) => {
        // An unusable take from the track's recorder — nothing at all, or no
        // MP4 head — is answered by the routed one, if that recorded anything.
        if (usable(bytes) || routedChunks.length === 0) return { bytes, via: "track", trackBytes: bytes.length };
        const other = await blobBytes(new Blob(routedChunks, { type: routed?.mimeType || mime }));
        return { bytes: other, via: "routed", trackBytes: bytes.length };
      })
      .then(({ bytes, via, trackBytes }) => {
        const heardAll = `peak=${peak.toFixed(2)} db=${meter?.spanDb ?? "none"}`;
        if (!usable(bytes)) {
          // WebKit writes nothing until audio reaches the recorder: a take
          // that came out empty is a failed take, not a file for the chat
          // layer to refuse.
          report(
            `voice: unusable take #${takeNo} bytes=${bytes.length} chunks=${chunks.length} routed=${recorded} mime="${recorder?.mimeType || mime}" tracks=${heard} meter=${heardBy} ${heardAll} head=${headHex(bytes)}`,
          );
        } else if (via === "routed") {
          report(
            `voice: take #${takeNo} came from the routed recorder bytes=${bytes.length} chunks=${routedChunks.length} ms=${elapsed} ${heardAll}: the track's own stayed at ${trackBytes} byte(s)`,
          );
        } else {
          report(`voice: take #${takeNo} bytes=${bytes.length} chunks=${chunks.length} routed=${recorded} ms=${elapsed} ${heardAll}`);
        }
        if (bytes.length === 0) {
          fail(new VoiceError("failed"));
          return;
        }
        settle({ mime: VOICE_MIME, bytes, durationMs: Math.min(Math.round(elapsed), VOICE_MAX_MS) });
      })
      .catch((err: unknown) => {
        console.warn("voice: could not read the recording", err);
        fail(new VoiceError("failed"));
      });
  };

  const recorderStopped = () => {
    stopping -= 1;
    if (stopping <= 0) onStopped();
  };

  const stopRecording = () => {
    if (stopAsked) return;
    stopAsked = true;
    const running = [recorder, routed].filter((handle): handle is RecorderHandle => handle !== null);
    stopping = running.length;
    // A recorder that was never started (or is already stopped) throws: the take is over either way.
    for (const handle of running) {
      try {
        handle.stop();
      } catch {
        recorderStopped();
      }
    }
    // An engine that never answers `stop` must not hold the take: what arrived by now is the take.
    setTimeout(() => {
      if (stopping <= 0) return;
      report(`voice: take #${takeNo}: a recorder did not stop`);
      onStopped();
    }, STOP_GRACE_MS);
  };

  const cancel = () => {
    cancelled = true;
    if (phase === "done") return;
    if (phase === "asking") {
      // The prompt may still be answered later; the grant handler sees `done` and frees the track.
      phase = "done";
      meter?.close();
      fail(new VoiceError("cancelled"));
      return;
    }
    stopRecording();
  };

  port.getUserMedia({
    audio: { channelCount: 1, echoCancellation: false, noiseSuppression: true, autoGainControl: true },
  }).then(
    (stream) => {
      if (phase === "done") {
        // Cancelled (or the page went away) while the prompt was open: take nothing.
        tracks = stream.getAudioTracks();
        stopTracks();
        return;
      }
      tracks = stream.getAudioTracks();
      if (tracks.length === 0) {
        phase = "done";
        meter?.close();
        console.warn("voice: the stream has no audio track");
        fail(new VoiceError("noDevice"));
        return;
      }
      try {
        recorder = port.createRecorder(stream, mime, VOICE_BITRATE);
      } catch (err) {
        phase = "done";
        meter?.close();
        stopTracks();
        console.warn("voice: no recorder", err);
        fail(new VoiceError("failed"));
        return;
      }
      recorder.onStop(recorderStopped);
      recorder.onData((chunk) => chunks.push(chunk));
      startedAt = port.now();
      phase = "recording";
      try {
        recorder.start(VOICE_CHUNK_MS);
      } catch (err) {
        phase = "done";
        meter?.close();
        stopTracks();
        console.warn("voice: could not start the recorder", err);
        fail(new VoiceError("failed"));
        return;
      }
      meter?.attach(stream);
      if (meter?.state !== "running") report(`voice: the meter does not listen (${meter?.state ?? "no AudioContext"})`);
      if (meter?.state === "running" && meter.route) {
        // Only a listening meter can route; a meter that cannot is no reason to fail the take.
        try {
          const heard = meter.route();
          if (heard) {
            routed = port.createRecorder(heard, mime, VOICE_BITRATE);
            routed.onStop(recorderStopped);
            routed.onData((chunk) => routedChunks.push(chunk));
            routed.start(VOICE_CHUNK_MS);
          }
        } catch (err) {
          routed = null;
          console.warn("voice: no routed recorder", err);
        }
      }
      tick = setInterval(() => {
        if (stopAsked || port.now() - startedAt < VOICE_MAX_MS) return;
        stopRecording();
        options.onMaxed?.();
      }, TICK_MS);
    },
    (err: unknown) => {
      phase = "done";
      meter?.close();
      console.warn("voice: no microphone", err);
      fail(new VoiceError(codeOf(err)));
    },
  );

  return {
    elapsedMs: () => (phase === "recording" ? port.now() - startedAt : 0),
    level: () => {
      const heard = phase === "recording" && meter?.state === "running" ? meter.level() : null;
      if (heard !== null) peak = Math.max(peak, heard);
      return heard;
    },
    finish: () => {
      if (phase === "asking") {
        // A grant or a refusal that settled just before the call answers first:
        // one microtask later an open prompt still means nobody answered — cancel.
        void Promise.resolve().then(() => {
          // The grant may have landed in between: then the take is stopped, not cancelled.
          if (phase === "asking") cancel();
          else if (phase === "recording") stopRecording();
        });
      } else {
        stopRecording();
      }
      return done;
    },
    cancel,
  };
}
