// Voice notes (V1.3 spec §3.3): a small state machine over injected browser
// interfaces — getUserMedia, MediaRecorder, the clock — so that tests never
// touch a microphone or a timer. Every way out is a VoiceError code:
// startVoice throws it when the system cannot record at all; finish()
// rejects with it when a take was refused, too short or cancelled.
import { cmd } from "./bindings";
import { blobBytes } from "./media";

export const VOICE_MIME = "audio/mp4";
/** Tried in turn; the codec form first so the engine does not pick another codec silently. */
export const VOICE_MIME_TYPES = ["audio/mp4;codecs=mp4a.40.2", "audio/mp4"];
export const VOICE_MAX_MS = 60_000;
/** Shorter takes are dropped (spec §3.3). */
export const VOICE_MIN_MS = 1_000;
const VOICE_CHUNK_MS = 250;
const VOICE_BITRATE = 32_000;
/** How often the 60 s limit is checked. */
const TICK_MS = 200;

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
    // Safari opens a context suspended, a click included: this click is its one chance to start.
    if (context.state !== "running") void context.resume().catch(() => {});
    return {
      get state() {
        return context.state;
      },
      attach: (stream) => void context.createMediaStreamSource(stream).connect(analyser),
      // A quiet room sits near -60 dB, speech near -10 dB.
      level: () => {
        analyser.getFloatTimeDomainData(samples);
        let power = 0;
        for (const sample of samples) power += sample * sample;
        const db = 10 * Math.log10(power / samples.length + 1e-10);
        return Math.min(1, Math.max(0, (db + 60) / 50));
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

/** The mic button's gate (spec §3.3): a codec the engine can record, and a webview that can ask for the microphone at all. */
export function voiceSupported(port: VoicePort | null = currentPort): boolean {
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

export function startVoice(options: StartVoiceOptions = {}, port: VoicePort | null = currentPort): VoiceSession {
  const mime = voiceMime(port);
  if (port === null || mime === null) throw new VoiceError("unsupported");
  let phase: "asking" | "recording" | "done" = "asking";
  let cancelled = false;
  let stopAsked = false;
  let startedAt = 0;
  let recorder: RecorderHandle | null = null;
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
    phase = "done";
    if (tick !== undefined) clearInterval(tick);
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
    void blobBytes(new Blob(chunks, { type: recorder?.mimeType || mime }))
      .then((bytes) => {
        // WebKit writes nothing until the first audio sample reaches the
        // recorder, so a track that stayed silent hands back zero bytes:
        // a failed take, not a file for the chat layer to refuse.
        if (bytes.length === 0 || !isMp4(bytes)) {
          report(
            `voice: unusable take bytes=${bytes.length} chunks=${chunks.length} mime="${recorder?.mimeType || mime}" tracks=${heard} meter=${heardBy} peak=${peak.toFixed(2)} head=${headHex(bytes)}`,
          );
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

  const stopRecording = () => {
    if (stopAsked) return;
    stopAsked = true;
    // A recorder that was never started (or is already stopped) throws: the take is over either way.
    try {
      recorder?.stop();
    } catch {
      onStopped();
    }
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
    audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: true },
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
      recorder.onStop(onStopped);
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
      tick = setInterval(() => {
        if (stopAsked || port.now() - startedAt < VOICE_MAX_MS) return;
        stopAsked = true;
        // A stop on an already-dead recorder throws: the take is over either way.
        try {
          recorder?.stop();
        } catch {
          onStopped();
        }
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
