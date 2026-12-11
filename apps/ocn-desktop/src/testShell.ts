// @vitest-environment jsdom
// Shared stand-in for the Tauri shell in component tests (the one
// deliberate exception to the node-only strategy, see vite.config.ts).
import { afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { render } from "solid-js/web";
import App from "./App";
import type { ConversationDto, TimelineItemDto } from "./bindings";
import { BROWSER_DECODER, setMediaDecoder } from "./media";
import { clearMediaUrls } from "./mediaUrls";
import { setVoicePlayerFactory, stopVoicePlayback } from "./components/VoiceMessage";
import { BROWSER_PORT, setVoicePort, type VoicePort } from "./voiceRecorder";
import type { JSX } from "solid-js";

export const GROUP = "ab".repeat(32);

export const CONVERSATION: ConversationDto = {
  groupId: GROUP,
  kind: "dm",
  displayName: "Peer",
  remark: null,
  pendingPeer: false,
  lastMessagePreview: null,
  lastMessageKind: null,
  lastMessageInbound: null,
  lastMessageAtMs: null,
  inviteExpiresAtMs: null,
  peerUserId: "cd".repeat(32),
  profileUpdatedAtMs: null,
  localAvatarUpdatedAtMs: null,
  ticketExpired: false,
  hidden: false,
  memberCount: 0,
  isOwner: false,
  removed: 0,
  lastMessageSenderName: null,
  lastMessageSystemEvent: null,
};

/** Another group's id (the DM's is `GROUP`). */
export const GROUP_ID = "ef".repeat(32);

/** A group this side owns, three members, nothing removed (V1.2). */
export const GROUP_CONVERSATION: ConversationDto = {
  ...CONVERSATION,
  groupId: GROUP_ID,
  kind: "group",
  displayName: "Plans",
  peerUserId: null,
  memberCount: 3,
  isOwner: true,
};

/** One inbound chat row from `CONVERSATION`'s peer. */
export const MESSAGE: TimelineItemDto = {
  localSeq: 1,
  kind: "chat",
  body: "hello there",
  inbound: true,
  state: 4,
  acks: 0,
  media: null,
  attachment: null,
  createdAtMs: 1,
  senderUserId: "cd".repeat(32),
  senderName: "Peer",
  senderAvatarUpdatedAtMs: null,
  groupInvite: null,
  systemEvent: null,
  actorUserId: null,
  actorName: null,
  fromName: null,
  newName: null,
};

/** A group invite card on the DM timeline, by `GROUP_INVITE_*` status. */
export const groupInvite = (status: number): TimelineItemDto => ({
  ...MESSAGE,
  kind: "group_invite",
  body: "",
  inbound: true,
  groupInvite: { targetGroupId: GROUP_ID, groupName: "Plans", inviterName: "Peer", status },
});

/** A system line on a group timeline; the actor defaults to this side ("Me"). */
export const systemLine = (event: number, actorUserId: string = GROUP): TimelineItemDto => ({
  ...MESSAGE,
  kind: "system",
  body: "",
  inbound: true,
  systemEvent: event,
  actorUserId,
  actorName: actorUserId === GROUP ? "Me" : "Ada",
  fromName: null,
  newName: null,
});

/** A raw-body call as the stub hands it to a command (V1.3 spec §8.1). */
export interface InvokeRaw {
  bytes: Uint8Array;
  headers: Record<string, string>;
}

/** The second argument is set only for a raw-body command. */
export type CommandTable = Record<string, (args?: Record<string, unknown>, raw?: InvokeRaw) => unknown>;

type Handler<T = unknown> = (event: { payload: T }) => void;

const DEFAULTS: CommandTable = {
  startup_state: () => ({ state: "open" }),
  conversations: () => [CONVERSATION],
  timeline: () => [],
  invite_requests: () => [],
  contact_requests: () => [],
  app_state: () => ({ locked: false, idleLockMinutes: 0, auth: "available" }),
  app_version: () => "0.9.0-test",
  check_update: () => ({ status: "idle" }),
  identity_info: () => ({ userId: GROUP, backupConfirmed: true, nickname: null, profileUpdatedAtMs: null }),
  conversation_picture: () => null,
  gap_state: () => ({ gaps: [] }),
  own_picture: () => null,
  media_data: () => new Uint8Array(),
  attachment_preview: () => new Uint8Array(),
  attachment_data: () => new Uint8Array(),
  sticker_data: () => new Uint8Array(),
  sticker_list: () => [],
  group_members: () => [],
  set_own_profile: (args) => ({
    userId: GROUP,
    backupConfirmed: true,
    nickname: args?.nickname ?? null,
    profileUpdatedAtMs: args?.nickname || args?.avatar ? 7 : null,
  }),
};

let handlers = new Map<string, Handler[]>();
const disposers: (() => void)[] = [];

/** Call once at the top level of a test file. */
export function installDomStubs(): void {
  // jsdom implements no layout, so the timeline's scroll-to-bottom is a no-op.
  beforeAll(() => {
    Object.defineProperty(window.HTMLElement.prototype, "scrollTo", {
      value: () => {},
      configurable: true,
    });
  });
  beforeEach(() => {
    // jsdom has no navigator.mediaDevices; the app checks it before offering the microphone.
    Object.defineProperty(navigator, "mediaDevices", {
      value: { getUserMedia: () => Promise.reject(new Error("no microphone in tests")) },
      configurable: true,
    });
  });
  afterEach(() => {
    delete window.__TAURI__;
    delete (navigator as { clipboard?: unknown }).clipboard;
    delete (navigator as { mediaDevices?: unknown }).mediaDevices;
    setMediaDecoder(BROWSER_DECODER);
    setVoicePort(BROWSER_PORT);
    setVoicePlayerFactory(null);
    disposeApps();
    // The player and the url cache are module-level singletons: a test that
    // left one playing or filled must not leak into the next.
    stopVoicePlayback();
    clearMediaUrls();
  });
}

/** Unmount every app a test mounted so far (the shared afterEach does it too). */
export function disposeApps(): void {
  for (const dispose of disposers.splice(0)) dispose();
}

/** Let pending promises and Solid effects settle. */
export async function flush(rounds = 8): Promise<void> {
  for (let i = 0; i < rounds; i += 1) await Promise.resolve();
}

/**
 * Poll microtasks until `cond` holds (bounded, no timers) — for
 * assertions whose command chain is longer than a fixed `flush`.
 */
export async function flushUntil(cond: () => boolean, maxRounds = 64): Promise<void> {
  for (let i = 0; i < maxRounds && !cond(); i += 1) await Promise.resolve();
}

export function buttonNamed(root: HTMLElement, text: string): HTMLButtonElement {
  const button = [...root.querySelectorAll("button")].find((b) =>
    (b.textContent ?? "").includes(text),
  );
  expect(button, `button "${text}" rendered`).toBeTruthy();
  return button!;
}

/** A rail button carries an icon only, so it is found by its `title`. */
export function titledButton(root: HTMLElement, title: string): HTMLButtonElement {
  const button = [...root.querySelectorAll("button")].find(
    (b) => b.getAttribute("title") === title,
  );
  expect(button, `button titled "${title}" rendered`).toBeTruthy();
  return button!;
}

/**
 * Mount the real `App` over a stubbed `window.__TAURI__`: `core.invoke`
 * answers from a table, `event.listen` keeps every handler so a test can
 * emit an event the way the pump does.
 */
export async function mountApp(commands: CommandTable = {}) {
  handlers = new Map();
  stubTauri(commands);
  const root = document.createElement("div");
  document.body.append(root);
  disposers.push(() => root.remove());
  disposers.push(render(App, root));
  await flush();
  return {
    root,
    emit: (event: string, payload: unknown = null) => {
      for (const handler of handlers.get(event) ?? []) handler({ payload });
    },
  };
}

/** Only the `window.__TAURI__` part of `mountApp`, for a test that renders one component on its own. */
export function stubTauri(commands: CommandTable = {}): void {
  window.__TAURI__ = {
    core: {
      invoke: async <T>(
        name: string,
        args?: Record<string, unknown> | ArrayBuffer | Uint8Array,
        options?: { headers?: Record<string, string> },
      ) => {
        const answer = commands[name] ?? DEFAULTS[name];
        if (!answer) return null as T;
        // A raw body (V1.3 spec §8.1): the bytes and their headers go to the command as its second argument.
        if (args instanceof ArrayBuffer || args instanceof Uint8Array) {
          const bytes = args instanceof ArrayBuffer ? new Uint8Array(args) : args;
          return (await answer(undefined, { bytes, headers: options?.headers ?? {} })) as T;
        }
        return (await answer(args)) as T;
      },
    },
    event: {
      listen: async <T>(event: string, handler: Handler<T>) => {
        const list = handlers.get(event) ?? [];
        list.push((e) => handler(e as { payload: T }));
        handlers.set(event, list);
        return () => {};
      },
    },
  };
}

/** A clipboard that remembers what was written; jsdom has none. */
export function stubClipboard(): { writes: string[] } {
  const writes: string[] = [];
  Object.defineProperty(navigator, "clipboard", {
    value: {
      writeText: (text: string) => {
        writes.push(text);
        return Promise.resolve();
      },
    },
    configurable: true,
  });
  return { writes };
}

/** Object URLs as counters (jsdom has none); every URL made and revoked is recorded. */
export function stubObjectUrls(): { created: string[]; revoked: string[] } {
  let next = 0;
  const created: string[] = [];
  const revoked: string[] = [];
  Object.defineProperty(URL, "createObjectURL", {
    configurable: true,
    writable: true,
    value: () => {
      const url = `blob:test-${++next}`;
      created.push(url);
      return url;
    },
  });
  Object.defineProperty(URL, "revokeObjectURL", {
    configurable: true,
    writable: true,
    value: (url: string) => void revoked.push(url),
  });
  return { created, revoked };
}

/** A canvas whose every encode is a blob of `bytes` bytes. */
export function stubCanvas(bytes: number) {
  const ctx = { drawImage: () => {}, fillRect: () => {} };
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(
    ctx as unknown as CanvasRenderingContext2D,
  );
  vi.spyOn(HTMLCanvasElement.prototype, "toBlob").mockImplementation((callback) => {
    callback?.(new Blob([new Uint8Array(bytes)], { type: "image/webp" }));
  });
}

/** The browser's decoder, answering a 300×200 image. */
export function stubImage() {
  vi.stubGlobal("createImageBitmap", async () => ({ width: 300, height: 200, close() {} }));
}

/** jsdom's FileReader answers on tasks, not microtasks: let a few run. */
export async function settlePicture() {
  await flush();
  for (let i = 0; i < 5; i += 1) {
    await new Promise((resolve) => setTimeout(resolve, 0));
    await flush();
  }
}

/**
 * After `mountApp`: answer one plugin call (`plugin:…`) ourselves and
 * record it; every other invoke still goes to the command table.
 */
export function stubPlugin(
  name: string,
  answer: (args?: Record<string, unknown>) => unknown,
): [string, unknown][] {
  const core = window.__TAURI__!.core;
  const inner = core.invoke;
  const calls: [string, unknown][] = [];
  core.invoke = async <T>(
    invoked: string,
    args?: Record<string, unknown> | ArrayBuffer | Uint8Array,
    options?: { headers?: Record<string, string> },
  ) => {
    if (invoked !== name) return inner<T>(invoked, args, options);
    calls.push([invoked, args]);
    return (await answer(args as Record<string, unknown> | undefined)) as T;
  };
  return calls;
}

/**
 * Wait for `cond` on real timers, bounded: for flows whose promises settle
 * on tasks — jsdom's FileReader reads a Blob that way (V1.3 media).
 */
export async function eventually(cond: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error("eventually: condition not met in time");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

/**
 * Pick `file` on a hidden file input, as the OS panel would, and wait for
 * the FileReader the page opens for it to answer. The reader's own event
 * is the signal: jsdom reads the Blob on a task an arbitrary time later,
 * and a fixed sleep asserts before it on a loaded runner (the Intel macOS
 * CI job lost a release build to that).
 */
export async function pickFile(input: HTMLInputElement, file: File): Promise<void> {
  const readAsText = FileReader.prototype.readAsText;
  const answered: FileReader[] = [];
  const spy = vi.spyOn(FileReader.prototype, "readAsText").mockImplementation(function (
    this: FileReader,
    blob: Blob,
    encoding?: string,
  ) {
    // `loadend` follows `load`, `error` and `abort` alike.
    this.addEventListener("loadend", () => answered.push(this));
    readAsText.call(this, blob, encoding);
  });
  try {
    // jsdom has no DataTransfer; the input reads `files` only.
    Object.defineProperty(input, "files", { value: [file], configurable: true });
    input.dispatchEvent(new Event("change", { bubbles: true }));
    await eventually(() => answered.length === 1);
    await flush();
  } finally {
    spy.mockRestore();
  }
}

/** A picture source the media decoder can size and decode: `width`×`height`, stored and upright alike. */
export function stubPictureSource(width: number, height: number): void {
  setMediaDecoder({
    size: async () => ({ width, height }),
    decode: async () => ({ width, height, close() {} }),
  });
}

/**
 * A microphone nobody granted yet: the fake port records nothing until
 * `grant()`, and its recorders answer only when the test drives them.
 * `refuse()` answers the pending prompt with an error; `chunk(n)` hands
 * every recorder a chunk of n bytes; `stopped()` fires the stop event;
 * `loud(level)` is what its meter hears (0 until said otherwise).
 */
export function stubVoice() {
  const recorders: { mimeType: string; startCalls: number[]; stopped: boolean }[] = [];
  const tracks: { stopped: boolean }[] = [];
  const data: ((chunk: Blob) => void)[] = [];
  const stopHandlers: (() => void)[] = [];
  let clock = 0;
  let grant: ((stream: MediaStream) => void) | null = null;
  let refuse: ((err: unknown) => void) | null = null;
  let loud = 0;
  let meterState = "running";
  const port: VoicePort = {
    isTypeSupported: (mime) => mime.startsWith("audio/mp4"),
    getUserMedia: () =>
      new Promise<MediaStream>((resolve, reject) => {
        grant = resolve;
        refuse = reject;
      }),
    createMeter: () => ({
      get state() {
        return meterState;
      },
      attach: () => {},
      level: () => loud,
      close: () => {},
    }),
    createRecorder: (_stream, mime) => {
      const index = recorders.length;
      recorders.push({ mimeType: mime, startCalls: [], stopped: false });
      data.push(() => {});
      stopHandlers.push(() => {});
      return {
        mimeType: mime,
        start: (timesliceMs) => void recorders[index].startCalls.push(timesliceMs),
        stop: () => void (recorders[index].stopped = true),
        onData: (handler) => void (data[index] = handler),
        onStop: (handler) => void (stopHandlers[index] = handler),
      };
    },
    now: () => clock,
  };
  setVoicePort(port);
  return {
    recorders,
    tracks,
    clock: {
      set(at: number) {
        clock = at;
      },
    },
    /** The engine's state from now on; anything but `running` hears nothing. */
    meterState(state: string) {
      meterState = state;
    },
    /** What the meter hears from now on, 0 to 1. */
    loud(level: number) {
      loud = level;
    },
    /** Answers the prompt; without an audio track when `false`. */
    grant(withTrack = true) {
      const track = { stopped: false, stop() { this.stopped = true; } };
      if (withTrack) tracks.push(track);
      grant?.({ getAudioTracks: () => (withTrack ? [track] : []) } as unknown as MediaStream);
    },
    refuse(err: unknown) {
      refuse?.(err);
    },
    chunk(bytes: number) {
      for (const handler of data) handler(new Blob([new Uint8Array(bytes)]));
    },
    stopped() {
      for (const handler of stopHandlers) handler();
    },
  };
}

/** Render one component on its own, outside `App` (V1.3 media rows); the shared afterEach disposes it. */
export function mountComponent(fn: () => JSX.Element): HTMLElement {
  const root = document.createElement("div");
  document.body.append(root);
  disposers.push(() => root.remove());
  disposers.push(render(fn, root));
  return root;
}
