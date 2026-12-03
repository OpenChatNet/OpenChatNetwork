// @vitest-environment jsdom
// Shared stand-in for the Tauri shell in component tests (the one
// deliberate exception to the node-only strategy, see vite.config.ts).
import { afterEach, beforeAll, expect, vi } from "vitest";
import { render } from "solid-js/web";
import App from "./App";
import type { ConversationDto, TimelineItemDto } from "./bindings";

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

/** One answer per command name; receives the invoke arguments. */
export type CommandTable = Record<string, (args?: Record<string, unknown>) => unknown>;

type Handler<T = unknown> = (event: { payload: T }) => void;

const DEFAULTS: CommandTable = {
  startup_state: () => ({ state: "open" }),
  conversations: () => [CONVERSATION],
  timeline: () => [],
  invite_requests: () => [],
  contact_requests: () => [],
  app_state: () => ({ locked: false, idleLockMinutes: 0, auth: "available" }),
  identity_info: () => ({ userId: GROUP, backupConfirmed: true, nickname: null, profileUpdatedAtMs: null }),
  conversation_picture: () => null,
  gap_state: () => ({ gaps: [] }),
  own_picture: () => null,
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
  afterEach(() => {
    delete window.__TAURI__;
    delete (navigator as { clipboard?: unknown }).clipboard;
    disposeApps();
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
      invoke: async <T>(name: string, args?: Record<string, unknown>) => {
        const answer = commands[name] ?? DEFAULTS[name];
        if (!answer) return null as T;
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
  const ctx = { drawImage: () => {} };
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
  core.invoke = async <T>(invoked: string, args?: Record<string, unknown>) => {
    if (invoked !== name) return inner<T>(invoked, args);
    calls.push([invoked, args]);
    return (await answer(args)) as T;
  };
  return calls;
}
