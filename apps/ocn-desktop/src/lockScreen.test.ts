// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption, V1.1-A spec §11.2 item 1):
// what stays on screen once the app locks is a rendering outcome.
import { describe, expect, it } from "vitest";
import {
  buttonNamed,
  CONVERSATION,
  flush,
  flushUntil,
  GROUP,
  installDomStubs,
  mountApp,
  stubObjectUrls,
  titledButton,
  type CommandTable,
} from "./testShell";
import { t } from "./i18n";

installDomStubs();

const MESSAGE = {
  localSeq: 1,
  kind: "chat",
  body: "secret hello",
  inbound: true,
  state: 2,
  acks: 0,
  media: null,
  createdAtMs: 1,
  senderUserId: null,
  senderName: null,
  senderAvatarUpdatedAtMs: null,
  groupInvite: null,
  systemEvent: null,
  actorUserId: null,
  actorName: null,
  fromName: null,
  newName: null,
};

const lockScreen = (root: HTMLElement) => root.querySelector('[data-testid="lock-screen"]');

const peerShown = (root: HTMLElement) =>
  [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"));

async function openConversation(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() => peerShown(app.root));
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app;
}

describe("app lock", () => {
  it("the locked event removes every conversation name and message", async () => {
    const { root, emit } = await openConversation({ timeline: () => [MESSAGE] });
    expect(root.textContent).toContain("Peer");
    expect(root.textContent).toContain("secret hello");

    emit("app://locked", { reason: "idle" });
    await flush();

    expect(lockScreen(root)).not.toBeNull();
    expect(root.textContent).not.toContain("Peer");
    expect(root.textContent).not.toContain("secret hello");
    expect(root.textContent).toContain(t("lock.title"));
  });

  it("a command refused with `locked` locks the app even when the event was missed", async () => {
    const { root } = await mountApp({
      conversations: () => {
        throw { code: "locked", message: "" };
      },
    });
    await flushUntil(() => lockScreen(root) !== null);
    expect(lockScreen(root)).not.toBeNull();
    expect(root.textContent).not.toContain("Peer");
  });

  it("lock now asks the pump, and unlock reloads the app", async () => {
    const calls: string[] = [];
    const { root, emit } = await openConversation({
      lock_now: () => {
        calls.push("lock_now");
      },
      unlock: (args) => {
        calls.push(`unlock:${args?.reason}`);
      },
    });

    titledButton(root, t("nav.lockNow")).click();
    await flush();
    expect(calls).toEqual(["lock_now"]);
    // The mirror puts the lock screen up at once; the pump's event is
    // the authority but must not be needed to see the lock.
    expect(lockScreen(root)).not.toBeNull();

    // The pump answers with its event.
    emit("app://locked", { reason: "manual" });
    await flush();
    expect(lockScreen(root)).not.toBeNull();

    (root.querySelector('[data-testid="lock-unlock"]') as HTMLButtonElement).click();
    await flushUntil(() => peerShown(root));
    expect(calls).toEqual(["lock_now", `unlock:${t("me.lock.authReasonUnlock")}`]);
    expect(lockScreen(root)).toBeNull();
    expect(root.textContent).toContain("Peer");
  });

  it("starts on the lock screen when the pump is locked, and says why it cannot unlock", async () => {
    const { root } = await mountApp({
      app_state: () => ({ locked: true, idleLockMinutes: 5, auth: "no_passcode" }),
    });
    expect(lockScreen(root)).not.toBeNull();
    expect(root.textContent).toContain(t("auth.unavailable.no_passcode"));
    expect(root.textContent).toContain(t("lock.retryBtn"));
    expect(root.textContent).not.toContain("Peer");
  });

  it("the locked startup shows the app logo and the one-line idle hint", async () => {
    const { root } = await mountApp({
      app_state: () => ({ locked: true, idleLockMinutes: 5, auth: "available" }),
    });
    const logo = lockScreen(root)?.querySelector("img");
    expect(logo?.getAttribute("src")).toContain("logo.png");
    expect(logo?.getAttribute("alt")).toBe("OpenChatNetwork");
    expect(root.textContent).toContain(t("lock.desc"));
  });

  it("the lock screen shows the user's own picture in place of the logo", async () => {
    const urls = stubObjectUrls();
    const asked: string[] = [];
    const { root } = await mountApp({
      app_state: () => ({ locked: true, idleLockMinutes: 5, auth: "available" }),
      own_picture: () => {
        asked.push("own_picture");
        return { mime: "image/png", bytes: [1, 2, 3] };
      },
    });
    await flushUntil(() => root.querySelector('[data-testid="lock-avatar"]') !== null);

    // The logo until the shell answers, the round avatar after; the one
    // business read this screen makes.
    const avatar = root.querySelector('[data-testid="lock-avatar"]');
    expect(avatar?.getAttribute("src")).toBe(urls.created[0]);
    expect(root.querySelector('img[alt="OpenChatNetwork"]')).toBeNull();
    expect(asked).toEqual(["own_picture"]);
  });

  it("a refused own picture leaves the logo on the lock screen", async () => {
    const { root } = await mountApp({
      app_state: () => ({ locked: true, idleLockMinutes: 5, auth: "available" }),
      own_picture: () => {
        throw { code: "internal", message: "raw pump detail" };
      },
    });
    await flush();

    expect(root.querySelector('[data-testid="lock-avatar"]')).toBeNull();
    const logo = lockScreen(root)?.querySelector("img");
    expect(logo?.getAttribute("src")).toContain("logo.png");
    expect(root.textContent).not.toContain("raw pump detail");
  });

  it("the unlocked event reloads the app through the pump-owned probe", async () => {
    const { root, emit } = await openConversation();
    emit("app://locked", { reason: "manual" });
    await flush();
    expect(lockScreen(root)).not.toBeNull();
    expect(root.textContent).not.toContain("Peer");

    // The pump answers with its event; the probe re-reads app_state.
    emit("app://unlocked", null);
    await flushUntil(() => peerShown(root));

    expect(lockScreen(root)).toBeNull();
    expect(root.textContent).toContain("Peer");
  });

  /**
   * One unlock, counted: the pump's `app://unlocked` event and the unlock
   * reply both ask for the open-app reload. Whichever lands first must run
   * it and the other join it — one read of the identity, the list and the
   * gap state per unlock, in either order.
   */
  async function unlockOnce(eventLandsInside: boolean) {
    const calls: string[] = [];
    let count = false;
    const app = await mountApp({
      unlock: () => {
        calls.push("unlock");
        // The pump emits its event before it answers the command.
        if (eventLandsInside) app.emit("app://unlocked", null);
      },
      app_state: () => {
        if (count) calls.push("app_state");
        return { locked: false, idleLockMinutes: 0, auth: "available" };
      },
      conversations: () => {
        if (count) calls.push("conversations");
        return [CONVERSATION];
      },
      identity_info: () => {
        if (count) calls.push("identity_info");
        return { userId: GROUP, backupConfirmed: true };
      },
      gap_state: () => {
        if (count) calls.push("gap_state");
        return { gaps: [] };
      },
    });
    await flushUntil(() => peerShown(app.root));
    app.emit("app://locked", { reason: "manual" });
    await flush();
    expect(lockScreen(app.root)).not.toBeNull();
    count = true;
    (app.root.querySelector('[data-testid="lock-unlock"]') as HTMLButtonElement).click();
    await flush();
    if (!eventLandsInside) app.emit("app://unlocked", null);
    await flushUntil(() => peerShown(app.root) && lockScreen(app.root) === null);
    await flush();
    const reads = calls.filter((call) => call !== "unlock");
    expect(reads.sort()).toEqual(["app_state", "conversations", "gap_state", "identity_info"]);
    expect(lockScreen(app.root)).toBeNull();
  }

  it("one unlock reloads the app once when the event lands before the reply", async () => {
    await unlockOnce(true);
  });

  it("one unlock reloads the app once when the event lands after the reply", async () => {
    await unlockOnce(false);
  });

  it("an unlock that meets the start's own load is read once more, not joined to it", async () => {
    // The start's load is still in flight and read the app before the
    // unlock: joining it would leave the unlocked app on the locked
    // state's data. The unlock gets one read of its own, once.
    const calls: string[] = [];
    let count = false;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const app = await mountApp({
      app_state: () => {
        if (count) calls.push("app_state");
        return { locked: false, idleLockMinutes: 0, auth: "available" };
      },
      identity_info: async () => {
        if (count) calls.push("identity_info");
        else await gate;
        return { userId: GROUP, backupConfirmed: true };
      },
      conversations: () => {
        if (count) calls.push("conversations");
        return [CONVERSATION];
      },
      gap_state: () => {
        if (count) calls.push("gap_state");
        return { gaps: [] };
      },
    });
    count = true;
    app.emit("app://unlocked", null);
    await flush();
    // Joined, not run beside the start's load: nothing is asked until it ends.
    expect(calls).toEqual([]);
    release();
    await flushUntil(() => calls.filter((call) => call === "app_state").length === 1);
    await flush();
    // One read of the open app for the unlock, and no second.
    expect(calls.sort()).toEqual(["app_state", "conversations", "gap_state", "identity_info"]);
    expect(lockScreen(app.root)).toBeNull();
  });

  it("the open app asks for the identity, the list and the gap state together", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const asked: string[] = [];
    const { root } = await mountApp({
      identity_info: async () => {
        asked.push("identity_info");
        await gate;
        return { userId: GROUP, backupConfirmed: true };
      },
      conversations: () => {
        asked.push("conversations");
        return [CONVERSATION];
      },
      gap_state: () => {
        asked.push("gap_state");
        return { gaps: [] };
      },
    });
    await flush();
    // The identity has not answered yet; the other two were asked anyway.
    expect(asked).toEqual(["identity_info", "conversations", "gap_state"]);
    expect(peerShown(root)).toBe(true);
    release();
    await flush();
    expect(lockScreen(root)).toBeNull();
  });

  it("a cancelled unlock keeps the lock screen and says nothing", async () => {
    const { root, emit } = await openConversation({
      unlock: () => {
        throw { code: "auth_cancelled", message: "" };
      },
    });
    emit("app://locked", { reason: "manual" });
    await flush();
    (root.querySelector('[data-testid="lock-unlock"]') as HTMLButtonElement).click();
    await flush();
    expect(lockScreen(root)).not.toBeNull();
    expect(root.textContent).not.toContain(t("guard.error.auth_failed"));
    expect(root.textContent).not.toContain(t("auth.error.generic"));
  });

  it("a failed unlock shows the friendly line, not the raw message", async () => {
    const { root, emit } = await openConversation({
      unlock: () => {
        throw { code: "auth_failed", message: "raw detail" };
      },
    });
    emit("app://locked", { reason: "manual" });
    await flush();
    (root.querySelector('[data-testid="lock-unlock"]') as HTMLButtonElement).click();
    await flush();
    expect(lockScreen(root)).not.toBeNull();
    expect(root.textContent).toContain(t("guard.error.auth_failed"));
    expect(root.textContent).not.toContain("raw detail");
  });

  it("a failed startup probe lands on the recovery screen and hides the raw message", async () => {
    const { root, emit } = await mountApp({
      app_state: () => {
        throw { code: "internal", message: "raw pump detail" };
      },
    });
    emit("service://fatal", { reason: "test" });
    await flush();

    // No loading screen, no raw message: the friendly fallback renders.
    expect(root.textContent).not.toContain(t("app.starting"));
    expect(root.textContent).toContain(t("app.serviceInterrupted"));
    expect(root.textContent).not.toContain("raw pump detail");
  });

  it("a locked startup never flashes the main shell and fetches no chat data", async () => {
    const fetched: string[] = [];
    // Observed at the moment the pump's lock state is asked for: the
    // mode is still "loading", so no main-shell button may exist yet.
    let shellSeenAtStateRead: boolean | null = null;
    const { root } = await mountApp({
      app_state: () => {
        shellSeenAtStateRead = [...document.querySelectorAll("button")].some(
          (b) => b.getAttribute("title") === t("nav.me"),
        );
        return { locked: true, idleLockMinutes: 5, auth: "available" };
      },
      conversations: () => {
        fetched.push("conversations");
        return [];
      },
      identity_info: () => {
        fetched.push("identity_info");
        return { userId: GROUP, backupConfirmed: true };
      },
    });
    await flush();

    expect(shellSeenAtStateRead).toBe(false);
    expect(fetched).toEqual([]);
    expect(lockScreen(root)).not.toBeNull();
    expect(root.textContent).not.toContain("Peer");
  });
});
