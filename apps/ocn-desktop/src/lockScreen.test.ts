// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption, V1.1-A spec §11.2 item 1):
// what stays on screen once the app locks is a rendering outcome.
import { describe, expect, it } from "vitest";
import {
  buttonNamed,
  flush,
  installDomStubs,
  mountApp,
  titledButton,
  type CommandTable,
} from "./testShell";
import { t } from "./i18n";

installDomStubs();

const MESSAGE = { localSeq: 1, body: "secret hello", inbound: true, state: 2, acks: 0, createdAtMs: 1 };

const lockScreen = (root: HTMLElement) => root.querySelector('[data-testid="lock-screen"]');

async function openConversation(commands: CommandTable = {}) {
  const app = await mountApp(commands);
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

    // The pump answers with its event.
    emit("app://locked", { reason: "manual" });
    await flush();
    expect(lockScreen(root)).not.toBeNull();

    (root.querySelector('[data-testid="lock-unlock"]') as HTMLButtonElement).click();
    await flush();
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
});
