// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): which segment is selected
// after a refused change is a rendering outcome.
import { describe, expect, it } from "vitest";
import { flush, installDomStubs, mountApp, titledButton, type CommandTable } from "./testShell";
import { authUnavailableCopy } from "./guard";
import { t } from "./i18n";

installDomStubs();

async function openMe(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  titledButton(app.root, t("nav.me")).click();
  await flush();
  return app.root;
}

const segment = (root: HTMLElement, minutes: number) =>
  root.querySelector(`[data-testid="idle-lock-${minutes}"]`) as HTMLButtonElement;

const selected = (root: HTMLElement) =>
  ([0, 5, 15] as const).find((m) => segment(root, m).getAttribute("aria-pressed") === "true");

describe("app lock setting", () => {
  it("reads the current value from the pump and moves only after the pump confirmed", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    let finish: (() => void) | null = null;
    const root = await openMe({
      app_state: () => ({ locked: false, idleLockMinutes: 0, auth: "available" }),
      set_idle_lock: (args) => {
        calls.push(args);
        return new Promise<void>((resolve) => {
          finish = resolve;
        });
      },
    });
    expect(selected(root)).toBe(0);

    segment(root, 5).click();
    await flush();

    expect(calls).toEqual([{ minutes: 5, reason: t("me.lock.authReason") }]);
    // The authentication is still up: nothing has moved yet.
    expect(selected(root)).toBe(0);

    finish!();
    await flush();
    expect(selected(root)).toBe(5);
    expect(root.textContent).toContain(t("me.lock.saved"));
  });

  it("a cancelled authentication keeps the selection and says nothing", async () => {
    const root = await openMe({
      set_idle_lock: () => {
        throw { code: "auth_cancelled", message: "" };
      },
    });
    segment(root, 15).click();
    await flush();

    expect(selected(root)).toBe(0);
    expect(root.textContent).not.toContain(t("auth.error.generic"));
    expect(root.textContent).not.toContain(t("me.lock.saved"));
  });

  it("a setting that could not be saved says so and stays put", async () => {
    const root = await openMe({
      set_idle_lock: () => {
        throw { code: "settings", message: "" };
      },
    });
    segment(root, 5).click();
    await flush();

    expect(selected(root)).toBe(0);
    expect(root.textContent).toContain(t("guard.error.settings"));
  });

  it("says why and disables the choice when system authentication is unavailable", async () => {
    const calls: number[] = [];
    const root = await openMe({
      app_state: () => ({ locked: false, idleLockMinutes: 5, auth: "locked_out" }),
      set_idle_lock: (args) => {
        calls.push((args as { minutes: number }).minutes);
      },
    });
    expect(selected(root)).toBe(5);
    expect(root.textContent).toContain(authUnavailableCopy("locked_out"));
    expect(segment(root, 0).disabled).toBe(true);

    segment(root, 0).click();
    await flush();
    expect(calls).toEqual([]);
  });
});
