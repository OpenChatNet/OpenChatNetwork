import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ACTIVITY_INTERVAL_MS,
  REVEAL_SECONDS,
  authCanPrompt,
  authUnavailableCopy,
  concealNoteKey,
  createActivitySender,
  guardErrorCopy,
  pickSpotCheckPositions,
  remainingSeconds,
} from "./guard";
import { setLocalePref, t } from "./i18n";

afterEach(() => {
  setLocalePref("auto");
  vi.restoreAllMocks();
});

describe("createActivitySender", () => {
  it("passes the first signal and at most one per two seconds after", () => {
    let now = 10_000;
    const sent: number[] = [];
    const activity = createActivitySender(() => sent.push(now), () => now);

    expect(activity()).toBe(true);
    now += 500;
    expect(activity()).toBe(false);
    // 500 + 1499 = 1999 ms after the first send: still inside the window.
    now += 1499;
    expect(activity()).toBe(false);
    now += 1;
    expect(activity()).toBe(true);
    expect(ACTIVITY_INTERVAL_MS).toBe(2000);
    expect(sent).toEqual([10_000, 12_000]);
  });
});

describe("pickSpotCheckPositions", () => {
  it("always returns two different positions from 1 to 24", () => {
    expect(pickSpotCheckPositions(() => 0)).toEqual([1, 2]);
    expect(pickSpotCheckPositions(() => 0.999)).toEqual([24, 1]);
    for (let i = 0; i < 2000; i += 1) {
      const [a, b] = pickSpotCheckPositions();
      expect(a, `${a},${b}`).toBeGreaterThanOrEqual(1);
      expect(a).toBeLessThanOrEqual(24);
      expect(b).toBeGreaterThanOrEqual(1);
      expect(b).toBeLessThanOrEqual(24);
      expect(a).not.toBe(b);
    }
  });
});

describe("remainingSeconds", () => {
  it("rounds up and stops at zero", () => {
    expect(REVEAL_SECONDS).toBe(60);
    expect(remainingSeconds(60_000, 0)).toBe(60);
    expect(remainingSeconds(60_000, 59_001)).toBe(1);
    expect(remainingSeconds(60_000, 60_000)).toBe(0);
    expect(remainingSeconds(60_000, 95_000)).toBe(0);
  });
});

describe("guardErrorCopy", () => {
  it("maps the typed codes to their copy", () => {
    setLocalePref("en");
    expect(guardErrorCopy({ code: "spot_check_failed", message: "" })).toBe(
      t("guard.error.spot_check_failed"),
    );
    expect(guardErrorCopy({ code: "protection_unavailable", message: "" })).toBe(
      t("guard.error.protection_unavailable"),
    );
    expect(guardErrorCopy({ code: "export_failed", message: "" })).toBe(
      t("guard.error.export_failed"),
    );
  });

  it("stays silent on a busy prompt and on a cancel", () => {
    expect(guardErrorCopy({ code: "auth_busy", message: "x" })).toBe("");
    expect(guardErrorCopy({ code: "auth_cancelled", message: "x" })).toBe("");
  });

  it("names the reason when authentication is unavailable", () => {
    setLocalePref("en");
    expect(guardErrorCopy({ code: "auth_unavailable", message: "" }, "no_passcode")).toBe(
      authUnavailableCopy("no_passcode"),
    );
    expect(authUnavailableCopy("no_passcode")).not.toBe(authUnavailableCopy("locked_out"));
    expect(guardErrorCopy({ code: "auth_unsupported", message: "" })).toBe(
      authUnavailableCopy("unsupported"),
    );
  });

  it("falls back to the friendly line and keeps the details in the log", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const copy = guardErrorCopy({ code: "internal", message: "secret detail" });
    expect(copy).toBe(t("auth.error.generic"));
    expect(copy).not.toContain("secret detail");
    expect(warn).toHaveBeenCalled();
  });
});

describe("concealNoteKey", () => {
  it("names the cause", () => {
    expect(concealNoteKey("deadline")).toBe("me.concealed.deadline");
    expect(concealNoteKey("lock")).toBe("me.concealed.lock");
    expect(t(concealNoteKey("deadline"))).not.toBe("me.concealed.deadline");
  });
});

describe("authCanPrompt", () => {
  it("lets `available` and `unknown` through; everything else is final", () => {
    expect(authCanPrompt("available")).toBe(true);
    expect(authCanPrompt("unknown")).toBe(true);
    for (const auth of ["unsupported", "no_passcode", "locked_out"] as const) {
      expect(authCanPrompt(auth)).toBe(false);
    }
  });
});
