// @vitest-environment jsdom
// Wording of the updater (secure auto-update V1 spec §6.3, §9): every line
// reads in both languages, every shell code has a line of its own, and no
// raw error string ever reaches the screen.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { UpdateDto } from "./bindings";
import { formatBytes } from "./bytes";
import { setLocalePref, t } from "./i18n";
import { updateAction, updateBarWorthy, updateErrorCopy, updateNotes, updateRejected, updateStatus } from "./mapping";

afterEach(() => setLocalePref("auto"));

const KEYS = [
  "settings.about.title",
  "settings.about.version",
  "update.check",
  "update.checking",
  "update.none",
  "update.available",
  "update.download",
  "update.downloading",
  "update.ready",
  "update.install",
  "update.later",
  "update.error.network",
  "update.error.expired",
  "update.error.manifest",
  "update.error.download",
  "update.error.busy",
  "update.error.nothing",
  "update.error.open",
  "update.error.generic",
];

const VERSION = "0.9.0-beta.10";
const SIZE = 52_000_000;
const AVAILABLE: UpdateDto = { status: "available", version: VERSION, size: SIZE, notesZh: "zh notes", notesEn: "English notes" };

describe("update wording", () => {
  it("every_line_reads_in_both_languages", () => {
    for (const locale of ["zh-CN", "en"] as const) {
      setLocalePref(locale);
      for (const key of KEYS) {
        const text = t(key, { version: "1.2.3", received: "1 MB", total: "2 MB" });
        expect(text.trim().length, `${key} in ${locale}`).toBeGreaterThan(0);
        expect(text, `${key} in ${locale}`).not.toBe(key);
        // No error code shows on screen.
        expect(text, `${key} in ${locale}`).not.toContain("update.");
      }
    }
  });

  it("every_shell_code_has_its_line_and_the_detail_stays_in_the_console", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const byCode: [string, string][] = [
      ["update.network", "update.error.network"],
      ["update.expired", "update.error.expired"],
      ["update.manifest", "update.error.manifest"],
      ["update.download", "update.error.download"],
      ["update.busy", "update.error.busy"],
      ["update.nothing", "update.error.nothing"],
      ["update.open", "update.error.open"],
    ];
    for (const [code, key] of byCode) {
      expect(updateErrorCopy(code, "ureq: https://x/latest.json: ConnectionRefused")).toBe(t(key));
    }
    expect(warn).not.toHaveBeenCalled();
    // A code this build has no line for: the generic one, and a warning.
    expect(updateErrorCopy("something_new", "raw detail")).toBe(t("update.error.generic"));
    expect(t("update.error.generic")).not.toContain("something_new");
    expect(warn).toHaveBeenCalledTimes(1);
    // Codes that deliberately take the generic line do not warn.
    for (const code of ["locked", "service_down", "internal"]) {
      expect(updateErrorCopy(code, "raw detail")).toBe(t("update.error.generic"));
    }
    expect(warn).toHaveBeenCalledTimes(1);
    warn.mockRestore();
  });

  it("the_status_line_covers_every_state", () => {
    const line = (state: UpdateDto) => updateStatus(state);
    expect(line({ status: "idle" })).toBe("");
    expect(line({ status: "checking" })).toBe(t("update.checking"));
    expect(line({ status: "none" })).toBe(t("update.none"));
    expect(line(AVAILABLE)).toBe(t("update.available", { version: VERSION }));
    const received = 13_010_000;
    expect(line({ status: "downloading", version: VERSION, size: SIZE, received })).toBe(
      t("update.downloading", { received: formatBytes(received), total: formatBytes(SIZE) }),
    );
    expect(line({ status: "ready", version: VERSION, size: SIZE })).toBe(t("update.ready", { version: VERSION }));
    expect(line({ status: "failed", error: "update.expired", canDownload: false })).toBe(t("update.error.expired"));
  });

  it("one_button_per_state_and_none_while_the_shell_is_busy", () => {
    expect(updateAction({ status: "idle" })).toBe("check");
    expect(updateAction({ status: "none" })).toBe("check");
    expect(updateAction(AVAILABLE)).toBe("download");
    expect(updateAction({ status: "checking" })).toBeNull();
    expect(updateAction({ status: "downloading", version: VERSION, size: SIZE, received: 0 })).toBeNull();
    expect(updateAction({ status: "ready", version: VERSION, size: SIZE })).toBe("install");
    // A failed check is tried as a check; a failed download skips the check.
    expect(updateAction({ status: "failed", error: "update.network", canDownload: false })).toBe("check");
    expect(updateAction({ status: "failed", error: "update.download", canDownload: true })).toBe("download");
  });

  it("the_strip_speaks_only_when_there_is_something_to_do", () => {
    const quiet: UpdateDto[] = [
      { status: "idle" },
      { status: "checking" },
      { status: "none" },
      { status: "failed", error: "update.network", canDownload: false },
    ];
    const loud: UpdateDto[] = [
      AVAILABLE,
      { status: "downloading", version: VERSION, size: SIZE, received: 0 },
      { status: "ready", version: VERSION, size: SIZE },
      { status: "failed", error: "update.download", canDownload: true },
    ];
    for (const state of quiet) expect(updateBarWorthy(state)).toBe(false);
    for (const state of loud) expect(updateBarWorthy(state)).toBe(true);
  });

  it("the_notes_follow_the_interface_language", () => {
    setLocalePref("zh-CN");
    expect(updateNotes(AVAILABLE)).toBe("zh notes");
    setLocalePref("en");
    expect(updateNotes(AVAILABLE)).toBe("English notes");
    expect(updateNotes({ status: "ready", version: VERSION, size: SIZE })).toBe("");
  });

  it("a_refusal_leaves_the_lock_and_a_missing_service_to_their_own_screens", () => {
    expect(updateRejected(AVAILABLE, { code: "locked", message: "app is locked" })).toBeNull();
    expect(updateRejected(AVAILABLE, { code: "service_down", message: "no identity is open" })).toBeNull();
    expect(updateRejected(AVAILABLE, new Error("no code here"))).toBeNull();
    // A real update failure is shown; the manifest on the table stays downloadable.
    expect(updateRejected(AVAILABLE, { code: "update.network", message: "ureq: detail" })).toEqual({
      status: "failed",
      error: "update.network",
      canDownload: true,
    });
    expect(updateRejected({ status: "idle" }, { code: "update.network", message: "ureq: detail" })).toEqual({
      status: "failed",
      error: "update.network",
      canDownload: false,
    });
  });
});
