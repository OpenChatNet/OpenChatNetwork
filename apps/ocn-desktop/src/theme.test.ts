// @vitest-environment jsdom
// Unit test: what a fresh install shows, and which accents there are.
import { afterEach, describe, expect, it, vi } from "vitest";
import { ACCENT_PRESETS, getAccentId, getThemeMode, setAccentId, setThemeMode } from "./theme";

afterEach(() => {
  setThemeMode("light");
  setAccentId(ACCENT_PRESETS[0].id);
  localStorage.clear();
  vi.restoreAllMocks();
});

describe("the theme", () => {
  it("opens in light mode", () => {
    expect(getThemeMode()).toBe("light");
  });

  it("opens on the green accent, with no light-blue preset any more, and offers a sage green and a pink", () => {
    expect(ACCENT_PRESETS[0].id).toBe("emerald");
    expect(getAccentId()).toBe("emerald");
    const ids = ACCENT_PRESETS.map((p) => p.id);
    expect(ids).not.toContain("cyan");
    expect(ids).toEqual(["emerald", "sage", "pink", "blue", "amber", "purple"]);
  });

  it("an accent that is no longer offered (the old light blue) falls back to the first one, saved or set", async () => {
    expect(ACCENT_PRESETS.some((p) => p.id === "cyan")).toBe(false);
    setAccentId("cyan");
    expect(getAccentId()).toBe("emerald");
    // A saved choice is read when the module loads: load it again over the old value.
    localStorage.setItem("ocn.accent", "cyan");
    localStorage.setItem("ocn.theme", "dark");
    vi.resetModules();
    const fresh = await import("./theme");
    expect(fresh.getAccentId()).toBe("emerald");
    expect(fresh.getThemeMode(), "a saved dark mode is honoured").toBe("dark");
  });
});
