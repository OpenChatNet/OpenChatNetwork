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

  it("a selected row and an own bubble take their colours from the accent, by theme (V1.3.1 §2.2)", async () => {
    const read = (name: string) => document.documentElement.style.getPropertyValue(name).trim();
    setAccentId("pink");
    setThemeMode("light");
    await new Promise((r) => setTimeout(r, 0));
    expect(read("--bg-row-active")).toBe("#bb4473");
    expect(read("--bg-bubble-mine")).toBe("#fce1ec");
    expect(read("--text-bubble-mine")).toBe("#3b0d20");
    setThemeMode("dark");
    await new Promise((r) => setTimeout(r, 0));
    expect(read("--bg-row-active")).toBe("#b83f70");
    expect(read("--bg-bubble-mine")).toBe("#3d1729");
    expect(read("--text-bubble-mine")).toBe("#fde8f0");
    setAccentId("emerald");
    setThemeMode("light");
    await new Promise((r) => setTimeout(r, 0));
    expect(read("--bg-row-active")).toBe("#0b7f58");
  });

  it("white reads on every selected row, on an own bubble's text, in both themes", () => {
    const lum = (hex: string) =>
      [1, 3, 5]
        .map((i) => parseInt(hex.slice(i, i + 2), 16) / 255)
        .map((v) => (v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4))
        .reduce((sum, v, i) => sum + v * [0.2126, 0.7152, 0.0722][i], 0);
    const ratio = (a: string, b: string) => {
      const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x);
      return (hi + 0.05) / (lo + 0.05);
    };
    for (const p of ACCENT_PRESETS) {
      expect(ratio("#ffffff", p.row[0]), `${p.id} row, light`).toBeGreaterThanOrEqual(4.5);
      expect(ratio("#ffffff", p.row[1]), `${p.id} row, dark`).toBeGreaterThanOrEqual(4.5);
      expect(ratio(p.mine[0], p.mine[1]), `${p.id} own bubble, light`).toBeGreaterThanOrEqual(7);
      expect(ratio(p.mine[2], p.mine[3]), `${p.id} own bubble, dark`).toBeGreaterThanOrEqual(7);
    }
  });
});
