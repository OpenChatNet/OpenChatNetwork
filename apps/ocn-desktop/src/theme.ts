import { createEffect, createSignal } from "solid-js";

export type ThemeMode = "dark" | "light";

export interface AccentPreset {
  id: string;
  hex: string;
  soft: string;
  text: string;
  /** The selected conversation row (V1.3.1 §2.2): light, then dark. White text reads on both. */
  row: [string, string];
  /** Own bubble: background, text, background, text — the light pair, then the dark pair. */
  mine: [string, string, string, string];
}

/** The first one is the default; the settings page lists them in this order. */
export const ACCENT_PRESETS: AccentPreset[] = [
  { id: "emerald", hex: "#10b981", soft: "rgba(16, 185, 129, 0.15)", text: "#041310", row: ["#0b7f58", "#0c7f58"], mine: ["#d8f5e5", "#082f22", "#13382c", "#e6faf0"] },
  { id: "sage", hex: "#78a086", soft: "rgba(120, 160, 134, 0.18)", text: "#0b2418", row: ["#537760", "#4e735c"], mine: ["#e1ece4", "#13261b", "#1e3226", "#e8f2eb"] },
  { id: "pink", hex: "#e8679c", soft: "rgba(232, 103, 156, 0.16)", text: "#ffffff", row: ["#bb4473", "#b83f70"], mine: ["#fce1ec", "#3b0d20", "#3d1729", "#fde8f0"] },
  { id: "blue", hex: "#3b82f6", soft: "rgba(59, 130, 246, 0.15)", text: "#ffffff", row: ["#2563eb", "#1d4ed8"], mine: ["#dceafe", "#0f2454", "#172a4f", "#e5f0ff"] },
  { id: "amber", hex: "#f59e0b", soft: "rgba(245, 158, 11, 0.16)", text: "#181004", row: ["#a75c05", "#b45309"], mine: ["#fef0c7", "#3d2105", "#3b260b", "#fef3d6"] },
  { id: "purple", hex: "#a855f7", soft: "rgba(168, 85, 247, 0.16)", text: "#ffffff", row: ["#7c3aed", "#6d28d9"], mine: ["#ede3ff", "#28104f", "#2a194a", "#f1ebff"] },
];

/** Light unless the user chose dark: it is what a fresh install opens on. */
function loadTheme(): ThemeMode {
  try {
    return localStorage.getItem("ocn.theme") === "dark" ? "dark" : "light";
  } catch {
    return "light";
  }
}

function loadAccent(): string {
  try {
    const saved = localStorage.getItem("ocn.accent");
    if (saved && ACCENT_PRESETS.some((p) => p.id === saved)) return saved;
  } catch {
    // ignore
  }
  // Also where an accent that is no longer offered (the old light blue) lands.
  return ACCENT_PRESETS[0].id;
}

const [themeMode, setThemeModeSignal] = createSignal<ThemeMode>(loadTheme());
const [accentId, setAccentIdSignal] = createSignal<string>(loadAccent());

export function getThemeMode(): ThemeMode {
  return themeMode();
}

export function setThemeMode(mode: ThemeMode): void {
  setThemeModeSignal(mode);
  try {
    localStorage.setItem("ocn.theme", mode);
  } catch {
    // ignore
  }
}

export function getAccentId(): string {
  return accentId();
}

export function setAccentId(id: string): void {
  if (!ACCENT_PRESETS.some((p) => p.id === id)) return;
  setAccentIdSignal(id);
  try {
    localStorage.setItem("ocn.accent", id);
  } catch {
    // ignore
  }
}

if (typeof document !== "undefined") {
  createEffect(() => {
    const mode = themeMode();
    if (mode === "light") {
      document.documentElement.setAttribute("data-theme", "light");
    } else {
      document.documentElement.removeAttribute("data-theme");
    }
  });
  createEffect(() => {
    const preset = ACCENT_PRESETS.find((p) => p.id === accentId()) ?? ACCENT_PRESETS[0];
    const light = themeMode() === "light";
    const style = document.documentElement.style;
    style.setProperty("--accent", preset.hex);
    style.setProperty("--accent-soft", preset.soft);
    style.setProperty("--accent-text", preset.text);
    // The row and the own bubble follow the accent and the theme (V1.3.1 §2.2).
    style.setProperty("--bg-row-active", preset.row[light ? 0 : 1]);
    style.setProperty("--bg-bubble-mine", preset.mine[light ? 0 : 2]);
    style.setProperty("--text-bubble-mine", preset.mine[light ? 1 : 3]);
  });
}
