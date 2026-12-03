import { createEffect, createSignal } from "solid-js";

export type ThemeMode = "dark" | "light";

export interface AccentPreset {
  id: string;
  hex: string;
  soft: string;
  text: string;
}

/** The first one is the default; the settings page lists them in this order. */
export const ACCENT_PRESETS: AccentPreset[] = [
  { id: "emerald", hex: "#10b981", soft: "rgba(16, 185, 129, 0.15)", text: "#041310" },
  { id: "sage", hex: "#78a086", soft: "rgba(120, 160, 134, 0.18)", text: "#0b2418" },
  { id: "pink", hex: "#e8679c", soft: "rgba(232, 103, 156, 0.16)", text: "#ffffff" },
  { id: "blue", hex: "#3b82f6", soft: "rgba(59, 130, 246, 0.15)", text: "#ffffff" },
  { id: "amber", hex: "#f59e0b", soft: "rgba(245, 158, 11, 0.16)", text: "#181004" },
  { id: "purple", hex: "#a855f7", soft: "rgba(168, 85, 247, 0.16)", text: "#ffffff" },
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
    document.documentElement.style.setProperty("--accent", preset.hex);
    document.documentElement.style.setProperty("--accent-soft", preset.soft);
    document.documentElement.style.setProperty("--accent-text", preset.text);
  });
}
