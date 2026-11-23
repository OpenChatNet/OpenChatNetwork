import { createEffect, createSignal } from "solid-js";

export type ThemeMode = "dark" | "light";

export interface AccentPreset {
  id: string;
  hex: string;
  soft: string;
  text: string;
}

export const ACCENT_PRESETS: AccentPreset[] = [
  { id: "cyan", hex: "#00e5ff", soft: "rgba(0, 229, 255, 0.14)", text: "#041318" },
  { id: "blue", hex: "#3b82f6", soft: "rgba(59, 130, 246, 0.15)", text: "#ffffff" },
  { id: "emerald", hex: "#10b981", soft: "rgba(16, 185, 129, 0.15)", text: "#041310" },
  { id: "amber", hex: "#f59e0b", soft: "rgba(245, 158, 11, 0.16)", text: "#181004" },
  { id: "purple", hex: "#a855f7", soft: "rgba(168, 85, 247, 0.16)", text: "#ffffff" },
];

function loadTheme(): ThemeMode {
  try {
    return localStorage.getItem("ocn.theme") === "light" ? "light" : "dark";
  } catch {
    return "dark";
  }
}

function loadAccent(): string {
  try {
    const saved = localStorage.getItem("ocn.accent");
    if (saved && ACCENT_PRESETS.some((p) => p.id === saved)) return saved;
  } catch {
    // ignore
  }
  return "cyan";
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
