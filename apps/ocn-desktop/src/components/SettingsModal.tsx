import { For, Show } from "solid-js";
import { getLocalePref, setLocalePref, t, type LocalePref } from "../i18n";
import { ACCENT_PRESETS, getAccentId, getThemeMode, setAccentId, setThemeMode, type ThemeMode } from "../theme";

export default function SettingsModal(props: { open: boolean; onClose: () => void }) {
  const segBtn = (active: boolean) =>
    `flex-1 cursor-pointer rounded-lg px-3 py-2 text-[12.5px] font-medium transition ${
      active
        ? "bg-[var(--accent-soft)] text-[var(--accent)]"
        : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
    }`;

  return (
    <Show when={props.open}>
      <div
        class="fixed inset-0 z-[100] flex items-center justify-center bg-black/60 backdrop-blur-sm"
        onClick={(e) => {
          if (e.target === e.currentTarget) props.onClose();
        }}
      >
        <div class="w-[400px] max-w-[92vw] rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-panel)] p-6 shadow-2xl">
          <div class="mb-5 flex items-center justify-between">
            <h3 class="text-base font-semibold text-[var(--text-primary)]">{t("settings.title")}</h3>
            <button
              type="button"
              aria-label={t("settings.close")}
              onClick={() => props.onClose()}
              class="flex h-7 w-7 cursor-pointer items-center justify-center rounded-lg text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
            >
              ✕
            </button>
          </div>

          <div class="flex flex-col gap-5">
            {/* Language */}
            <div class="flex flex-col gap-2">
              <span class="text-[12.5px] font-medium text-[var(--text-secondary)]">
                {t("settings.language")}
              </span>
              <div class="flex gap-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-1">
                {(
                  [
                    ["auto", "settings.langAuto"],
                    ["zh-CN", "settings.langZh"],
                    ["en", "settings.langEn"],
                  ] as [LocalePref, string][]
                ).map(([pref, labelKey]) => (
                  <button
                    type="button"
                    class={segBtn(getLocalePref() === pref)}
                    onClick={() => setLocalePref(pref)}
                  >
                    {t(labelKey)}
                  </button>
                ))}
              </div>
            </div>

            {/* Theme */}
            <div class="flex flex-col gap-2">
              <span class="text-[12.5px] font-medium text-[var(--text-secondary)]">
                {t("settings.theme")}
              </span>
              <div class="flex gap-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-1">
                {(
                  [
                    ["dark", "settings.themeDark"],
                    ["light", "settings.themeLight"],
                  ] as [ThemeMode, string][]
                ).map(([mode, labelKey]) => (
                  <button
                    type="button"
                    class={segBtn(getThemeMode() === mode)}
                    onClick={() => setThemeMode(mode)}
                  >
                    {t(labelKey)}
                  </button>
                ))}
              </div>
            </div>

            {/* Accent Color */}
            <div class="flex flex-col gap-2">
              <span class="text-[12.5px] font-medium text-[var(--text-secondary)]">
                {t("settings.accent")}
              </span>
              <div class="flex items-center gap-3">
                <For each={ACCENT_PRESETS}>
                  {(preset) => (
                    <button
                      type="button"
                      aria-label={preset.id}
                      onClick={() => setAccentId(preset.id)}
                      class={`h-7 w-7 cursor-pointer rounded-full transition ${
                        getAccentId() === preset.id
                          ? "scale-110 ring-2 ring-[var(--text-primary)] ring-offset-2 ring-offset-[var(--bg-panel)]"
                          : "opacity-80 hover:opacity-100"
                      }`}
                      style={{ background: preset.hex }}
                    />
                  )}
                </For>
              </div>
            </div>
          </div>

          <div class="mt-6 flex justify-end">
            <button
              type="button"
              onClick={() => props.onClose()}
              class="cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[13px] font-semibold text-[var(--accent-text)]"
            >
              {t("settings.close")}
            </button>
          </div>
        </div>
      </div>
    </Show>
  );
}
