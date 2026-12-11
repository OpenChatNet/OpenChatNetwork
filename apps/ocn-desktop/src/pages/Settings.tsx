import { createSignal, For, onMount, Show } from "solid-js";
import { cmd, type ChatStorageDto, type ConversationDto, type UpdateDto } from "../bindings";
import { storageSummary } from "../history";
import { getLocalePref, setLocalePref, t, type LocalePref } from "../i18n";
import { ACCENT_PRESETS, getAccentId, getThemeMode, setAccentId, setThemeMode, type ThemeMode } from "../theme";
import HistoryManager from "../components/HistoryManager";
import { historyFailed } from "../components/HistoryActions";
import UpdateBar from "../components/UpdateBar";

const SEGMENT = "flex gap-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-1";
const FIELD_LABEL = "text-[12px] font-medium text-[var(--text-secondary)]";
const SECTION_TITLE = "text-[13px] font-semibold text-[var(--text-primary)]";

/**
 * The fifth page (spec 2026-11-28 §3.6): appearance, language, chat
 * history. The first two sections came over from the old settings modal
 * as they were.
 */
export default function Settings(props: {
  conversations: ConversationDto[];
  onConversationsChanged: () => void;
  /** The manager's delete took conversations off the chats list: the shell closes and unmutes them. */
  onConversationsRemoved?: (groupIds: string[]) => void;
  /** Secure auto-update V1 §6.2: the About row mirrors the shell's updater and runs its commands. */
  update?: UpdateDto;
  updateBusy?: boolean;
  onCheckUpdate?: () => void;
  onDownloadUpdate?: () => void;
  onInstallUpdate?: () => void;
}) {
  const [storage, setStorage] = createSignal<ChatStorageDto | null>(null);
  const [managerOpen, setManagerOpen] = createSignal(false);
  const [version, setVersion] = createSignal<string | null>(null);
  // Nothing to say before the shell answered: the About row keeps its own idle state then.
  const IDLE: UpdateDto = { status: "idle" };

  const segBtn = (active: boolean) =>
    `flex-1 cursor-pointer rounded-lg px-3 py-2 text-[12.5px] font-medium transition ${
      active
        ? "bg-[var(--accent-soft)] text-[var(--accent)]"
        : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
    }`;

  /** Spec §3.4: the database size is read when the page shows and again whenever the manager closes. */
  const readStorage = () => {
    cmd
      .chatStorage()
      .then(setStorage)
      .catch((err: unknown) => historyFailed("chat_storage", err));
  };
  onMount(readStorage);
  onMount(() => {
    cmd
      .appVersion()
      .then(setVersion)
      .catch(() => {});
  });

  return (
    <div class="flex h-full min-w-0 flex-1 flex-col overflow-y-auto bg-[var(--bg-app)]">
      <div class="mx-auto flex w-full max-w-[560px] flex-col gap-7 p-8">
        <h2 class="text-lg font-semibold text-[var(--text-primary)]">{t("settings.title")}</h2>

        <section data-testid="settings-appearance" class="flex flex-col gap-4">
          <h3 class={SECTION_TITLE}>{t("settings.section.appearance")}</h3>
          <div class="flex flex-col gap-2">
            <span class={FIELD_LABEL}>{t("settings.theme")}</span>
            <div class={SEGMENT}>
              {(
                [
                  ["dark", "settings.themeDark"],
                  ["light", "settings.themeLight"],
                ] as [ThemeMode, string][]
              ).map(([mode, labelKey]) => (
                <button type="button" class={segBtn(getThemeMode() === mode)} onClick={() => setThemeMode(mode)}>
                  {t(labelKey)}
                </button>
              ))}
            </div>
          </div>
          <div class="flex flex-col gap-2">
            <span class={FIELD_LABEL}>{t("settings.accent")}</span>
            <div class="flex items-center gap-3">
              <For each={ACCENT_PRESETS}>
                {(preset) => (
                  <button
                    type="button"
                    aria-label={preset.id}
                    onClick={() => setAccentId(preset.id)}
                    class={`h-7 w-7 cursor-pointer rounded-full transition ${
                      getAccentId() === preset.id
                        ? "scale-110 ring-2 ring-[var(--text-primary)] ring-offset-2 ring-offset-[var(--bg-app)]"
                        : "opacity-80 hover:opacity-100"
                    }`}
                    style={{ background: preset.hex }}
                  />
                )}
              </For>
            </div>
          </div>
        </section>

        <section data-testid="settings-language" class="flex flex-col gap-2">
          <h3 class={SECTION_TITLE}>{t("settings.section.language")}</h3>
          <div class={SEGMENT}>
            {(
              [
                ["auto", "settings.langAuto"],
                ["zh-CN", "settings.langZh"],
                ["en", "settings.langEn"],
              ] as [LocalePref, string][]
            ).map(([pref, labelKey]) => (
              <button type="button" class={segBtn(getLocalePref() === pref)} onClick={() => setLocalePref(pref)}>
                {t(labelKey)}
              </button>
            ))}
          </div>
        </section>

        <section data-testid="settings-history" class="flex flex-col gap-2">
          <h3 class={SECTION_TITLE}>{t("settings.section.history")}</h3>
          <div class="flex items-center justify-between gap-4 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-4 py-3">
            <div class="flex min-w-0 flex-col gap-0.5">
              <span data-testid="settings-history-summary" class="text-[13px] text-[var(--text-primary)]">
                {storage() ? storageSummary(storage()!) : ""}
              </span>
              <span class="text-[12px] text-[var(--text-secondary)]">{t("settings.history.hint")}</span>
            </div>
            <button
              type="button"
              data-testid="settings-manage"
              onClick={() => setManagerOpen(true)}
              class="flex-shrink-0 cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)]"
            >
              {t("settings.history.manage")}
            </button>
          </div>
        </section>

        <section data-testid="settings-about" class="flex flex-col gap-2">
          <h3 class={SECTION_TITLE}>{t("settings.about.title")}</h3>
          <div class="flex flex-col gap-3 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-4 py-3">
            <span data-testid="settings-about-version" class="text-[13px] text-[var(--text-primary)]">
              {t("settings.about.version", { version: version() ?? "" })}
            </span>
            <UpdateBar
              variant="about"
              state={props.update ?? IDLE}
              busy={props.updateBusy ?? false}
              onCheck={() => props.onCheckUpdate?.()}
              onDownload={() => props.onDownloadUpdate?.()}
              onInstall={() => props.onInstallUpdate?.()}
            />
          </div>
        </section>
      </div>

      <Show when={managerOpen()}>
        <HistoryManager
          conversations={props.conversations}
          onClose={() => {
            setManagerOpen(false);
            readStorage();
          }}
          onChanged={props.onConversationsChanged}
          onRemoved={props.onConversationsRemoved}
        />
      </Show>
    </div>
  );
}
