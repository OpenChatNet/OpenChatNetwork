import { Show, createSignal, onMount } from "solid-js";
import { cmd, errorCode, errorMessage } from "../bindings";
import AppLockSettings from "../components/AppLockSettings";
import MnemonicPanel from "../components/MnemonicPanel";
import { shortHex } from "../mapping";
import { t } from "../i18n";

function suggestedBackupPath(): string {
  const date = new Date().toISOString().slice(0, 10);
  return `~/Documents/ocn-backup-${date}.ocnbk`;
}

const FIELD =
  "w-full rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[12px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]";

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50";

function infoRow(label: string, value: string) {
  return (
    <div class="flex items-center justify-between rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-2.5">
      <span class="text-[12px] text-[var(--text-secondary)]">{label}</span>
      <span class="text-[12.5px] text-[var(--text-primary)]">{value}</span>
    </div>
  );
}

export default function Me(props: { onBackupConfirmed: () => void }) {
  const [userId, setUserId] = createSignal<string | null>(null);
  const [loadError, setLoadError] = createSignal("");
  const [outPath, setOutPath] = createSignal(suggestedBackupPath());
  const [busy, setBusy] = createSignal(false);
  const [exportStatus, setExportStatus] = createSignal("");
  const [exportError, setExportError] = createSignal("");

  onMount(() => {
    void cmd
      .identityInfo()
      .then((info) => setUserId(info.userId))
      .catch((e) => setLoadError(errorMessage(e)));
  });

  const exportBackup = async () => {
    const path = outPath().trim();
    if (path.startsWith("~") && !path.startsWith("~/")) {
      setExportStatus("");
      setExportError(t("me.badPath"));
      return;
    }
    try {
      setBusy(true);
      setExportError("");
      setExportStatus("");
      const bytes = await cmd.exportBackup(path);
      setExportStatus(t("me.exportOk", { bytes }));
    } catch (e) {
      setExportError(
        errorCode(e) === "backup_busy"
          ? t("me.exportBusy")
          : errorMessage(e),
      );
    } finally {
      setBusy(false);
    }
  };

  return (
    <main class="flex flex-1 flex-col gap-6 overflow-y-auto bg-[var(--bg-app)] px-9 py-7">
      <div>
        <h1 class="text-xl font-semibold tracking-tight">{t("me.title")}</h1>
        <p class="mt-1 text-[13px] text-[var(--text-secondary)]">
          {t("me.subtitle")}
        </p>
      </div>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <div class="flex items-center justify-between">
          <span class="text-[14.5px] font-semibold">{t("me.credTitle")}</span>
          <span class="inline-flex items-center rounded-full bg-[var(--accent-soft)] px-2 py-0.5 text-[11px] font-medium text-[var(--accent)]">
            {t("chats.e2eeBadge")}
          </span>
        </div>
        <Show
          when={userId() !== null}
          fallback={
            <div class={`text-[12.5px] ${loadError() ? "text-[var(--danger)]" : "text-[var(--text-secondary)]"}`}>
              {loadError() || t("me.loading")}
            </div>
          }
        >
          <div class="flex flex-col gap-1.5">
            <span class="text-[12px] text-[var(--text-secondary)]">
              {t("me.userIdLabel")}
            </span>
            <div class="rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 text-center font-mono text-[15px] font-semibold tracking-wide text-[var(--text-primary)]">
              {shortHex(userId()!)}
            </div>
            <div class="break-all rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 font-mono text-[11px] leading-relaxed text-[var(--text-secondary)]">
              {userId()}
            </div>
          </div>
        </Show>
        <div class="flex flex-col gap-2">
          {infoRow(t("me.keyStorage"), t("me.keyStorageVal"))}
          {infoRow(t("me.e2ee"), t("me.e2eeVal"))}
        </div>
      </section>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">{t("me.mnemonic")}</span>
        <MnemonicPanel onBackupConfirmed={props.onBackupConfirmed} />
      </section>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">{t("me.backupTitle")}</span>
        <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
          {t("me.backupDesc")}{" "}
          <span class="text-[var(--warning)]">{t("me.backupWarn")}</span>
        </p>
        <input
          type="text"
          value={outPath()}
          onInput={(e) => setOutPath(e.currentTarget.value)}
          class={FIELD}
        />
        <button
          type="button"
          disabled={busy() || outPath().trim() === ""}
          onClick={() => void exportBackup()}
          class={PRIMARY_BTN}
        >
          {busy() ? t("me.exporting") : t("me.exportBtn")}
        </button>
        <Show when={exportStatus()}>
          <div class="text-[12px] text-[var(--success)]">{exportStatus()}</div>
        </Show>
        <Show when={exportError()}>
          <div class="text-[12px] text-[var(--danger)]">{exportError()}</div>
        </Show>
      </section>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">{t("me.lock.title")}</span>
        <AppLockSettings />
      </section>
    </main>
  );
}
