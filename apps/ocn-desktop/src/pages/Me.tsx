import { Show, createSignal, onMount } from "solid-js";
import { cmd, errorCode, errorMessage } from "../bindings";
import { shortHex } from "../mapping";

// Identity management & backup page. Device info is read-only static
// copy (keys live in the OS keychain; nothing editable here). Backup
// export takes a user-editable path pre-filled client-side —
// IdentityDto carries no suggested-path field, so we compute
// ~/Documents/ocn-backup-<date>.ocnbk locally (noted in the task
// report). No native save dialog: zero extra plugins.

/** ~/Documents/ocn-backup-YYYY-MM-DD.ocnbk, computed client-side. */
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

export default function Me() {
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
    // `~/...` is expanded Rust-side (expand_home); other `~` forms
    // (`~name`, bare `~`) pass through literally and would fail.
    const path = outPath().trim();
    if (path.startsWith("~") && !path.startsWith("~/")) {
      setExportStatus("");
      setExportError("路径无法解析：请输入绝对路径（以 / 开头）");
      return;
    }
    try {
      setBusy(true);
      setExportError("");
      setExportStatus("");
      const bytes = await cmd.exportBackup(path);
      setExportStatus(`已导出 OCNBK001 备份 (${bytes} 字节)`);
    } catch (e) {
      // backup_busy: another export is in flight — retry copy, no
      // scary error text.
      setExportError(
        errorCode(e) === "backup_busy"
          ? "已有备份任务正在进行，请稍后重试"
          : errorMessage(e),
      );
    } finally {
      setBusy(false);
    }
  };

  return (
    <main class="flex flex-1 flex-col gap-6 overflow-y-auto bg-[var(--bg-app)] px-9 py-7">
      <div>
        <h1 class="text-xl font-semibold tracking-tight">身份管理与备份</h1>
        <p class="mt-1 text-[13px] text-[var(--text-secondary)]">
          基于三级身份体系的本地身份凭证，密钥仅存本机钥匙串。
        </p>
      </div>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <div class="flex items-center justify-between">
          <span class="text-[14.5px] font-semibold">当前身份凭证</span>
          <span class="inline-flex items-center rounded-full bg-[var(--accent-soft)] px-2 py-0.5 text-[11px] font-medium text-[var(--accent)]">
            Ed25519
          </span>
        </div>
        <Show
          when={userId() !== null}
          fallback={
            <div class="text-[12.5px] text-[var(--danger)]">
              {loadError() || "正在读取身份信息..."}
            </div>
          }
        >
          <div class="flex flex-col gap-1.5">
            <span class="text-[12px] text-[var(--text-secondary)]">
              UserID (32-byte hex)
            </span>
            <div class="rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 text-center font-mono text-[15px] font-semibold tracking-wide text-[var(--text-primary)]">
              {shortHex(userId()!)}
            </div>
            <div class="break-all rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 font-mono text-[11px] leading-relaxed text-[var(--text-secondary)]">
              {userId()}
            </div>
          </div>
        </Show>
        {/* Read-only device info (no editable fields on this page). */}
        <div class="flex flex-col gap-2">
          {infoRow("设备密钥存储", "本机钥匙串 (Keychain)")}
          {infoRow("端到端加密", "MLS (Ed25519 身份根密钥)")}
          {infoRow("助记词", "仅创建时一次性展示")}
        </div>
      </section>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">OCNBK001 加密备份</span>
        <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
          导出包含 RootPk、MLS 状态与联系人列表的加密归档文件 (格式：OCNBK001)。
          可在下方修改导出路径。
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
          {busy() ? "导出中..." : "导出 OCNBK001"}
        </button>
        <Show when={exportStatus()}>
          <div class="text-[12px] text-[var(--success)]">{exportStatus()}</div>
        </Show>
        <Show when={exportError()}>
          <div class="text-[12px] text-[var(--danger)]">{exportError()}</div>
        </Show>
      </section>
    </main>
  );
}
