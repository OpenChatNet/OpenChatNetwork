import { Show, createEffect, createSignal } from "solid-js";
import { cmd, type QrMatrixDto } from "../bindings";
import { t } from "../i18n";
import QrCanvas from "./QrCanvas";

export default function MyQrModal(props: { open: boolean; onClose: () => void }) {
  const [qr, setQr] = createSignal<QrMatrixDto | null>(null);
  const [err, setErr] = createSignal("");
  const [copied, setCopied] = createSignal(false);

  createEffect(() => {
    if (!props.open) return;
    setErr("");
    void cmd
      .myQr("short")
      .then(setQr)
      .catch((e) => {
        // Two-tier copy: the raw code and message stay in the console.
        console.warn("identity card failed:", e);
        setErr(t("qrModal.failed"));
      });
  });

  const copyCard = async () => {
    const hex = qr()?.cardHex;
    if (!hex) return;
    // No clipboard, or a refused write: the label stays honest.
    try {
      await navigator.clipboard?.writeText(hex);
    } catch (e) {
      console.warn("copy identity card failed:", e);
      return;
    }
    if (!navigator.clipboard) return;
    setCopied(true);
    window.setTimeout(() => setCopied(false), 2400);
  };

  return (
    <Show when={props.open}>
      <div
        class="fixed inset-0 z-[100] flex items-center justify-center bg-black/60 backdrop-blur-sm"
        onClick={(e) => {
          if (e.target === e.currentTarget) props.onClose();
        }}
      >
        <div class="w-[420px] max-w-[92vw] rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-panel)] p-6 shadow-2xl">
          <div class="mb-3 flex items-center justify-between">
            <h3 class="text-base font-semibold text-[var(--text-primary)]">{t("qrModal.title")}</h3>
            <button
              type="button"
              aria-label={t("settings.close")}
              onClick={() => props.onClose()}
              class="flex h-7 w-7 cursor-pointer items-center justify-center rounded-lg text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
            >
              ✕
            </button>
          </div>
          <p class="mb-4 text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
            {t("qrModal.desc")}
          </p>
          <Show when={err()}>
            <div class="mb-3 text-[12px] text-[var(--danger)]">{err()}</div>
          </Show>
          <Show
            when={qr()}
            fallback={
              <div class="py-8 text-center text-[12.5px] text-[var(--text-muted)]">
                {t("contacts.generating")}
              </div>
            }
          >
            {(q) => (
              <div class="flex flex-col gap-3.5">
                <div class="mx-auto flex h-[184px] w-[184px] items-center justify-center rounded-xl bg-white p-3">
                  <QrCanvas qr={q()} />
                </div>
                <div class="max-h-[72px] overflow-y-auto break-all rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 font-mono text-[10.5px] leading-relaxed text-[var(--text-secondary)]">
                  {q().cardHex}
                </div>
                <button
                  type="button"
                  onClick={() => void copyCard()}
                  class="cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)]"
                >
                  {copied() ? t("contacts.copiedCard") : t("contacts.copyCard")}
                </button>
              </div>
            )}
          </Show>
        </div>
      </div>
    </Show>
  );
}
