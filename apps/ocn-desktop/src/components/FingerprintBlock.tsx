import { Show, createEffect, createSignal, on, onCleanup } from "solid-js";
import { cmd, errorCode, errorMessage } from "../bindings";
import { shortHex } from "../mapping";
import { t } from "../i18n";

const LINK_BTN = "cursor-pointer text-[11.5px] font-medium text-[var(--accent)] hover:underline";

/**
 * The session security fingerprint of one conversation (desktop UI
 * round, 2026-11-27): what two people compare over another channel. It
 * is read when the block mounts or the conversation changes, never for
 * a pending invite (there is nothing to compare before the peer joins),
 * and a service that cannot read it gets one friendly line — the raw
 * error goes to the console only.
 */
export default function FingerprintBlock(props: { groupId: string; pending: boolean }) {
  const [fingerprint, setFingerprint] = createSignal<string | null>(null);
  const [expanded, setExpanded] = createSignal(false);
  const [copied, setCopied] = createSignal(false);

  // An effect is a computation root, so the cleanup below runs when the
  // effect re-runs or is disposed: that is what makes `stale` work.
  createEffect(
    on(
      () => [props.groupId, props.pending] as const,
      ([groupId, pending]) => {
        setExpanded(false);
        setCopied(false);
        if (pending) {
          setFingerprint(null);
          return;
        }
        let stale = false;
        setFingerprint(null);
        cmd
          .sessionFingerprint(groupId)
          .then((fp) => {
            if (!stale) setFingerprint(fp);
          })
          .catch((e) => {
            // Two-tier copy: the user gets one line, the console gets the code.
            console.warn(`session fingerprint unavailable: code=${errorCode(e)} message=${errorMessage(e)}`);
          });
        onCleanup(() => {
          stale = true;
        });
      },
    ),
  );

  const copy = async () => {
    const fp = fingerprint();
    if (!fp || !navigator.clipboard) return;
    try {
      await navigator.clipboard.writeText(fp);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 2000);
    } catch {
      // A refused write is not a copy.
    }
  };

  return (
    <div data-testid="fingerprint-block" class="flex flex-col gap-2">
      <div class="flex items-center justify-between">
        <span class="text-[12px] font-medium text-[var(--text-secondary)]">
          {t("drawer.fingerprintLabel")}
        </span>
        <Show when={fingerprint()}>
          <button type="button" data-testid="copy-fingerprint" onClick={() => void copy()} class={LINK_BTN}>
            {copied() ? t("drawer.copied") : t("drawer.copy")}
          </button>
        </Show>
      </div>
      <Show when={props.pending}>
        <div data-testid="fingerprint-pending" class="text-[12px] text-[var(--text-secondary)]">
          {t("drawer.fingerprintPending")}
        </div>
      </Show>
      <Show when={!props.pending && !fingerprint()}>
        <div data-testid="fingerprint-unavailable" class="text-[12px] text-[var(--text-secondary)]">
          {t("drawer.fingerprintUnavailable")}
        </div>
      </Show>
      <Show when={fingerprint()}>
        <div class="break-all rounded-lg border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 font-mono text-[11px] leading-relaxed text-[var(--text-secondary)]">
          <span data-testid="fingerprint-short">{shortHex(fingerprint()!)}</span>
          <Show when={expanded()}>
            <div data-testid="fingerprint-full" class="mt-1.5 text-[var(--text-primary)]">
              {fingerprint()}
            </div>
          </Show>
        </div>
        <button
          type="button"
          data-testid="fingerprint-toggle"
          onClick={() => setExpanded(!expanded())}
          class={`${LINK_BTN} self-start`}
        >
          {expanded() ? t("drawer.fingerprintCollapse") : t("drawer.fingerprintExpand")}
        </button>
      </Show>
      <p class="text-[11.5px] leading-relaxed text-[var(--text-muted)]">{t("drawer.fingerprintHint")}</p>
    </div>
  );
}
