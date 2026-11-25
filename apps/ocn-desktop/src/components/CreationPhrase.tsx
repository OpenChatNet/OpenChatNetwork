import { For, Show, createSignal, onCleanup, onMount } from "solid-js";
import { cmd, onMnemonicConcealed, type AuthAvailability } from "../bindings";
import { authCanPrompt, authUnavailableCopy, guardErrorCopy } from "../guard";
import { t } from "../i18n";

const primaryBtn =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50";
const secondaryBtn =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";

/**
 * The words right after creation (V1.1-A §7.1, §7.2). Showing them is
 * the point of this page, so there is no mask. The pump owns the window
 * protection and the ten-minute fallback and says when it put the
 * phrase away: `words` is then empty, the buttons stay.
 */
export default function CreationPhrase(props: {
  words: string[];
  protectionOn: boolean;
  onConcealed: () => void;
  onDone: () => void;
}) {
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const [status, setStatus] = createSignal("");
  /** §3.4: null until the pump has answered; "unknown" if it never does. */
  const [auth, setAuth] = createSignal<AuthAvailability | null>(null);
  /** The export button waits for the availability; the words never do (§7.2). */
  const authBlocked = () => auth() === null || !authCanPrompt(auth()!);

  onMount(() => {
    const pending = onMnemonicConcealed(() => props.onConcealed());
    void cmd
      .appState()
      .then((app) => setAuth(app.auth))
      .catch(() => setAuth("unknown"));
    onCleanup(() => void pending.then((unlisten) => unlisten()));
  });

  const run = async (op: () => Promise<void>) => {
    try {
      setBusy(true);
      setError("");
      setStatus("");
      await op();
    } catch (e) {
      setError(guardErrorCopy(e));
    } finally {
      setBusy(false);
    }
  };

  /** Both buttons leave the page; the pump turns protection off. */
  const leave = async () => {
    await cmd.leaveCreationPage().catch(() => {});
    props.onDone();
  };

  const exportFile = () =>
    void run(async () => {
      // Save panel first (§6.1): cancelling it calls nothing else.
      const path = await cmd.pickPhraseFile();
      if (path === null) return;
      const saved = await cmd.exportMnemonic(path, t("auth.authReasonExport"));
      setStatus(t("auth.exportPhraseOk", { path: saved }));
    });

  return (
    <div class="flex flex-col gap-3">
      <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
        {t("auth.mnemonicOnceWarn")}
      </p>

      <Show
        when={props.words.length > 0}
        fallback={
          <p class="rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-3.5 text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
            {t("auth.creationConcealed")}
          </p>
        }
      >
        <p class="text-[12px] text-[var(--text-secondary)]">
          {props.protectionOn ? t("auth.protectionOn") : t("auth.protectionOff")}
        </p>
        <div
          data-testid="creation-words"
          class={`grid grid-cols-4 gap-2 rounded-[10px] border bg-[var(--bg-surface)] p-3.5 ${
            props.protectionOn ? "border-[var(--border)]" : "border-[var(--warning)]"
          }`}
        >
          <For each={props.words}>
            {(word, i) => (
              <div class="rounded-md border border-[var(--border)] bg-[var(--bg-panel)] px-2 py-1.5 font-mono text-xs text-[var(--text-primary)]">
                <span class="mr-1 text-[10.5px] text-[var(--text-muted)]">{i() + 1}.</span>
                {word}
              </div>
            )}
          </For>
        </div>
      </Show>

      <div class="flex flex-col gap-2">
        <button
          type="button"
          disabled={busy()}
          onClick={() => void run(async () => {
            await cmd.markBackupWritten();
            await leave();
          })}
          class={primaryBtn}
        >
          {t("auth.writtenBtn")}
        </button>
        <button type="button" disabled={busy()} onClick={() => void run(() => leave())} class={secondaryBtn}>
          {t("auth.laterBtn")}
        </button>
        <button
          type="button"
          disabled={busy() || props.words.length === 0 || authBlocked()}
          onClick={exportFile}
          class={secondaryBtn}
        >
          {t("auth.exportPhraseBtn")}
        </button>
        <p class="text-[11.5px] leading-relaxed text-[var(--text-muted)]">{t("auth.cloudHint")}</p>
      </div>

      <Show when={auth() !== null && !authCanPrompt(auth()!)}>
        <p data-testid="auth-unavailable" class="text-[12px] leading-relaxed text-[var(--warning)]">
          {authUnavailableCopy(auth()!)}
        </p>
      </Show>

      <Show when={status()}>
        <div data-testid="creation-status" class="text-[12px] text-[var(--success)]">
          {status()}
        </div>
      </Show>
      <Show when={error()}>
        <div class="text-[12px] text-[var(--danger)]">{error()}</div>
      </Show>
    </div>
  );
}
