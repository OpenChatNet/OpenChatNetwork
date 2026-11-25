import { For, Show, createEffect, createSignal, onCleanup, onMount } from "solid-js";
import { cmd, onMnemonicConcealed, type AuthAvailability } from "../bindings";
import {
  REVEAL_SECONDS,
  authCanPrompt,
  authUnavailableCopy,
  concealNoteKey,
  guardErrorCopy,
  remainingSeconds,
} from "../guard";
import { t } from "../i18n";

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50";
const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";
const CELL =
  "rounded-md border border-[var(--border)] bg-[var(--bg-panel)] px-2 py-1.5 font-mono text-xs text-[var(--text-primary)]";

/** Twenty-four masked cells before anything was revealed (§5.3). */
const EMPTY_CELLS = Array.from({ length: 24 }, () => "");

/**
 * The recovery phrase on the "me" page (V1.1-A §5). The pump owns the
 * reveal: it authenticates, reads the keychain, turns window protection
 * on, and starts the 60 seconds. This component holds one copy to draw
 * and drops it the moment the pump says so, or when the page is left.
 */
export default function MnemonicPanel(props: { onBackupConfirmed: () => void }) {
  const [auth, setAuth] = createSignal<AuthAvailability | null>(null);
  // The only place in the UI that ever holds the words (§5.3).
  const [words, setWords] = createSignal<string[]>([]);
  const [masked, setMasked] = createSignal(true);
  const [deadline, setDeadline] = createSignal<number | null>(null);
  const [now, setNow] = createSignal(Date.now());
  const [note, setNote] = createSignal("");
  const [status, setStatus] = createSignal("");
  const [error, setError] = createSignal("");
  const [busy, setBusy] = createSignal(false);

  const revealed = () => words().length > 0;
  const cells = () => (revealed() ? words() : EMPTY_CELLS);
  const secondsLeft = () =>
    deadline() === null ? 0 : remainingSeconds(deadline()!, now());

  /** Drop the words on screen. The pump drops its own copy. */
  const putAway = (copy: string) => {
    setWords([]);
    setMasked(true);
    setDeadline(null);
    setNote(copy);
  };

  onMount(() => {
    void cmd
      .appState()
      .then((app) => setAuth(app.auth))
      .catch(() => setAuth("unknown"));
    const concealed = onMnemonicConcealed((c) => putAway(t(concealNoteKey(c.cause))));
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    onCleanup(() => {
      window.clearInterval(timer);
      // §5.3: leaving the page is "Hide". Refused while locked, and it
      // may throw before a promise even exists (no Tauri shell), hence
      // the swallowed rejection on both paths.
      if (revealed()) {
        try {
          void cmd.hideMnemonic().catch(() => {});
        } catch {
          // Nothing to tell: the shell is gone (or the pump refuses).
        }
      }
      void concealed.then((unlisten) => unlisten());
    });
  });

  // The pump's event is the authority and its clock started before ours;
  // this backstop only matters if that event were lost.
  createEffect(() => {
    if (deadline() !== null && remainingSeconds(deadline()!, now()) === 0) {
      putAway(t("me.concealed.deadline"));
    }
  });

  const run = async (op: () => Promise<void>) => {
    try {
      setBusy(true);
      setError("");
      setStatus("");
      await op();
    } catch (e) {
      setError(guardErrorCopy(e, auth() ?? undefined));
    } finally {
      setBusy(false);
    }
  };

  const reveal = () =>
    void run(async () => {
      setNote("");
      const dto = await cmd.revealMnemonic(t("me.authReasonReveal"));
      // Masked until "Show": someone may be looking at the screen.
      setMasked(true);
      setWords(dto.phrase.split(" "));
      setNow(Date.now());
      setDeadline(Date.now() + REVEAL_SECONDS * 1000);
    });

  const hide = () =>
    void run(async () => {
      await cmd.hideMnemonic();
      putAway(t("me.concealed.user"));
    });

  const exportFile = () =>
    void run(async () => {
      // Save panel first (§6.1): cancelling it calls nothing else.
      const path = await cmd.pickPhraseFile();
      if (path === null) return;
      const saved = await cmd.exportMnemonic(path, t("auth.authReasonExport"));
      setStatus(t("auth.exportPhraseOk", { path: saved }));
      // §6.4: the file exists, so the phrase counts as backed up.
      props.onBackupConfirmed();
    });

  const authBlocked = () => auth() !== null && !authCanPrompt(auth()!);

  return (
    <div data-testid="mnemonic-panel" class="flex flex-col gap-2.5">
      <p class="text-[12px] leading-relaxed text-[var(--text-secondary)]">{t("me.mnemonicVal")}</p>

      <div class="grid grid-cols-4 gap-1.5 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-3">
        <For each={cells()}>
          {(word, i) => (
            <div data-testid="phrase-cell" class={CELL}>
              <span class="mr-1 text-[10.5px] text-[var(--text-muted)]">{i() + 1}.</span>
              {masked() || word === "" ? "••••••" : word}
            </div>
          )}
        </For>
      </div>

      <div class="flex flex-wrap items-center gap-2">
        <button
          type="button"
          data-testid="reveal-phrase"
          disabled={busy() || revealed() || authBlocked()}
          onClick={reveal}
          class={PRIMARY_BTN}
        >
          {t("me.revealBtn")}
        </button>
        <Show
          when={!masked()}
          fallback={
            <Show when={revealed()}>
              <button type="button" disabled={busy()} onClick={() => setMasked(false)} class={QUIET_BTN}>
                {t("me.showWords")}
              </button>
            </Show>
          }
        >
          <button type="button" disabled={busy()} onClick={hide} class={QUIET_BTN}>
            {t("me.hideBtn")}
          </button>
        </Show>
        <Show when={revealed()}>
          <span data-testid="seconds-left" class="text-[11.5px] text-[var(--text-muted)]">
            {t("me.secondsLeft", { seconds: secondsLeft() })}
          </span>
        </Show>
        <button type="button" disabled={busy()} onClick={exportFile} class={QUIET_BTN}>
          {t("me.exportPhraseBtn")}
        </button>
      </div>

      <Show when={authBlocked()}>
        <p data-testid="auth-unavailable" class="text-[12px] leading-relaxed text-[var(--warning)]">
          {authUnavailableCopy(auth()!)}
        </p>
      </Show>
      <Show when={note()}>
        <div class="text-[12px] text-[var(--text-secondary)]">{note()}</div>
      </Show>
      <Show when={status()}>
        <div data-testid="phrase-status" class="break-all text-[12px] text-[var(--success)]">
          {status()}
        </div>
      </Show>
      <Show when={error()}>
        <div class="text-[12px] text-[var(--danger)]">{error()}</div>
      </Show>
    </div>
  );
}
