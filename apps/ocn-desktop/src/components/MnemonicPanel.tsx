import { For, Show, createEffect, createSignal, onCleanup, onMount } from "solid-js";
import { cmd, onMnemonicConcealed, type AuthAvailability } from "../bindings";
import {
  REVEAL_SECONDS,
  authCanPrompt,
  authUnavailableCopy,
  concealNoteKey,
  guardErrorCopy,
  pickSpotCheckPositions,
  remainingSeconds,
} from "../guard";
import { t } from "../i18n";
import Modal from "./Modal";

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50";
const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";
const SMALL_BTN =
  "cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-1.5 text-[12px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";
const FIELD =
  "w-full rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[13px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]";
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
  // §5: null until the identity has been read.
  const [confirmed, setConfirmed] = createSignal<boolean | null>(null);
  const [spotOpen, setSpotOpen] = createSignal(false);
  const [spot, setSpot] = createSignal<[number, number]>([1, 2]);
  // What the user typed may be real words of the phrase: dropped on close.
  const [wordA, setWordA] = createSignal("");
  const [wordB, setWordB] = createSignal("");
  const [spotBusy, setSpotBusy] = createSignal(false);
  const [spotError, setSpotError] = createSignal("");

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
    void Promise.all([cmd.appState(), cmd.identityInfo()])
      .then(([app, identity]) => {
        setAuth(app.auth);
        setConfirmed(identity.backupConfirmed);
      })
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
      // Platforms without window protection (the Windows beta) report it;
      // the user should know screenshots are not blocked here.
      setNote(dto.protected ? "" : t("auth.protectionUnsupported"));
      // Masked until "Show": someone may be looking at the screen.
      setMasked(true);
      // Any whitespace separates words: a stray one must not become a
      // 25th, empty cell that stays masked.
      setWords(dto.phrase.trim().split(/\s+/));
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
      setConfirmed(true);
      props.onBackupConfirmed();
    });

  const openSpot = () => {
    setSpot(pickSpotCheckPositions());
    setWordA("");
    setWordB("");
    setSpotError("");
    setSpotOpen(true);
  };

  const closeSpot = () => {
    setSpotOpen(false);
    setWordA("");
    setWordB("");
    setSpotError("");
  };

  /**
   * §7.4. The first attempt goes to the pump without a prompt; it asks
   * for authentication itself after three failures. One answer either
   * way: confirmed, or "the two words did not match".
   */
  const submitSpot = () =>
    void (async () => {
      try {
        setSpotBusy(true);
        setSpotError("");
        await cmd.confirmBackup(
          spot()[0],
          spot()[1],
          wordA().trim(),
          wordB().trim(),
          t("me.spot.authReason"),
        );
        closeSpot();
        setConfirmed(true);
        setStatus(t("me.spot.ok"));
        props.onBackupConfirmed();
      } catch (e) {
        setSpotError(guardErrorCopy(e, auth() ?? undefined));
      } finally {
        setSpotBusy(false);
      }
    })();

  /**
   * §3.4/§5.4: the phrase actions stay disabled until the availability is
   * known, and while it names a device that cannot prompt.
   */
  const authBlocked = () => auth() === null || !authCanPrompt(auth()!);
  /** The reason line only speaks once the availability is known. */
  const authReason = () => auth() !== null && !authCanPrompt(auth()!);

  return (
    <div data-testid="mnemonic-panel" class="flex flex-col gap-2.5">
      {/* One row while the words are away: the state, the actions, and (while unconfirmed) how to confirm. The grid exists only while revealed, so no masked cells take the page. */}
      <div class="flex flex-wrap items-center gap-2.5">
        <span
          data-testid="backup-state"
          class={`text-[11.5px] font-medium ${
            confirmed() === false ? "text-[var(--warning)]" : "text-[var(--text-secondary)]"
          }`}
        >
          {confirmed() === true
            ? t("me.backupState.confirmed")
            : confirmed() === false
              ? t("me.backupState.unconfirmed")
              : ""}
        </span>
        <Show when={confirmed() === false}>
          <button
            type="button"
            data-testid="confirm-backup"
            disabled={busy()}
            onClick={openSpot}
            class={SMALL_BTN}
          >
            {t("me.confirmBtn")}
          </button>
        </Show>
        <span class="ml-auto flex items-center gap-2">
          <button
            type="button"
            data-testid="reveal-phrase"
            disabled={busy() || revealed() || authBlocked()}
            onClick={reveal}
            class={revealed() ? QUIET_BTN : PRIMARY_BTN}
          >
            {t("me.revealBtn")}
          </button>
          <button
            type="button"
            disabled={busy() || authBlocked()}
            onClick={exportFile}
            class={QUIET_BTN}
          >
            {t("me.exportPhraseBtn")}
          </button>
        </span>
      </div>
      <Show when={confirmed() === false && !revealed()}>
        <p class="text-[12px] leading-relaxed text-[var(--text-secondary)]">{t("me.backupState.hint")}</p>
      </Show>

      <Show when={revealed()}>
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
          <Show
            when={!masked()}
            fallback={
              <button type="button" disabled={busy()} onClick={() => setMasked(false)} class={QUIET_BTN}>
                {t("me.showWords")}
              </button>
            }
          >
            <button type="button" disabled={busy()} onClick={hide} class={QUIET_BTN}>
              {t("me.hideBtn")}
            </button>
          </Show>
          <span data-testid="seconds-left" class="text-[11.5px] text-[var(--text-muted)]">
            {t("me.secondsLeft", { seconds: secondsLeft() })}
          </span>
        </div>
      </Show>
      <p class="text-[11.5px] leading-relaxed text-[var(--text-muted)]">{t("me.mnemonicVal")}</p>
      {/* §6.2: the same export hygiene as the creation page. */}
      <p class="text-[11.5px] leading-relaxed text-[var(--text-muted)]">{t("auth.cloudHint")}</p>

      <Show when={authReason()}>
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
      <Show when={spotOpen()}>
        <Modal title={t("me.spot.title")}>
          <div class="flex flex-col gap-3">
            <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
              {t("me.spot.desc", { a: spot()[0], b: spot()[1] })}
            </p>
            <label class="flex flex-col gap-1.5 text-[12px] text-[var(--text-secondary)]">
              {t("me.spot.label", { n: spot()[0] })}
              <input
                type="text"
                data-testid="spot-word-a"
                autocomplete="off"
                spellcheck={false}
                value={wordA()}
                onInput={(e) => setWordA(e.currentTarget.value)}
                class={FIELD}
              />
            </label>
            <label class="flex flex-col gap-1.5 text-[12px] text-[var(--text-secondary)]">
              {t("me.spot.label", { n: spot()[1] })}
              <input
                type="text"
                data-testid="spot-word-b"
                autocomplete="off"
                spellcheck={false}
                value={wordB()}
                onInput={(e) => setWordB(e.currentTarget.value)}
                class={FIELD}
              />
            </label>
            <div class="flex justify-end gap-2">
              <button
                type="button"
                data-testid="spot-cancel"
                disabled={spotBusy()}
                onClick={closeSpot}
                class={SMALL_BTN}
              >
                {t("me.spot.cancel")}
              </button>
              <button
                type="button"
                data-testid="spot-submit"
                disabled={spotBusy() || wordA().trim() === "" || wordB().trim() === ""}
                onClick={submitSpot}
                class={PRIMARY_BTN}
              >
                {t("me.spot.submit")}
              </button>
            </div>
            <Show when={spotError()}>
              <div class="text-[12px] text-[var(--danger)]">{spotError()}</div>
            </Show>
          </div>
        </Modal>
      </Show>
    </div>
  );
}
