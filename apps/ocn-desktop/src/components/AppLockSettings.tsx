import { For, Show, createSignal, onMount } from "solid-js";
import { cmd, type AuthAvailability } from "../bindings";
import {
  IDLE_LOCK_CHOICES,
  authCanPrompt,
  authUnavailableCopy,
  guardErrorCopy,
} from "../guard";
import { t } from "../i18n";

const segmentBtn = (active: boolean) =>
  `flex-1 cursor-pointer rounded-lg px-3 py-2 text-[12.5px] font-medium transition ${
    active
      ? "bg-[var(--accent-soft)] text-[var(--accent)]"
      : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
  } disabled:cursor-not-allowed disabled:opacity-50`;

const choiceLabel = (minutes: number) =>
  minutes === 0 ? t("me.lock.off") : t("me.lock.minutes", { minutes });

/**
 * The idle-lock choice (V1.1-A §8.3). Every change is one authentication;
 * the pump writes the file, and the selection moves only once it did.
 */
export default function AppLockSettings() {
  // null until the pump has answered.
  const [minutes, setMinutes] = createSignal<number | null>(null);
  const [auth, setAuth] = createSignal<AuthAvailability>("unknown");
  const [busy, setBusy] = createSignal(false);
  const [status, setStatus] = createSignal("");
  const [error, setError] = createSignal("");

  onMount(() => {
    void cmd
      .appState()
      .then((app) => {
        setMinutes(app.idleLockMinutes);
        setAuth(app.auth);
      })
      .catch(() => setAuth("unknown"));
  });

  const blocked = () => !authCanPrompt(auth());

  const choose = (next: number) =>
    void (async () => {
      if (next === minutes()) return;
      try {
        setBusy(true);
        setError("");
        setStatus("");
        await cmd.setIdleLock(next, t("me.lock.authReason"));
        setMinutes(next);
        setStatus(t("me.lock.saved"));
      } catch (e) {
        setError(guardErrorCopy(e, auth()));
      } finally {
        setBusy(false);
      }
    })();

  return (
    <div data-testid="app-lock-settings" class="flex flex-col gap-2.5">
      <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">{t("me.lock.desc")}</p>
      <div class="flex gap-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-1">
        <For each={[...IDLE_LOCK_CHOICES]}>
          {(choice) => (
            <button
              type="button"
              data-testid={`idle-lock-${choice}`}
              aria-pressed={minutes() === choice}
              disabled={busy() || minutes() === null || blocked()}
              onClick={() => choose(choice)}
              class={segmentBtn(minutes() === choice)}
            >
              {choiceLabel(choice)}
            </button>
          )}
        </For>
      </div>
      <Show when={blocked()}>
        <p class="text-[12px] leading-relaxed text-[var(--warning)]">{authUnavailableCopy(auth())}</p>
      </Show>
      <Show when={status()}>
        <div class="text-[12px] text-[var(--success)]">{status()}</div>
      </Show>
      <Show when={error()}>
        <div class="text-[12px] text-[var(--danger)]">{error()}</div>
      </Show>
    </div>
  );
}
