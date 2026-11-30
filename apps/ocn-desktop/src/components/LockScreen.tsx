import { Show, createSignal } from "solid-js";
import { cmd, type AuthAvailability } from "../bindings";
import { authCanPrompt, authUnavailableCopy, guardErrorCopy } from "../guard";
import { t } from "../i18n";
import logo from "../assets/logo.png";
import { OWN_KEY, usePicture, type PictureSource } from "../pictures";

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50";

/**
 * The user's own picture for the lock screen. The stamp never changes
 * (the lock screen cannot learn `profileUpdatedAtMs`, which stays behind
 * the lock): the shell answers null when there is none, and the logo
 * shows instead. The one business read this screen makes.
 */
const OWN_AT_LOCK: PictureSource = {
  key: OWN_KEY,
  stamp: "lock",
  load: () => cmd.ownPicture(),
};

/**
 * Full screen while the pump is locked (V1.1-A §4.5). Nothing from the
 * app is mounted behind it: the business data it holds is the
 * authentication availability and the user's own picture. No recovery
 * entry on purpose (§3.4).
 */
export default function LockScreen(props: {
  auth: AuthAvailability;
  onRetry: () => void;
  /** Confirms with the pump (`unlock`); resolves once it is unlocked. */
  onUnlock: () => Promise<void>;
}) {
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  // Goes through the shared picture cache, so the lock's clear revokes
  // the url like every other one.
  const ownPicture = usePicture(() => OWN_AT_LOCK);

  const unlock = async () => {
    if (busy()) return;
    setError("");
    if (!authCanPrompt(props.auth)) {
      // Availability changes (a password gets set, a lockout clears):
      // ask the pump again instead of a prompt that cannot work.
      props.onRetry();
      return;
    }
    try {
      setBusy(true);
      // Two paths out of here: `onUnlock` confirms with the pump and
      // mirrors the granted unlock (the pump's `app://unlocked` event
      // drives the full reload); a rejection surfaces the friendly
      // reason why not and the screen stays.
      await props.onUnlock();
    } catch (e) {
      setError(guardErrorCopy(e, props.auth));
    } finally {
      setBusy(false);
    }
  };

  return (
    <main
      data-testid="lock-screen"
      class="flex h-screen w-screen flex-col items-center justify-center gap-4 bg-[var(--bg-app)] px-6 text-center"
    >
      <Show
        when={ownPicture()}
        fallback={<img src={logo} alt="OpenChatNetwork" class="h-12 w-12" />}
      >
        {(url) => (
          <img
            src={url()}
            alt=""
            data-testid="lock-avatar"
            class="h-12 w-12 rounded-full object-cover"
          />
        )}
      </Show>
      <h1 class="text-xl font-semibold tracking-tight text-[var(--text-primary)]">
        {t("lock.title")}
      </h1>
      <p class="max-w-[380px] text-[13px] leading-relaxed text-[var(--text-secondary)]">
        {t("lock.desc")}
      </p>
      <Show when={!authCanPrompt(props.auth)}>
        <p
          data-testid="lock-unavailable"
          class="max-w-[380px] text-[12.5px] leading-relaxed text-[var(--warning)]"
        >
          {authUnavailableCopy(props.auth)}
        </p>
      </Show>
      <button
        type="button"
        data-testid="lock-unlock"
        disabled={busy()}
        onClick={() => void unlock()}
        class={PRIMARY_BTN}
      >
        {authCanPrompt(props.auth) ? t("lock.unlockBtn") : t("lock.retryBtn")}
      </button>
      <Show when={error()}>
        <div class="max-w-[380px] text-[12px] text-[var(--danger)]">{error()}</div>
      </Show>
    </main>
  );
}
