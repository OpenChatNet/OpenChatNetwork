import { Show, createSignal } from "solid-js";
import { cmd, errorCode, errorMessage } from "../bindings";
import { removeInviteErrorCopy } from "../mapping";
import { t } from "../i18n";

const REMOVE_BTN =
  "cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-1.5 text-[12px] font-medium text-[var(--text-secondary)] hover:border-[var(--danger)] hover:text-[var(--danger)] disabled:cursor-not-allowed disabled:opacity-50";
const CONFIRM_BTN =
  "cursor-pointer rounded-lg border border-[var(--danger)] bg-[var(--danger)]/10 px-3.5 py-1.5 text-[12px] font-medium text-[var(--danger)] hover:bg-[var(--danger)]/20 disabled:cursor-not-allowed disabled:opacity-50";

/**
 * "Remove" for a not-yet-accepted invite, behind a second confirmation —
 * the invite is already out. Swallows its own place: while confirming,
 * the explanation and the two buttons stand where the one button was.
 */
export default function InviteRemoveButton(props: {
  groupId: string;
  /** The invite is gone; the owner clears the selection if it was open. */
  onRemoved: (groupId: string) => void;
  /** This device changed the list: read it again. */
  onChanged: () => void;
  /**
   * The owner shows the failure line itself. Needed where the re-read
   * replaces the list's objects, which would unmount this button and its
   * line in the same tick ("" clears it when a new attempt starts).
   */
  onError?: (text: string) => void;
}) {
  const [confirming, setConfirming] = createSignal(false);
  const [busy, setBusy] = createSignal(false);
  const [ownError, setOwnError] = createSignal("");
  const setRemoveError = (text: string) =>
    props.onError ? props.onError(text) : setOwnError(text);

  const remove = async () => {
    setBusy(true);
    setRemoveError("");
    try {
      await cmd.removePendingInvite(props.groupId);
      props.onRemoved(props.groupId);
    } catch (e) {
      // Two-tier copy: the raw code and message stay in the console.
      setRemoveError(removeInviteErrorCopy(errorCode(e), errorMessage(e)));
      props.onChanged();
    } finally {
      setBusy(false);
    }
  };

  return (
    <div class="flex flex-wrap items-center justify-center gap-2">
      <Show
        when={!confirming()}
        fallback={
          <>
            <span class="text-[13px] font-medium text-[var(--text-primary)]">{t("chats.removeConfirmText")}</span>
            <button
              type="button"
              data-testid="remove-invite-confirm"
              disabled={busy()}
              onClick={() => void remove()}
              class={CONFIRM_BTN}
            >
              {t("chats.removeConfirmBtn")}
            </button>
            <button
              type="button"
              data-testid="remove-invite-cancel"
              disabled={busy()}
              onClick={() => {
                setConfirming(false);
                setRemoveError("");
              }}
              class={REMOVE_BTN}
            >
              {t("chats.removeCancel")}
            </button>
          </>
        }
      >
        <button
          type="button"
          data-testid="remove-invite"
          onClick={() => setConfirming(true)}
          class={REMOVE_BTN}
        >
          {t("chats.removeBtn")}
        </button>
      </Show>
      <Show when={ownError()}>
        <div data-testid="remove-invite-error" class="w-full text-[12px] text-[var(--danger)]">
          {ownError()}
        </div>
      </Show>
    </div>
  );
}
