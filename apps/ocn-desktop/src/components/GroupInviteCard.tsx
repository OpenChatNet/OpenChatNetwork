import { Show, createSignal } from "solid-js";
import { cmd, errorCode, errorMessage, type GroupInviteDto } from "../bindings";
import { GROUP_INVITE_STATUS, groupErrorCopy } from "../mapping";
import { t } from "../i18n";

const BTN =
  "cursor-pointer rounded-[10px] px-3.5 py-1.5 text-[12.5px] font-semibold disabled:cursor-not-allowed disabled:opacity-50";

/**
 * A group invite on a DM's timeline (V1.2 spec §4.3 / §4.4): pending
 * (Join / Ignore), requested (Cancel), joined (Open), declined (one
 * line), unresponsive (one line, Cancel). Join asks the owner of the
 * group for a Welcome; the status then changes under the card, which
 * the shell reports as `group_invite_changed` (the page reads the
 * timeline again) and this card also asks for after its own command.
 */
export default function GroupInviteCard(props: {
  invite: GroupInviteDto;
  /** The status may have changed: read the timeline again. */
  onChanged: () => void;
  onOpen: (targetGroupId: string) => void;
}) {
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const status = () => props.invite.status;
  const pending = () => status() === GROUP_INVITE_STATUS.pending;
  const requested = () => status() === GROUP_INVITE_STATUS.requested;
  const joined = () => status() === GROUP_INVITE_STATUS.joined;
  const unresponsive = () => status() === GROUP_INVITE_STATUS.unresponsive;

  const run = async (what: "join" | "cancel") => {
    if (busy()) return;
    setBusy(true);
    setError("");
    try {
      if (what === "join") await cmd.requestGroupJoin(props.invite.targetGroupId);
      else await cmd.cancelGroupJoin(props.invite.targetGroupId);
      props.onChanged();
    } catch (e) {
      // Two-tier copy: the raw code and message stay in the console.
      setError(groupErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setBusy(false);
    }
  };

  const line = () => {
    if (pending()) return t("group.invite.by", { name: props.invite.inviterName, group: props.invite.groupName });
    if (requested()) return t("group.invite.requested");
    if (joined()) return t("group.invite.joined");
    if (unresponsive()) return t("group.invite.unresponsive");
    return t("group.invite.declined");
  };

  return (
    <div
      data-testid="group-invite-card"
      class="mx-auto my-1 flex w-[min(420px,86%)] flex-col items-center gap-3 rounded-[14px] border border-[var(--border-strong)] bg-[var(--bg-panel)] p-4 text-center"
    >
      <div class="text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">{t("group.invite.cardTitle")}</div>
      <div class="text-[13.5px] leading-relaxed text-[var(--text-primary)]">{line()}</div>
      <Show when={error()}>
        <div data-testid="group-invite-error" class="text-[12px] text-[var(--danger)]">
          {error()}
        </div>
      </Show>
      <Show when={pending()}>
        <div class="flex gap-2">
          <button
            type="button"
            data-testid="group-invite-ignore"
            disabled={busy()}
            onClick={() => void run("cancel")}
            class={`${BTN} border border-[var(--border-strong)] bg-[var(--bg-surface)] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]`}
          >
            {t("group.invite.ignore")}
          </button>
          <button
            type="button"
            data-testid="group-invite-join"
            disabled={busy()}
            onClick={() => void run("join")}
            class={`${BTN} bg-[var(--accent)] text-[var(--accent-text)]`}
          >
            {busy() ? t("group.invite.working") : t("group.invite.join")}
          </button>
        </div>
      </Show>
      <Show when={requested() || unresponsive()}>
        <button
          type="button"
          data-testid="group-invite-cancel"
          disabled={busy()}
          onClick={() => void run("cancel")}
          class={`${BTN} border border-[var(--border-strong)] bg-[var(--bg-surface)] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]`}
        >
          {busy() ? t("group.invite.working") : t("group.invite.cancel")}
        </button>
      </Show>
      <Show when={joined()}>
        <button
          type="button"
          data-testid="group-invite-open"
          onClick={() => props.onOpen(props.invite.targetGroupId)}
          class={`${BTN} bg-[var(--accent)] text-[var(--accent-text)]`}
        >
          {t("group.invite.open")}
        </button>
      </Show>
    </div>
  );
}
