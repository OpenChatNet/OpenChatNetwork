import { Show, createSignal } from "solid-js";
import { cmd, type ConversationDto } from "../bindings";
import { formatInviteRemaining, inviteExpired } from "../mapping";
import { t } from "../i18n";
import InviteRemoveButton from "./InviteRemoveButton";

const RESEND_BTN =
  "cursor-pointer rounded-lg border border-amber-500/40 bg-amber-500/[0.15] px-3.5 py-1.5 text-[12px] font-medium text-[var(--warning)] hover:bg-amber-500/[0.25] disabled:cursor-not-allowed disabled:opacity-50";

/**
 * The "waiting for the peer to accept" card of a pending conversation:
 * resend, and remove (behind a second confirmation — the invite is
 * already out). `nowMs` comes from a ticking clock, so the expiry shows
 * without a reload.
 */
export default function PendingInviteCard(props: {
  conversation: ConversationDto;
  nowMs: number;
  /** This device changed the list: read it again. */
  onChanged: () => void;
  /** The invite is gone; the owner clears the selection if it was open. */
  onRemoved: (groupId: string) => void;
}) {
  const [resending, setResending] = createSignal(false);
  const [resendNotice, setResendNotice] = createSignal("");
  const expired = () => inviteExpired(props.conversation, props.nowMs);

  const resendInvite = async () => {
    try {
      setResending(true);
      setResendNotice("");
      const attempted = await cmd.resendInvites();
      setResendNotice(attempted > 0 ? t("chats.resentOk") : t("chats.resentNone"));
    } catch (e) {
      // Two-tier copy: the raw code and message stay in the console.
      console.warn("resend invite failed:", e);
      setResendNotice(t("chats.resend.failed"));
    } finally {
      setResending(false);
    }
  };

  return (
    <div
      data-testid="pending-invite-card"
      class="mx-auto mt-6 flex max-w-[440px] flex-col items-center gap-3 rounded-[14px] border border-amber-500/35 bg-[var(--bg-panel)] p-5 text-center"
    >
      <div class="text-[15px] font-semibold text-[var(--warning)]">
        {t("chats.pendingBannerTitle")}
      </div>
      <div class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
        {t("chats.pendingBannerDesc")}
      </div>
      <Show when={!expired() && props.conversation.inviteExpiresAtMs !== null}>
        <div data-testid="pending-remaining" class="text-[12px] font-medium text-[var(--warning)]">
          {formatInviteRemaining((props.conversation.inviteExpiresAtMs ?? 0) - props.nowMs)}
        </div>
      </Show>
      <button
        type="button"
        data-testid="resend-invite"
        disabled={resending() || expired()}
        title={expired() ? t("chats.resendExpiredHint") : undefined}
        onClick={() => void resendInvite()}
        class={RESEND_BTN}
      >
        {resending() ? t("chats.resending") : t("chats.resendBtn")}
      </button>
      <Show when={expired()}>
        <div class="text-[12px] leading-relaxed text-[var(--text-muted)]">
          {t("chats.resendExpiredHint")}
        </div>
      </Show>
      <Show when={resendNotice()}>
        <div class="text-[12px] text-[var(--text-secondary)]">{resendNotice()}</div>
      </Show>
      <InviteRemoveButton
        groupId={props.conversation.groupId}
        onRemoved={props.onRemoved}
        onChanged={props.onChanged}
      />
    </div>
  );
}
