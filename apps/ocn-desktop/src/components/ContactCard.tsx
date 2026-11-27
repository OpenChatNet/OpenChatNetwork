import { Show, createEffect, createSignal, on } from "solid-js";
import { cmd, type ConversationDto } from "../bindings";
import { shortHex } from "../mapping";
import { t } from "../i18n";
import ConversationAvatar from "./ConversationAvatar";
import FingerprintBlock from "./FingerprintBlock";

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)]";
const FIELD =
  "min-w-0 flex-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 text-[13px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]";

/**
 * The card of one established contact (desktop UI round, 2026-11-27):
 * picture, name, a remark kept on this device, the E2EE badge, the
 * session security fingerprint, and the one action — Send a Message. Calls and
 * clearing the history get their place in the actions row later; no
 * placeholder buttons until then.
 */
export default function ContactCard(props: {
  conversation: ConversationDto;
  onSendMessage: () => void;
  onChanged: () => void;
}) {
  const [remarkDraft, setRemarkDraft] = createSignal("");
  const [remarkSaved, setRemarkSaved] = createSignal(false);
  const [remarkError, setRemarkError] = createSignal("");
  const name = () => props.conversation.displayName ?? shortHex(props.conversation.groupId);

  // The draft follows the contact, not every refresh of the list: what
  // the user is typing must survive a conversation update.
  createEffect(
    on(
      () => props.conversation.groupId,
      () => {
        // The box is the remark alone (spec §11.3): the shown name may be
        // the contact's synced nickname, which a save would freeze into a remark.
        setRemarkDraft(props.conversation.remark ?? "");
        setRemarkSaved(false);
        setRemarkError("");
      },
    ),
  );

  const saveRemark = async () => {
    try {
      await cmd.renameConversation(props.conversation.groupId, remarkDraft().trim());
      setRemarkSaved(true);
      props.onChanged();
      window.setTimeout(() => setRemarkSaved(false), 2000);
    } catch (e) {
      console.warn("rename conversation failed:", e);
      setRemarkError(t("drawer.remarkFailed"));
    }
  };

  return (
    <div data-testid="contact-card" class="mx-auto flex w-full max-w-[520px] flex-col gap-6 px-9 py-8">
      <div class="flex flex-col items-center gap-3 pt-2">
        <ConversationAvatar conversation={props.conversation} name={name()} size={88} round />
        <div class="max-w-full truncate text-xl font-semibold text-[var(--text-primary)]">{name()}</div>
        <span class="inline-flex items-center rounded-full bg-[var(--accent-soft)] px-2.5 py-0.5 text-[11px] font-medium text-[var(--accent)]">
          {t("chats.e2eeBadge")}
        </span>
      </div>

      <div class="flex flex-col gap-2">
        <label for="contact-remark" class="text-[12px] font-medium text-[var(--text-secondary)]">
          {t("drawer.remarkLabel")}
        </label>
        <div class="flex gap-2">
          <input
            id="contact-remark"
            type="text"
            data-testid="contact-remark"
            placeholder={t("drawer.remarkPlaceholder")}
            value={remarkDraft()}
            onInput={(e) => setRemarkDraft(e.currentTarget.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") void saveRemark();
            }}
            class={FIELD}
          />
          <button type="button" data-testid="remark-save" onClick={() => void saveRemark()} class={PRIMARY_BTN}>
            {remarkSaved() ? t("drawer.saved") : t("drawer.save")}
          </button>
        </div>
        <Show when={remarkError()}>
          <div data-testid="remark-error" class="text-[12px] text-[var(--danger)]">{remarkError()}</div>
        </Show>
        <p class="text-[11.5px] text-[var(--text-muted)]">{t("contacts.localOnlyHint")}</p>
      </div>

      <FingerprintBlock groupId={props.conversation.groupId} pending={props.conversation.pendingPeer} />

      {/* Actions. Calls and "clear the history" join this row later. */}
      <div data-testid="contact-actions" class="flex items-center gap-3 border-t border-[var(--border)] pt-5">
        <button
          type="button"
          data-testid="send-message"
          onClick={() => props.onSendMessage()}
          class={`${PRIMARY_BTN} px-6`}
        >
          {t("contacts.sendMessage")}
        </button>
      </div>
    </div>
  );
}
