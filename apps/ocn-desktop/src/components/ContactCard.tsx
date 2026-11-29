import { Show, createEffect, createSignal, on } from "solid-js";
import { cmd, errorCode, errorMessage, type ConversationDto } from "../bindings";
import { pickAvatarImage } from "../avatar";
import { deleteContactErrorCopy, profileErrorCopy, shortHex } from "../mapping";
import { pictureIn } from "../pictures";
import { t } from "../i18n";
import ConfirmDialog from "./ConfirmDialog";
import ContextMenu, { anchoredMenu, type MenuState } from "./ContextMenu";
import ConversationAvatar from "./ConversationAvatar";
import FingerprintBlock from "./FingerprintBlock";

const LINK_BTN = "cursor-pointer text-[12px] font-medium text-[var(--accent)] hover:underline";
const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)]";
const FIELD =
  "min-w-0 flex-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 text-[13px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]";

/**
 * The card of one established contact (desktop UI round, 2026-11-27;
 * V1.1-B spec §11.2): picture — the contact's synced one, or the one chosen
 * here —, name, a remark kept on this device, the E2EE badge, the
 * session security fingerprint, and the one action — Send a Message. Calls and
 * clearing the history get their place in the actions row later; no
 * placeholder buttons until then. The ··· menu at the top right (WeChat
 * style, 2026-11-29) holds what is rare: Delete the contact, behind a
 * confirm that names them.
 */
export default function ContactCard(props: {
  conversation: ConversationDto;
  onSendMessage: () => void;
  onChanged: () => void;
  /** The contact is gone: the owner closes what it had open. */
  onDeleted?: (groupId: string) => void;
}) {
  const [remarkDraft, setRemarkDraft] = createSignal("");
  const [remarkSaved, setRemarkSaved] = createSignal(false);
  const [remarkError, setRemarkError] = createSignal("");
  const name = () => props.conversation.displayName ?? shortHex(props.conversation.groupId);
  const [pictureBusy, setPictureBusy] = createSignal(false);
  const [pictureError, setPictureError] = createSignal("");
  /** A picture chosen for this contact here outranks the synced one (spec §6). */
  const localPicture = () => props.conversation.localAvatarUpdatedAtMs !== null;

  const onPictureFile = async (e: Event) => {
    const input = e.currentTarget as HTMLInputElement;
    const file = input.files?.[0];
    // So picking the same file again fires `change` again.
    input.value = "";
    if (!file) return;
    setPictureError("");
    setPictureBusy(true);
    let blob: Blob | null;
    try {
      blob = await pickAvatarImage(file);
    } catch (err) {
      console.warn("contact picture not decoded:", err);
      setPictureError(t("me.avatar.unreadable"));
      setPictureBusy(false);
      return;
    }
    if (blob === null) {
      setPictureError(t("me.avatar.tooLarge"));
      setPictureBusy(false);
      return;
    }
    try {
      await cmd.setContactAvatar(props.conversation.groupId, await pictureIn(blob));
      props.onChanged();
    } catch (err) {
      setPictureError(profileErrorCopy(errorCode(err), errorMessage(err)));
    } finally {
      setPictureBusy(false);
    }
  };

  const clearPicture = async () => {
    setPictureError("");
    try {
      await cmd.setContactAvatar(props.conversation.groupId, null);
      props.onChanged();
    } catch (err) {
      setPictureError(profileErrorCopy(errorCode(err), errorMessage(err)));
    }
  };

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

  const [menu, setMenu] = createSignal<MenuState | null>(null);
  const [confirmOpen, setConfirmOpen] = createSignal(false);
  const [deleting, setDeleting] = createSignal(false);
  const [deleteError, setDeleteError] = createSignal("");
  const openMenu = (e: { currentTarget: HTMLButtonElement }) => setMenu(anchoredMenu(e.currentTarget.getBoundingClientRect()));

  // A failure keeps the dialog open with one friendly line; the card goes
  // with the contact on success, so there is nothing to close.
  const deleteContact = async () => {
    setDeleteError("");
    setDeleting(true);
    try {
      await cmd.deleteContact(props.conversation.groupId);
      props.onChanged();
      props.onDeleted?.(props.conversation.groupId);
    } catch (err) {
      setDeleting(false);
      setDeleteError(deleteContactErrorCopy(errorCode(err), errorMessage(err)));
    }
  };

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
    <div data-testid="contact-card" class="relative mx-auto flex w-full max-w-[520px] flex-col gap-6 px-9 py-8">
      <button
        type="button"
        data-testid="contact-menu"
        title={t("contacts.delete.menu")}
        aria-label={t("contacts.delete.menu")}
        onClick={openMenu}
        class="absolute right-5 top-4 flex h-8 w-8 cursor-pointer items-center justify-center rounded-full text-[18px] leading-none text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
      >
        &#8943;
      </button>
      <Show when={menu()}>
        {(state) => (
          <ContextMenu
            state={state()}
            entries={[{ id: "delete-contact", label: t("contacts.delete.action"), onSelect: () => setConfirmOpen(true) }]}
            onClose={() => setMenu(null)}
          />
        )}
      </Show>
      <Show when={confirmOpen()}>
        <ConfirmDialog
          title={t("contacts.delete.confirmTitle", { name: name() })}
          body={t("contacts.delete.confirmBody")}
          confirmLabel={t("contacts.delete.confirm")}
          danger
          confirmDisabled={deleting()}
          cancelDisabled={deleting()}
          error={deleteError()}
          onConfirm={() => void deleteContact()}
          onCancel={() => {
            setConfirmOpen(false);
            setDeleteError("");
          }}
        />
      </Show>
      <div class="flex flex-col items-center gap-3 pt-2">
        {/* The picture is the picker (spec §11.2): no extra "upload" button. */}
        <label
          class={`relative flex-shrink-0 ${pictureBusy() ? "cursor-wait opacity-60" : "cursor-pointer"}`}
          title={t("contacts.picture.change")}
        >
          <ConversationAvatar conversation={props.conversation} name={name()} size={88} round />
          <Show when={localPicture()}>
            <span
              data-testid="local-picture-mark"
              title={t("contacts.picture.mark")}
              class="absolute -bottom-0.5 -right-0.5 h-4 w-4 rounded-full border-2 border-[var(--bg-panel)] bg-[var(--accent)]"
            />
          </Show>
          <input
            type="file"
            accept="image/*"
            data-testid="contact-picture-input"
            disabled={pictureBusy()}
            onChange={(e) => void onPictureFile(e)}
            class="hidden"
          />
        </label>
        <div class="max-w-full truncate text-xl font-semibold text-[var(--text-primary)]">{name()}</div>
        <span class="inline-flex items-center rounded-full bg-[var(--accent-soft)] px-2.5 py-0.5 text-[11px] font-medium text-[var(--accent)]">
          {t("chats.e2eeBadge")}
        </span>
        <Show when={localPicture()}>
          <p data-testid="local-picture-note" class="text-center text-[11.5px] text-[var(--text-muted)]">
            {t("contacts.picture.inUse")}
          </p>
          <button type="button" data-testid="clear-picture" onClick={() => void clearPicture()} class={LINK_BTN}>
            {t("contacts.picture.clear")}
          </button>
        </Show>
        <Show when={pictureError()}>
          <div data-testid="picture-error" class="text-center text-[12px] text-[var(--danger)]">
            {pictureError()}
          </div>
        </Show>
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
