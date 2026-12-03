import { Show, createSignal } from "solid-js";
import { cmd, errorCode, errorMessage, type ConversationDto } from "../bindings";
import { groupErrorCopy } from "../mapping";
import { t } from "../i18n";
import { NICKNAME_MAX } from "../profile";
import ContactChecklist, { pickCandidates } from "./ContactChecklist";
import Modal from "./Modal";

const GHOST_BTN = "cursor-pointer rounded-[10px] px-4 py-2 text-[13px] font-medium text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]";
const SOLID_BTN = "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-default disabled:opacity-50";

/** A new group with established contacts (V1.2 spec §4.1, §7.3): a name and a tick list; the shell creates it and invites everyone ticked. The created group arrives as a `group_created` event, which the app opens. */
export default function CreateGroupModal(props: {
  conversations: ConversationDto[];
  /** The shell created it: close, and let the owner read the list again. */
  onCreated: () => void;
  onClose: () => void;
}) {
  const [name, setName] = createSignal("");
  const [selected, setSelected] = createSignal<ReadonlySet<string>>(new Set());
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const candidates = () => pickCandidates(props.conversations);
  const valid = () => name().trim() !== "" && selected().size > 0;

  const toggle = (userId: string) =>
    setSelected((prev) => {
      const next = new Set(prev);
      if (next.has(userId)) next.delete(userId);
      else next.add(userId);
      return next;
    });

  const create = async () => {
    if (!valid() || busy()) return;
    setBusy(true);
    setError("");
    try {
      await cmd.createGroup(name().trim(), [...selected()]);
      props.onCreated();
    } catch (e) {
      // Two-tier copy: the raw code and message stay in the console.
      setError(groupErrorCopy(errorCode(e), errorMessage(e)));
      setBusy(false);
    }
  };

  return (
    <Modal title={t("group.create.title")}>
      <label class="flex flex-col gap-1.5 text-[12px] font-medium text-[var(--text-secondary)]">
        {t("group.create.nameLabel")}
        <input
          type="text"
          data-testid="group-name"
          maxLength={NICKNAME_MAX}
          placeholder={t("group.create.namePlaceholder")}
          value={name()}
          onInput={(e) => setName(e.currentTarget.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") void create();
          }}
          class="rounded-lg border border-[var(--border)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-[13px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
        />
      </label>
      <div class="mb-2 mt-4 text-[12px] font-medium text-[var(--text-secondary)]">{t("group.create.membersLabel")}</div>
      <ContactChecklist candidates={candidates()} emptyText={t("group.create.noContacts")} selected={selected()} onToggle={toggle} />
      <Show when={error()}>
        <p data-testid="group-create-error" class="mt-3 text-[12.5px] text-[var(--danger)]">
          {error()}
        </p>
      </Show>
      <div class="mt-5 flex justify-end gap-2">
        <button type="button" data-testid="group-create-cancel" disabled={busy()} onClick={() => props.onClose()} class={GHOST_BTN}>
          {t("chats.removeCancel")}
        </button>
        <button type="button" data-testid="group-create-submit" disabled={!valid() || busy()} onClick={() => void create()} class={SOLID_BTN}>
          {busy() ? t("group.create.creating") : t("group.create.submit")}
        </button>
      </div>
    </Modal>
  );
}
