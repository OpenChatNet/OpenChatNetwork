import { Show, createSignal } from "solid-js";
import { t } from "../i18n";
import ContactChecklist, { type PickCandidate } from "./ContactChecklist";
import Modal from "./Modal";

/**
 * Tick contacts for an action (V1.2 spec §7.3): the drawer's "invite
 * members". The caller runs `onSubmit` and hands a failure back as
 * `error`; the list stays open meanwhile.
 */
export default function ContactPickerModal(props: {
  title: string;
  candidates: PickCandidate[];
  submitLabel: string;
  emptyText: string;
  busy?: boolean;
  error?: string;
  onSubmit: (userIds: string[]) => Promise<void> | void;
  onClose: () => void;
}) {
  const [selected, setSelected] = createSignal<ReadonlySet<string>>(new Set());
  const toggle = (userId: string) =>
    setSelected((prev) => {
      const next = new Set(prev);
      if (next.has(userId)) next.delete(userId);
      else next.add(userId);
      return next;
    });
  return (
    <Modal title={props.title}>
      <ContactChecklist candidates={props.candidates} emptyText={props.emptyText} selected={selected()} onToggle={toggle} />
      <Show when={props.error}>
        <p data-testid="picker-error" class="mt-3 text-[12.5px] text-[var(--danger)]">
          {props.error}
        </p>
      </Show>
      <div class="mt-5 flex justify-end gap-2">
        <button
          type="button"
          data-testid="picker-cancel"
          disabled={props.busy}
          onClick={() => props.onClose()}
          class="cursor-pointer rounded-[10px] px-4 py-2 text-[13px] font-medium text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
        >
          {t("chats.removeCancel")}
        </button>
        <button
          type="button"
          data-testid="picker-submit"
          disabled={selected().size === 0 || props.busy}
          onClick={() => void props.onSubmit([...selected()])}
          class="cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-default disabled:opacity-50"
        >
          {props.submitLabel}
        </button>
      </div>
    </Modal>
  );
}
