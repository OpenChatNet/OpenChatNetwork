import { Show } from "solid-js";
import { t } from "../i18n";
import Modal from "./Modal";

/**
 * A confirm over `Modal` (spec 2026-11-28 §3.1 / §3.2): a body, Cancel, and
 * one confirm that may be a danger and may be disabled. A failed action
 * stays here as one friendly line.
 */
export default function ConfirmDialog(props: {
  title: string;
  body: string;
  confirmLabel: string;
  danger?: boolean;
  confirmDisabled?: boolean;
  cancelDisabled?: boolean;
  error?: string;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  return (
    <div data-testid="confirm-dialog">
      <Modal title={props.title}>
        <p class="text-[13px] leading-relaxed text-[var(--text-primary)]">{props.body}</p>
        <Show when={props.error}>
          <p data-testid="confirm-error" class="mt-3 text-[12.5px] text-[var(--danger)]">
            {props.error}
          </p>
        </Show>
        <div class="mt-5 flex justify-end gap-2">
          <button
            type="button"
            data-testid="confirm-cancel"
            disabled={props.cancelDisabled}
            onClick={() => props.onCancel()}
            class="cursor-pointer rounded-[10px] px-4 py-2 text-[13px] font-medium text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
          >
            {t("chats.removeCancel")}
          </button>
          <button
            type="button"
            data-testid="confirm-ok"
            disabled={props.confirmDisabled}
            onClick={() => props.onConfirm()}
            class={`cursor-pointer rounded-[10px] px-4 py-2 text-[13px] font-semibold disabled:cursor-default disabled:opacity-50 ${
              props.danger ? "bg-[var(--danger)] text-white" : "bg-[var(--accent)] text-[var(--accent-text)]"
            }`}
          >
            {props.confirmLabel}
          </button>
        </div>
      </Modal>
    </div>
  );
}
