import { Show } from "solid-js";
import type { UpdateDto } from "../bindings";
import { t } from "../i18n";
import { updateAction, updateBarWorthy, updateNotes, updateStatus } from "../mapping";

const STRIP = "flex items-center justify-between gap-3 border-b border-amber-500/25 bg-amber-500/10 px-6 py-2";
const ROW = "flex items-center justify-between gap-4 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-4 py-3";
const STRIP_TEXT = "min-w-0 truncate text-[12.5px] text-[var(--warning)]";
const ROW_TEXT = "min-w-0 truncate text-[13px] text-[var(--text-primary)]";
const STRIP_BUTTON =
  "flex-shrink-0 cursor-pointer rounded-md border border-amber-500/40 bg-amber-500/[0.18] px-2.5 py-0.5 text-[11.5px] font-medium text-[var(--warning)] hover:bg-amber-500/[0.28] disabled:cursor-wait disabled:opacity-50";
const ROW_BUTTON =
  "flex-shrink-0 cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-wait disabled:opacity-50";

/**
 * The updater's one line and one button (secure auto-update V1 spec §6.2).
 * `strip` is the global notice: shown only when there is something to do,
 * with a "Later". `about` is the Settings row: always shown, no "Later".
 * The callbacks take nothing: the page never holds a path. The release
 * notes are text (Solid escapes them) and sit in full in `title`.
 */
export default function UpdateBar(props: {
  state: UpdateDto;
  busy: boolean;
  variant: "strip" | "about";
  onCheck: () => void;
  onDownload: () => void;
  onInstall: () => void;
  onLater?: () => void;
}) {
  const action = () => updateAction(props.state);
  /** The status line; a new version's notes follow it on one line (spec §6.2), in full in `title`. */
  const line = () => {
    const notes = updateNotes(props.state);
    return notes === "" ? updateStatus(props.state) : `${updateStatus(props.state)} · ${notes}`;
  };
  const click = () => {
    if (props.busy) return;
    if (action() === "check") props.onCheck();
    else if (action() === "download") props.onDownload();
    else if (action() === "install") props.onInstall();
  };
  return (
    <Show when={props.variant === "about" || updateBarWorthy(props.state)}>
      <div data-testid={`update-${props.variant}`} class={props.variant === "strip" ? STRIP : ROW}>
        <span
          data-testid="update-status"
          class={props.variant === "strip" ? STRIP_TEXT : ROW_TEXT}
          title={updateNotes(props.state)}
        >
          {line()}
        </span>
        <div class="flex flex-shrink-0 items-center gap-2">
          <Show when={action() !== null}>
            <button
              type="button"
              data-testid="update-action"
              disabled={props.busy}
              onClick={click}
              class={props.variant === "strip" ? STRIP_BUTTON : ROW_BUTTON}
            >
              {action() === "check" ? t("update.check") : action() === "download" ? t("update.download") : t("update.install")}
            </button>
          </Show>
          <Show when={props.variant === "strip" && props.onLater !== undefined}>
            <button
              type="button"
              data-testid="update-later"
              onClick={() => props.onLater?.()}
              class={STRIP_BUTTON}
            >
              {t("update.later")}
            </button>
          </Show>
        </div>
      </div>
    </Show>
  );
}
