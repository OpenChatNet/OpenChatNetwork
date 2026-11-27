import { Show } from "solid-js";
import { t } from "../i18n";

export default function GapBar(props: {
  throughSequence: number | null;
  busy: boolean;
  onResolve: () => void;
}) {
  // The bar must react to the prop: the conversation pane is built once
  // (Solid's Show evaluates its children untracked), so a plain early
  // return would read the prop a single time at mount and a gap detected
  // while the conversation is already open would never show (acceptance ④).
  return (
    <Show when={props.throughSequence !== null}>
      <div class="flex items-center justify-between gap-3 border-b border-amber-500/25 bg-amber-500/10 px-6 py-2 text-[12.5px] text-[var(--warning)]">
        <span>{t("gap.notice")}</span>
        <button
          type="button"
          disabled={props.busy}
          onClick={() => props.onResolve()}
          class="flex-shrink-0 cursor-pointer rounded-md border border-amber-500/40 bg-amber-500/[0.18] px-2.5 py-0.5 text-[11.5px] font-medium text-[var(--warning)] hover:bg-amber-500/[0.28] disabled:cursor-wait disabled:opacity-50"
        >
          {props.busy ? t("gap.resolving") : t("gap.resolve")}
        </button>
      </div>
    </Show>
  );
}
