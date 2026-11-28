import { t } from "../i18n";

const STATE_STYLE: Record<number, string> = {
  0: "bg-slate-400/15 text-[var(--text-secondary)]",
  1: "bg-amber-500/15 text-[var(--warning)]",
  2: "bg-[var(--accent-soft)] text-[var(--accent)]",
  3: "bg-[var(--danger)]/15 text-[var(--danger)]",
  4: "bg-emerald-500/15 text-[var(--success)]",
};

export default function StateBadge(props: { state: number }) {
  const known = () => props.state in STATE_STYLE;
  const label = () => (known() ? t(`state.${props.state}`) : "·");
  const tip = () => (known() ? t(`state.${props.state}.tip`) : undefined);
  return (
    <span
      title={tip()}
      class={`inline-flex items-center gap-1 rounded px-1.5 py-px text-[10px] font-medium ${
        STATE_STYLE[props.state] ?? "bg-[var(--bg-surface)] text-[var(--text-muted)]"
      }`}
    >
      {label()}
    </span>
  );
}
