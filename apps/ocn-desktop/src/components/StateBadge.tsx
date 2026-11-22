import { stateLabel } from "../mapping";

// R0 -> R4 relay-state pill (prototype .state-badge / .state-R{n}).
const STATE_STYLE: Record<number, string> = {
  0: "bg-slate-400/15 text-[var(--text-secondary)]",
  1: "bg-amber-500/15 text-[var(--warning)]",
  2: "bg-[var(--accent-soft)] text-[var(--accent)]",
  4: "bg-emerald-500/15 text-[var(--success)]",
};

export default function StateBadge(props: { state: number }) {
  const known = () => props.state in STATE_STYLE;
  return (
    <span
      class={`inline-flex items-center gap-1 rounded px-1.5 py-px text-[10px] font-semibold ${
        STATE_STYLE[props.state] ?? "bg-[var(--bg-surface)] text-[var(--text-muted)]"
      }`}
    >
      {known() ? `R${props.state} ${stateLabel(props.state)}` : stateLabel(props.state)}
    </span>
  );
}
