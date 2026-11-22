// cache_gap warning bar (prototype .cache-gap-bar): shown while a
// sequence gap is detected in the open conversation, with a button
// that triggers the resolve_gap command.
export default function GapBar(props: {
  throughSequence: number | null;
  busy: boolean;
  onResolve: () => void;
}) {
  if (props.throughSequence === null) return null;
  return (
    <div class="flex items-center justify-between border-b border-amber-500/25 bg-amber-500/10 px-6 py-2 text-[12.5px] text-[var(--warning)]">
      <span>
        检测到消息序列缺口 (cache_gap: 至 seq {props.throughSequence}
        ，可能由中继轮换或离线导致)
      </span>
      <button
        type="button"
        disabled={props.busy}
        onClick={() => props.onResolve()}
        class="cursor-pointer rounded-md border border-amber-500/40 bg-amber-500/[0.18] px-2.5 py-0.5 text-[11.5px] font-medium text-[var(--warning)] hover:bg-amber-500/[0.28] disabled:cursor-wait disabled:opacity-50"
      >
        {props.busy ? "补齐中..." : "从备用中继补齐"}
      </button>
    </div>
  );
}
