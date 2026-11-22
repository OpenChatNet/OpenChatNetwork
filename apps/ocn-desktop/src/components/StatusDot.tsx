import { Show, createSignal, onCleanup, onMount } from "solid-js";
import { cmd, onServiceStatus, type StatusDto } from "../bindings";

// Service health indicator (R13): the Rust pump resets the failure
// streak on any success; this component only renders the reported
// consecutiveFailures count — 0 green, 1-2 amber, >=3 red. It is the
// single owner of the `service://status` subscription (App.tsx
// subscribes only to service://fatal and chat://event).

/** green <= 0 failures, amber 1-2, red >= 3 (R13). */
function levelOf(failures: number): "ok" | "warn" | "down" {
  if (failures <= 0) return "ok";
  if (failures <= 2) return "warn";
  return "down";
}

const DOT_STYLE: Record<"ok" | "warn" | "down", string> = {
  ok: "bg-[var(--success)]",
  warn: "bg-[var(--warning)]",
  down: "bg-[var(--danger)]",
};

const TEXT_STYLE: Record<"ok" | "warn" | "down", string> = {
  ok: "text-[var(--success)]",
  warn: "text-[var(--warning)]",
  down: "text-[var(--danger)]",
};

const COPY: Record<"ok" | "warn" | "down", string> = {
  ok: "服务正常",
  warn: "链路不稳",
  down: "连接异常",
};

export default function StatusDot() {
  const [status, setStatus] = createSignal<StatusDto | null>(null);

  onMount(() => {
    // Seed immediately, then track pushes.
    void cmd.serviceStatus().then(setStatus).catch(() => setStatus(null));
    const statusP = onServiceStatus((s) => setStatus(s));
    onCleanup(() => void statusP.then((unlisten) => unlisten()));
  });

  const title = () => {
    const s = status();
    if (!s) return "后台服务状态未知";
    const err = s.lastError ? `；最近错误: ${s.lastError}` : "";
    return `${COPY[levelOf(s.consecutiveFailures)]}；已连接中继 ${s.connectedRelays}${err}`;
  };

  return (
    <div
      class="flex w-full flex-col items-center gap-1"
      title={title()}
      data-testid="status-dot"
    >
      <Show
        when={status()}
        fallback={<span class="h-2.5 w-2.5 rounded-full bg-[var(--text-muted)]" />}
      >
        {(s) => {
          const level = levelOf(s().consecutiveFailures);
          return (
            <span class="flex flex-col items-center gap-1">
              <span class={`h-2.5 w-2.5 rounded-full ${DOT_STYLE[level]}`} />
              <span class={`text-[10px] font-medium ${TEXT_STYLE[level]}`}>
                {COPY[level]}
                <Show when={s().consecutiveFailures > 0}>
                  {" "}
                  {s().consecutiveFailures} 次
                </Show>
              </span>
            </span>
          );
        }}
      </Show>
    </div>
  );
}
