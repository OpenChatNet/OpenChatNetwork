import { Show, createSignal, onCleanup, onMount } from "solid-js";
import { cmd, onServiceStatus, type StatusDto } from "../bindings";
import { t } from "../i18n";

function levelOf(s: StatusDto): "ok" | "warn" | "down" {
  if (s.consecutiveFailures >= 3) return "down";
  if (s.consecutiveFailures > 0 || s.connectedRelays === 0) return "warn";
  return "ok";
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

function labelOf(s: StatusDto): string {
  const level = levelOf(s);
  if (level === "ok") return t("status.connected");
  if (level === "down") return t("status.down");
  if (s.searchingRelays) return t("status.searching");
  // The startup fallback turned LAN discovery on and nothing linked yet
  // (docs/13 §9.2): say that rather than a bare "no relays".
  if (s.lanDiscoveryAuto && s.connectedRelays === 0) return t("status.lanFallbackShort");
  return s.connectedRelays === 0 ? t("status.offline") : t("status.unstable");
}

export default function StatusDot(props: { onClick?: () => void }) {
  const [status, setStatus] = createSignal<StatusDto | null>(null);

  onMount(() => {
    void cmd.serviceStatus().then(setStatus).catch(() => setStatus(null));
    const statusP = onServiceStatus((s) => setStatus(s));
    onCleanup(() => void statusP.then((unlisten) => unlisten()));
  });

  const title = () => {
    const s = status();
    if (!s) return t("status.unknown");
    // After the label: the fallback's notice (only while it still applies:
    // nothing linked yet), then the last error.
    const lan = s.lanDiscoveryAuto && s.connectedRelays === 0 ? t("status.lanFallback") : "";
    const err = s.lastError ? t("status.lastError", { err: s.lastError }) : "";
    return t("status.tooltip", { label: labelOf(s), count: s.connectedRelays, err: lan + err });
  };

  return (
    <button
      type="button"
      onClick={() => props.onClick?.()}
      class="flex w-full cursor-pointer flex-col items-center gap-1 rounded-lg py-1 hover:bg-[var(--bg-hover)]"
      title={title()}
      aria-label={t("status.aria")}
      data-testid="status-dot"
    >
      <Show
        when={status()}
        fallback={<span class="h-2.5 w-2.5 rounded-full bg-[var(--text-muted)]" />}
      >
        {(s) => {
          const level = levelOf(s());
          return (
            <span class="flex flex-col items-center gap-1">
              <span class={`h-2.5 w-2.5 rounded-full ${DOT_STYLE[level]}`} />
              <span class={`text-[10px] font-medium ${TEXT_STYLE[level]}`}>
                {labelOf(s())}
                <Show when={s().consecutiveFailures > 0}>
                  {" "}
                  {t("status.times", { n: s().consecutiveFailures })}
                </Show>
              </span>
            </span>
          );
        }}
      </Show>
    </button>
  );
}
