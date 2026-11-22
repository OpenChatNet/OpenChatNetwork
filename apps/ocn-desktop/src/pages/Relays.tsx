import { For, Show, createSignal, onMount } from "solid-js";
import { cmd, errorMessage, type RelayViewDto } from "../bindings";
import { roleLabel } from "../mapping";

// Relay network panel (R14): rows identify relays by fingerprint
// (shortId) only — multiaddrs/addresses are never rendered. The
// primary/backup role chip is a local routing derivation computed in
// Rust from the send-relay order, not a property of the relay node.
// Label editing has no service API (deferred to V1.1) — labels render
// read-only. ISP is unknown to the client and stays "未知".

const SECONDARY_BTN =
  "cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";

function rttText(relay: RelayViewDto): string {
  if (relay.blocked) return "--";
  return relay.rttMs === null ? "未测" : `${relay.rttMs} ms`;
}

function rttClass(relay: RelayViewDto): string {
  if (relay.blocked || relay.rttMs === null) return "text-[var(--text-muted)]";
  return relay.rttMs < 80 ? "text-[var(--success)]" : "text-[var(--warning)]";
}

export default function Relays() {
  const [relays, setRelays] = createSignal<RelayViewDto[]>([]);
  const [error, setError] = createSignal("");
  const [loadError, setLoadError] = createSignal("");
  const [measuring, setMeasuring] = createSignal(false);
  const [measureStatus, setMeasureStatus] = createSignal("");

  const refresh = async () => {
    try {
      setRelays(await cmd.relayPanel());
    } catch (e) {
      setLoadError(errorMessage(e));
    }
  };

  onMount(() => void refresh());

  /** Measure RTT for every unblocked relay (prototype: measure-all).
   * A single relay failure does not abort the sweep. */
  const measureAll = async () => {
    setMeasuring(true);
    setMeasureStatus("");
    setError("");
    let failures = 0;
    let lastError: unknown = null;
    try {
      for (const relay of relays()) {
        if (relay.blocked) continue;
        try {
          await cmd.measureRtt(relay.peerId);
        } catch (e) {
          failures += 1;
          lastError = e;
        }
      }
      await refresh();
      setMeasureStatus(
        failures === 0
          ? "已完成 measure_rtt 测速"
          : `测速完成，${failures} 个中继失败`,
      );
      if (lastError !== null) setError(errorMessage(lastError));
    } finally {
      setMeasuring(false);
    }
  };

  const toggleBlocked = async (relay: RelayViewDto) => {
    setError("");
    try {
      await cmd.setRelayBlocked(relay.peerId, !relay.blocked);
      await refresh();
    } catch (e) {
      setError(errorMessage(e));
    }
  };

  return (
    <main class="flex flex-1 flex-col gap-6 overflow-y-auto bg-[var(--bg-app)] px-9 py-7">
      <div class="flex items-start justify-between gap-4">
        <div>
          <h1 class="text-xl font-semibold tracking-tight">中继网络面板 (Relay Panel)</h1>
          <p class="mt-1 text-[13px] text-[var(--text-secondary)]">
            消息经由多中继路由并受 MLS 端到端加密保护；当前版本不启用直连与 WebRTC。
          </p>
        </div>
        <button
          type="button"
          disabled={measuring()}
          onClick={() => void measureAll()}
          class="flex-shrink-0 cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50"
        >
          {measuring() ? "测速中..." : "测量全部 RTT (measure_rtt)"}
        </button>
      </div>

      <section class="rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <Show when={loadError()}>
          <div class="mb-3 text-[12.5px] text-[var(--danger)]">{loadError()}</div>
        </Show>
        <Show when={measureStatus()}>
          <div class="mb-3 text-[12px] text-[var(--text-secondary)]">{measureStatus()}</div>
        </Show>
        <Show when={error()}>
          <div class="mb-3 text-[12px] text-[var(--danger)]">{error()}</div>
        </Show>
        <table class="w-full text-left text-[13px]">
          <thead>
            <tr class="border-b border-[var(--border)] text-[11.5px] uppercase tracking-wide text-[var(--text-muted)]">
              <th class="py-2.5 pr-3 font-medium">角色</th>
              <th class="py-2.5 pr-3 font-medium">节点</th>
              <th class="py-2.5 pr-3 font-medium">运营商</th>
              <th class="py-2.5 pr-3 font-medium">RTT</th>
              <th class="py-2.5 pr-3 font-medium">状态</th>
              <th class="py-2.5 text-right font-medium">操作 (set_relay_blocked)</th>
            </tr>
          </thead>
          <tbody>
            <For each={relays()}>
              {(relay) => (
                <tr class="border-b border-[var(--border)] last:border-b-0">
                  <td class="py-3 pr-3">
                    <Show when={roleLabel(relay.role) !== ""}>
                      <span
                        class={`inline-flex rounded-full px-2 py-0.5 text-[11px] font-semibold ${
                          relay.role === "primary"
                            ? "bg-[var(--accent-soft)] text-[var(--accent)]"
                            : "bg-[var(--bg-hover)] text-[var(--text-secondary)]"
                        }`}
                      >
                        {roleLabel(relay.role)}
                      </span>
                    </Show>
                  </td>
                  <td class="py-3 pr-3">
                    <div class="font-mono text-[12.5px] text-[var(--text-primary)]">
                      {relay.shortId}
                    </div>
                    <div class="mt-0.5 text-[11px] text-[var(--text-muted)]">
                      {relay.label ?? "未命名"}
                    </div>
                  </td>
                  <td class="py-3 pr-3 text-[var(--text-muted)]">未知</td>
                  <td class={`py-3 pr-3 font-mono text-[12.5px] ${rttClass(relay)}`}>
                    {rttText(relay)}
                  </td>
                  <td class="py-3 pr-3">
                    <Show
                      when={!relay.blocked}
                      fallback={
                        <span class="text-[12.5px] text-[var(--danger)]">已屏蔽</span>
                      }
                    >
                      <span class="text-[12.5px] text-[var(--success)]">● 可用</span>
                    </Show>
                  </td>
                  <td class="py-3 text-right">
                    <button
                      type="button"
                      onClick={() => void toggleBlocked(relay)}
                      class={
                        relay.blocked
                          ? SECONDARY_BTN
                          : "cursor-pointer rounded-lg border border-[var(--danger)] px-3 py-2 text-[12.5px] font-medium text-[var(--danger)] hover:bg-[var(--danger)]/10"
                      }
                    >
                      {relay.blocked ? "解除屏蔽" : "手动屏蔽"}
                    </button>
                  </td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
        <Show when={!loadError() && relays().length === 0}>
          <div class="py-6 text-center text-[12.5px] text-[var(--text-muted)]">
            暂无中继数据
          </div>
        </Show>
      </section>
    </main>
  );
}
