import { For, Show, createSignal, onMount } from "solid-js";
import { cmd, errorMessage, type RelayViewDto } from "../bindings";
import { t } from "../i18n";

const SECONDARY_BTN =
  "cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";

function roleText(role: RelayViewDto["role"]): string {
  if (role === "primary") return t("relays.rolePrimary");
  if (role === "backup") return t("relays.roleBackup");
  return "";
}

function rttText(relay: RelayViewDto): string {
  if (relay.blocked) return "--";
  return relay.rttMs === null ? t("relays.untested") : `${relay.rttMs} ms`;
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
          ? t("relays.measureOk")
          : t("relays.measurePartial", { n: failures }),
      );
      if (lastError !== null) setError(errorMessage(lastError));
    } finally {
      setMeasuring(false);
    }
  };

  const unblockedCount = () => relays().filter((r) => !r.blocked).length;

  const toggleBlocked = async (relay: RelayViewDto) => {
    setError("");
    if (!relay.blocked && unblockedCount() <= 1) {
      setError(t("relays.keepOneError"));
      return;
    }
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
          <h1 class="text-xl font-semibold tracking-tight">{t("relays.title")}</h1>
          <p class="mt-1 text-[13px] text-[var(--text-secondary)]">
            {t("relays.subtitle")}
          </p>
        </div>
        <button
          type="button"
          disabled={measuring()}
          onClick={() => void measureAll()}
          class="flex-shrink-0 cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50"
        >
          {measuring() ? t("relays.measuring") : t("relays.measureAll")}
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
              <th class="py-2.5 pr-3 font-medium">{t("relays.colRole")}</th>
              <th class="py-2.5 pr-3 font-medium">{t("relays.colNode")}</th>
              <th class="py-2.5 pr-3 font-medium">{t("relays.colRtt")}</th>
              <th class="py-2.5 pr-3 font-medium">{t("relays.colStatus")}</th>
              <th class="py-2.5 text-right font-medium">{t("relays.colAction")}</th>
            </tr>
          </thead>
          <tbody>
            <For each={relays()}>
              {(relay) => (
                <tr class="border-b border-[var(--border)] last:border-b-0">
                  <td class="py-3 pr-3">
                    <Show when={roleText(relay.role) !== ""}>
                      <span
                        class={`inline-flex rounded-full px-2 py-0.5 text-[11px] font-semibold ${
                          relay.role === "primary"
                            ? "bg-[var(--accent-soft)] text-[var(--accent)]"
                            : "bg-[var(--bg-hover)] text-[var(--text-secondary)]"
                        }`}
                      >
                        {roleText(relay.role)}
                      </span>
                    </Show>
                  </td>
                  <td class="py-3 pr-3">
                    <div class="font-mono text-[12.5px] text-[var(--text-primary)]">
                      {relay.shortId}
                    </div>
                    <div class="mt-0.5 text-[11px] text-[var(--text-muted)]">
                      {relay.label ?? t("relays.unnamed")}
                    </div>
                  </td>
                  <td class={`py-3 pr-3 font-mono text-[12.5px] ${rttClass(relay)}`}>
                    {rttText(relay)}
                  </td>
                  <td class="py-3 pr-3">
                    <Show
                      when={!relay.blocked}
                      fallback={
                        <span class="text-[12.5px] text-[var(--danger)]">{t("relays.blocked")}</span>
                      }
                    >
                      <span class="text-[12.5px] text-[var(--success)]">{t("relays.available")}</span>
                    </Show>
                  </td>
                  <td class="py-3 text-right">
                    <button
                      type="button"
                      disabled={!relay.blocked && unblockedCount() <= 1}
                      title={!relay.blocked && unblockedCount() <= 1 ? t("relays.keepOneTip") : undefined}
                      onClick={() => void toggleBlocked(relay)}
                      class={
                        relay.blocked
                          ? SECONDARY_BTN
                          : "cursor-pointer rounded-lg border border-[var(--danger)] px-3 py-2 text-[12.5px] font-medium text-[var(--danger)] hover:bg-[var(--danger)]/10 disabled:cursor-not-allowed disabled:opacity-40"
                      }
                    >
                      {relay.blocked ? t("relays.unblock") : t("relays.block")}
                    </button>
                  </td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
        <Show when={!loadError() && relays().length === 0}>
          <div class="py-6 text-center text-[12.5px] text-[var(--text-muted)]">
            {t("relays.empty")}
          </div>
        </Show>
      </section>
    </main>
  );
}
