import { For, Show, createSignal, onCleanup, onMount } from "solid-js";
import { cmd, errorCode, errorMessage, onServiceStatus, type RelayViewDto, type StatusDto } from "../bindings";
import BootstrapEditor from "../components/BootstrapEditor";
import { lanErrorCopy } from "../mapping";
import { t } from "../i18n";

const SECONDARY_BTN =
  "cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";

/** How often the open page re-reads the panel (link state and RTT). */
const REFRESH_MS = 5_000;

/** The LAN discovery switch as the service reports it (docs/13 §9.2). */
type LanState = { enabled: boolean; auto: boolean };

function lanOf(s: StatusDto): LanState {
  return { enabled: s.lanDiscovery, auto: s.lanDiscoveryAuto };
}

const LAN_SWITCH_TRACK =
  "relative h-[22px] w-[40px] shrink-0 cursor-pointer rounded-full border border-[var(--border-strong)] disabled:cursor-not-allowed disabled:opacity-50";
const LAN_SWITCH_KNOB =
  "absolute left-[1px] top-[1px] h-[18px] w-[18px] rounded-full bg-[var(--text-primary)] transition-transform";

function roleText(role: RelayViewDto["role"]): string {
  if (role === "primary") return t("relays.rolePrimary");
  if (role === "backup") return t("relays.roleBackup");
  return "";
}

// A blocked relay is not measured, and a sample only arrives while it is
// under 30 s old, so "--" means the relay did not answer the last probe.
function rttText(relay: RelayViewDto): string {
  if (relay.blocked) return "--";
  return relay.rttMs === null ? "--" : `${relay.rttMs} ms`;
}

function rttClass(relay: RelayViewDto): string {
  if (relay.blocked || relay.rttMs === null) return "text-[var(--text-muted)]";
  return relay.rttMs < 80 ? "text-[var(--success)]" : "text-[var(--warning)]";
}

/** The last panel the shell answered. A page that comes back shows it at
 *  once, until its own read lands: a search's result arrives by status
 *  event now, but the page's next read is still a round trip away. */
let lastPanel: RelayViewDto[] = [];

/** The list goes with the session it was read in: nothing of the last one
 *  is on the page after the lock. */
export function forgetRelays(): void {
  lastPanel = [];
}

export default function Relays() {
  const [relays, setRelays] = createSignal<RelayViewDto[]>(lastPanel);
  const [error, setError] = createSignal("");
  const [loadError, setLoadError] = createSignal("");
  // True once this page's first read answered, well or not: until then an
  // empty list is a read still out, not "no relay found".
  const [read, setRead] = createSignal(false);
  // True while this page's own search request is in flight.
  const [requesting, setRequesting] = createSignal(false);
  // True while the service itself is searching (startup, the periodic
  // retry), reported through `service://status`.
  const [serviceSearching, setServiceSearching] = createSignal(false);
  // The LAN discovery switch follows the service, not what was asked for:
  // the startup fallback shows as on too, with its own line.
  const [lan, setLan] = createSignal<LanState>({ enabled: false, auto: false });
  const [lanSwitching, setLanSwitching] = createSignal(false);
  const [lanError, setLanError] = createSignal("");
  // LAN direct file transfer (spec 2026-12-12 §8): its own switch, and how
  // many direct-capable apps were found — the usual fault is "not found".
  const [direct, setDirect] = createSignal(false);
  const [directPeers, setDirectPeers] = createSignal(0);
  const [directSwitching, setDirectSwitching] = createSignal(false);
  const [directError, setDirectError] = createSignal("");

  // Whatever is shown is what the next mount starts from; a list the
  // shell did not answer is an empty one there.
  const show = (rows: RelayViewDto[]) => setRelays((lastPanel = rows ?? []));

  const refresh = async () => {
    try {
      show(await cmd.relayPanel());
      setLoadError("");
    } catch (e) {
      // Two-tier copy: the page only says the list did not load; the
      // reason goes to the console, for whoever is debugging.
      console.warn(`relay panel read failed: ${errorMessage(e)}`);
      setLoadError(t("relays.loadFailed"));
    } finally {
      setRead(true);
    }
  };

  // The status column is a snapshot: keep reading it while the page is open.
  onMount(() => {
    void refresh();
    const timer = setInterval(() => void refresh(), REFRESH_MS);
    // Unreadable status (no service yet): the switch simply stays off.
    void cmd
      .serviceStatus()
      .then((s) => {
        setLan(lanOf(s));
        setDirect(s.lanDirect);
        setDirectPeers(s.lanDirectPeers ?? 0);
      })
      .catch(() => {});
    let wasSearching = false;
    const statusP = onServiceStatus((s) => {
      // A search that just ended — the page's own or the service's —
      // may have changed the list: read it now, not at the next poll.
      if (wasSearching && !s.searchingRelays) void refresh();
      wasSearching = s.searchingRelays;
      setServiceSearching(s.searchingRelays);
      // A switch that moved without us (the startup fallback, another
      // window) makes a stale refusal line obsolete.
      if (s.lanDiscovery !== lan().enabled) setLanError("");
      setLan(lanOf(s));
      if (s.lanDirect !== direct()) setDirectError("");
      setDirect(s.lanDirect);
      setDirectPeers(s.lanDirectPeers ?? 0);
    });
    onCleanup(() => {
      clearInterval(timer);
      void statusP.then((unlisten) => unlisten());
    });
  });

  const searching = () => requesting() || serviceSearching();
  const linkedCount = () => relays().filter((r) => r.connected).length;

  // The page's button: one search now. The service searches by itself at
  // startup and on its tick; this is for when the user does not want to
  // wait. The reply is the panel the shell has — the search runs in the
  // service and reports its end as a status event, which is what reads
  // the list it brought.
  const runSearch = async () => {
    setError("");
    setRequesting(true);
    try {
      await cmd.discoverRelays();
      // A search that was already over before the reply came (nothing to
      // find, every sweep failed at once) leaves no "it ended" event to
      // wait for: read the list now.
      const status = await cmd.serviceStatus().catch(() => null);
      if (!status?.searchingRelays) await refresh();
      setLoadError("");
    } catch (e) {
      // Two-tier copy: the page only says it did not finish; the reason
      // goes to the console and the shell's log.
      const reason = `discover relays failed: code=${errorCode(e) || "(none)"} message=${errorMessage(e)}`;
      console.warn(reason);
      void cmd.pageLog(reason).catch(() => {});
      setError(t("relays.searchFailed"));
    } finally {
      setRequesting(false);
    }
  };

  // Remove is for a relay that holds no link (the shell refuses one that
  // does): it leaves the list, with any saved preference; nothing is
  // remembered against it, so discovery finds it again once it answers.
  const removeRelay = async (relay: RelayViewDto) => {
    setError("");
    try {
      show(await cmd.removeRelay(relay.peerId));
      setLoadError("");
    } catch (e) {
      // Two-tier copy: the reason stays in the console.
      console.warn("remove relay failed:", e);
      setError(t("relays.removeFailed"));
    }
  };

  const stateText = () => {
    // A read still out says the same as a search: the answer is coming.
    if (searching() || !read()) return t("relays.searching");
    if (loadError()) return "";
    if (relays().length === 0) return t("relays.noneFound");
    return t("relays.summary", { total: relays().length, linked: linkedCount() });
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
      const reason = `set relay blocked failed: code=${errorCode(e) || "(none)"} message=${errorMessage(e)}`;
      console.warn(reason);
      void cmd.pageLog(reason).catch(() => {});
      setError(t("relays.blockFailed"));
    }
  };

  // The user's switch (docs/13 §9.2). What the page shows afterwards is
  // what the service says it did, read back; a refusal keeps the switch.
  const toggleLan = async () => {
    setLanError("");
    setLanSwitching(true);
    try {
      await cmd.setLanDiscovery(!lan().enabled);
      const s = await cmd.serviceStatus();
      setLan(lanOf(s));
    } catch (e) {
      setLanError(lanErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setLanSwitching(false);
    }
  };

  // Same shape as the discovery switch: what the page shows afterwards is
  // what the service says it did, read back; a refusal keeps the switch.
  const toggleDirect = async () => {
    setDirectError("");
    setDirectSwitching(true);
    try {
      await cmd.setLanDirect(!direct());
      const s = await cmd.serviceStatus();
      setDirect(s.lanDirect);
      setDirectPeers(s.lanDirectPeers ?? 0);
    } catch (e) {
      setDirectError(lanErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setDirectSwitching(false);
    }
  };

  return (
    <main class="flex flex-1 flex-col gap-6 overflow-y-auto bg-[var(--bg-app)] px-9 py-7">
      <div>
        <h1 class="text-xl font-semibold tracking-tight">{t("relays.title")}</h1>
        <p class="mt-1 text-[13px] text-[var(--text-secondary)]">
          {t("relays.subtitle")}
        </p>
      </div>

      <div class="flex items-center justify-between gap-4">
        <p
          data-testid="relay-search-state"
          role="status"
          class="min-w-0 text-[12.5px] text-[var(--text-secondary)]"
        >
          {stateText()}
        </p>
        <button
          type="button"
          data-testid="relay-search"
          disabled={searching()}
          onClick={() => void runSearch()}
          class={SECONDARY_BTN}
        >
          {linkedCount() === 0 ? t("relays.connect") : t("relays.search")}
        </button>
      </div>

      <section class="rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <Show when={loadError()}>
          <div class="mb-3 text-[12.5px] text-[var(--danger)]">{loadError()}</div>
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
                    <Show when={relay.lan}>
                      <span
                        data-testid="relay-lan"
                        class="ml-1 inline-flex rounded-full bg-[var(--bg-hover)] px-2 py-0.5 text-[11px] font-semibold text-[var(--text-secondary)]"
                      >
                        {t("relays.lanTag")}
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
                  <td
                    data-testid="relay-rtt"
                    class={`py-3 pr-3 font-mono text-[12.5px] ${rttClass(relay)}`}
                  >
                    {rttText(relay)}
                  </td>
                  <td data-testid="relay-status" class="py-3 pr-3">
                    <Show
                      when={!relay.blocked}
                      fallback={
                        <span class="text-[12.5px] text-[var(--danger)]">{t("relays.blocked")}</span>
                      }
                    >
                      <Show
                        when={relay.connected}
                        fallback={
                          <span class="text-[12.5px] text-[var(--text-muted)]">
                            {t("relays.disconnected")}
                          </span>
                        }
                      >
                        <span class="text-[12.5px] text-[var(--success)]">{t("relays.connected")}</span>
                      </Show>
                    </Show>
                  </td>
                  <td class="py-3 text-right">
                    <div class="flex items-center justify-end gap-2">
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
                      <Show when={!relay.connected}>
                        <button
                          type="button"
                          data-testid="relay-remove"
                          title={t("relays.removeTip")}
                          onClick={() => void removeRelay(relay)}
                          class="cursor-pointer rounded-lg px-2.5 py-2 text-[12.5px] font-medium text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--danger)]"
                        >
                          {t("relays.remove")}
                        </button>
                      </Show>
                    </div>
                  </td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </section>

      <section
        data-testid="lan-discovery"
        class="rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5"
      >
        <div class="flex items-start justify-between gap-4">
          <div>
            <h2 class="text-[14px] font-semibold text-[var(--text-primary)]">{t("relays.lan.title")}</h2>
            <p class="mt-1.5 max-w-[560px] text-[12px] leading-relaxed text-[var(--text-secondary)]">
              {t("relays.lan.about")}
            </p>
          </div>
          <button
            type="button"
            role="switch"
            data-testid="lan-switch"
            aria-label={t("relays.lan.switch")}
            aria-checked={lan().enabled}
            disabled={lanSwitching()}
            onClick={() => void toggleLan()}
            class={`${LAN_SWITCH_TRACK} ${lan().enabled ? "bg-[var(--accent)]" : "bg-[var(--bg-hover)]"}`}
          >
            <span class={`${LAN_SWITCH_KNOB} ${lan().enabled ? "translate-x-[18px]" : "translate-x-0"}`} />
          </button>
        </div>
        <Show when={lan().auto}>
          <p data-testid="lan-auto-notice" role="status" class="mt-2 text-[12px] text-[var(--warning)]">
            {t("relays.lan.autoNotice")}
          </p>
        </Show>
        <Show when={lanError()}>
          <div data-testid="lan-error" class="mt-2 text-[12px] text-[var(--danger)]">
            {lanError()}
          </div>
        </Show>
      </section>

      <section
        data-testid="lan-direct"
        class="rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5"
      >
        <div class="flex items-start justify-between gap-4">
          <div>
            <h2 class="text-[14px] font-semibold text-[var(--text-primary)]">{t("relays.direct.title")}</h2>
            <p class="mt-1.5 max-w-[560px] text-[12px] leading-relaxed text-[var(--text-secondary)]">
              {t("relays.direct.hint")}
            </p>
            <p class="mt-1.5 text-[12px] leading-relaxed text-[var(--text-secondary)]">{t("relays.direct.firewall")}</p>
          </div>
          <button
            type="button"
            role="switch"
            data-testid="lan-direct-switch"
            aria-label={t("relays.direct.title")}
            aria-checked={direct()}
            disabled={directSwitching()}
            onClick={() => void toggleDirect()}
            class={`${LAN_SWITCH_TRACK} ${direct() ? "bg-[var(--accent)]" : "bg-[var(--bg-hover)]"}`}
          >
            <span class={`${LAN_SWITCH_KNOB} ${direct() ? "translate-x-[18px]" : "translate-x-0"}`} />
          </button>
        </div>
        <p data-testid="lan-direct-found" role="status" class="mt-2 text-[12px] text-[var(--text-secondary)]">
          {directPeers() > 0 ? t("relays.direct.found", { count: directPeers() }) : t("relays.direct.foundNone")}
        </p>
        <Show when={directError()}>
          <div data-testid="lan-direct-error" class="mt-2 text-[12px] text-[var(--danger)]">
            {directError()}
          </div>
        </Show>
      </section>

      <BootstrapEditor />
    </main>
  );
}
