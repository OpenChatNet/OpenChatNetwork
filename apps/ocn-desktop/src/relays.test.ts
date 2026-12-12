// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): what the status column says
// for a relay that is gone, and that the page keeps reading while it is
// open, are rendering outcomes.
import { afterEach, describe, expect, it, vi } from "vitest";
import { type RelayViewDto, type StatusDto } from "./bindings";
import { t } from "./i18n";
import { forgetRelays } from "./pages/Relays";
import { flush, flushUntil, installDomStubs, mountApp, titledButton, type CommandTable } from "./testShell";

installDomStubs();

const relay = (n: number, over: Partial<RelayViewDto> = {}): RelayViewDto => ({
  peerId: String(n).repeat(64),
  shortId: String(n).repeat(8),
  label: null,
  blocked: false,
  connected: false,
  rttMs: null,
  role: "",
  lan: false,
  ...over,
});

const texts = (root: HTMLElement, id: string) =>
  [...root.querySelectorAll(`[data-testid="${id}"]`)].map((cell) => cell.textContent);

async function openRelays(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  titledButton(app.root, t("nav.relays")).click();
  await flush();
  return app;
}

afterEach(() => {
  // The list the page remembers outlives a mount, so not a test.
  forgetRelays();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe("relay page", () => {
  it("says blocked, connected, or not connected, from the live link", async () => {
    const { root } = await openRelays({
      relay_panel: () => [
        relay(1, { blocked: true }),
        relay(2, { connected: true, rttMs: 42 }),
        relay(3),
      ],
    });

    expect(texts(root, "relay-status")).toEqual([
      t("relays.blocked"),
      t("relays.connected"),
      t("relays.disconnected"),
    ]);
  });

  it("shows the fresh latency, and -- for a relay that did not answer", async () => {
    const { root } = await openRelays({
      relay_panel: () => [
        relay(1, { blocked: true, rttMs: 42 }),
        relay(2, { connected: true, rttMs: 42 }),
        relay(3),
        // Connected but silent: no sample replaces the one before.
        relay(4, { connected: true }),
      ],
    });

    expect(texts(root, "relay-rtt")).toEqual(["--", "42 ms", "--", "--"]);
  });

  const searchButton = (root: HTMLElement) =>
    root.querySelector('[data-testid="relay-search"]') as HTMLButtonElement;
  const stateText = (root: HTMLElement) =>
    (root.querySelector('[data-testid="relay-search-state"]')?.textContent ?? "");

  const status = (over: Partial<StatusDto> = {}): StatusDto => ({
    connectedRelays: 0,
    searchingRelays: false,
    consecutiveFailures: 0,
    lastError: null,
    lanDiscovery: false,
    lanDiscoveryAuto: false,
    lanDirect: false,
    lanDirectPeers: 0,
    ...over,
  });

  it("has no measure-all button: the page measures by itself", async () => {
    const { root } = await openRelays({ relay_panel: () => [relay(1)] });

    // Plus the bootstrap editor's two (below the table), and the LAN
    // discovery and LAN direct transfer switches between them (no text:
    // their state is aria-checked).
    const page = root.querySelector("main") as HTMLElement;
    const buttons = [...page.querySelectorAll("button")].map((b) => b.textContent);
    expect(buttons).toEqual([
      t("relays.connect"),
      t("relays.block"),
      t("relays.remove"),
      "",
      "",
      t("relays.bootstrap.save"),
      t("relays.bootstrap.reset"),
    ]);
  });

  const lanSwitch = (root: HTMLElement) =>
    root.querySelector('[data-testid="lan-switch"]') as HTMLButtonElement;
  const lanText = (root: HTMLElement, id: string) =>
    (root.querySelector(`[data-testid="${id}"]`)?.textContent ?? "");
  const lanChecked = (root: HTMLElement) => lanSwitch(root).getAttribute("aria-checked");

  it("tags a relay found on the local network, and only that one", async () => {
    const { root } = await openRelays({
      relay_panel: () => [relay(1, { lan: true, connected: true }), relay(2)],
    });
    const tags = [...root.querySelectorAll('[data-testid="relay-lan"]')].map((el) => el.textContent);
    expect(tags).toEqual([t("relays.lanTag")]);
  });

  it("shows the LAN discovery switch as the service reports it, and points out an automatic start", async () => {
    const app = await openRelays({
      service_status: () => status({ lanDiscovery: true, lanDiscoveryAuto: true }),
    });
    await flushUntil(() => lanChecked(app.root) === "true");
    expect(lanText(app.root, "lan-auto-notice")).toBe(t("relays.lan.autoNotice"));

    // The user's own switch is on without being news.
    app.emit("service://status", status({ lanDiscovery: true }));
    await flush();
    expect(lanChecked(app.root)).toBe("true");
    expect(lanText(app.root, "lan-auto-notice")).toBe("");
    // And a status event turns it off again.
    app.emit("service://status", status({}));
    await flush();
    expect(lanChecked(app.root)).toBe("false");
  });

  it("sends the LAN switch through the shell and shows what the service answers", async () => {
    const asked: boolean[] = [];
    let on = false;
    const app = await openRelays({
      service_status: () => status({ lanDiscovery: on }),
      set_lan_discovery: (args) => {
        asked.push(Boolean(args?.enabled));
        on = true;
        return null;
      },
    });
    await flushUntil(() => lanChecked(app.root) === "false");
    lanSwitch(app.root).click();
    await flushUntil(() => lanChecked(app.root) === "true");
    expect(asked).toEqual([true]);
    expect(lanText(app.root, "lan-auto-notice")).toBe("");
    expect(lanText(app.root, "lan-error")).toBe("");
  });

  it("words a refused LAN switch in a friendly line and keeps the raw reason off the page", async () => {
    const app = await openRelays({
      set_lan_discovery: () =>
        Promise.reject({ code: "lan_discovery", message: "bind 0.0.0.0:5353 failed" }),
    });
    lanSwitch(app.root).click();
    await flushUntil(() => lanText(app.root, "lan-error") !== "");
    expect(lanText(app.root, "lan-error")).toBe(t("relays.lan.startFailed"));
    expect(app.root.textContent).not.toContain("5353");
    // Refused: the switch did not move.
    expect(lanChecked(app.root)).toBe("false");
  });

  it("clears a stale LAN refusal once the switch state actually moves", async () => {
    const app = await openRelays({
      set_lan_discovery: () =>
        Promise.reject({ code: "lan_discovery", message: "bind 0.0.0.0:5353 failed" }),
    });
    lanSwitch(app.root).click();
    await flushUntil(() => lanText(app.root, "lan-error") !== "");

    // The service turned the switch on by itself (the startup fallback):
    // the old "could not be turned on" is no longer news.
    app.emit("service://status", status({ lanDiscovery: true }));
    await flush();
    expect(lanText(app.root, "lan-error")).toBe("");
    expect(lanChecked(app.root)).toBe("true");
  });

  const directSwitch = (root: HTMLElement) =>
    root.querySelector('[data-testid="lan-direct-switch"]') as HTMLButtonElement;
  const directChecked = (root: HTMLElement) => directSwitch(root).getAttribute("aria-checked");
  const directText = (root: HTMLElement, id: string) =>
    (root.querySelector(`[data-testid="${id}"]`)?.textContent ?? "");

  it("the_LAN_direct_switch_follows_the_service_and_shows_what_was_found", async () => {
    let on = false;
    const asked: boolean[] = [];
    const app = await openRelays({
      service_status: () => status({ lanDirect: on, lanDirectPeers: on ? 1 : 0 }),
      set_lan_direct: (args) => {
        asked.push(Boolean(args?.enabled));
        on = true;
        return null;
      },
    });
    await flushUntil(() => directChecked(app.root) === "false");
    expect(directText(app.root, "lan-direct-found")).toBe(t("relays.direct.foundNone"));
    directSwitch(app.root).click();
    await flushUntil(() => directChecked(app.root) === "true");
    expect(asked).toEqual([true]);
    expect(directText(app.root, "lan-direct-found")).toBe(t("relays.direct.found").replace("{count}", "1"));
    expect(directText(app.root, "lan-direct-error")).toBe("");
    // A status event moves it back off.
    app.emit("service://status", status({}));
    await flush();
    expect(directChecked(app.root)).toBe("false");
  });

  it("a_refused_LAN_direct_switch_keeps_its_place_and_says_so_in_a_friendly_line", async () => {
    const app = await openRelays({
      set_lan_direct: () => Promise.reject({ code: "lan_direct", message: "bind 0.0.0.0:0 failed" }),
    });
    directSwitch(app.root).click();
    await flushUntil(() => directText(app.root, "lan-direct-error") !== "");
    expect(directText(app.root, "lan-direct-error")).toBe(t("relays.direct.startFailed"));
    expect(app.root.textContent).not.toContain("0.0.0.0");
    expect(directChecked(app.root)).toBe("false");
    // The LAN discovery switch is a different one.
    expect(lanChecked(app.root)).toBe("false");
  });

  const rows = (root: HTMLElement) => [...root.querySelectorAll("tbody tr")] as HTMLElement[];
  const removeButton = (row: HTMLElement) =>
    row.querySelector('[data-testid="relay-remove"]') as HTMLButtonElement | null;
  // The block switch carries no test id: it is the row's button named Block.
  const blockButton = (root: HTMLElement, r: RelayViewDto) => {
    const row = rows(root).find((tr) => tr.textContent?.includes(r.shortId)) as HTMLElement;
    return [...row.querySelectorAll("button")].find(
      (b) => b.textContent === t("relays.block"),
    ) as HTMLButtonElement;
  };

  it("offers Remove on a relay without a link, and only there", async () => {
    // Acceptance 2026-11-28: a relay that went away stayed on the page
    // for good. One that holds a link is muted with Block, not removed.
    const { root } = await openRelays({
      relay_panel: () => [
        relay(1, { connected: true }),
        relay(2),
        relay(3, { blocked: true }),
      ],
    });

    expect(removeButton(rows(root)[0])).toBeNull();
    expect(removeButton(rows(root)[1])?.textContent).toBe(t("relays.remove"));
    expect(removeButton(rows(root)[2])?.textContent).toBe(t("relays.remove"));
  });

  it("removes the relay through the shell and shows the panel it answers", async () => {
    const removed: string[] = [];
    const { root } = await openRelays({
      relay_panel: () => [relay(1, { connected: true }), relay(2)],
      remove_relay: (args) => {
        removed.push(String(args?.peerId));
        return [relay(1, { connected: true })];
      },
    });

    removeButton(rows(root)[1])!.click();
    await flush();

    expect(removed).toEqual([relay(2).peerId]);
    expect(texts(root, "relay-status")).toEqual([t("relays.connected")]);
    expect(stateText(root)).toBe(t("relays.summary", { total: 1, linked: 1 }));
  });

  it("keeps the row and says so, in a friendly line, when the removal fails", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openRelays({
      relay_panel: () => [relay(2)],
      remove_relay: () => Promise.reject({ code: "relay_connected", message: "raw detail" }),
    });

    removeButton(rows(root)[0])!.click();
    await flush();

    expect(texts(root, "relay-status")).toEqual([t("relays.disconnected")]);
    expect(root.textContent).toContain(t("relays.removeFailed"));
    expect(root.textContent).not.toContain("raw detail");
  });

  it("a block switch that did not save says so in a friendly line and keeps the reason for the logs", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const lines: string[] = [];
    const raw = "relay link lost: stream reset";
    const app = await openRelays({
      // Two unblocked relays: the page refuses to block the only one left.
      relay_panel: () => [relay(1, { connected: true }), relay(2)],
      page_log: (args) => void lines.push(String(args?.message)),
      set_relay_blocked: () => Promise.reject(new Error(raw)),
    });
    blockButton(app.root, relay(1)).click();
    await flush();
    expect(app.root.textContent).toContain(t("relays.blockFailed"));
    expect(app.root.textContent).not.toContain("stream reset");
    expect(lines.some((line) => line.includes(raw))).toBe(true);
  });

  it("a list the shell did not read is a friendly line, not the raw error", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const app = await openRelays({
      relay_panel: () => Promise.reject(new Error("sqlite: database is locked")),
    });
    await flush();
    expect(app.root.textContent).toContain(t("relays.loadFailed"));
    expect(app.root.textContent).not.toContain("sqlite");
  });

  it("offers Connect with no relay linked, and Search again once one is", async () => {
    const offline = await openRelays({ relay_panel: () => [relay(1)] });
    expect(searchButton(offline.root).textContent).toBe(t("relays.connect"));

    // A blocked relay still holds its link: the network is reachable.
    const online = await openRelays({
      relay_panel: () => [relay(1, { connected: true }), relay(2)],
    });
    expect(searchButton(online.root).textContent).toBe(t("relays.search"));
  });

  it("says what is going on: searching, nothing found, or how many are linked", async () => {
    const none = await openRelays({ relay_panel: () => [] });
    expect(stateText(none.root)).toBe(t("relays.noneFound"));

    const some = await openRelays({
      relay_panel: () => [relay(1, { connected: true }), relay(2)],
    });
    expect(stateText(some.root)).toBe(t("relays.summary", { total: 2, linked: 1 }));

    // The pump's own search (startup, the 30 s tick) reaches the page as
    // a status event: say so, and keep the button from starting another.
    expect(searchButton(some.root).disabled).toBe(false);
    some.emit("service://status", status({ searchingRelays: true }));
    await flush();
    expect(stateText(some.root)).toBe(t("relays.searching"));
    expect(searchButton(some.root).disabled).toBe(true);
    some.emit("service://status", status({ connectedRelays: 1 }));
    await flush();
    expect(stateText(some.root)).toBe(t("relays.summary", { total: 2, linked: 1 }));
    expect(searchButton(some.root).disabled).toBe(false);
  });

  it("asks for a search and gets the answer from the status, not from the button's reply", async () => {
    let searches = 0;
    // The service is already searching when the button is used, so the
    // button's own fallback read does not fetch the list: only the
    // status event that says the search ended brings it in.
    let searching = true;
    const app = await openRelays({
      // The reply is the panel the shell has; the search runs in the
      // service and reports its start and its end as status events.
      relay_panel: () => (searches > 0 ? [relay(1, { connected: true })] : []),
      discover_relays: () => {
        searches += 1;
        return Promise.resolve([]);
      },
      service_status: () => status({ searchingRelays: searching }),
    });
    const button = searchButton(app.root);
    expect(stateText(app.root)).toBe(t("relays.noneFound"));

    button.click();
    await flush();
    expect(searches).toBe(1);
    // The service announces the search it started behind the reply.
    app.emit("service://status", status({ searchingRelays: true }));
    await flush();
    expect(button.disabled).toBe(true);
    expect(stateText(app.root)).toBe(t("relays.searching"));
    button.click();
    await flush();
    expect(searches, "no second search while one runs").toBe(1);

    // The search is over: the status says so, and the page reads the
    // list it brought without waiting for the five-second poll.
    searching = false;
    app.emit("service://status", status({ connectedRelays: 1 }));
    await flush();
    expect(button.disabled).toBe(false);
    expect(texts(app.root, "relay-status")).toEqual([t("relays.connected")]);
    expect(stateText(app.root)).toBe(t("relays.summary", { total: 1, linked: 1 }));
    expect(button.textContent).toBe(t("relays.search"));
  });

  it("reports a failed search in a friendly line, keeps the raw reason for the logs, and lets it be tried again", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const lines: string[] = [];
    const raw = "network request failed: find_providers: query did not complete in time";
    let searches = 0;
    const app = await openRelays({
      relay_panel: () => [relay(1, { connected: true }), relay(2, { connected: true })],
      page_log: (args) => void lines.push(String(args?.message)),
      discover_relays: () => {
        searches += 1;
        return Promise.reject(new Error(raw));
      },
    });
    searchButton(app.root).click();
    await flush();
    expect(searchButton(app.root).disabled).toBe(false);
    expect(app.root.textContent).toContain(t("relays.searchFailed"));
    expect(app.root.textContent).not.toContain("find_providers");
    // The search changed nothing: the list it was shown is still the list.
    expect(stateText(app.root)).toBe(t("relays.summary", { total: 2, linked: 2 }));
    // The reason is in the shell's log, for whoever reads it later.
    expect(lines[0]).toContain(raw);

    // Trying again is a new search, not the old refusal.
    searchButton(app.root).click();
    await flush();
    expect(searches).toBe(2);
  });

  it("re-reads the panel every five seconds while open, and stops on leaving", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    let reads = 0;
    const app = await openRelays({
      relay_panel: () => {
        reads += 1;
        return [relay(1)];
      },
    });
    expect(reads).toBe(1);

    await vi.advanceTimersByTimeAsync(5_000);
    expect(reads).toBe(2);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(reads).toBe(3);

    titledButton(app.root, t("nav.chats")).click();
    await flush();
    await vi.advanceTimersByTimeAsync(30_000);
    expect(reads).toBe(3);
  });

  // A panel read that stays out until the test ends it: any read is a round
  // trip, and while the first one is out the page must say "searching", not
  // "no relay found" (acceptance 2026-12-06: the page came back from another
  // page empty, and said no relay was found).
  const heldPanel = () => {
    let finish: (rows: RelayViewDto[]) => void = () => {};
    return {
      read: () => new Promise<RelayViewDto[]>((resolve) => void (finish = resolve)),
      finish: (rows: RelayViewDto[]) => finish(rows),
    };
  };

  it("says searching, not nothing found, while its first read is out", async () => {
    const panel = heldPanel();
    const app = await openRelays({ relay_panel: panel.read });
    expect(stateText(app.root)).toBe(t("relays.searching"));

    panel.finish([]);
    await flush();
    expect(stateText(app.root)).toBe(t("relays.noneFound"));
  });

  it("shows the list it read last as soon as the page comes back, before the new read lands", async () => {
    let held = false;
    const panel = heldPanel();
    const app = await openRelays({
      relay_panel: () => (held ? panel.read() : [relay(1, { connected: true })]),
    });
    expect(stateText(app.root)).toBe(t("relays.summary", { total: 1, linked: 1 }));

    titledButton(app.root, t("nav.chats")).click();
    await flush();
    held = true;
    titledButton(app.root, t("nav.relays")).click();
    await flush();
    // Back on the page with its read still out: the last list, at once.
    expect(texts(app.root, "relay-status")).toEqual([t("relays.connected")]);
    expect(stateText(app.root)).toBe(t("relays.searching"));

    panel.finish([relay(1), relay(2)]);
    await flush();
    expect(texts(app.root, "relay-status")).toEqual([t("relays.disconnected"), t("relays.disconnected")]);
    expect(stateText(app.root)).toBe(t("relays.summary", { total: 2, linked: 0 }));
  });

  it("forgets the last list with the lock: the next session starts from what it reads", async () => {
    let held = false;
    const panel = heldPanel();
    const app = await openRelays({
      relay_panel: () => (held ? panel.read() : [relay(1, { connected: true })]),
    });
    expect(rows(app.root)).toHaveLength(1);

    app.emit("app://locked", { reason: "manual" });
    await flush();
    // The page stays the selected one: the unlock mounts it again.
    held = true;
    app.emit("app://unlocked", null);
    await flush();
    // Nothing of the session before, and no claim that none was found.
    expect(rows(app.root)).toHaveLength(0);
    expect(stateText(app.root)).toBe(t("relays.searching"));

    panel.finish([relay(2)]);
    await flush();
    expect(texts(app.root, "relay-status")).toEqual([t("relays.disconnected")]);
  });
});
