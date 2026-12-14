// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): the status label the user
// reads while the service is looking for relays is a rendering outcome.
import { describe, expect, it } from "vitest";
import type { StatusDto } from "./bindings";
import { t } from "./i18n";
import { flush, installDomStubs, mountApp } from "./testShell";

installDomStubs();

const status = (over: Partial<StatusDto>): StatusDto => ({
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

const label = (root: HTMLElement) =>
  (root.querySelector('[data-testid="status-dot"] span span:last-child')?.textContent ?? "").trim();

describe("status dot", () => {
  it("says the relays are being searched, then goes back to the link count", async () => {
    const app = await mountApp({ service_status: () => status({ searchingRelays: true }) });
    const dot = app.root.querySelector('[data-testid="status-dot"]') as HTMLElement;
    expect(label(app.root)).toBe(t("status.searching"));
    expect(dot.getAttribute("title")).toContain(t("status.searching"));

    app.emit("service://status", status({ connectedRelays: 2 }));
    await flush();
    expect(label(app.root)).toBe(t("status.connected"));

    app.emit("service://status", status({}));
    await flush();
    expect(label(app.root)).toBe(t("status.offline"));
  });

  it("keeps the failure label over the search label", async () => {
    const app = await mountApp({
      service_status: () => status({ searchingRelays: true, consecutiveFailures: 3 }),
    });
    expect(label(app.root)).toContain(t("status.down"));
  });

  it("says LAN discovery was turned on by the fallback while nothing is linked", async () => {
    const app = await mountApp({
      service_status: () => status({ lanDiscovery: true, lanDiscoveryAuto: true }),
    });
    const dot = app.root.querySelector('[data-testid="status-dot"]') as HTMLElement;
    expect(label(app.root)).toBe(t("status.lanFallbackShort"));
    expect(dot.getAttribute("title")).toContain(t("status.lanFallback"));
    // A relay linked (a LAN one, most likely): back to the link count, and
    // the tooltip stops claiming no public relay linked.
    app.emit("service://status", status({ connectedRelays: 1, lanDiscovery: true, lanDiscoveryAuto: true }));
    await flush();
    expect(label(app.root)).toBe(t("status.connected"));
    expect(dot.getAttribute("title")).not.toContain(t("status.lanFallback"));
    // The user's own switch is not news.
    app.emit("service://status", status({ lanDiscovery: true }));
    await flush();
    expect(label(app.root)).toBe(t("status.offline"));
  });
});
