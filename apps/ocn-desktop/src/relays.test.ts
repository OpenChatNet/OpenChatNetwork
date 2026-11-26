// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): what the status column says
// for a relay that is gone, and that the page keeps reading while it is
// open, are rendering outcomes.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { RelayViewDto } from "./bindings";
import { t } from "./i18n";
import { flush, installDomStubs, mountApp, titledButton, type CommandTable } from "./testShell";

installDomStubs();

const relay = (n: number, over: Partial<RelayViewDto> = {}): RelayViewDto => ({
  peerId: String(n).repeat(64),
  shortId: String(n).repeat(8),
  label: null,
  blocked: false,
  connected: false,
  rttMs: null,
  role: "",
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

afterEach(() => vi.useRealTimers());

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

  it("has no measure-all button: the page measures by itself", async () => {
    const { root } = await openRelays({ relay_panel: () => [relay(1)] });

    const page = root.querySelector("main") as HTMLElement;
    const buttons = [...page.querySelectorAll("button")].map((b) => b.textContent);
    expect(buttons).toEqual([t("relays.block")]);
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
});
