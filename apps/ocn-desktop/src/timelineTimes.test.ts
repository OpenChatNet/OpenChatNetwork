// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): where a time divider lands
// and that bubbles carry no clock of their own are rendering outcomes.
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  buttonNamed,
  flush,
  flushUntil,
  installDomStubs,
  mountApp,
  type CommandTable,
} from "./testShell";
import { setLocalePref } from "./i18n";

installDomStubs();

const at = (year: number, month: number, day: number, hours: number, minutes: number) =>
  new Date(year, month, day, hours, minutes).getTime();

const message = (localSeq: number, createdAtMs: number, inbound = true) => ({
  localSeq,
  kind: "chat",
  body: `message ${localSeq}`,
  inbound,
  state: 2,
  acks: inbound ? 0 : 1,
  media: null,
  createdAtMs,
  senderUserId: null,
  senderName: null,
  senderAvatarUpdatedAtMs: null,
  groupInvite: null,
  systemEvent: null,
  actorUserId: null,
  actorName: null,
  fromName: null,
  newName: null,
});

// Oldest first, as the timeline command returns them: a week-old message,
// one yesterday, then today at 14:00, two minutes later (same group), and
// 14:07 (a five-minute gap opens a new group).
const TIMELINE = [
  message(1, at(2026, 10, 20, 9, 5)),
  message(2, at(2026, 10, 25, 10, 0)),
  message(3, at(2026, 10, 26, 14, 0)),
  message(4, at(2026, 10, 26, 14, 2)),
  message(5, at(2026, 10, 26, 14, 7), false),
];

const peerShown = (root: HTMLElement) =>
  [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"));

const dividers = (root: HTMLElement) =>
  [...root.querySelectorAll('[data-testid="time-divider"]')].map((d) => d.textContent);

async function openTimeline(commands: CommandTable = {}) {
  const app = await mountApp({ timeline: () => TIMELINE, ...commands });
  await flushUntil(() => peerShown(app.root));
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app;
}

afterEach(() => {
  vi.useRealTimers();
  setLocalePref("auto");
});

describe("timeline time dividers", () => {
  it("shows a centered time before the first message and again only after a five-minute gap", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(at(2026, 10, 26, 15, 0));
    setLocalePref("zh-CN");
    const { root } = await openTimeline();

    expect(dividers(root)).toEqual(["11月20日 09:05", "昨天 10:00", "14:00", "14:07"]);
    // The message inside the first group carries no time of its own.
    expect(root.textContent).not.toContain("14:02");
  });

  it("keeps the send state and the delivered tick on my bubbles", async () => {
    setLocalePref("zh-CN");
    const { root } = await openTimeline();

    expect(root.textContent).toContain("message 5");
    expect(root.textContent).toContain("✓");
  });

  it("follows the interface language", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(at(2026, 10, 26, 15, 0));
    setLocalePref("en");
    const { root } = await openTimeline();

    expect(dividers(root)).toEqual(["Nov 20, 09:05", "Yesterday 10:00", "14:00", "14:07"]);
  });
});
