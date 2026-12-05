// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): the expired line, the jump
// button, the disabled send and the kept draft are rendering outcomes.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto } from "./bindings";
import { t } from "./i18n";
import {
  buttonNamed,
  flush,
  flushUntil,
  GROUP,
  installDomStubs,
  mountApp,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const conversation = (over: Partial<ConversationDto> = {}): ConversationDto => ({
  groupId: GROUP,
  kind: "dm",
  displayName: "Peer",
  remark: null,
  pendingPeer: false,
  lastMessagePreview: null,
  lastMessageKind: null,
  lastMessageInbound: null,
  lastMessageAtMs: null,
  inviteExpiresAtMs: null,
  peerUserId: "cd".repeat(32),
  profileUpdatedAtMs: null,
  localAvatarUpdatedAtMs: null,
  ticketExpired: false,
  hidden: false,
  memberCount: 0,
  isOwner: false,
  removed: 0,
  lastMessageSenderName: null,
  lastMessageSystemEvent: null,
  ...over,
});

const byId = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

const listShown = (app: { root: HTMLElement }) =>
  [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"));

async function openChat(c: ConversationDto, commands: CommandTable = {}) {
  const app = await mountApp({ conversations: () => [c], ...commands });
  // The startup probe is a chain of IPC round trips; wait for the list.
  await flushUntil(() => listShown(app));
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app;
}

const composer = (root: HTMLElement) => root.querySelector("textarea") as HTMLTextAreaElement;

function type(root: HTMLElement, text: string) {
  const el = composer(root);
  el.value = text;
  el.dispatchEvent(new Event("input", { bubbles: true }));
}

describe("an expired conversation", () => {
  it("shows the line and the jump button, keeps the draft and disables send", async () => {
    const { root } = await openChat(conversation({ ticketExpired: true }));

    expect(byId(root, "ticket-expired")?.textContent).toBe(t("chats.ticketExpired"));
    expect(byId(root, "ticket-expired-action")?.textContent).toBe(t("chats.ticketExpiredAction"));

    type(root, "still here");
    await flush();
    expect(composer(root).value).toBe("still here");
    expect(buttonNamed(root, t("chats.send")).disabled).toBe(true);
    // A draft must not light the button the send can never use.
    expect(buttonNamed(root, t("chats.send")).className).toContain("text-[var(--text-muted)]");
  });

  it("carries no badge in the list", async () => {
    const app = await mountApp({ conversations: () => [conversation({ ticketExpired: true })] });
    await flushUntil(() => listShown(app));

    expect(byId(app.root, "conversation-badge")).toBeNull();
    expect(app.root.textContent).not.toContain(t("chats.ticketExpired"));
  });

  it("jumps to the contacts page from the button", async () => {
    const { root } = await openChat(conversation({ ticketExpired: true }));

    byId(root, "ticket-expired-action")!.click();
    await flush();

    expect(byId(root, "pinned-entry")).not.toBeNull();
  });

  it("shows the line, not an error, when the send is refused with ticket_expired", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat(conversation(), {
      send_message: () =>
        Promise.reject({ code: "ticket_expired", message: "route ticket expired: raw detail" }),
    });

    type(root, "hello");
    await flush();
    buttonNamed(root, t("chats.send")).click();
    await flush();

    expect(byId(root, "ticket-expired")?.textContent).toBe(t("chats.ticketExpired"));
    expect(composer(root).value).toBe("hello");
    expect(buttonNamed(root, t("chats.send")).disabled).toBe(true);
    expect(root.textContent).not.toContain("raw detail");
    expect(root.textContent).not.toContain("route ticket");
    expect(warn.mock.calls.some((args) => String(args[0]).includes("ticket_expired"))).toBe(true);
  });

  it("offers no retry while the line is up: nothing this side sends gets through", async () => {
    const { root } = await openChat(conversation({ ticketExpired: true }), {
      timeline: () => [{ localSeq: 7, kind: "chat", body: "never left", inbound: false, state: 3, acks: 0, media: null, createdAtMs: 1 }],
      retry_message: () => 7,
    });
    expect(root.querySelector('[data-testid="retry-message"]')).toBeNull();
  });

  it("shows the line, not an error, when a gap resolve is refused with ticket_expired", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const app = await openChat(conversation(), {
      resolve_gap: () =>
        Promise.reject({ code: "ticket_expired", message: "route ticket expired: raw detail" }),
    });
    app.emit("chat://event", { type: "gap_detected", groupId: GROUP, throughSequence: 833 });
    await flush();

    buttonNamed(app.root, t("gap.resolve")).click();
    await flush();

    expect(byId(app.root, "ticket-expired")?.textContent).toBe(t("chats.ticketExpired"));
    expect(app.root.textContent).not.toContain("raw detail");
    expect(app.root.textContent).not.toContain("route ticket");
    expect(warn.mock.calls.some((args) => String(args[0]).includes("ticket_expired"))).toBe(true);
  });
});

describe("a healthy conversation", () => {
  it("has neither the line nor the button, and sends", async () => {
    const { root } = await openChat(conversation());

    expect(byId(root, "ticket-expired")).toBeNull();
    expect(byId(root, "ticket-expired-action")).toBeNull();
    type(root, "hi");
    await flush();
    expect(buttonNamed(root, t("chats.send")).disabled).toBe(false);
  });

  it("sends a failed message again from the bubble, and says so in friendly words when that fails", async () => {
    const { root } = await openChat(conversation(), {
      timeline: () => [{ localSeq: 7, kind: "chat", body: "never left", inbound: false, state: 3, acks: 0, media: null, createdAtMs: 1 }],
      retry_message: () => Promise.reject({ code: "no_relays", message: "no relay is reachable: raw detail" }),
    });
    byId(root, "retry-message")!.click();
    await flush();

    expect(root.textContent).toContain(t("chats.retry.noRelays"));
    expect(root.textContent).not.toContain("raw detail");
  });
});
