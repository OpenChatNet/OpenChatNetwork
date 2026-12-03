// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): the remove confirmation,
// the card's failure line, and the disabled resend are rendering outcomes.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto } from "./bindings";
import { t } from "./i18n";
import {
  GROUP,
  buttonNamed,
  flush,
  flushUntil,
  installDomStubs,
  mountApp,
  type CommandTable,
} from "./testShell";

installDomStubs();

const pending = (over: Partial<ConversationDto> = {}): ConversationDto => ({
  groupId: GROUP,
  kind: "dm",
  displayName: "Robin",
  pendingPeer: true,
  lastMessagePreview: null,
  lastMessageKind: null,
  lastMessageInbound: null,
  lastMessageAtMs: null,
  inviteExpiresAtMs: Date.now() + 600_000,
  remark: null,
  peerUserId: null,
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

const named = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLButtonElement | null;

const shown = (app: { root: HTMLElement }) =>
  [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Robin"));

async function openPending(commands: CommandTable = {}) {
  const app = await mountApp({ conversations: () => [pending()], ...commands });
  // The startup probe is a chain of IPC round trips; wait for the list.
  await flushUntil(() => shown(app));
  buttonNamed(app.root, "Robin").click();
  await flush();
  return app;
}

afterEach(() => vi.useRealTimers());

describe("pending invite card", () => {
  it("offers Remove behind a confirmation, which Cancel closes", async () => {
    const { root } = await openPending();
    expect(named(root, "resend-invite")?.disabled).toBe(false);

    named(root, "remove-invite")!.click();
    await flush();
    expect(named(root, "remove-invite-confirm")).toBeTruthy();
    expect(root.textContent).toContain(t("chats.removeConfirmText"));
    expect(named(root, "remove-invite")).toBeNull();

    named(root, "remove-invite-cancel")!.click();
    await flush();
    expect(named(root, "remove-invite-confirm")).toBeNull();
    expect(named(root, "remove-invite")).toBeTruthy();
  });

  it("removes the invite once confirmed: the conversation leaves and the chat empties", async () => {
    const calls: string[] = [];
    let removed = false;
    const app = await mountApp({
      conversations: () => (removed ? [] : [pending()]),
      remove_pending_invite: (args) => {
        calls.push(String(args?.groupId));
        removed = true;
      },
    });
    await flushUntil(() => shown(app));
    buttonNamed(app.root, "Robin").click();
    await flush();

    named(app.root, "remove-invite")!.click();
    await flush();
    named(app.root, "remove-invite-confirm")!.click();
    await flushUntil(() => !app.root.textContent!.includes("Robin"));

    expect(calls).toEqual([GROUP]);
    expect(app.root.textContent).toContain(t("chats.emptyHint"));
  });

  it("keeps the confirmation open with friendly copy when the removal fails", async () => {
    const { root } = await openPending({
      remove_pending_invite: () =>
        Promise.reject({ code: "not_pending", message: "store: raw detail" }),
    });
    named(root, "remove-invite")!.click();
    await flush();
    named(root, "remove-invite-confirm")!.click();
    await flushUntil(() => named(root, "remove-invite-error") !== null);

    expect(named(root, "remove-invite-error")!.textContent).toBe(t("chats.remove.notPending"));
    expect(root.textContent).not.toContain("not_pending");
    expect(root.textContent).not.toContain("raw detail");
    expect(named(root, "remove-invite-confirm")).toBeTruthy();
  });

  it("shows friendly copy and no raw detail when the resend fails", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const { root } = await openPending({
        resend_invites: () =>
          Promise.reject({ code: "service_down", message: "raw resend detail" }),
      });
      named(root, "resend-invite")!.click();
      await flushUntil(() => root.textContent!.includes(t("chats.resend.failed")));

      expect(root.textContent).toContain(t("chats.resend.failed"));
      expect(root.textContent).not.toContain("service_down");
      expect(root.textContent).not.toContain("raw resend detail");
    } finally {
      warn.mockRestore();
    }
  });

  it("disables resend once the invite has expired, and keeps Remove", async () => {
    // Read the clock before the mount: the page's ticking clock takes its
    // initial reading when the component mounts, which is after the
    // conversations command runs.
    const ranOut = Date.now() - 1;
    const { root } = await openPending({
      conversations: () => [pending({ inviteExpiresAtMs: ranOut })],
    });
    expect(named(root, "resend-invite")?.disabled).toBe(true);
    expect(root.textContent).toContain(t("chats.resendExpiredHint"));
    expect(named(root, "remove-invite")?.disabled).toBe(false);
  });

  it("badges a pending conversation as expired once its invite has run out", async () => {
    // Read the clock before the mount (see the expiry test above).
    const ranOut = Date.now() - 1;
    const app = await mountApp({
      conversations: () => [pending({ inviteExpiresAtMs: ranOut })],
    });
    await flushUntil(() =>
      [...app.root.querySelectorAll('[data-testid="conversation-badge"]')].length > 0,
    );
    const badges = [...app.root.querySelectorAll('[data-testid="conversation-badge"]')];
    expect(badges.map((b) => b.textContent)).toEqual([t("chats.expiredBadge")]);
  });

  it("keeps the pending badge while the invite can still be accepted", async () => {
    const app = await mountApp({ conversations: () => [pending()] });
    await flushUntil(() =>
      [...app.root.querySelectorAll('[data-testid="conversation-badge"]')].length > 0,
    );
    const badges = [...app.root.querySelectorAll('[data-testid="conversation-badge"]')];
    expect(badges.map((b) => b.textContent)).toEqual([t("chats.pendingBadge")]);
  });

  it("turns the card expired on its own when the invite runs out", async () => {
    vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval"] });
    const { root } = await openPending({
      conversations: () => [pending({ inviteExpiresAtMs: Date.now() + 1_500 })],
    });
    expect(named(root, "resend-invite")?.disabled).toBe(false);

    vi.advanceTimersByTime(2_000);
    await flush();

    expect(named(root, "resend-invite")?.disabled).toBe(true);
    expect(root.textContent).toContain(t("chats.resendExpiredHint"));
  });

  it("shows the time left while the invite can still be accepted", async () => {
    // Three hours left. The expiry is fixed before the mount: the list
    // lambda is re-read after the page clock started, so a `Date.now()`
    // inside it would sit a few ms ahead of the clock and round to 4 h.
    const expiresAt = Date.now() + 3 * 3_600_000;
    const app = await mountApp({
      conversations: () => [pending({ inviteExpiresAtMs: expiresAt })],
    });
    await flushUntil(() => shown(app));
    buttonNamed(app.root, "Robin").click();
    await flush();
    expect(named(app.root, "pending-remaining")?.textContent).toBe(t("contacts.ttlHours", { n: 3 }));
  });

  it("shows no time left once the invite is expired", async () => {
    const app = await mountApp({
      conversations: () => [pending({ inviteExpiresAtMs: Date.now() - 1000 })],
    });
    await flushUntil(() => shown(app));
    buttonNamed(app.root, "Robin").click();
    await flush();
    expect(named(app.root, "pending-remaining")).toBeNull();
    expect(app.root.textContent).toContain(t("chats.resendExpiredHint"));
  });
});
