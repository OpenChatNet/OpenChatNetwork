// @vitest-environment jsdom
// Component test: the received-invites section (spec 2026-11-29 §6/§7) — the
// badge, the row, accept opening the chat, decline, right-click delete on
// a declined row, and the invite_received re-read.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { InviteRequestDto } from "./bindings";
import { t } from "./i18n";
import { flush, flushUntil, GROUP, installDomStubs, mountApp, titledButton, type CommandTable } from "./testShell";

installDomStubs();

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const SENDER = "12".repeat(32);
const OTHER = "34".repeat(32);

const REQUEST: InviteRequestDto = {
  kind: "welcome",
  senderDevicePk: SENDER,
  shortId: "a1b2c3",
  inviterUserId: "cd".repeat(32),
  nickname: "Ada",
  greeting: null,
  createdAtMs: Date.now() - 60_000,
  status: "pending",
};
const DECLINED: InviteRequestDto = { ...REQUEST, senderDevicePk: OTHER, nickname: null, inviterUserId: null, status: "declined" };

const byId = (root: Element, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;
const buttonById = (root: Element, id: string) => byId(root, id) as HTMLButtonElement | null;
const rows = (root: Element) => root.querySelectorAll<HTMLElement>('[data-testid="invite-request-row"]');
const rightClick = (el: Element) =>
  el.dispatchEvent(new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 40, clientY: 90 }));

/** Open the contacts page over the given command answers. */
async function openContacts(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() => [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")));
  titledButton(app.root, t("nav.contacts")).click();
  await flush();
  return app;
}

describe("invite requests", () => {
  it("counts the received pending requests on the badge, and nothing for an invite we sent", async () => {
    const none = await openContacts({ invite_requests: () => [] });
    expect(byId(none.root, "pinned-badge")).toBeNull();
    expect(rows(none.root)).toHaveLength(0);
    const some = await openContacts({ invite_requests: () => [REQUEST, DECLINED] });
    expect(byId(some.root, "pinned-badge")?.textContent).toBe("1");
  });

  it("shows who asked: nickname · short id, or the short id alone; declined has no buttons", async () => {
    const { root } = await openContacts({ invite_requests: () => [REQUEST, DECLINED] });
    expect(root.textContent).toContain(t("contacts.receivedTitle"));
    const listed = rows(root);
    expect(listed).toHaveLength(2);
    expect(byId(listed[0], "invite-request-title")?.textContent).toBe("Ada · a1b2c3");
    expect(listed[0].textContent).toContain(t("contacts.requestLine"));
    expect(byId(listed[0], "invite-accept")?.textContent).toBe(t("contacts.accept"));
    expect(byId(listed[0], "invite-decline")?.textContent).toBe(t("contacts.decline"));
    expect(byId(listed[1], "invite-request-title")?.textContent).toBe("a1b2c3");
    expect(byId(listed[1], "invite-request-declined")?.textContent).toBe(t("contacts.declined"));
    expect(byId(listed[1], "invite-accept")).toBeNull();
  });

  it("shows the words an application came with, and nothing for a welcome without one", async () => {
    const applied: InviteRequestDto = { ...REQUEST, kind: "request", greeting: "Hi, it's Ada — we met at the meetup" };
    const { root } = await openContacts({ invite_requests: () => [applied, DECLINED] });
    const listed = rows(root);
    expect(byId(listed[0], "invite-request-greeting")?.textContent).toBe("Hi, it's Ada — we met at the meetup");
    expect(byId(listed[1], "invite-request-greeting")).toBeNull();
  });

  it("accept opens the new conversation, and the row is gone", async () => {
    const accept = vi.fn(() => [{ type: "contact_joined", groupId: GROUP }]);
    const list = vi.fn(() => (accept.mock.calls.length === 0 ? [REQUEST] : []));
    const { root } = await openContacts({ accept_invite: accept, invite_requests: list });
    byId(root, "invite-accept")!.click();
    await flushUntil(() => (root.textContent ?? "").includes(t("chats.e2eeBanner")));
    expect(accept).toHaveBeenCalledWith({ senderDevicePk: SENDER });
    await flushUntil(() => rows(root).length === 0);
    expect(root.textContent).not.toContain("Ada · a1b2c3");
  });

  it("disables both buttons while the decision is in flight", async () => {
    let answer: (events: unknown[]) => void = () => {};
    const { root } = await openContacts({
      invite_requests: () => [REQUEST],
      accept_invite: () => new Promise((resolve) => { answer = resolve; }),
    });
    byId(root, "invite-accept")!.click();
    await flush();
    expect(buttonById(root, "invite-accept")?.disabled).toBe(true);
    expect(buttonById(root, "invite-decline")?.disabled).toBe(true);
    answer([]);
    await flush();
    expect(buttonById(root, "invite-accept")?.disabled).toBe(false);
  });

  it("an accept failure keeps the row with the friendly line; the detail is console-only", async () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    const { root } = await openContacts({
      invite_requests: () => [REQUEST],
      accept_invite: () => Promise.reject({ code: "accept_failed", message: "mls: BadEnvelope" }),
    });
    byId(root, "invite-accept")!.click();
    await flushUntil(() => byId(root, "invite-accept-error") !== null);
    expect(byId(root, "invite-accept-error")?.textContent).toBe(t("contacts.acceptFailed"));
    expect(root.textContent).not.toContain("BadEnvelope");
    expect(rows(root)).toHaveLength(1);
    expect(error).toHaveBeenCalled();
  });

  it("an expired applicant card answers the card_expired line; the detail is console-only", async () => {
    // The fix is a new card from the applicant (spec 2026-11-29 §7.5),
    // not "ask them to invite you again"; the request stays pending.
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    const { root } = await openContacts({
      invite_requests: () => [REQUEST],
      accept_invite: () => Promise.reject({ code: "card_expired", message: "card: expired at 123" }),
    });
    byId(root, "invite-accept")!.click();
    await flushUntil(() => byId(root, "invite-accept-error") !== null);
    expect(byId(root, "invite-accept-error")?.textContent).toBe(t("friends.request.cardExpired"));
    expect(root.textContent).not.toContain("expired at 123");
    expect(rows(root)).toHaveLength(1);
    expect(error).toHaveBeenCalled();
  });

  it("a decline failure shows the generic line; the detail is console-only", async () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    const { root } = await openContacts({
      invite_requests: () => [REQUEST],
      decline_invite: () => Promise.reject({ code: "store_failed", message: "store: raw detail" }),
    });
    byId(root, "invite-decline")!.click();
    await flushUntil(() => byId(root, "invite-accept-error") !== null);
    expect(byId(root, "invite-accept-error")?.textContent).toBe(t("contacts.error.generic"));
    expect(root.textContent).not.toContain("raw detail");
    expect(rows(root)).toHaveLength(1);
    expect(error).toHaveBeenCalled();
  });

  it("one decision per request: A in flight does not free B, and B's buttons stay down until B answers", async () => {
    let answerAccept: (events: unknown[]) => void = () => {};
    let answerDecline: (value: unknown) => void = () => {};
    const SECOND: InviteRequestDto = { ...REQUEST, senderDevicePk: OTHER, nickname: "Bob", inviterUserId: null, status: "pending" };
    const { root } = await openContacts({
      invite_requests: () => [REQUEST, SECOND],
      accept_invite: () => new Promise((resolve) => { answerAccept = resolve; }),
      decline_invite: () => new Promise((resolve) => { answerDecline = resolve; }),
    });
    const acceptA = buttonById(rows(root)[0], "invite-accept")!;
    const declineA = buttonById(rows(root)[0], "invite-decline")!;
    const acceptB = buttonById(rows(root)[1], "invite-accept")!;
    const declineB = buttonById(rows(root)[1], "invite-decline")!;
    acceptA.click();
    await flush();
    expect(acceptA.disabled).toBe(true);
    expect(declineA.disabled).toBe(true);
    expect(acceptB.disabled).toBe(false);
    declineB.click();
    await flush();
    expect(acceptB.disabled).toBe(true);
    expect(declineB.disabled).toBe(true);
    // A's answer must not re-enable B, whose decline is still in flight.
    answerAccept([]);
    await flush();
    expect(acceptA.disabled).toBe(false);
    expect(acceptB.disabled).toBe(true);
    answerDecline(undefined);
    await flush();
    expect(acceptB.disabled).toBe(false);
    expect(declineB.disabled).toBe(false);
  });

  it("a request decided elsewhere is re-read without a word", async () => {
    const list = vi.fn().mockReturnValueOnce([REQUEST]).mockReturnValue([]);
    const { root } = await openContacts({
      invite_requests: list,
      accept_invite: () => Promise.reject({ code: "not_pending", message: "gone" }),
    });
    byId(root, "invite-accept")!.click();
    await flushUntil(() => rows(root).length === 0);
    expect(byId(root, "invite-accept-error")).toBeNull();
    expect(root.textContent).not.toContain("gone");
  });

  it("decline asks the shell, and the row comes back declined", async () => {
    const decline = vi.fn(() => undefined);
    const list = vi.fn(() => (decline.mock.calls.length === 0 ? [REQUEST] : [DECLINED]));
    const { root } = await openContacts({ decline_invite: decline, invite_requests: list });
    byId(root, "invite-decline")!.click();
    await flushUntil(() => byId(root, "invite-request-declined") !== null);
    expect(decline).toHaveBeenCalledWith({ senderDevicePk: SENDER });
  });

  it("right-click offers Delete on a declined row only, and deletes without a confirm", async () => {
    const remove = vi.fn(() => undefined);
    const list = vi.fn(() => (remove.mock.calls.length === 0 ? [REQUEST, DECLINED] : [REQUEST]));
    const { root } = await openContacts({ delete_invite_request: remove, invite_requests: list });
    rightClick(rows(root)[0]);
    await flush();
    expect(byId(root, "context-menu")).toBeNull();
    rightClick(rows(root)[1]);
    await flush();
    const entry = byId(root, "context-menu-delete-invite-request");
    expect(entry?.textContent).toBe(t("contextMenu.deleteInviteRequest"));
    entry!.click();
    await flushUntil(() => rows(root).length === 1);
    expect(remove).toHaveBeenCalledWith({ senderDevicePk: OTHER });
  });

  it("an application says so in its own words", async () => {
    const { root } = await openContacts({ invite_requests: () => [{ ...REQUEST, kind: "request" }] });
    const row = rows(root)[0];
    expect(row.textContent).toContain(t("friends.request.title"));
    expect(row.textContent).not.toContain(t("contacts.requestLine"));
    expect(byId(row, "invite-accept")).not.toBeNull();
  });

  it("an invite_received event reads the list again", async () => {
    const list = vi.fn().mockReturnValueOnce([]).mockReturnValue([REQUEST]);
    const { root, emit } = await openContacts({ invite_requests: list });
    expect(byId(root, "pinned-badge")).toBeNull();
    emit("chat://event", { type: "invite_received", senderDevicePk: SENDER });
    await flushUntil(() => byId(root, "pinned-badge") !== null);
    expect(byId(root, "pinned-badge")?.textContent).toBe("1");
    expect(list).toHaveBeenCalledTimes(2);
  });

  it("a failed read keeps the last list and the page", async () => {
    // Review Focus #5: the service went away between two reads.
    let fail = false;
    const list = vi.fn(() => (fail ? Promise.reject({ code: "service_down", message: "boom" }) : [REQUEST]));
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root, emit } = await openContacts({ invite_requests: list });
    expect(byId(root, "pinned-badge")?.textContent).toBe("1");
    fail = true;
    emit("chat://event", { type: "invite_received", senderDevicePk: SENDER });
    await flushUntil(() => list.mock.calls.length === 2);
    await flush();
    expect(byId(root, "pinned-badge")?.textContent).toBe("1");
    expect(rows(root)).toHaveLength(1);
    expect(root.textContent).toContain(t("contacts.addTitle"));
    expect(root.textContent).not.toContain("boom");
    expect(warn).toHaveBeenCalled();
  });
});
