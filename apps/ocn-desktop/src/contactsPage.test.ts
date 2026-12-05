// @vitest-environment jsdom
// Component test: which panel is shown for which selection, and that
// selecting a contact does not leave the page, are rendering outcomes.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto, InviteRequestDto } from "./bindings";
import { shortHex } from "./mapping";
import { t } from "./i18n";
import {
  buttonNamed,
  flush,
  flushUntil,
  GROUP,
  installDomStubs,
  mountApp,
  stubClipboard,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const OTHER = "cd".repeat(32);
const FP = "11".repeat(32);

const REQUEST: InviteRequestDto = {
  kind: "welcome",
  senderDevicePk: "12".repeat(32),
  shortId: "a1b2c3",
  inviterUserId: "cd".repeat(32),
  nickname: "Ada",
  greeting: null,
  createdAtMs: Date.now() - 60_000,
  status: "pending",
};
const DECLINED: InviteRequestDto = { ...REQUEST, senderDevicePk: "34".repeat(32), nickname: null, inviterUserId: null, status: "declined" };

const contact = (over: Partial<ConversationDto> = {}): ConversationDto => ({
  groupId: GROUP,
  kind: "dm",
  displayName: "Alice",
  pendingPeer: false,
  lastMessagePreview: "hi",
  lastMessageKind: null,
  lastMessageInbound: null,
  lastMessageAtMs: 1,
  inviteExpiresAtMs: null,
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
const invite = (over: Partial<ConversationDto> = {}): ConversationDto =>
  contact({
    groupId: OTHER,
    displayName: "Robin",
    pendingPeer: true,
    lastMessagePreview: null,
    lastMessageKind: null,
    lastMessageInbound: null,
    lastMessageAtMs: null,
    inviteExpiresAtMs: Date.now() + 300_000,
    ...over,
  });

const byId = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

const listShown = (app: { root: HTMLElement }) =>
  [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Alice"));

/** Open the contacts page over the given list. */
async function openContacts(list: ConversationDto[], commands: CommandTable = {}) {
  const app = await mountApp({ conversations: () => list, ...commands });
  await flushUntil(() => listShown(app));
  titledButton(app.root, t("nav.contacts")).click();
  await flush();
  return app;
}

describe("contacts page", () => {
  it("pins New Friends with the number of received requests, and lists established contacts only", async () => {
    const { root } = await openContacts([contact(), invite()], { invite_requests: () => [REQUEST, DECLINED] });
    const pinned = byId(root, "pinned-entry")!;
    expect(pinned.textContent).toContain(t("contacts.newFriends"));
    // ★1: the badge counts what waits for OUR decision, not the invite we sent.
    expect(byId(root, "pinned-badge")?.textContent).toBe("1");
    // The active pinned entry's badge reads white on the solid row (V1.3.1 §2.2).
    expect(byId(root, "pinned-badge")?.className).toContain("bg-white");
    const rows = [...root.querySelectorAll("button")].filter((b) => (b.textContent ?? "").includes("Robin"));
    expect(rows).toHaveLength(0);
    // The identity card moved to the Me page (its modal keeps these keys).
    expect(root.textContent).not.toContain(t("contacts.copyCard"));
  });

  it("selects New Friends by default", async () => {
    const { root } = await openContacts([contact()]);
    expect(byId(root, "pinned-entry")?.className).toContain("bg-[var(--bg-row-active)]");
    expect(root.textContent).toContain(t("contacts.addTitle"));
    expect(byId(root, "contact-card")).toBeNull();
  });

  it("selecting a contact shows the card without leaving the page", async () => {
    const { root } = await openContacts([contact()], { session_fingerprint: () => FP });
    buttonNamed(root, "Alice").click();
    await flush();
    expect(byId(root, "contact-card")).not.toBeNull();
    expect(root.textContent).toContain(t("contacts.sendMessage"));
    expect(byId(root, "pinned-entry")?.className).not.toContain("bg-[var(--bg-row-active)]");
    // Still on the contacts page: the pinned entry is only rendered here.
    expect(byId(root, "pinned-entry")).not.toBeNull();
    expect(root.textContent).not.toContain(t("chats.e2eeBanner"));
  });

  it("Send a Message opens the conversation", async () => {
    const { root } = await openContacts([contact()], { session_fingerprint: () => FP, timeline: () => [] });
    buttonNamed(root, "Alice").click();
    await flush();
    byId(root, "send-message")!.click();
    await flush();
    expect(root.textContent).toContain(t("chats.e2eeBanner"));
    expect(byId(root, "contact-card")).toBeNull();
  });

  it("saves a remark and reads the list again", async () => {
    const calls: unknown[] = [];
    const { root } = await openContacts([contact()], {
      session_fingerprint: () => FP,
      rename_conversation: (args) => {
        calls.push(args);
        return null;
      },
    });
    buttonNamed(root, "Alice").click();
    await flush();
    const input = byId(root, "contact-remark") as HTMLInputElement;
    input.value = "Alice from work";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    byId(root, "remark-save")!.click();
    await flush();
    expect(calls).toEqual([{ groupId: GROUP, displayName: "Alice from work" }]);
    expect(byId(root, "remark-save")?.textContent).toBe(t("drawer.saved"));
  });

  it("starts the remark box from the remark, never from the shown name", async () => {
    const { root } = await openContacts(
      [contact({ displayName: "Alice", remark: null }), contact({ groupId: OTHER, displayName: "Bob", remark: "Uncle Bob" })],
      { session_fingerprint: () => FP },
    );
    buttonNamed(root, "Alice").click();
    await flush();
    expect((byId(root, "contact-remark") as HTMLInputElement).value).toBe("");
    buttonNamed(root, "Bob").click();
    await flush();
    expect((byId(root, "contact-remark") as HTMLInputElement).value).toBe("Uncle Bob");
  });

  it("shows the session fingerprint on the card: short, copy-all, expand", async () => {
    const clipboard = stubClipboard();
    const { root } = await openContacts([contact()], { session_fingerprint: () => FP });
    buttonNamed(root, "Alice").click();
    await flush();
    expect(byId(root, "fingerprint-short")?.textContent).toBe(shortHex(FP));
    byId(root, "copy-fingerprint")!.click();
    await flush();
    expect(clipboard.writes).toEqual([FP]);
    byId(root, "fingerprint-toggle")!.click();
    await flush();
    expect(byId(root, "fingerprint-full")?.textContent).toBe(FP);
  });

  it("New Friends lists pending invites with their time left and a remove button", async () => {
    const { root } = await openContacts([contact(), invite()]);
    const rows = root.querySelectorAll('[data-testid="pending-row"]');
    expect(rows).toHaveLength(1);
    expect(byId(root, "pending-ttl")?.textContent).toBe(t("contacts.ttlMinutes", { min: 5 }));
    expect(byId(root, "remove-invite")).not.toBeNull();
  });

  it("hides the sent-invites section when nothing is waiting for the other side", async () => {
    // Spec §7: a section without rows shows no title at all — the
    // received side already behaves this way.
    const { root } = await openContacts([contact()]);
    expect(root.textContent).not.toContain(t("contacts.pendingTitle"));

    const withInvite = await openContacts([contact(), invite()]);
    expect(withInvite.root.textContent).toContain(t("contacts.pendingTitle"));
    expect(withInvite.root.querySelectorAll('[data-testid="pending-row"]')).toHaveLength(1);
  });

  it("keeps the remove failure on screen when the list is re-read after it", async () => {
    // Every read hands back fresh objects, as the real app does.
    let reads = 0;
    const app = await mountApp({
      conversations: () => {
        reads += 1;
        return [contact(), invite()];
      },
      remove_pending_invite: () => Promise.reject({ code: "store_failed", message: "store: raw detail" }),
    });
    await flushUntil(() => listShown(app));
    const readsBefore = reads;
    titledButton(app.root, t("nav.contacts")).click();
    await flush();
    byId(app.root, "remove-invite")!.click();
    await flush();
    byId(app.root, "remove-invite-confirm")!.click();
    await flushUntil(() => reads > readsBefore);
    await flush();

    expect(byId(app.root, "remove-invite-error")?.textContent).toBe(t("chats.remove.failed"));
    expect(app.root.textContent).not.toContain("raw detail");
    expect(app.root.querySelectorAll('[data-testid="pending-row"]')).toHaveLength(1);
  });

  it("marks an expired invite as expired", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const { root } = await openContacts([invite({ inviteExpiresAtMs: Date.now() - 1000 })]);
    expect(byId(root, "pending-ttl")?.textContent).toBe(t("contacts.ttlExpired"));
  });

  it("shows days left once a day or more remains", async () => {
    const { root } = await openContacts([invite({ inviteExpiresAtMs: Date.now() + 47 * 3_600_000 })]);
    expect(byId(root, "pending-ttl")?.textContent).toBe(t("contacts.ttlDays", { n: 2 }));
  });

  it("does not read the identity card on this page any more", async () => {
    const calls: unknown[] = [];
    await openContacts([contact()], {
      my_qr: (args) => {
        calls.push(args);
        return { version: 1, size: 21, cells: new Array(441).fill(0), cardHex: "ab" };
      },
    });
    expect(calls).toEqual([]);
  });

  it("returns to New Friends when the open contact leaves the list", async () => {
    let list: ConversationDto[] = [contact(), contact({ groupId: OTHER, displayName: "Bob" })];
    const app = await mountApp({ conversations: () => list, session_fingerprint: () => FP });
    await flushUntil(() => listShown(app));
    titledButton(app.root, t("nav.contacts")).click();
    await flush();
    buttonNamed(app.root, "Alice").click();
    await flush();
    expect(byId(app.root, "contact-card")).not.toBeNull();

    list = [contact({ groupId: OTHER, displayName: "Bob" })];
    app.emit("chat://event", { type: "conversation_updated", groupId: GROUP });
    await flushUntil(() => byId(app.root, "contact-card") === null);
    expect(byId(app.root, "pinned-entry")?.className).toContain("bg-[var(--bg-row-active)]");
  });

  // ---- Delete contact (2026-11-29): the ··· menu on the card, a confirm
  // ---- that names the contact, and the card gone with the contact.
  const openDeleteDialog = async (root: HTMLElement) => {
    buttonNamed(root, "Alice").click();
    await flush();
    byId(root, "contact-menu")!.click();
    await flush();
    byId(root, "context-menu-delete-contact")!.click();
    await flush();
  };

  it("the ··· menu offers Delete; confirming names the contact and removes them", async () => {
    let list: ConversationDto[] = [contact(), contact({ groupId: OTHER, displayName: "Bob" })];
    const calls: unknown[] = [];
    const app = await mountApp({
      conversations: () => list,
      session_fingerprint: () => FP,
      delete_contact: (args) => {
        calls.push(args);
        list = [contact({ groupId: OTHER, displayName: "Bob" })];
        return { conversations: 1, messages: 3, bytes: 12 };
      },
    });
    await flushUntil(() => listShown(app));
    titledButton(app.root, t("nav.contacts")).click();
    await flush();
    buttonNamed(app.root, "Alice").click();
    await flush();
    byId(app.root, "contact-menu")!.click();
    await flush();
    expect(byId(app.root, "context-menu-delete-contact")?.textContent).toBe(t("contacts.delete.action"));
    byId(app.root, "context-menu-delete-contact")!.click();
    await flush();
    expect(byId(app.root, "context-menu-delete-contact")).toBeNull();
    expect(byId(app.root, "confirm-dialog")?.textContent).toContain(t("contacts.delete.confirmTitle", { name: "Alice" }));
    expect(byId(app.root, "confirm-dialog")?.textContent).toContain(t("contacts.delete.confirmBody"));
    expect(byId(app.root, "confirm-ok")?.textContent).toBe(t("contacts.delete.confirm"));
    expect(calls).toEqual([]);

    byId(app.root, "confirm-ok")!.click();
    await flushUntil(() => byId(app.root, "contact-card") === null);
    expect(calls).toEqual([{ groupId: GROUP }]);
    expect(app.root.textContent).not.toContain("Alice");
    expect(byId(app.root, "pinned-entry")?.className).toContain("bg-[var(--bg-row-active)]");
  });

  it("Cancel in the delete dialog keeps the contact", async () => {
    const calls: unknown[] = [];
    const { root } = await openContacts([contact()], {
      session_fingerprint: () => FP,
      delete_contact: (args) => {
        calls.push(args);
      },
    });
    await openDeleteDialog(root);
    byId(root, "confirm-cancel")!.click();
    await flush();
    expect(byId(root, "confirm-dialog")).toBeNull();
    expect(calls).toEqual([]);
    expect(byId(root, "contact-card")).not.toBeNull();
  });

  it("a failed delete stays in the dialog as one friendly line", async () => {
    const { root } = await openContacts([contact()], {
      session_fingerprint: () => FP,
      delete_contact: () => Promise.reject({ code: "service_down", message: "pump task gone" }),
    });
    await openDeleteDialog(root);
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => byId(root, "confirm-error") !== null);
    expect(byId(root, "confirm-error")?.textContent).toBe(t("contacts.delete.failed"));
    expect(root.textContent).not.toContain("pump task gone");
    expect(byId(root, "confirm-dialog")).not.toBeNull();
  });
});
