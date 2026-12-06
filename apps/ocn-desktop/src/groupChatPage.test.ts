// @vitest-environment jsdom
// Component test (V1.2 spec §6.2 / §6.4 / §6.5 / §7.3): how a group reads
// on its page and in the list — the header, system lines, the sender
// line on inbound bubbles, the "removed" banner — and what stays DM-only.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto, GroupMemberDto, TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import { SYSTEM_EVENT } from "./mapping";
import {
  buttonNamed,
  CONVERSATION,
  flush,
  flushUntil,
  GROUP,
  GROUP_CONVERSATION,
  installDomStubs,
  MESSAGE,
  mountApp,
  systemLine,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

const ADA = "22".repeat(32);
const GRACE_ID = "33".repeat(32);
/** A roster entry with no picture: its cell shows the tone tile. */
const member = (userId: string, name: string, isOwner = false): GroupMemberDto => ({
  userId,
  devicePk: "ab".repeat(32),
  leafIndex: 1,
  name,
  avatarUpdatedAtMs: null,
  isSelf: false,
  isOwner,
});

const groupRow = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...GROUP_CONVERSATION, ...over });

async function openGroup(commands: CommandTable = {}, over: Partial<ConversationDto> = {}) {
  const app = await mountApp({ conversations: () => [CONVERSATION, groupRow(over)], ...commands });
  await flush();
  buttonNamed(app.root, "Plans").click();
  await flush();
  return app;
}

describe("a group's page", () => {
  it("the header names the group with its count and the group badge, and drops the session id line", async () => {
    const { root } = await openGroup();
    expect(root.querySelector("h2")?.textContent).toContain(t("group.titleCount", { name: "Plans", count: 3 }));
    expect(byId(root, "group-e2ee-badge")?.textContent).toBe(t("group.header.e2ee"));
    expect(root.textContent).not.toContain(t("chats.sessionId"));
    expect(root.textContent).not.toContain(t("chats.e2eeBanner"));
    expect(byId(root, "group-icon"), "the header tile is a group icon").not.toBeNull();

    const dm = await mountApp({ conversations: () => [CONVERSATION] });
    await flush();
    buttonNamed(dm.root, "Peer").click();
    await flush();
    expect(dm.root.querySelector("h2")?.textContent).toContain("Peer");
    expect(byId(dm.root, "e2ee-badge")?.textContent).toBe(t("chats.e2eeBadge"));
    // V1.3.1 §2.3.3: the id left the header for the details drawer.
    expect(dm.root.querySelector("header")?.className).toContain("h-14");
    expect(dm.root.textContent).not.toContain(t("chats.sessionId"));
    titledButton(dm.root, t("chats.detailsTooltip")).click();
    await flush();
    expect(byId(dm.root, "drawer-session-id")?.textContent).toBe(CONVERSATION.groupId);
  });

  it("a system line reads as who did what, with no time divider and no copy button", async () => {
    const { root } = await openGroup({
      timeline: () => [
        systemLine(SYSTEM_EVENT.created),
        { ...systemLine(SYSTEM_EVENT.renamed, "cd".repeat(32)), body: "", fromName: "Plans", newName: "Trip" },
        MESSAGE,
      ],
    });
    const lines = [...root.querySelectorAll('[data-testid="system-line"]')].map((n) => n.textContent);
    expect(lines).toEqual([
      t("group.notice.created", { actor: t("group.notice.you") }),
      t("group.notice.renamedFrom", { actor: "Ada", from: "Plans", to: "Trip" }),
    ]);
    expect(root.querySelectorAll('[data-testid="message"]')).toHaveLength(1);
    expect(root.querySelectorAll('[data-testid="copy-message"]')).toHaveLength(1);
    expect(root.querySelectorAll('[data-testid="time-divider"]')).toHaveLength(0);
  });

  it("an inbound bubble in a group names its sender above the bubble and reads that member's picture", async () => {
    const asked: string[] = [];
    const item: TimelineItemDto = { ...MESSAGE, senderAvatarUpdatedAtMs: 7 };
    const { root } = await openGroup({
      timeline: () => [item],
      user_picture: (args) => {
        asked.push(String(args?.userId));
        return null;
      },
    });
    expect(byId(root, "sender-name")?.textContent).toBe("Peer");
    expect(root.querySelector('[data-testid="avatar"][aria-label="Peer"]')).not.toBeNull();
    expect(asked).toEqual(["cd".repeat(32)]);

    // No synced stamp: the tone tile, and nothing is asked of the shell.
    await openGroup({ timeline: () => [MESSAGE] });
    expect(asked).toEqual(["cd".repeat(32)]);
  });

  it("a group this side was removed from shows the banner instead of the input, and no retry", async () => {
    const failed: TimelineItemDto = { ...MESSAGE, inbound: false, state: 3, senderUserId: null, senderName: null };
    const { root } = await openGroup({ timeline: () => [MESSAGE, failed] }, { removed: 1 });
    expect(byId(root, "group-removed-banner")?.textContent).toContain(t("group.removed.kicked"));
    expect(root.querySelector("textarea")).toBeNull();
    expect([...root.querySelectorAll("button")].some((b) => b.textContent === t("chats.send"))).toBe(false);
    expect(byId(root, "retry-message")).toBeNull();
    expect(byId(root, "group-e2ee-badge"), "the badge stays: it is history").not.toBeNull();

    const dissolved = await openGroup({}, { removed: 2 });
    expect(byId(dissolved.root, "group-removed-banner")?.textContent).toContain(t("group.removed.dissolved"));
  });

  it("a member's second message within two minutes carries no repeated name", async () => {
    const { root } = await openGroup({
      timeline: () => [
        { ...MESSAGE, localSeq: 1, createdAtMs: 1_000_000 },
        { ...MESSAGE, localSeq: 2, body: "and this", createdAtMs: 1_030_000 },
      ],
    });
    expect(root.querySelectorAll('[data-testid="sender-name"]')).toHaveLength(1);
  });
});

describe("a group in the list", () => {
  it("the row names the group with its count, draws the group tile and prefixes the last message with its sender", async () => {
    const row = groupRow({
      lastMessagePreview: "ok",
      lastMessageKind: null,
      lastMessageSenderName: "Ada",
      lastMessageAtMs: 1_700_000_000_000,
    });
    const { root } = await mountApp({ conversations: () => [CONVERSATION, row] });
    await flush();
    const plans = buttonNamed(root, t("group.titleCount", { name: "Plans", count: 3 }));
    expect(plans).not.toBeNull();
    expect(plans.textContent).toContain(t("chats.groupPreview", { name: "Ada", body: "ok" }));
    expect(plans.querySelector('[data-testid="group-icon"]')).not.toBeNull();
  });

  it("draws the roster as a grid of square cells — four at the least, the empty ones in the group's tone — in the row and the header", async () => {
    const { root } = await openGroup({ group_members: () => [member(GROUP, "Me"), member(ADA, "Ada", true), member(GRACE_ID, "Grace")] });
    await flushUntil(() => root.querySelectorAll('[data-testid="group-avatar"]').length === 2);
    for (const grid of root.querySelectorAll<HTMLElement>('[data-testid="group-avatar"]')) {
      expect(grid.style.getPropertyValue("grid-template-columns")).toBe("repeat(2, 1fr)");
      const cells = [...grid.querySelectorAll('[data-testid="group-avatar-cell"]')];
      expect(cells.length).toBe(4);
      expect(cells.filter((c) => c.querySelector('[data-testid="avatar"]')).length, "three members, three pictures").toBe(3);
      expect(root.querySelector('[data-testid="group-icon"]'), "no icon tile once the roster is in").toBeNull();
    }
  });

  it("goes to three columns from five members and stops at nine cells", async () => {
    const ten = Array.from({ length: 10 }, (_, i) => member(String(i + 1).repeat(32).slice(0, 64), `M${i}`));
    const { root } = await openGroup({ group_members: () => ten });
    await flushUntil(() => root.querySelectorAll('[data-testid="group-avatar"]').length === 2);
    const grid = root.querySelector<HTMLElement>('[data-testid="group-avatar"]')!;
    expect(grid.style.getPropertyValue("grid-template-columns")).toBe("repeat(3, 1fr)");
    expect(grid.querySelectorAll('[data-testid="group-avatar-cell"]').length).toBe(9);
    expect(grid.querySelectorAll('[data-testid="avatar"]').length).toBe(9);

    const five = await openGroup({ group_members: () => ten.slice(0, 5) });
    await flushUntil(() => five.root.querySelector('[data-testid="group-avatar"]') !== null);
    const wide = five.root.querySelector<HTMLElement>('[data-testid="group-avatar"]')!;
    expect(wide.style.getPropertyValue("grid-template-columns")).toBe("repeat(3, 1fr)");
    expect(wide.querySelectorAll('[data-testid="group-avatar-cell"]').length).toBe(6);
    expect(wide.querySelectorAll('[data-testid="avatar"]').length).toBe(5);
  });

  it("keeps the group icon tile while the roster is empty or cannot be read", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openGroup({
      group_members: () => {
        throw new Error("group_removed");
      },
    });
    await flush();
    expect(root.querySelector('[data-testid="group-avatar"]')).toBeNull();
    expect(byId(root, "group-icon"), "the header tile stays the group icon").not.toBeNull();
  });

  it("an invite card and a system line as the last row read by their own wording", async () => {
    const invited = groupRow({
      lastMessagePreview: "Plans",
      lastMessageKind: "group_invite",
      lastMessageSenderName: "Peer",
      lastMessageAtMs: 1_700_000_000_000,
    });
    const { root } = await mountApp({ conversations: () => [CONVERSATION, invited] });
    await flush();
    const title = t("group.titleCount", { name: "Plans", count: 3 });
    expect(buttonNamed(root, title).textContent).toContain(t("group.invite.by", { name: "Peer", group: "Plans" }));

    const left = groupRow({
      lastMessagePreview: null,
      lastMessageKind: "system",
      lastMessageSystemEvent: SYSTEM_EVENT.left,
      lastMessageSenderName: "Ada",
      lastMessageAtMs: 1_700_000_000_000,
    });
    const other = await mountApp({ conversations: () => [CONVERSATION, left] });
    await flush();
    expect(buttonNamed(other.root, title).textContent).toContain(t("group.notice.left", { actor: "Ada" }));
  });

  it("is not a contact: the Contacts page leaves it out (spec §6.5)", async () => {
    const { root } = await mountApp({ conversations: () => [CONVERSATION, groupRow()] });
    await flush();
    titledButton(root, t("nav.contacts")).click();
    await flush();
    expect(buttonNamed(root, "Peer"), "a DM contact stays").toBeTruthy();
    expect([...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Plans"))).toBe(false);
  });
});
