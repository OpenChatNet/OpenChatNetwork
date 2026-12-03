// @vitest-environment jsdom
// Component test (V1.2 spec §4.3 / §4.4 / §7.2): the invite card on a DM's
// timeline — four states, what each button asks the shell, how a refusal
// reads — and what the app does with the group events.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto, TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import { GROUP_INVITE_STATUS, SYSTEM_EVENT } from "./mapping";
import {
  buttonNamed,
  CONVERSATION,
  flush,
  flushUntil,
  GROUP,
  GROUP_CONVERSATION,
  GROUP_ID,
  groupInvite,
  installDomStubs,
  mountApp,
  systemLine,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

async function openChat(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() =>
    [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")),
  );
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app;
}

const timelineWith = (items: TimelineItemDto[]) => ({ timeline: () => items });

describe("the group invite card", () => {
  it("a pending card says who invited you to what, with Join and Ignore, as a card and not a bubble", async () => {
    const { root } = await openChat(timelineWith([groupInvite(GROUP_INVITE_STATUS.pending)]));
    expect(byId(root, "group-invite-card")?.textContent).toContain(t("group.invite.by", { name: "Peer", group: "Plans" }));
    expect(byId(root, "group-invite-join")).not.toBeNull();
    expect(byId(root, "group-invite-ignore")).not.toBeNull();
    expect(root.querySelector('[data-testid="copy-message"]')).toBeNull();
    expect(root.querySelectorAll('[data-testid="time-divider"]')).toHaveLength(0);
  });

  it("Join asks the owner and the card waits; Ignore withdraws the card", async () => {
    const calls: [string, unknown][] = [];
    let items: TimelineItemDto[] = [groupInvite(GROUP_INVITE_STATUS.pending)];
    const { root } = await openChat({
      ...timelineWith([]),
      timeline: () => items,
      request_group_join: (args) => {
        calls.push(["request_group_join", args]);
        items = [groupInvite(GROUP_INVITE_STATUS.requested)];
        return null;
      },
      cancel_group_join: (args) => {
        calls.push(["cancel_group_join", args]);
        items = [groupInvite(GROUP_INVITE_STATUS.declined)];
        return null;
      },
    });
    byId(root, "group-invite-join")!.click();
    await flushUntil(() => byId(root, "group-invite-cancel") !== null);
    expect(calls).toEqual([["request_group_join", { targetGroupId: GROUP_ID }]]);
    expect(byId(root, "group-invite-card")?.textContent).toContain(t("group.invite.requested"));

    byId(root, "group-invite-cancel")!.click();
    await flushUntil(() => byId(root, "group-invite-cancel") === null);
    expect(calls[1]).toEqual(["cancel_group_join", { targetGroupId: GROUP_ID }]);
    expect(byId(root, "group-invite-card")?.textContent).toContain(t("group.invite.declined"));
    expect(byId(root, "group-invite-join")).toBeNull();
  });

  it("Ignore on a pending card withdraws it without ever asking to join", async () => {
    const calls: string[] = [];
    let items: TimelineItemDto[] = [groupInvite(GROUP_INVITE_STATUS.pending)];
    const { root } = await openChat({
      timeline: () => items,
      request_group_join: () => {
        calls.push("join");
        return null;
      },
      cancel_group_join: () => {
        calls.push("cancel");
        items = [groupInvite(GROUP_INVITE_STATUS.declined)];
        return null;
      },
    });
    byId(root, "group-invite-ignore")!.click();
    await flushUntil(() => byId(root, "group-invite-ignore") === null);
    expect(calls).toEqual(["cancel"]);
  });

  it("a joined card opens the group", async () => {
    const timelines: string[] = [];
    const { root } = await openChat({
      timeline: (args) => {
        timelines.push(String(args?.groupId));
        return args?.groupId === GROUP_ID ? [systemLine(SYSTEM_EVENT.created)] : [groupInvite(GROUP_INVITE_STATUS.joined)];
      },
    });
    expect(byId(root, "group-invite-join")).toBeNull();
    expect(byId(root, "group-invite-card")?.textContent).toContain(t("group.invite.joined"));
    byId(root, "group-invite-open")!.click();
    await flushUntil(() => timelines.includes(GROUP_ID));
    expect(timelines.at(-1)).toBe(GROUP_ID);
  });

  it("an unanswered request says so and offers Cancel; an ignored one is one line", async () => {
    const { root } = await openChat(timelineWith([groupInvite(GROUP_INVITE_STATUS.unresponsive)]));
    expect(byId(root, "group-invite-card")?.textContent).toContain(t("group.invite.unresponsive"));
    expect(byId(root, "group-invite-cancel")).not.toBeNull();
    expect(byId(root, "group-invite-join")).toBeNull();

    const other = await openChat(timelineWith([groupInvite(GROUP_INVITE_STATUS.declined)]));
    expect(byId(other.root, "group-invite-card")?.textContent).toContain(t("group.invite.declined"));
    // Adapted from the brief: the bare `[data-testid^="group-invite-"]`
    // also matches the card itself, so scope it to buttons — the intent
    // ("no button at all") is unchanged.
    expect(other.root.querySelector('button[data-testid^="group-invite-"]'), "no button at all").toBeNull();
  });

  it("a refusal keeps the card with the friendly line, never the raw message", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat({
      timeline: () => [groupInvite(GROUP_INVITE_STATUS.pending)],
      request_group_join: () => {
        throw { code: "not_found", message: "mls: no established DM to the owner" };
      },
    });
    byId(root, "group-invite-join")!.click();
    await flushUntil(() => byId(root, "group-invite-error") !== null);
    expect(byId(root, "group-invite-error")?.textContent).toBe(t("group.error.notFound"));
    expect(root.textContent).not.toContain("no established DM");
    expect((byId(root, "group-invite-join") as HTMLButtonElement).disabled).toBe(false);
  });
});

describe("group events at the app level (spec §7.2)", () => {
  const groupRow = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...GROUP_CONVERSATION, ...over });

  it("a group this side created or joined is opened", async () => {
    const timelines: string[] = [];
    const { emit } = await openChat({
      conversations: () => [CONVERSATION, groupRow()],
      timeline: (args) => {
        timelines.push(String(args?.groupId));
        return [];
      },
    });
    emit("chat://event", { type: "group_created", groupId: GROUP_ID });
    await flushUntil(() => timelines.includes(GROUP_ID));
    emit("chat://event", { type: "group_joined", groupId: GROUP_ID });
    await flush();
    expect(timelines.at(-1)).toBe(GROUP_ID);
  });

  it("being removed keeps the group open under its banner; nothing is unread", async () => {
    let reads = 0;
    const { root, emit } = await openChat({
      conversations: () => {
        reads += 1;
        return [CONVERSATION, groupRow({ removed: 1 })];
      },
    });
    const badge = () => titledButton(root, t("nav.chats")).querySelector("span");
    emit("chat://event", { type: "removed_from_group", groupId: GROUP_ID, dissolved: false });
    await flush();
    expect(reads).toBeGreaterThan(1);
    emit("chat://event", { type: "group_updated", groupId: GROUP_ID });
    emit("chat://event", { type: "group_invite_changed", dmGroupId: GROUP, targetGroupId: GROUP_ID });
    await flush();
    expect(badge(), "a line, not a message: no badge").toBeNull();
  });

  it("leaving a group closes it", async () => {
    const { root, emit } = await openChat({ conversations: () => [CONVERSATION, groupRow()] });
    await flush();
    buttonNamed(root, "Plans").click();
    await flush();
    emit("chat://event", { type: "group_left", groupId: GROUP_ID });
    await flush();
    expect(root.textContent).toContain(t("chats.emptyHint"));
  });
});
