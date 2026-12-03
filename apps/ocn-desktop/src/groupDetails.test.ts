// @vitest-environment jsdom
// Component test (V1.2 spec §5.2 / §5.5–§5.7 / §6.5 / §7.3): the group
// drawer — the roster with its badges, what the owner and a member may
// do, that every removal asks first, and what a removed group's drawer
// still offers.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto, GroupMemberDto } from "./bindings";
import { setLocalePref, t } from "./i18n";
import {
  buttonNamed,
  CONVERSATION,
  flush,
  flushUntil,
  GROUP,
  GROUP_CONVERSATION,
  GROUP_ID,
  installDomStubs,
  mountApp,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

// The last test pins the group delete copy verbatim in Chinese, so the
// whole file reads one dictionary (every other line goes through `t`).
setLocalePref("zh-CN");

afterEach(() => vi.restoreAllMocks());

const ADA = "cd".repeat(32);
const GRACE = "22".repeat(32);

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

const member = (userId: string, over: Partial<GroupMemberDto> = {}): GroupMemberDto => ({
  userId,
  devicePk: "00".repeat(32),
  leafIndex: 1,
  name: userId === GROUP ? "Me" : userId === ADA ? "Ada" : "Grace",
  avatarUpdatedAtMs: null,
  isSelf: userId === GROUP,
  isOwner: userId === GROUP,
  ...over,
});

const groupRow = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...GROUP_CONVERSATION, ...over });

/** The grace contact as a DM row, so the invite picker has somebody to offer. */
const GRACE_DM: ConversationDto = {
  ...CONVERSATION,
  groupId: "33".repeat(32),
  displayName: "Grace",
  peerUserId: GRACE,
};

async function openDrawer(commands: CommandTable = {}, over: Partial<ConversationDto> = {}, list: ConversationDto[] = [CONVERSATION, groupRow(over)]) {
  const app = await mountApp({ conversations: () => list, ...commands });
  await flush();
  buttonNamed(app.root, "Plans").click();
  await flush();
  titledButton(app.root, t("chats.detailsTooltip")).click();
  await flush();
  return app;
}

const typeInto = (input: HTMLElement, text: string) => {
  (input as HTMLInputElement).value = text;
  input.dispatchEvent(new Event("input", { bubbles: true }));
  input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
};

describe("the group drawer", () => {
  it("lists the roster with Owner and Me badges; only the owner gets a kick button per other member", async () => {
    const { root } = await openDrawer({ group_members: () => [member(GROUP), member(ADA), member(GRACE)] });
    expect(root.textContent).toContain("Ada");
    expect(root.textContent).toContain("Grace");
    expect(byId(root, `group-member-${ADA}`)?.textContent).not.toContain(t("group.details.owner"));
    expect(byId(root, `group-member-${GROUP}`)?.textContent).toContain(t("group.details.owner"));
    expect(byId(root, `group-member-${GROUP}`)?.textContent).toContain(t("group.details.me"));
    expect(byId(root, `kick-${ADA}`)).not.toBeNull();
    expect(byId(root, `kick-${GROUP}`), "nobody kicks themselves").toBeNull();
    expect(byId(root, "group-details-invite")).not.toBeNull();
    expect(byId(root, "group-details-dissolve")).not.toBeNull();
    expect(byId(root, "group-details-leave"), "the owner leaves by dissolving").toBeNull();
    expect(byId(root, "group-rename")).not.toBeNull();
  });

  it("the owner's actions end with dissolve: invite, clear, then the destructive one at the very bottom", async () => {
    const { root } = await openDrawer({ group_members: () => [member(GROUP), member(ADA)] });
    const actions = [...root.querySelectorAll<HTMLElement>('[data-testid^="group-details-"]')].map((b) => b.dataset.testid);
    expect(actions).toEqual(["group-details-invite", "group-details-clear", "group-details-dissolve"]);
  });

  it("a member's drawer has no rename, no kick and no dissolve, and offers Leave", async () => {
    const { root } = await openDrawer(
      { group_members: () => [member(GROUP, { isOwner: false, name: "Owner" }), member(ADA, { isOwner: true, isSelf: true, name: "Me" })] },
      { isOwner: false, memberCount: 2 },
    );
    expect(byId(root, "group-rename")).toBeNull();
    expect(root.querySelector('[data-testid^="kick-"]')).toBeNull();
    expect(byId(root, "group-details-invite")).toBeNull();
    expect(byId(root, "group-details-dissolve")).toBeNull();
    expect(byId(root, "group-details-leave")).not.toBeNull();
    expect(root.textContent).toContain("Owner");
  });

  it("the owner renames inline, and a refusal reads friendly", async () => {
    const calls: unknown[] = [];
    let reads = 0;
    const { root } = await openDrawer({
      conversations: () => {
        reads += 1;
        return [CONVERSATION, groupRow()];
      },
      group_members: () => [member(GROUP)],
      rename_group: (args) => {
        calls.push(args);
        // The second one is refused the way the shell refuses a bad name.
        if (calls.length === 2) throw { code: "invalid_group_name", message: "mls: name too long" };
        return null;
      },
    });
    typeInto(byId(root, "group-rename")!, "Trip");
    await flushUntil(() => byId(root, "group-rename-save")?.textContent === t("drawer.saved"));
    expect(calls).toEqual([{ groupId: GROUP_ID, name: "Trip" }]);
    expect(reads).toBeGreaterThan(1);

    vi.spyOn(console, "warn").mockImplementation(() => {});
    typeInto(byId(root, "group-rename")!, "Bad");
    await flushUntil(() => byId(root, "group-details-error") !== null);
    expect(byId(root, "group-details-error")?.textContent).toBe(t("group.error.invalidGroupName"));
    expect(root.textContent).not.toContain("name too long");
    expect(calls).toHaveLength(2);
  });

  it("Invite members offers the contacts who are not in the group yet, and invites each picked one", async () => {
    const calls: unknown[] = [];
    const { root } = await openDrawer(
      {
        group_members: () => [member(GROUP), member(ADA)],
        invite_to_group: (args) => {
          calls.push(args);
          return null;
        },
      },
      { memberCount: 2 },
      [CONVERSATION, GRACE_DM, groupRow({ memberCount: 2 })],
    );
    byId(root, "group-details-invite")!.click();
    await flushUntil(() => byId(root, "picker-submit") !== null);
    expect(byId(root, `pick-${GRACE}`)).not.toBeNull();
    expect(byId(root, `pick-${ADA}`), "already a member").toBeNull();
    byId(root, `pick-${GRACE}`)!.click();
    byId(root, "picker-submit")!.click();
    await flushUntil(() => calls.length === 1);
    expect(calls).toEqual([{ groupId: GROUP_ID, memberUserId: GRACE }]);
    await flushUntil(() => byId(root, "picker-submit") === null);
  });

  it("Kick asks first in the danger colour, then reads the roster again; a refusal stays in the dialog", async () => {
    const calls: unknown[] = [];
    let rosters = 0;
    const { root } = await openDrawer({
      group_members: () => {
        rosters += 1;
        return [member(GROUP), member(ADA)];
      },
      kick_member: (args) => {
        calls.push(args);
        // The third one is refused the way the shell refuses when this
        // side is no longer in the group (the two before went through).
        if (calls.length === 2) throw { code: "group_removed", message: "mls: group gone" };
        return null;
      },
    });
    byId(root, `kick-${ADA}`)!.click();
    await flushUntil(() => byId(root, "confirm-dialog") !== null);
    expect(byId(root, "confirm-dialog")?.textContent).toContain(t("group.details.kickTitle", { name: "Ada" }));
    expect(byId(root, "confirm-dialog")?.textContent).toContain(t("group.details.kickBody"));
    byId(root, "confirm-cancel")!.click();
    await flush();
    expect(calls).toEqual([]);

    byId(root, `kick-${ADA}`)!.click();
    await flushUntil(() => byId(root, "confirm-ok") !== null);
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => calls.length === 1);
    expect(calls).toEqual([{ groupId: GROUP_ID, memberUserId: ADA }]);
    await flushUntil(() => byId(root, "confirm-dialog") === null);
    expect(rosters).toBeGreaterThan(1);
    // Let the kick's bookkeeping finish (the busy flag) before the next ask.
    await flush();

    vi.spyOn(console, "warn").mockImplementation(() => {});
    byId(root, `kick-${ADA}`)!.click();
    await flushUntil(() => byId(root, "confirm-ok") !== null);
    byId(root, "confirm-ok")!.click();
    await flushUntil(() => byId(root, "confirm-error") !== null);
    expect(byId(root, "confirm-error")?.textContent).toBe(t("group.error.groupRemoved"));
  });

  it("Leave and Dissolve ask first; once the shell agrees the panel closes", async () => {
    const calls: string[] = [];
    const memberApp = await openDrawer(
      {
        group_members: () => [member(GROUP, { isOwner: false }), member(ADA, { isSelf: true })],
        leave_group: () => {
          calls.push("leave");
          return null;
        },
      },
      { isOwner: false },
    );
    byId(memberApp.root, "group-details-leave")!.click();
    await flushUntil(() => byId(memberApp.root, "confirm-dialog") !== null);
    expect(byId(memberApp.root, "confirm-dialog")?.textContent).toContain(t("group.details.leaveBody"));
    byId(memberApp.root, "confirm-ok")!.click();
    await flushUntil(() => memberApp.root.textContent.includes(t("chats.emptyHint")));
    expect(calls).toEqual(["leave"]);

    const ownerApp = await openDrawer({
      group_members: () => [member(GROUP)],
      dissolve_group: () => {
        calls.push("dissolve");
        return null;
      },
    });
    byId(ownerApp.root, "group-details-dissolve")!.click();
    await flushUntil(() => byId(ownerApp.root, "confirm-dialog") !== null);
    expect(byId(ownerApp.root, "confirm-dialog")?.textContent).toContain(t("group.details.dissolveBody"));
    byId(ownerApp.root, "confirm-ok")!.click();
    await flushUntil(() => ownerApp.root.textContent.includes(t("chats.emptyHint")));
    expect(calls).toEqual(["leave", "dissolve"]);
  });

  it("Clear history goes through the shared confirm; a removed group's drawer offers only clear and delete", async () => {
    const calls: unknown[] = [];
    let timelines = 0;
    const live = await openDrawer({
      group_members: () => [member(GROUP)],
      timeline: () => {
        timelines += 1;
        return [];
      },
      // Two messages: the clear confirm is enabled only with something to clear.
      chat_storage: () => ({ entries: [{ groupId: GROUP_ID, messages: 2, bytes: 100 }], chatBytes: 100, dbBytes: null }),
      clear_history: (args) => {
        calls.push(["clear", args]);
        return { groupIds: [] };
      },
    });
    byId(live.root, "group-details-clear")!.click();
    await flushUntil(() => byId(live.root, "confirm-dialog") !== null);
    expect(byId(live.root, "confirm-dialog")?.textContent).toContain(t("history.clear.title"));
    // The confirm is enabled once the storage answer lands (something to clear).
    await flushUntil(() => !(byId(live.root, "confirm-ok") as HTMLButtonElement)?.disabled);
    byId(live.root, "confirm-ok")!.click();
    await flushUntil(() => calls.length === 1);
    expect(calls[0]).toEqual(["clear", { groupIds: [GROUP_ID] }]);
    await flushUntil(() => byId(live.root, "confirm-dialog") === null);
    expect(timelines).toBeGreaterThan(1);

    const gone = await openDrawer(
      {
        group_members: () => {
          throw new Error("a removed group has no roster to read");
        },
        delete_conversations: (args) => {
          calls.push(["delete", args]);
          return { groupIds: [] };
        },
      },
      { removed: 1 },
    );
    expect(byId(gone.root, "group-member-" + GROUP)).toBeNull();
    expect(byId(gone.root, "group-details-invite")).toBeNull();
    expect(byId(gone.root, "group-details-leave")).toBeNull();
    expect(byId(gone.root, "group-details-dissolve")).toBeNull();
    expect(byId(gone.root, "group-rename")).toBeNull();
    expect((byId(gone.root, "group-details-clear") as HTMLButtonElement).disabled).toBe(false);
    byId(gone.root, "group-details-delete")!.click();
    await flushUntil(() => byId(gone.root, "confirm-dialog") !== null);
    expect(byId(gone.root, "confirm-dialog")?.textContent).toContain("不会退出群聊");
    byId(gone.root, "confirm-ok")!.click();
    await flushUntil(() => gone.root.textContent.includes(t("chats.emptyHint")));
    expect(calls[1]).toEqual(["delete", { groupIds: [GROUP_ID] }]);
  });
});
