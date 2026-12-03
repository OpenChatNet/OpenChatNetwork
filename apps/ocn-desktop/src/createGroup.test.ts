// @vitest-environment jsdom
// Component test (V1.2 spec §7.3): the + menu, and the new-group modal —
// which contacts are offerable, when Create is enabled, what goes to the
// shell, and how a refusal reads.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto } from "./bindings";
import { t } from "./i18n";
import {
  buttonNamed,
  CONVERSATION,
  flush,
  flushUntil,
  GROUP_CONVERSATION,
  GROUP_ID,
  installDomStubs,
  mountApp,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const ADA = "22".repeat(32);
const ada = (over: Partial<ConversationDto> = {}): ConversationDto => ({
  ...CONVERSATION,
  groupId: "11".repeat(32),
  displayName: "Ada",
  peerUserId: ADA,
  ...over,
});

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;
const setName = async (root: HTMLElement, value: string) => {
  const input = byId(root, "group-name") as HTMLInputElement;
  input.value = value;
  input.dispatchEvent(new Event("input", { bubbles: true }));
  await flush();
};

async function openModal(root: HTMLElement) {
  titledButton(root, t("chats.addContact")).click();
  await flush();
  byId(root, "context-menu-create-group")!.click();
  await flush();
  expect(byId(root, "group-create-submit"), "the modal opened").not.toBeNull();
}

async function chatsPage(commands: CommandTable = {}, shown = "Peer") {
  const app = await mountApp(commands);
  await flushUntil(() => [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes(shown)));
  return app;
}

describe("the + menu", () => {
  it("offers add contact and new group; add contact goes to the contacts page", async () => {
    const { root } = await chatsPage();
    titledButton(root, t("chats.addContact")).click();
    await flush();
    expect(byId(root, "context-menu-add-contact")?.textContent).toBe(t("chats.addContact"));
    expect(byId(root, "context-menu-create-group")?.textContent).toBe(t("contextMenu.createGroup"));
    byId(root, "context-menu-add-contact")!.click();
    await flush();
    expect(byId(root, "context-menu-create-group")).toBeNull();
    expect(byId(root, "pinned-entry"), "the contacts page is showing").not.toBeNull();
  });

  it("new group opens the modal", async () => {
    const { root } = await chatsPage();
    await openModal(root);
    expect(byId(root, "group-name")).not.toBeNull();
  });
});

describe("the new group modal", () => {
  it("offers established contacts only, prefills the name, and keeps Create disabled without a member or a name", async () => {
    const { root } = await chatsPage({
      conversations: () => [
        CONVERSATION,
        ada(),
        ada({ groupId: "33".repeat(32), displayName: "Pend", peerUserId: "44".repeat(32), pendingPeer: true }),
        GROUP_CONVERSATION,
      ],
    }, "Ada");
    await openModal(root);
    expect(byId(root, `pick-${"cd".repeat(32)}`)).not.toBeNull();
    expect(byId(root, `pick-${ADA}`)).not.toBeNull();
    expect(byId(root, `pick-${"44".repeat(32)}`), "a pending invite is not a contact yet").toBeNull();
    expect(byId(root, `pick-${GROUP_ID}`), "a group is nobody to add").toBeNull();
    expect((byId(root, "group-name") as HTMLInputElement).value).toBe(t("group.create.defaultName"));
    const submit = byId(root, "group-create-submit") as HTMLButtonElement;
    expect(submit.disabled).toBe(true);
    byId(root, `pick-${ADA}`)!.click();
    await flush();
    expect(submit.disabled, "the prefilled name is a name").toBe(false);
    await setName(root, "  ");
    expect(submit.disabled, "a blank name is no name").toBe(true);
    await setName(root, "  Plans  ");
    expect(submit.disabled).toBe(false);
  });

  it("creates the group under the prefilled name when the owner never types one", async () => {
    const calls: [string, unknown][] = [];
    const { root } = await chatsPage({
      conversations: () => [CONVERSATION, ada()],
      create_group: (args) => {
        calls.push(["create_group", args]);
        return GROUP_ID;
      },
    }, "Ada");
    await openModal(root);
    byId(root, `pick-${ADA}`)!.click();
    await flush();
    byId(root, "group-create-submit")!.click();
    await flushUntil(() => byId(root, "group-create-submit") === null);
    expect(calls).toEqual([["create_group", { name: t("group.create.defaultName"), memberUserIds: [ADA] }]]);
  });

  it("says so when there is nobody to add, and Create stays disabled", async () => {
    const { root } = await chatsPage({ conversations: () => [{ ...CONVERSATION, pendingPeer: true }] }, "等待");
    await openModal(root);
    expect(byId(root, "pick-empty")?.textContent).toBe(t("group.create.noContacts"));
    await setName(root, "Plans");
    expect((byId(root, "group-create-submit") as HTMLButtonElement).disabled).toBe(true);
  });

  it("creates the group with the ticked contacts by user id, then closes and reads the list again", async () => {
    const calls: [string, unknown][] = [];
    let reads = 0;
    const { root } = await chatsPage({
      conversations: () => {
        reads += 1;
        return [CONVERSATION, ada()];
      },
      create_group: (args) => {
        calls.push(["create_group", args]);
        return GROUP_ID;
      },
    }, "Ada");
    await openModal(root);
    const before = reads;
    byId(root, `pick-${ADA}`)!.click();
    byId(root, `pick-${"cd".repeat(32)}`)!.click();
    byId(root, `pick-${"cd".repeat(32)}`)!.click();
    await flush();
    await setName(root, " Plans ");
    byId(root, "group-create-submit")!.click();
    await flushUntil(() => byId(root, "group-create-submit") === null);
    expect(calls).toEqual([["create_group", { name: "Plans", memberUserIds: [ADA] }]]);
    expect(reads).toBeGreaterThan(before);
  });

  it("a refusal keeps the modal open with the friendly line, never the raw message", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await chatsPage(
      {
        conversations: () => [CONVERSATION, ada()],
        create_group: () => {
          throw { code: "not_found", message: "store: no established DM for that user" };
        },
      },
      "Ada",
    );
    await openModal(root);
    byId(root, `pick-${ADA}`)!.click();
    await setName(root, "Plans");
    byId(root, "group-create-submit")!.click();
    await flushUntil(() => byId(root, "group-create-error") !== null);
    expect(byId(root, "group-create-error")?.textContent).toBe(t("group.error.notFound"));
    expect(root.textContent).not.toContain("no established DM");
    expect((byId(root, "group-create-submit") as HTMLButtonElement).disabled).toBe(false);
  });

  it("Cancel closes without asking the shell", async () => {
    const calls: string[] = [];
    const { root } = await chatsPage({ create_group: () => {
      calls.push("called");
      return GROUP_ID;
    } }, "Peer");
    await openModal(root);
    byId(root, "group-create-cancel")!.click();
    await flush();
    expect(byId(root, "group-create-submit")).toBeNull();
    expect(calls).toEqual([]);
  });
});
