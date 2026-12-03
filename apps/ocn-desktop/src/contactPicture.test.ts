// @vitest-environment jsdom
// Component test: the picture chosen for a contact on this device — the
// mark, the note, the picker, clearing, and what a refusal says.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto } from "./bindings";
import { t } from "./i18n";
import { clearPictures } from "./pictures";
import {
  GROUP,
  disposeApps,
  buttonNamed,
  flush,
  flushUntil,
  installDomStubs,
  mountApp,
  settlePicture,
  stubCanvas,
  stubImage,
  stubObjectUrls,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

const contact = (over: Partial<ConversationDto> = {}): ConversationDto => ({
  groupId: GROUP,
  kind: "dm",
  displayName: "Alice",
  remark: null,
  pendingPeer: false,
  lastMessagePreview: "hi",
  lastMessageKind: null,
  lastMessageInbound: null,
  lastMessageAtMs: 1,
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

/** The Contacts page with Alice's card open; `list` is read on every refresh. */
async function openCard(list: () => ConversationDto[], commands: CommandTable = {}) {
  const app = await mountApp({ conversations: list, ...commands });
  await flushUntil(() => [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Alice")));
  titledButton(app.root, t("nav.contacts")).click();
  await flush();
  buttonNamed(app.root, "Alice").click();
  await flush();
  return app;
}

function pickPicture(root: HTMLElement) {
  const input = byId(root, "contact-picture-input") as HTMLInputElement;
  Object.defineProperty(input, "files", { value: [new File(["x"], "pic.jpg", { type: "image/jpeg" })], configurable: true });
  input.dispatchEvent(new Event("change", { bubbles: true }));
}

afterEach(() => {
  disposeApps();
  clearPictures();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("the contact card's local picture", () => {
  it("marks a picture chosen here, says the synced one is hidden, and offers to clear it (spec §11.2)", async () => {
    const { root } = await openCard(() => [contact({ localAvatarUpdatedAtMs: 5 })]);
    expect(byId(root, "local-picture-mark")).not.toBeNull();
    expect(byId(root, "local-picture-note")?.textContent).toBe(t("contacts.picture.inUse"));
    expect(byId(root, "clear-picture")?.textContent).toBe(t("contacts.picture.clear"));
  });

  it("without a local picture there is no mark, no note and no clear button", async () => {
    const { root } = await openCard(() => [contact({ profileUpdatedAtMs: 5 })]);
    expect(byId(root, "local-picture-mark")).toBeNull();
    expect(byId(root, "local-picture-note")).toBeNull();
    expect(byId(root, "clear-picture")).toBeNull();
  });

  it("picking a picture stores it for this contact, and the card shows it", async () => {
    stubObjectUrls();
    stubCanvas(4000);
    stubImage();
    const calls: { groupId: string; avatar: unknown }[] = [];
    let list = [contact()];
    const { root } = await openCard(() => list, {
      set_contact_avatar: (args) => {
        calls.push({ groupId: args?.groupId as string, avatar: args?.avatar });
        list = [contact({ localAvatarUpdatedAtMs: 9 })];
        return list[0];
      },
      conversation_picture: () => ({ mime: "image/webp", bytes: [1] }),
    });
    expect(byId(root, "local-picture-mark")).toBeNull();

    pickPicture(root);
    await settlePicture();

    expect(calls).toHaveLength(1);
    expect(calls[0].groupId).toBe(GROUP);
    expect(calls[0].avatar).toEqual({ mime: "image/webp", bytes: expect.arrayContaining([expect.any(Number)]) });
    expect((calls[0].avatar as { bytes: number[] }).bytes).toHaveLength(4000);
    expect(byId(root, "local-picture-mark")).not.toBeNull();
    expect(byId(root, "contact-card")?.querySelector("img")?.getAttribute("src")).toBe("blob:test-1");
  });

  it("clearing asks the shell, and the mark goes with it", async () => {
    const calls: { groupId: string; avatar: unknown }[] = [];
    let list = [contact({ localAvatarUpdatedAtMs: 5 })];
    const { root } = await openCard(() => list, {
      set_contact_avatar: (args) => {
        calls.push({ groupId: args?.groupId as string, avatar: args?.avatar });
        list = [contact()];
        return list[0];
      },
    });
    byId(root, "clear-picture")!.click();
    await flush();
    expect(calls).toEqual([{ groupId: GROUP, avatar: null }]);
    expect(byId(root, "clear-picture")).toBeNull();
    expect(byId(root, "local-picture-mark")).toBeNull();
  });

  it("a refused picture keeps the one shown and says so, without the raw error", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    stubCanvas(4000);
    stubImage();
    const { root } = await openCard(() => [contact({ localAvatarUpdatedAtMs: 5 })], {
      set_contact_avatar: () => Promise.reject({ code: "avatar_invalid", message: "profile: check failed" }),
    });
    pickPicture(root);
    await settlePicture();
    expect(byId(root, "picture-error")?.textContent).toBe(t("me.avatar.invalid"));
    expect(root.textContent).not.toContain("check failed");
    expect(byId(root, "local-picture-mark")).not.toBeNull();
  });

  it("a contact that is gone says so (two-tier rule)", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openCard(() => [contact({ localAvatarUpdatedAtMs: 5 })], {
      set_contact_avatar: () => Promise.reject({ code: "not_found", message: "no such conversation" }),
    });
    byId(root, "clear-picture")!.click();
    await flush();
    expect(byId(root, "picture-error")?.textContent).toBe(t("contacts.picture.gone"));
    expect(root.textContent).not.toContain("no such conversation");
  });
});
