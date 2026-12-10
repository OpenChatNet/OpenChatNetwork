// @vitest-environment jsdom
// Component test: which name and which picture every place shows, and
// what the remark box is bound to, are rendering outcomes.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto, PictureDto, TimelineItemDto } from "./bindings";
import { shortHex } from "./mapping";
import { t } from "./i18n";
import { clearPictures } from "./pictures";
import { setSelfProfile } from "./profile";
import {
  buttonNamed,
  flush,
  flushUntil,
  GROUP,
  disposeApps,
  installDomStubs,
  mountApp,
  stubObjectUrls,
  titledButton,
} from "./testShell";

installDomStubs();

const OTHER_ID = "cd".repeat(32);
const THIRD = "ef".repeat(32);
const SELF = "12".repeat(32);
const PEER_PICTURE: PictureDto = { mime: "image/webp", bytes: [1, 2, 3] };
const OWN_PICTURE: PictureDto = { mime: "image/jpeg", bytes: [9] };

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
  peerUserId: OTHER_ID,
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

const item = (over: Partial<TimelineItemDto> = {}): TimelineItemDto => ({
  localSeq: 1,
  kind: "chat",
  body: "hello there",
  inbound: true,
  state: 4,
  acks: 0,
  media: null,
  attachment: null,
  createdAtMs: 1,
  senderUserId: null,
  senderName: null,
  senderAvatarUpdatedAtMs: null,
  groupInvite: null,
  systemEvent: null,
  actorUserId: null,
  actorName: null,
  fromName: null,
  newName: null,
  ...over,
});

const identity = () => ({ userId: SELF, backupConfirmed: true, nickname: null, profileUpdatedAtMs: 7 });

/** The object URLs of every avatar picture under `selector`. */
const pictures = (root: HTMLElement, selector: string) =>
  [...root.querySelectorAll(selector)].map((img) => img.getAttribute("src"));

/** The rail is the first `aside`, the chat drawer the last one. */
const drawer = (root: HTMLElement) => [...root.querySelectorAll("aside")].at(-1)!;

const openChat = async (app: { root: HTMLElement }) => {
  buttonNamed(app.root, "Peer").click();
  await flush();
};

afterEach(() => {
  disposeApps();
  setSelfProfile(null);
  clearPictures();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("names on screen", () => {
  it("shows the name the shell decided: the remark, else the synced nickname, else the short id", async () => {
    const app = await mountApp({
      conversations: () => [
        conversation({ displayName: "Alice from work", remark: "Alice from work" }),
        conversation({ groupId: OTHER_ID, displayName: "Ada" }),
        conversation({ groupId: THIRD, displayName: null }),
      ],
    });
    await flushUntil(() => app.root.textContent!.includes("Ada"));
    const text = app.root.textContent!;
    expect(text).toContain("Alice from work");
    expect(text).toContain("Ada");
    expect(text).toContain(shortHex(THIRD));
  });

  it("binds the remark box to the remark alone: a synced nickname is never prefilled (spec §11.3)", async () => {
    const app = await mountApp({
      conversations: () => [conversation({ displayName: "Ada" })],
      timeline: () => [],
    });
    await flushUntil(() => app.root.textContent!.includes("Ada"));
    buttonNamed(app.root, "Ada").click();
    await flush();
    titledButton(app.root, t("chats.detailsTooltip")).click();
    await flush();
    const input = drawer(app.root).querySelector('[data-testid="drawer-remark"]') as HTMLInputElement;
    expect(input.value).toBe("");
  });

  it("the pending list shows the nickname the card carried, or the short id", async () => {
    const app = await mountApp({
      conversations: () => [
        conversation({ groupId: OTHER_ID, pendingPeer: true, displayName: "Robin" }),
        conversation({ groupId: THIRD, pendingPeer: true, displayName: null }),
      ],
    });
    await flushUntil(() => app.root.querySelectorAll('[data-testid="conversation-badge"]').length === 2);
    const text = app.root.textContent!;
    expect(text).toContain("Robin");
    expect(text).toContain(shortHex(THIRD));
  });
});

describe("the conversation list", () => {
  it("reads the list once for a burst of conversation updates, not once per event", async () => {
    let asks = 0;
    const app = await mountApp({
      conversations: () => {
        asks += 1;
        return [conversation()];
      },
    });
    await flushUntil(() => app.root.textContent!.includes("Peer"));
    expect(asks).toBe(1);

    // One profile save announces every DM at once (spec §7).
    for (let i = 0; i < 5; i += 1) app.emit("chat://event", { type: "conversation_updated", groupId: GROUP });
    await flush();
    // The first event's read was already out when the others landed: the
    // four share it and become one more read. Not six.
    expect(asks).toBe(3);
  });
});

describe("pictures on screen", () => {
  it("shows the conversation picture in the list, the header, the drawer and beside the peer's messages; the own picture beside this device's", async () => {
    stubObjectUrls();
    const app = await mountApp({
      conversations: () => [conversation({ profileUpdatedAtMs: 7 })],
      identity_info: identity,
      conversation_picture: () => PEER_PICTURE,
      own_picture: () => OWN_PICTURE,
      timeline: () => [item(), item({ localSeq: 2, body: "hi back", inbound: false })],
    });
    await flushUntil(() => pictures(app.root, 'section [data-testid="avatar"] img').length === 1);
    const listed = pictures(app.root, 'section [data-testid="avatar"] img')[0];
    const own = pictures(app.root, '[data-testid="nav-me"] img')[0];
    expect(listed).toMatch(/^blob:test-/);
    expect(own).toMatch(/^blob:test-/);
    expect(own).not.toBe(listed);

    await openChat(app);
    // The header shares the list row's key: one URL for both.
    expect(pictures(app.root, "header [data-testid=\"avatar\"] img")).toEqual([listed]);

    const beside = pictures(app.root, '[data-testid="message"] [data-testid="avatar"] img');
    expect(beside).toEqual([listed, own]);

    titledButton(app.root, t("chats.detailsTooltip")).click();
    await flush();
    expect(pictures(drawer(app.root), "[data-testid=\"avatar\"] img")).toEqual([listed]);
  });

  it("reads the picture again when its stamp changes, and releases the old URL", async () => {
    const urls = stubObjectUrls();
    let list = [conversation({ profileUpdatedAtMs: 7 })];
    let held: PictureDto = PEER_PICTURE;
    const app = await mountApp({ conversations: () => list, conversation_picture: () => held });
    await flushUntil(() => pictures(app.root, 'section [data-testid="avatar"] img').length === 1);
    expect(pictures(app.root, 'section [data-testid="avatar"] img')).toEqual(["blob:test-1"]);

    held = { mime: "image/jpeg", bytes: [4, 5] };
    list = [conversation({ profileUpdatedAtMs: 8 })];
    app.emit("chat://event", { type: "conversation_updated", groupId: GROUP });
    await flushUntil(() => pictures(app.root, 'section [data-testid="avatar"] img')[0] === "blob:test-2");
    expect(urls.revoked).toEqual(["blob:test-1"]);
  });

  it("lock clears every picture and revokes its URLs; the unlock reads them again (spec §11.4, §11.6)", async () => {
    const urls = stubObjectUrls();
    const asks: string[] = [];
    const app = await mountApp({
      conversations: () => [conversation({ profileUpdatedAtMs: 7 })],
      identity_info: identity,
      conversation_picture: () => {
        asks.push("asked");
        return PEER_PICTURE;
      },
      own_picture: () => OWN_PICTURE,
    });
    await flushUntil(() => app.root.querySelectorAll('img[src^="blob:"]').length === 2);
    const before = pictures(app.root, 'section [data-testid="avatar"] img')[0];

    app.emit("app://locked", { reason: "manual" });
    await flush();

    // Nothing of the conversations stays behind the lock screen, and
    // both URLs are released. The one read behind the lock is the lock
    // screen's own picture (2026-11-30): no conversation is asked for.
    expect(app.root.querySelector('section [data-testid="avatar"]')).toBeNull();
    expect(app.root.querySelectorAll('img[src^="blob:"]')).toHaveLength(1);
    expect(app.root.querySelector('[data-testid="lock-avatar"]')).not.toBeNull();
    expect([...urls.revoked].sort()).toEqual(["blob:test-1", "blob:test-2", "blob:test-3"]);
    expect(asks).toHaveLength(1);

    app.emit("app://unlocked", null);
    await flushUntil(() => pictures(app.root, 'section [data-testid="avatar"] img').length === 1);
    expect(asks).toHaveLength(2);
    expect(pictures(app.root, 'section [data-testid="avatar"] img')[0]).not.toBe(before);
  });

  it("falls back to the tone tile when the page cannot decode the picture (spec §9)", async () => {
    stubObjectUrls();
    const app = await mountApp({
      conversations: () => [conversation({ profileUpdatedAtMs: 7 })],
      conversation_picture: () => PEER_PICTURE,
    });
    await flushUntil(() => pictures(app.root, 'section [data-testid="avatar"] img').length === 1);
    app.root.querySelector<HTMLImageElement>('section [data-testid="avatar"] img')!.dispatchEvent(new Event("error"));
    await flush();
    const avatar = app.root.querySelector('section [data-testid="avatar"]')!;
    expect(avatar.querySelector("img")).toBeNull();
    expect(avatar.textContent).toBe("P");
  });
});
