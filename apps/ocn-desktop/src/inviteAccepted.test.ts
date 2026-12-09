// @vitest-environment jsdom
// Component test (2026-11-29): the "invite accepted" line — a centered
// line in the open chat, worded in the reader's language by direction;
// the list's preview; and an event that adds no unread.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConversationDto, TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import {
  buttonNamed,
  CONVERSATION,
  flush,
  flushUntil,
  GROUP,
  installDomStubs,
  mountApp,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const notice = (inbound: boolean, localSeq = 1): TimelineItemDto => ({
  localSeq,
  kind: "invite_accepted",
  body: "",
  inbound,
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
});
const message: TimelineItemDto = {
  localSeq: 2,
  kind: "chat",
  body: "hi",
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
};
const conversation = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...CONVERSATION, ...over });

async function openChat(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() =>
    [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")),
  );
  buttonNamed(app.root, "Peer").click();
  await flush();
  return app.root;
}

const line = (root: HTMLElement) => root.querySelector('[data-testid="invite-accepted-line"]');
const chatBadge = (root: HTMLElement) => titledButton(root, t("nav.chats")).querySelector("span");

describe("the invite accepted line", () => {
  it("words the peer's notice in the reader's language, as a line and not a bubble", async () => {
    const root = await openChat({ timeline: () => [notice(true)] });
    expect(line(root)?.textContent).toBe(t("chats.inviteAccepted.inbound"));
    expect(root.querySelector('[data-testid="copy-message"]')).toBeNull();
    expect(root.querySelectorAll('[data-testid="time-divider"]')).toHaveLength(0);
  });

  it("words this side's own notice as accepted here", async () => {
    const root = await openChat({ timeline: () => [notice(false)] });
    expect(line(root)?.textContent).toBe(t("chats.inviteAccepted.outbound"));
  });

  it("leaves a message after the line a bubble", async () => {
    const root = await openChat({ timeline: () => [notice(true), message] });
    expect(root.querySelectorAll('[data-testid="invite-accepted-line"]')).toHaveLength(1);
    expect(root.textContent).toContain("hi");
  });

  it("previews the line in the list, by direction", async () => {
    const { root } = await mountApp({
      conversations: () => [
        conversation({ displayName: "Ada", lastMessageKind: "invite_accepted", lastMessageInbound: true, lastMessageAtMs: 1 }),
        conversation({ displayName: "Grace", groupId: "ef".repeat(32), lastMessageKind: "invite_accepted", lastMessageInbound: false, lastMessageAtMs: 2 }),
      ],
    });
    await flushUntil(() =>
      [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Ada")),
    );
    expect(buttonNamed(root, "Ada").textContent).toContain(t("chats.inviteAccepted.inbound"));
    expect(buttonNamed(root, "Grace").textContent).toContain(t("chats.inviteAccepted.outbound"));
  });

  it("an invite_accepted event adds no unread and reads the list again", async () => {
    let reads = 0;
    const { root, emit } = await mountApp({
      conversations: () => {
        reads += 1;
        return [conversation({ lastMessageKind: "invite_accepted", lastMessageInbound: true, lastMessageAtMs: 1 })];
      },
    });
    await flushUntil(() => reads > 0 && [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")));
    titledButton(root, t("nav.settings")).click();
    await flush();
    const before = reads;

    emit("chat://event", { type: "invite_accepted", groupId: GROUP, localSeq: 1 });
    await flush();
    expect(reads).toBeGreaterThan(before);
    expect(chatBadge(root), "a line, not a message: no badge").toBeNull();

    emit("chat://event", { type: "message_new", groupId: GROUP, localSeq: 2, inbound: true });
    await flush();
    expect(chatBadge(root), "a message after it still counts").not.toBeNull();
  });
});
