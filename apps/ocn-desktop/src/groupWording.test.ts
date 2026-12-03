// @vitest-environment jsdom
// Component-adjacent test (V1.2): the group wording helpers over the
// shared DTO fixtures — titles, list previews and system lines.
import { afterEach, describe, expect, it } from "vitest";
import type { ConversationDto, TimelineItemDto } from "./bindings";
import { setLocalePref } from "./i18n";
import { conversationTitle, groupPreview, shortHex, SYSTEM_EVENT, systemLineCopy } from "./mapping";
import { CONVERSATION, GROUP, GROUP_CONVERSATION, systemLine } from "./testShell";

afterEach(() => setLocalePref("auto"));

describe("group wording", () => {
  const group = (over: Partial<ConversationDto> = {}): ConversationDto => ({ ...GROUP_CONVERSATION, ...over });
  const line = (event: number, over: Partial<TimelineItemDto> = {}): TimelineItemDto => ({
    ...systemLine(event, "cd".repeat(32)),
    actorName: "Ada",
    ...over,
  });

  it("titles a group with its member count, and a DM as before", () => {
    expect(conversationTitle(group())).toBe("Plans (3)");
    expect(conversationTitle(group({ displayName: null }))).toBe(`${shortHex(GROUP_CONVERSATION.groupId)} (3)`);
    expect(conversationTitle({ ...CONVERSATION, displayName: "Peer" })).toBe("Peer");
  });

  it("prefixes a group's last message with its sender, and leaves a DM alone", () => {
    setLocalePref("en");
    expect(groupPreview(group({ lastMessagePreview: "ok", lastMessageSenderName: "Ada" }))).toBe("Ada: ok");
    expect(groupPreview(group({ lastMessagePreview: "mine", lastMessageSenderName: null }))).toBe("mine");
    expect(groupPreview({ ...CONVERSATION, lastMessagePreview: "hi" })).toBe("hi");
    expect(groupPreview({ ...CONVERSATION, lastMessagePreview: null })).toBeNull();
  });

  it("words the last invite card and the last system line in the list", () => {
    setLocalePref("en");
    expect(groupPreview(group({ lastMessageKind: "group_invite", lastMessagePreview: "Trip", lastMessageSenderName: "Ada" }))).toBe(
      'Ada invited you to "Trip"',
    );
    expect(groupPreview(group({ lastMessageKind: "system", lastMessagePreview: null, lastMessageSystemEvent: SYSTEM_EVENT.joined, lastMessageSenderName: "Ada" }))).toBe("Ada joined");
    expect(groupPreview(group({ lastMessageKind: "system", lastMessagePreview: null, lastMessageSystemEvent: SYSTEM_EVENT.renamed, lastMessageSenderName: "Ada" }))).toBe("Ada renamed the group");
  });

  it("names the actor, or 'you' when this side did it", () => {
    setLocalePref("en");
    expect(systemLineCopy(line(SYSTEM_EVENT.created), GROUP)).toBe("Ada created the group");
    expect(systemLineCopy(systemLine(SYSTEM_EVENT.created), GROUP)).toBe("You created the group");
    expect(systemLineCopy(line(SYSTEM_EVENT.left), null)).toBe("Ada left");
    expect(systemLineCopy(line(SYSTEM_EVENT.left, { actorName: null }), GROUP)).toBe(`${shortHex("cd".repeat(32))} left`);
  });

  it("covers every event, with the old name on a rename", () => {
    setLocalePref("en");
    expect(systemLineCopy(line(SYSTEM_EVENT.joined), null)).toBe("Ada joined");
    expect(systemLineCopy(line(SYSTEM_EVENT.memberJoined), null)).toBe("Ada joined");
    expect(systemLineCopy(line(SYSTEM_EVENT.removed), null)).toBe("Ada removed a member");
    expect(systemLineCopy(line(SYSTEM_EVENT.dissolved), null)).toBe("Ada dissolved the group");
    expect(systemLineCopy(line(SYSTEM_EVENT.renamed, { body: "", fromName: "Plans", newName: "Trip" }), null)).toBe('Ada renamed the group from "Plans" to "Trip"');
    expect(systemLineCopy(line(SYSTEM_EVENT.renamed, { body: "", newName: "Trip" }), null)).toBe('Ada renamed the group to "Trip"');
    expect(systemLineCopy(line(99), null)).toBe("");
  });

  // Final-review fix 2: the new name is its own field. A system row's `body`
  // is the row's protobuf bytes (now blanked at the boundary) — whatever is
  // in it must never reach the wording.
  it("reads the new name from newName, never from the row bytes in body", () => {
    setLocalePref("en");
    const bytes = "\u{8}\u{4}\u{12}\u{3}Trip\u{1a}\u{5}Plans";
    expect(systemLineCopy(line(SYSTEM_EVENT.renamed, { body: bytes, fromName: "Plans", newName: "Trip" }), null)).toBe('Ada renamed the group from "Plans" to "Trip"');
    expect(systemLineCopy(line(SYSTEM_EVENT.renamed, { body: "Trip" }), null)).toBe("Ada renamed the group");
    expect(systemLineCopy(line(SYSTEM_EVENT.renamed, { body: "Trip", newName: null }), null)).toBe("Ada renamed the group");
  });

  it("reads in Chinese too, with the full-width colon in the preview", () => {
    setLocalePref("zh-CN");
    expect(systemLineCopy(systemLine(SYSTEM_EVENT.joined), GROUP)).toBe("你加入了群聊");
    expect(groupPreview(group({ lastMessagePreview: "好的", lastMessageSenderName: "Ada" }))).toBe("Ada：好的");
  });
});
