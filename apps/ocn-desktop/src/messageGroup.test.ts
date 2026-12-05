// @vitest-environment jsdom
// Unit test: when a message continues its sender's block (V1.3.1 §2.3.4).
import { describe, expect, it } from "vitest";
import { MESSAGE } from "./testShell";
import { continuesGroup, MESSAGE_GROUP_GAP_MS } from "./messageGroup";

describe("message grouping", () => {
  it("the gap is two minutes", () => {
    expect(MESSAGE_GROUP_GAP_MS).toBe(120_000);
  });

  it("two messages of one sender inside the gap form a block; at the gap they do not", () => {
    const first = { ...MESSAGE, localSeq: 1, createdAtMs: 1_000_000 };
    expect(continuesGroup({ ...first, localSeq: 2, createdAtMs: 1_000_000 + MESSAGE_GROUP_GAP_MS - 1 }, first)).toBe(true);
    expect(continuesGroup({ ...first, localSeq: 3, createdAtMs: 1_000_000 + MESSAGE_GROUP_GAP_MS }, first)).toBe(false);
  });

  it("a null predecessor, another sender, the other side and a notice all break a block", () => {
    const first = { ...MESSAGE, localSeq: 1, createdAtMs: 1_000_000 };
    expect(continuesGroup(first, null)).toBe(false);
    expect(continuesGroup({ ...first, localSeq: 2, senderUserId: "ef".repeat(32) }, first)).toBe(false);
    expect(continuesGroup({ ...first, localSeq: 3, inbound: false, senderUserId: null }, first)).toBe(false);
    expect(continuesGroup({ ...first, localSeq: 4, kind: "system" as const }, first)).toBe(false);
    expect(continuesGroup({ ...first, localSeq: 5 }, { ...first, kind: "system" as const })).toBe(false);
  });

  it("a message stamped before its predecessor (another clock) is never grouped", () => {
    const first = { ...MESSAGE, localSeq: 1, createdAtMs: 1_000_000 };
    expect(continuesGroup({ ...first, localSeq: 2, createdAtMs: 999_000 }, first)).toBe(false);
  });

  it("two own messages form a block too; the sender id does not matter on our side", () => {
    const first = { ...MESSAGE, localSeq: 1, createdAtMs: 1_000_000, inbound: false, senderUserId: null };
    const second = { ...first, localSeq: 2, createdAtMs: 1_010_000 };
    expect(continuesGroup(second, first)).toBe(true);
  });
});
