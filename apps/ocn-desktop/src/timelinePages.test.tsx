// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): which page a timeline read asks
// for, and what stays on screen after it lands, are outcomes of the panel.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { TimelineItemDto } from "./bindings";
import {
  buttonNamed,
  GROUP,
  flush,
  flushUntil,
  installDomStubs,
  mountApp,
  type CommandTable,
} from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

/** A delivered row of the open DM, `localSeq` its key; the body names it. */
const row = (localSeq: number, inbound = true): TimelineItemDto => ({
  localSeq,
  kind: "chat",
  senderUserId: null,
  senderName: null,
  senderAvatarUpdatedAtMs: null,
  media: null,
  groupInvite: null,
  systemEvent: null,
  actorUserId: null,
  actorName: null,
  fromName: null,
  newName: null,
  body: `row ${localSeq}`,
  inbound,
  state: inbound ? 4 : 2,
  acks: 0,
  createdAtMs: localSeq * 60_000,
});

/** `count` rows ending at `last`, oldest first as the command answers. */
const rowsEndingAt = (last: number, count: number) =>
  Array.from({ length: count }, (_, i) => row(last - count + 1 + i));

/** Every timeline read, in order: `[beforeSeq, limit]`. */
type Read = { beforeSeq: number | null; limit: number };

async function openDm(timeline: CommandTable["timeline"]) {
  const reads: Read[] = [];
  const app = await mountApp({
    timeline: (args) => {
      reads.push({ beforeSeq: (args?.beforeSeq as number | null) ?? null, limit: args?.limit as number });
      return timeline(args) as TimelineItemDto[];
    },
  });
  await flushUntil(() =>
    [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")),
  );
  buttonNamed(app.root, "Peer").click();
  await flush();
  return { ...app, reads };
}

/** The `localSeq` of every row on screen, oldest first, by its body. */
const seqs = (root: HTMLElement) =>
  [...root.querySelectorAll("*")]
    .filter((el) => el.childElementCount === 0 && (el.textContent ?? "").startsWith("row "))
    .map((el) => Number(el.textContent!.slice(4)));

/** The scrolling message area, by the e2ee banner it opens with. */
const list = (root: HTMLElement) =>
  root.querySelector("div.overflow-y-auto > div.rounded-full")!.parentElement as HTMLElement;

describe("the timeline pages", () => {
  it("opening a conversation reads the newest page alone", async () => {
    const { root, reads } = await openDm(() => rowsEndingAt(120, 50));
    expect(reads).toEqual([{ beforeSeq: null, limit: 50 }]);
    expect(seqs(root)[0]).toBe(71);
    expect(seqs(root)).toHaveLength(50);
  });

  it("scrolling to the top reads the page before the oldest row and keeps both in order", async () => {
    const { root, reads } = await openDm((args) =>
      args?.beforeSeq === null ? rowsEndingAt(120, 50) : rowsEndingAt(70, 50),
    );
    list(root).dispatchEvent(new Event("scroll"));
    await flushUntil(() => seqs(root).length === 100);
    expect(reads[1]).toEqual({ beforeSeq: 71, limit: 50 });
    const all = seqs(root);
    expect(all).toHaveLength(100);
    expect(new Set(all).size).toBe(100);
    expect(all[0]).toBe(21);
    expect(all[99]).toBe(120);
  });

  it("a short older page ends the paging: the top asks no further", async () => {
    const { root, reads } = await openDm((args) =>
      args?.beforeSeq === null ? rowsEndingAt(120, 50) : rowsEndingAt(70, 3),
    );
    list(root).dispatchEvent(new Event("scroll"));
    await flushUntil(() => seqs(root).length === 53);
    list(root).dispatchEvent(new Event("scroll"));
    await flush();
    expect(reads).toHaveLength(2);
    expect(seqs(root)[0]).toBe(68);
  });

  it("a message arriving re-reads the newest part only, and the older page stays", async () => {
    let arrived = false;
    const { root, reads, emit } = await openDm((args) => {
      if (args?.beforeSeq !== null) return rowsEndingAt(70, 50);
      return arrived ? [...rowsEndingAt(120, 50), row(121)] : rowsEndingAt(120, 50);
    });
    list(root).dispatchEvent(new Event("scroll"));
    await flushUntil(() => seqs(root).length === 100);
    arrived = true;
    emit("chat://event", { type: "message_new", groupId: GROUP, localSeq: 121, inbound: true });
    await flushUntil(() => seqs(root).includes(121));
    expect(reads[2]).toEqual({ beforeSeq: null, limit: 50 });
    const all = seqs(root);
    expect(all).toHaveLength(101);
    expect(new Set(all).size).toBe(101);
    expect(all[0]).toBe(21);
  });

  it("an ack count raises its row's counter in place, with no timeline read", async () => {
    const { root, reads, emit } = await openDm(() => [row(9, false), row(10)]);
    expect(root.querySelectorAll('[title="Delivered to peer device"]'), "no ack mark before").toHaveLength(0);
    emit("chat://event", { type: "ack_count", groupId: GROUP, localSeq: 9, messageId: "ef".repeat(16), acks: 1 });
    await flush();
    const marks = root.querySelectorAll('[title="Delivered to peer device"]');
    expect(marks, "the row's ack mark").toHaveLength(1);
    expect(reads).toEqual([{ beforeSeq: null, limit: 50 }]);
  });
});
