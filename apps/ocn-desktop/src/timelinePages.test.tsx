// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): which page a timeline read asks
// for, and what stays on screen after it lands, are outcomes of the panel.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import {
  buttonNamed,
  flush,
  flushUntil,
  GROUP,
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
  attachment: null,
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

async function openDm(timeline: CommandTable["timeline"], commands: CommandTable = {}) {
  const reads: Read[] = [];
  const app = await mountApp({
    ...commands,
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

/** Two loaded pages: 21–120 on screen, `reads` holding both. */
async function openTwoPages() {
  const opened = await openDm((args) =>
    args?.beforeSeq === null ? rowsEndingAt(120, Number(args.limit)) : rowsEndingAt(70, 50),
  );
  list(opened.root).dispatchEvent(new Event("scroll"));
  await flushUntil(() => seqs(opened.root).length === 100);
  return opened;
}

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

  it("a short first page is the whole history: the top asks for nothing", async () => {
    const { root, reads } = await openDm(() => rowsEndingAt(5, 5));
    list(root).dispatchEvent(new Event("scroll"));
    await flush();
    expect(reads).toEqual([{ beforeSeq: null, limit: 50 }]);
  });

  it("a change that may sit in an older page reads every loaded row as one page", async () => {
    const { root, reads, emit } = await openTwoPages();
    emit("chat://event", { type: "group_invite_changed", dmGroupId: GROUP, targetGroupId: "ef".repeat(32) });
    await flushUntil(() => reads.length === 3);
    await flush();
    expect(reads[2]).toEqual({ beforeSeq: null, limit: 100 });
    expect(seqs(root)).toHaveLength(100);
    expect(seqs(root)[0]).toBe(21);
  });

  it("a state change on an older page's row moves that row alone", async () => {
    // Row 30 is this side's, still sending; the event fails it.
    const { root, reads, emit } = await openDm((args) =>
      (args?.beforeSeq === null ? rowsEndingAt(120, 50) : rowsEndingAt(70, 50)).map((item) =>
        item.localSeq === 30 ? { ...item, inbound: false, state: 0 } : item,
      ),
    );
    list(root).dispatchEvent(new Event("scroll"));
    await flushUntil(() => seqs(root).length === 100);
    expect(root.querySelectorAll('[data-testid="retry-message"]')).toHaveLength(0);
    emit("chat://event", { type: "message_state", groupId: GROUP, localSeq: 30, state: 3 });
    await flush();
    expect(root.querySelectorAll('[data-testid="retry-message"]'), "the failed row offers a retry").toHaveLength(1);
    expect(reads).toHaveLength(2);
  });

  it("a row still being sent stays last when a message arrives", async () => {
    // The send never answers: the row is still out when the other side's message lands.
    let arrived = false;
    const { root, emit } = await openDm(
      (args) =>
        args?.beforeSeq === null
          ? [...rowsEndingAt(4, 4), row(5, false), ...(arrived ? [row(6)] : [])]
          : [],
      { send_message: () => new Promise<number>(() => {}) },
    );
    const box = root.querySelector("textarea")! as HTMLTextAreaElement;
    box.value = "row -1";
    box.dispatchEvent(new Event("input", { bubbles: true }));
    await flush();
    buttonNamed(root, t("chats.send")).click();
    await flushUntil(() => seqs(root).includes(-1));
    arrived = true;
    emit("chat://event", { type: "message_new", groupId: GROUP, localSeq: 6, inbound: true });
    await flushUntil(() => seqs(root).includes(6));
    expect(seqs(root).slice(-2)).toEqual([6, -1]);
  });

  it("a page that leaves the area unscrollable asks for the next one itself", async () => {
    const { root, reads } = await openDm((args) => {
      if (args?.beforeSeq === null) return rowsEndingAt(120, 50);
      if (args?.beforeSeq === 71) return rowsEndingAt(70, 50);
      return rowsEndingAt(20, 3);
    });
    const pane = list(root);
    // jsdom lays nothing out: a 400 px list in a 600 px area cannot scroll.
    Object.defineProperty(pane, "clientHeight", { value: 600, configurable: true });
    Object.defineProperty(pane, "scrollHeight", { value: 400, configurable: true });
    // The first page landed before the area had a size: the top scroll starts it.
    pane.dispatchEvent(new Event("scroll"));
    await flushUntil(() => seqs(root).length === 103);
    expect(reads).toEqual([
      { beforeSeq: null, limit: 50 },
      { beforeSeq: 71, limit: 50 },
      { beforeSeq: 21, limit: 50 },
    ]);
    expect(seqs(root)[0]).toBe(18);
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
