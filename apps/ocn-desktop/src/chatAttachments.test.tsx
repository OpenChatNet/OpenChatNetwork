// @vitest-environment jsdom
// The chat page's file flows (docs/15 §8.1): a picked file goes out from
// its path, a transfer report moves its card in place, and the card's menu
// and save act on the file.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AttachmentDto, StatusDto, TimelineItemDto } from "./bindings";
import { t } from "./i18n";
import {
  buttonNamed,
  CONVERSATION,
  eventually,
  flush,
  flushUntil,
  GROUP,
  installDomStubs,
  MESSAGE,
  mountApp,
  stubCanvas,
  stubPlugin,
  stubObjectUrls,
  stubPictureSource,
  type CommandTable,
  type InvokeRaw,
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
  return { app, root: app.root };
}

const NOTES: AttachmentDto = {
  name: "notes.txt",
  mime: "text/plain",
  plainSize: 1000,
  kind: "file",
  state: "uploading",
  transferredBytes: 0,
  expiresAtMs: 0,
  failCode: 0,
  directOnly: false,
  receivedBy: 0,
  memberCount: 0,
  thumbMime: null,
};

const STATUS: StatusDto = {
  connectedRelays: 0,
  searchingRelays: false,
  consecutiveFailures: 0,
  lastError: null,
  lanDiscovery: false,
  lanDiscoveryAuto: false,
  lanDirect: false,
  lanDirectPeers: 0,
};

const HOLIDAY: AttachmentDto = {
  ...NOTES,
  name: "holiday.jpg",
  mime: "image/jpeg",
  plainSize: 4_000_000,
  kind: "image",
  state: "ready",
  transferredBytes: 4_000_000,
  thumbMime: "image/webp",
};

/** An attachment row: `inbound` by default; this side's rows carry the failed state 3. */
const fileRow = (localSeq: number, attachment: AttachmentDto, inbound = true): TimelineItemDto => ({
  ...MESSAGE,
  localSeq,
  body: "",
  inbound,
  state: inbound ? 4 : 3,
  attachment,
});

const rightClick = (el: Element) =>
  el.dispatchEvent(new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 40, clientY: 60 }));

describe("chat page attachments", () => {
  it("a_picked_original_goes_out_from_its_path_and_its_card_lands", async () => {
    stubPictureSource(3_000, 2_000);
    stubCanvas(10_000);
    const sent: InvokeRaw[] = [];
    const { root } = await openChat({
      attachment_info: () => ({ name: "holiday.jpg", mime: "image/jpeg", size: 4_000_000 }),
      attachment_preview: () => new Uint8Array(1_000),
      send_attachment: (_args, raw) => {
        sent.push(raw!);
        return 41;
      },
      timeline: () => (sent.length > 0 ? [fileRow(41, { ...HOLIDAY, state: "uploading", transferredBytes: 0 }, false)] : []),
    });
    const picks = stubPlugin("plugin:dialog|open", () => "/tmp/holiday.jpg");
    byId(root, "attach-button")!.click();
    await eventually(() => sent.length === 1);
    // Any file may be picked: no type filter.
    expect(picks[0][1]).toEqual({ options: { multiple: false, directory: false } });
    expect(sent[0].headers).toEqual({
      "x-ocn-group-id": GROUP,
      "x-ocn-path": encodeURIComponent("/tmp/holiday.jpg"),
      "x-ocn-name": "holiday.jpg",
      "x-ocn-mime": "image/jpeg",
      "x-ocn-kind": "2",
      "x-ocn-thumb-mime": "image/webp",
    });
    expect(sent[0].bytes.byteLength).toBe(10_000);
    await eventually(() => byId(root, "file-message") !== null);
    expect(byId(root, "file-message")!.dataset.state).toBe("uploading");
    // A file row has nothing to copy.
    expect(byId(root, "copy-message")).toBeNull();
  });

  it("a_plain_file_goes_with_an_empty_body", async () => {
    const sent: InvokeRaw[] = [];
    const { root } = await openChat({
      attachment_info: () => ({ name: "notes.txt", mime: "text/plain", size: 1000 }),
      send_attachment: (_args, raw) => {
        sent.push(raw!);
        return 42;
      },
      timeline: () => (sent.length > 0 ? [fileRow(42, { ...NOTES, state: "uploading" }, false)] : []),
    });
    stubPlugin("plugin:dialog|open", () => "/tmp/notes.txt");
    byId(root, "attach-button")!.click();
    await eventually(() => sent.length === 1);
    expect(sent[0].bytes.byteLength).toBe(0);
    expect(sent[0].headers).toEqual({
      "x-ocn-group-id": GROUP,
      "x-ocn-path": encodeURIComponent("/tmp/notes.txt"),
      "x-ocn-name": "notes.txt",
      "x-ocn-mime": "text/plain",
      "x-ocn-kind": "1",
    });
    await eventually(() => byId(root, "file-name") !== null);
    expect(byId(root, "file-name")!.textContent).toBe("notes.txt");
  });

  it("a_file_over_4_gb_says_so_and_nothing_is_sent", async () => {
    const sent: InvokeRaw[] = [];
    const { root } = await openChat({
      attachment_info: () => ({ name: "huge.mov", mime: "video/quicktime", size: 4 * 1024 * 1024 * 1024 + 1 }),
      send_attachment: (_args, raw) => {
        sent.push(raw!);
        return 43;
      },
    });
    stubPlugin("plugin:dialog|open", () => "/tmp/huge.mov");
    byId(root, "attach-button")!.click();
    await eventually(() => (byId(root, "composer-error")?.textContent ?? "") !== "");
    expect(byId(root, "composer-error")!.textContent).toBe(t("chat.attach.tooLarge"));
    expect(byId(root, "lan-direct-turn-on")).toBeNull();
    expect(sent).toEqual([]);
  });

  it("a_big_file_with_LAN_direct_transfer_off_offers_the_switch_and_nothing_is_sent", async () => {
    const sent: InvokeRaw[] = [];
    const asked: boolean[] = [];
    const { root } = await openChat({
      attachment_info: () => ({ name: "big.mov", mime: "video/quicktime", size: 30 * 1024 * 1024 }),
      service_status: () => ({ ...STATUS, lanDirect: asked.length > 0 }),
      set_lan_direct: (args) => {
        asked.push(Boolean(args?.enabled));
        return null;
      },
      send_attachment: (_args, raw) => {
        sent.push(raw!);
        return 43;
      },
    });
    stubPlugin("plugin:dialog|open", () => "/tmp/big.mov");
    byId(root, "attach-button")!.click();
    await eventually(() => byId(root, "lan-direct-turn-on") !== null);
    expect(byId(root, "composer-error")!.textContent).toBe(t("chat.attach.needsLanDirect"));
    byId(root, "lan-direct-turn-on")!.click();
    await eventually(() => byId(root, "composer-error")!.textContent === t("chat.attach.lanDirectOn"));
    expect(asked).toEqual([true]);
    // On now: the switch offer is gone and the file still has to be picked again.
    expect(byId(root, "lan-direct-turn-on")).toBeNull();
    expect(sent).toEqual([]);
  });

  it("a_switch_that_did_not_turn_on_says_so_in_a_friendly_line", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat({
      attachment_info: () => ({ name: "big.mov", mime: "video/quicktime", size: 30 * 1024 * 1024 }),
      service_status: () => STATUS,
      set_lan_direct: () => Promise.reject({ code: "lan_direct", message: "bind 0.0.0.0:0 failed" }),
    });
    stubPlugin("plugin:dialog|open", () => "/tmp/big.mov");
    byId(root, "attach-button")!.click();
    await eventually(() => byId(root, "lan-direct-turn-on") !== null);
    byId(root, "lan-direct-turn-on")!.click();
    await eventually(() => byId(root, "composer-error")!.textContent === t("relays.direct.startFailed"));
    // Still offered: the switch did not move, and the raw reason stays off the page.
    expect(byId(root, "lan-direct-turn-on")).not.toBeNull();
    expect(root.textContent).not.toContain("0.0.0.0");
    expect(warn).not.toHaveBeenCalled();
  });

  it("a_refused_picker_says_so_without_the_raw_message", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openChat();
    stubPlugin("plugin:dialog|open", () => Promise.reject({ code: "invalid_path", message: "Dialog(Refused)" }));
    byId(root, "attach-button")!.click();
    await eventually(() => (byId(root, "composer-error")?.textContent ?? "") !== "");
    expect(byId(root, "composer-error")!.textContent).toBe(t("chat.attach.pickFailed"));
    expect(byId(root, "composer-error")!.textContent).not.toContain("Dialog");
  });

  it("a_transfer_report_moves_the_card_in_place_without_another_read", async () => {
    let reads = 0;
    const { app, root } = await openChat({
      timeline: () => {
        reads += 1;
        return [fileRow(41, { ...NOTES, state: "uploading", transferredBytes: 0 }, false)];
      },
    });
    await eventually(() => byId(root, "file-message") !== null);
    expect(byId(root, "file-status")!.textContent).toBe(t("chat.file.uploading"));
    expect(byId(root, "file-progress")!.style.width).toBe("0%");
    app.emit("chat://event", { type: "attachment_state", groupId: GROUP, localSeq: 41, state: 0, transferredBytes: 500, failCode: 0 });
    await flush();
    expect(byId(root, "file-progress")!.style.width).toBe("50%");
    expect(reads).toBe(1);
    app.emit("chat://event", { type: "attachment_state", groupId: GROUP, localSeq: 41, state: 3, transferredBytes: 1000, failCode: 0 });
    await flush();
    expect(byId(root, "file-message")!.dataset.state).toBe("ready");
    expect(byId(root, "file-progress")).toBeNull();
    expect(byId(root, "file-status")!.textContent).toBe(t("chat.file.ready"));
    // A report for another conversation is not this page's.
    app.emit("chat://event", { type: "attachment_state", groupId: "ef".repeat(32), localSeq: 41, state: 4, transferredBytes: 1, failCode: 9002 });
    await flush();
    expect(byId(root, "file-message")!.dataset.state).toBe("ready");
    expect(reads).toBe(1);
  });

  it("a_report_that_lands_while_a_read_is_out_is_followed_by_one_more", async () => {
    let reads = 0;
    let hold = false;
    let held: ((items: TimelineItemDto[]) => void) | null = null;
    const { app, root } = await openChat({
      timeline: () => {
        reads += 1;
        // The read that is out when the report lands answers an older snapshot.
        if (hold) {
          hold = false;
          return new Promise<TimelineItemDto[]>((resolve) => {
            held = resolve;
          });
        }
        return reads === 1
          ? [fileRow(41, { ...NOTES, state: "uploading", transferredBytes: 0 }, false)]
          : [fileRow(41, { ...NOTES, state: "ready", transferredBytes: 1000 }, false)];
      },
    });
    await eventually(() => byId(root, "file-message") !== null);
    hold = true;
    app.emit("chat://event", { type: "message_new", groupId: GROUP, localSeq: 42, inbound: true });
    await flushUntil(() => held !== null);
    app.emit("chat://event", { type: "attachment_state", groupId: GROUP, localSeq: 41, state: 3, transferredBytes: 1000, failCode: 0 });
    await flush();
    expect(byId(root, "file-message")!.dataset.state).toBe("ready");
    const before = reads;
    held!([fileRow(41, { ...NOTES, state: "uploading", transferredBytes: 0 }, false)]);
    await eventually(() => reads === before + 1);
    await flush();
    expect(byId(root, "file-message")!.dataset.state).toBe("ready");
    expect(byId(root, "file-status")!.textContent).toBe(t("chat.file.ready"));
  });

  it("a_failed_upload_goes_again_from_the_card_and_not_twice_from_the_row", async () => {
    const retried: number[] = [];
    const { root } = await openChat({
      timeline: () => [fileRow(41, { ...NOTES, state: "failed", transferredBytes: 300, failCode: 9002 }, false)],
      retry_message: (args) => {
        retried.push(Number(args?.localSeq));
        return 41;
      },
    });
    await eventually(() => byId(root, "file-retry") !== null);
    expect(byId(root, "file-status")!.textContent).toBe(t("chat.file.reason.failed"));
    expect(byId(root, "retry-message")).toBeNull();
    byId(root, "file-retry")!.click();
    await eventually(() => retried.length === 1);
    expect(retried).toEqual([41]);
  });

  it("an_original_card_has_the_picture_menu_and_saves_under_its_own_name", async () => {
    const saved: unknown[] = [];
    stubObjectUrls();
    const { root } = await openChat({
      timeline: () => [fileRow(9, HOLIDAY)],
      media_data: () => new Uint8Array([1]),
      save_attachment: (args) => {
        saved.push(args);
      },
    });
    await eventually(() => byId(root, "file-message") !== null);
    const picks = stubPlugin("plugin:dialog|save", () => "/tmp/holiday.jpg");
    rightClick(byId(root, "file-message")!);
    await flush();
    expect(byId(root, "context-menu-collect-sticker")).not.toBeNull();
    byId(root, "context-menu-save-media")!.click();
    await eventually(() => (byId(root, "media-notice")?.textContent ?? "") === t("media.notice.saved"));
    expect(picks[0][1]).toEqual({ options: { defaultPath: "holiday.jpg" } });
    expect(saved).toEqual([{ localSeq: 9, outPath: "/tmp/holiday.jpg" }]);
  });

  it("a_plain_file_saves_from_its_card_once_it_is_on_this_device", async () => {
    const saved: unknown[] = [];
    const { root } = await openChat({
      timeline: () => [fileRow(9, { ...NOTES, state: "ready", transferredBytes: 1000 })],
      save_attachment: (args) => {
        saved.push(args);
      },
    });
    await eventually(() => byId(root, "file-save") !== null);
    stubPlugin("plugin:dialog|save", () => "/tmp/notes.txt");
    byId(root, "file-save")!.click();
    await eventually(() => saved.length === 1);
    expect(saved).toEqual([{ localSeq: 9, outPath: "/tmp/notes.txt" }]);
  });

  it("a_file_not_on_this_device_offers_no_menu_and_no_save", async () => {
    const { root } = await openChat({ timeline: () => [fileRow(9, { ...NOTES, state: "remote" })] });
    await eventually(() => byId(root, "file-message") !== null);
    expect(byId(root, "file-save")).toBeNull();
    rightClick(byId(root, "file-message")!);
    await flush();
    expect(byId(root, "context-menu")).toBeNull();
  });
});
