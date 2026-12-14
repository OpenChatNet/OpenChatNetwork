// @vitest-environment jsdom
// The file card (docs/15 §8.1): what it says in every transfer state, and
// what its buttons and its picture do.
import { afterEach, describe, expect, it, vi } from "vitest";
import { createSignal } from "solid-js";
import type { AttachmentDto, TimelineItemDto } from "./bindings";
import FileMessage from "./components/FileMessage";
import { t } from "./i18n";
import { flush, installDomStubs, MESSAGE, mountComponent, stubObjectUrls, stubTauri, type CommandTable } from "./testShell";

installDomStubs();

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

afterEach(() => vi.restoreAllMocks());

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

const row = (attachment: AttachmentDto): TimelineItemDto => ({ ...MESSAGE, body: "", inbound: false, attachment });
const inboundRow = (attachment: AttachmentDto): TimelineItemDto => ({ ...row(attachment), inbound: true });

/** One card on its own: what its handlers were asked, by name. */
function mountCard(item: TimelineItemDto, commands: CommandTable = {}, withRetry = true) {
  stubTauri(commands);
  const calls: string[] = [];
  const saved: TimelineItemDto[] = [];
  const root = mountComponent(() => (
    <FileMessage
      item={item}
      onRetry={withRetry ? () => void calls.push("retry") : undefined}
      onSave={(it) => void saved.push(it)}
      onOpen={(url) => void calls.push(`open ${url}`)}
      onContextMenu={() => void calls.push("menu")}
    />
  ));
  return { root, calls, saved };
}

/** A card whose row changes the way the page patches it: through a signal. */
function mountLiveCard(item: TimelineItemDto) {
  const [current, setCurrent] = createSignal(item);
  const root = mountComponent(() => <FileMessage item={current()} onSave={() => {}} onOpen={() => {}} />);
  return { root, report: (transferredBytes: number) => setCurrent({ ...item, attachment: { ...item.attachment!, transferredBytes } }) };
}

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;
const card = (root: HTMLElement) => root.querySelector('[data-testid="file-message"]') as HTMLElement;
const status = (root: HTMLElement) => byId(root, "file-status")!.textContent;
const click = (el: Element) => el.dispatchEvent(new MouseEvent("click", { bubbles: true }));
const rightClick = (el: Element) =>
  el.dispatchEvent(new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 40, clientY: 60 }));

describe("file card", () => {
  it("an_upload_shows_the_name_the_size_and_a_bar_at_its_progress", () => {
    const { root } = mountCard(row({ ...NOTES, transferredBytes: 500 }));
    expect(card(root).dataset.state).toBe("uploading");
    expect(card(root).dataset.kind).toBe("file");
    expect(byId(root, "file-name")!.textContent).toBe("notes.txt");
    expect(card(root).textContent).toContain("1000 B");
    expect(status(root)).toBe(t("chat.file.uploading"));
    expect(byId(root, "file-progress")!.style.width).toBe("50%");
    expect(byId(root, "file-save")).toBeNull();
    expect(byId(root, "file-retry")).toBeNull();
  });

  it("a_row_waiting_its_turn_and_a_running_download_both_read_as_downloading", () => {
    const waiting = mountCard(row({ ...NOTES, state: "remote" }));
    expect(status(waiting.root)).toBe(t("chat.file.downloading"));
    expect(byId(waiting.root, "file-progress")).toBeNull();
    const running = mountCard(row({ ...NOTES, state: "downloading", transferredBytes: 250 }));
    expect(status(running.root)).toBe(t("chat.file.downloading"));
    expect(byId(running.root, "file-progress")!.style.width).toBe("25%");
  });

  it("a_file_on_this_device_says_it_is_ready_and_saves", async () => {
    const { root, saved } = mountCard(row({ ...NOTES, state: "ready", transferredBytes: 1000 }));
    expect(status(root)).toBe(t("chat.file.ready"));
    expect(byId(root, "file-save")!.textContent).toBe(t("contextMenu.saveMedia"));
    click(byId(root, "file-save")!);
    await flush();
    expect(saved).toHaveLength(1);
    expect(saved[0].attachment?.name).toBe("notes.txt");
  });

  it("a_failed_transfer_says_its_class_and_goes_again_from_the_card", async () => {
    const { root, calls } = mountCard(row({ ...NOTES, state: "failed", transferredBytes: 300, failCode: 5004 }));
    expect(status(root)).toBe(t("chat.file.reason.relayFull"));
    expect(byId(root, "file-retry")!.textContent).toBe(t("chats.retry"));
    click(byId(root, "file-retry")!);
    await flush();
    expect(calls).toEqual(["retry"]);
  });

  it("a_file_with_no_address_this_version_understands_is_not_offered_another_try", () => {
    const { root } = mountCard(row({ ...NOTES, state: "failed", failCode: 9001 }));
    expect(status(root)).toBe(t("chat.file.reason.failed"));
    expect(byId(root, "file-retry")).toBeNull();
  });

  it("an_expired_file_says_so_and_offers_neither_a_retry_nor_a_save", () => {
    const { root } = mountCard(row({ ...NOTES, state: "expired", failCode: 5003 }));
    expect(status(root)).toBe(t("chat.file.expired"));
    expect(byId(root, "file-retry")).toBeNull();
    expect(byId(root, "file-save")).toBeNull();
  });

  it("a_file_the_relay_no_longer_holds_says_so_and_offers_no_retry", () => {
    const { root } = mountCard(row({ ...NOTES, state: "failed", failCode: 5003 }));

    expect(status(root)).toBe(t("chat.file.reason.gone"));
    expect(status(root)).not.toBe(t("chat.file.expired"));
    expect(byId(root, "file-retry")).toBeNull();
  });

  it("no_retry_button_where_nothing_this_side_sends_gets_through", () => {
    const { root } = mountCard(row({ ...NOTES, state: "failed", failCode: 9002 }), {}, false);
    expect(status(root)).toBe(t("chat.file.reason.failed"));
    expect(byId(root, "file-retry")).toBeNull();
  });

  it("an_original_shows_its_thumb_under_its_name_and_size_and_opens_once_clicked", async () => {
    const urls = stubObjectUrls();
    const asked: number[] = [];
    const { root, calls } = mountCard(row(HOLIDAY), {
      media_data: () => new Uint8Array([1]),
      attachment_data: (args) => {
        asked.push(Number(args?.localSeq));
        return new Uint8Array([2]);
      },
    });
    await flush();
    expect(card(root).dataset.kind).toBe("image");
    expect(byId(root, "file-name")).toBeNull();
    expect(card(root).querySelector("img")?.getAttribute("src")).toBe(urls.created[0]);
    expect(card(root).textContent).toContain("holiday.jpg");
    expect(card(root).textContent).toContain("3.8 MB");
    // An original is not read for a card that is merely on screen.
    expect(asked).toEqual([]);
    click(card(root).firstElementChild!);
    await flush();
    expect(asked).toEqual([1]);
    expect(calls).toEqual([`open ${urls.created[1]}`]);
  });

  it("an_original_not_on_this_device_opens_nothing_and_only_an_original_has_the_menu", async () => {
    const asked: number[] = [];
    const remote = mountCard(row({ ...HOLIDAY, state: "remote", transferredBytes: 0 }), {
      attachment_data: () => {
        asked.push(1);
        return new Uint8Array([2]);
      },
    });
    click(card(remote.root).firstElementChild!);
    await flush();
    expect(asked).toEqual([]);
    rightClick(card(remote.root));
    await flush();
    expect(remote.calls).toEqual(["menu"]);
    const plain = mountCard(row({ ...NOTES, state: "ready", transferredBytes: 1000 }));
    rightClick(card(plain.root));
    await flush();
    expect(plain.calls).toEqual([]);
  });
});

// A row that travels by LAN direct transfer (spec 2026-12-12 §1.2): what
// each side's card says, from the row's own facts and the transfer reports.
describe("file card over a LAN direct transfer", () => {
  const SENT: AttachmentDto = { ...NOTES, state: "ready", directOnly: true, memberCount: 1 };
  const PULLED: AttachmentDto = { ...NOTES, state: "remote", directOnly: true };
  const count = (received: number, total: number) => t("chat.file.receivedCount", { received, total });

  it("a_receiver_waiting_for_the_sender_can_ask_again_from_the_card", async () => {
    const { root, calls } = mountCard(inboundRow({ ...PULLED, failCode: 9007 }));
    expect(status(root)).toBe(t("chat.file.waitingSender"));
    click(byId(root, "file-retry")!);
    await flush();
    expect(calls).toEqual(["retry"]);
  });

  it("a_receiver_that_is_not_on_the_sender_s_lan_is_told_so_and_gets_no_retry", () => {
    const { root } = mountCard(inboundRow({ ...PULLED, failCode: 9008 }));
    expect(status(root)).toBe(t("chat.file.notOnLan"));
    expect(byId(root, "file-retry")).toBeNull();
  });

  it("a_pull_that_has_not_moved_yet_says_so_without_a_rate", () => {
    const { root } = mountCard(inboundRow({ ...PULLED }));
    expect(status(root)).toBe(t("chat.file.receivingPlain"));
    expect(card(root).dataset.state).toBe("remote");
  });

  it("a_pull_shows_its_rate_and_what_is_left_once_a_second_has_passed", async () => {
    let now = 1_000_000;
    vi.spyOn(Date, "now").mockImplementation(() => now);
    const { root, report } = mountLiveCard(inboundRow({ ...PULLED, plainSize: 10_000_000 }));
    report(0);
    await flush();
    now += 500;
    report(500_000);
    await flush();
    // Under a second of samples: no rate is known yet, so none is made up.
    expect(status(root)).toBe(t("chat.file.receivingPlain"));
    now += 1_500;
    report(5_000_000);
    await flush();
    // 5,000,000 bytes in 2 s; as much left at that rate.
    expect(status(root)).toBe(
      t("chat.file.receiving", { speed: "2.4 MB", left: t("chat.file.leftSeconds", { n: 2 }) }),
    );
  });

  it("a_long_pull_estimates_in_minutes_and_then_in_hours", async () => {
    let now = 1_000_000;
    vi.spyOn(Date, "now").mockImplementation(() => now);
    // 3 MiB in 3 s: 1 MiB a second, 397 s left.
    const minutes = mountLiveCard(inboundRow({ ...PULLED, plainSize: 400 * 1024 * 1024 }));
    minutes.report(0);
    await flush();
    now += 3_000;
    minutes.report(3 * 1024 * 1024);
    await flush();
    expect(status(minutes.root)).toBe(
      t("chat.file.receiving", { speed: "1.0 MB", left: t("chat.file.leftMinutes", { n: 7 }) }),
    );
    // 360 MB in an hour: 100,000 bytes a second, 39,350 s of a 4 GiB file left.
    const hours = mountLiveCard(inboundRow({ ...PULLED, plainSize: 4 * 1024 * 1024 * 1024 }));
    hours.report(0);
    await flush();
    now += 3_600_000;
    hours.report(360_000_000);
    await flush();
    expect(status(hours.root)).toBe(
      t("chat.file.receiving", { speed: "97.7 KB", left: t("chat.file.leftHours", { n: 11 }) }),
    );
  });

  it("a_relay_download_keeps_its_own_words", () => {
    const { root } = mountCard(inboundRow({ ...NOTES, state: "downloading", transferredBytes: 0, directOnly: true }));
    expect(status(root)).toBe(t("chat.file.downloading"));
    expect(byId(root, "file-progress")).not.toBeNull();
  });

  it("a_failed_pull_names_a_full_disk_and_a_withdrawn_file_and_only_the_first_goes_again", () => {
    const full = mountCard(inboundRow({ ...PULLED, state: "failed", transferredBytes: 300, failCode: 9005 }));
    expect(status(full.root)).toBe(t("chat.file.reason.noSpace"));
    expect(byId(full.root, "file-retry")).not.toBeNull();
    const gone = mountCard(inboundRow({ ...PULLED, state: "failed", transferredBytes: 300, failCode: 9006 }));
    expect(status(gone.root)).toBe(t("chat.file.reason.notOffered"));
    expect(byId(gone.root, "file-retry")).toBeNull();
  });

  it("a_sender_whose_peer_has_not_joined_the_lan_waits", () => {
    const { root } = mountCard(row({ ...SENT, failCode: 9007 }));
    expect(status(root)).toBe(t("chat.file.senderWaiting"));
    expect(byId(root, "file-retry")).toBeNull();
  });

  it("a_sent_file_counts_who_has_it_in_a_group_and_says_it_in_a_chat", () => {
    const none = mountCard(row({ ...SENT, memberCount: 3 }));
    expect(status(none.root)).toBe(count(0, 3));
    const some = mountCard(row({ ...SENT, memberCount: 3, receivedBy: 2 }));
    expect(status(some.root)).toBe(count(2, 3));
    const all = mountCard(row({ ...SENT }));
    expect(status(all.root)).toBe(t("chat.file.sentDirect"));
    const had = mountCard(row({ ...SENT, receivedBy: 1 }));
    expect(status(had.root)).toBe(t("chat.file.received"));
  });

  it("a_sent_file_whose_peer_is_pulling_says_so", () => {
    // A pull under way: bytes moved, the whole file not yet.
    const { root } = mountCard(row({ ...SENT, plainSize: 8_000_000, transferredBytes: 5_000_000 }));
    expect(status(root)).toBe(t("chat.file.sending"));
  });

  it("a_sent_file_is_receiving_only_while_bytes_move", () => {
    const { root } = mountCard(row({ ...SENT, transferredBytes: NOTES.plainSize }));
    expect(status(root)).toBe(t("chat.file.sentDirect"));
  });

  it("a_small_file_keeps_the_ready_copy_whatever_the_new_fields_say", () => {
    const { root } = mountCard(row({ ...NOTES, state: "ready", transferredBytes: 1000, receivedBy: 5, memberCount: 3 }));
    expect(status(root)).toBe(t("chat.file.ready"));
  });
});
