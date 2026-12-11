// @vitest-environment jsdom
// The file card (docs/15 §8.1): what it says in every transfer state, and
// what its buttons and its picture do.
import { describe, expect, it } from "vitest";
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
  thumbMime: null,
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

const row = (attachment: AttachmentDto): TimelineItemDto => ({ ...MESSAGE, body: "", inbound: false, attachment });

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
