// @vitest-environment jsdom
// The sticker panel (V1.3 spec §3.2): two tabs, a sticker goes out as a
// message, and one leaves the library only after a confirm.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { StickerInfoDto } from "./bindings";
import StickerPanel from "./components/StickerPanel";
import { t } from "./i18n";
import { flush, installDomStubs, mountComponent, stubTauri, type CommandTable } from "./testShell";

installDomStubs();

afterEach(() => {
  vi.restoreAllMocks();
});

const STICKERS: StickerInfoDto[] = [
  { stickerId: 5, mime: "image/webp", width: 128, height: 64, addedAtMs: 10 },
  { stickerId: 6, mime: "image/webp", width: 64, height: 64, addedAtMs: 20 },
];

function mountPanel(commands: CommandTable = {}) {
  stubTauri(commands);
  const picked: string[] = [];
  const sent: StickerInfoDto[] = [];
  const closed: string[] = [];
  const root = mountComponent(() => (
    <StickerPanel
      onPick={(emoji) => picked.push(emoji)}
      onSendSticker={(sticker) => sent.push(sticker)}
      onClose={() => closed.push("closed")}
    />
  ));
  return { root, picked, sent, closed };
}

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement;
const tiles = (root: HTMLElement) => [...root.querySelectorAll('[data-testid="sticker-tile"]')] as HTMLElement[];

async function openCustom(root: HTMLElement) {
  byId(root, "stickers-tab-custom").click();
  await flush();
}

async function askToRemove(world: ReturnType<typeof mountPanel>) {
  await openCustom(world.root);
  tiles(world.root)[0].dispatchEvent(
    new MouseEvent("contextmenu", { bubbles: true, cancelable: true, clientX: 100, clientY: 200 }),
  );
  await flush();
  byId(world.root, "context-menu-remove-sticker").click();
  await flush();
}

describe("sticker panel", () => {
  it("a_pointerdown_outside_closes_the_panel_but_its_own_menu_and_dialog_do_not", async () => {
    const world = mountPanel({ sticker_list: () => STICKERS });
    await flush();
    const down = (el: Element) => el.dispatchEvent(new MouseEvent("pointerdown", { bubbles: true }));
    down(byId(world.root, "sticker-panel"));
    down(document.body);
    await flush();
    expect(world.closed).toEqual(["closed"]);
    await askToRemove(world);
    down(byId(world.root, "confirm-cancel"));
    await flush();
    expect(world.closed).toEqual(["closed"]);
  });

  it("the_default_tab_offers_the_quick_emojis_into_the_draft", async () => {
    const world = mountPanel({ sticker_list: () => STICKERS });
    await flush();
    expect(byId(world.root, "sticker-panel")).not.toBeNull();
    expect(world.root.querySelectorAll('[data-testid="emoji-tile"]')).toHaveLength(24);
    expect(byId(world.root, "emoji-tile").textContent).toBe("😀");
    byId(world.root, "emoji-tile").click();
    expect(world.picked).toEqual(["😀"]);
    expect(world.sent).toEqual([]);
    expect(tiles(world.root)).toHaveLength(0);
  });

  it("the_custom_tab_lists_the_library_and_a_click_sends_a_message", async () => {
    const world = mountPanel({ sticker_list: () => STICKERS });
    await flush();
    await openCustom(world.root);
    expect(tiles(world.root)).toHaveLength(2);
    tiles(world.root)[1].click();
    expect(world.sent).toEqual([STICKERS[1]]);
    expect(world.picked).toEqual([]);
  });

  it("an_empty_library_says_how_to_fill_it", async () => {
    const world = mountPanel({ sticker_list: () => [] });
    await flush();
    await openCustom(world.root);
    expect(tiles(world.root)).toHaveLength(0);
    expect(byId(world.root, "stickers-empty").textContent).toBe(t("stickers.empty"));
  });

  it("a_library_that_cannot_be_read_shows_a_friendly_line", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = mountPanel({ sticker_list: () => Promise.reject({ code: "service_down", message: "raw" }) });
    await flush();
    await openCustom(world.root);
    expect(byId(world.root, "stickers-error").textContent).toBe(t("auth.error.generic"));
  });

  it("remove_asks_first_and_tells_the_shell", async () => {
    const removed: unknown[] = [];
    const world = mountPanel({
      sticker_list: () => STICKERS,
      sticker_remove: (args) => removed.push(args),
    });
    await flush();
    await askToRemove(world);
    expect(removed).toEqual([]);
    expect(byId(world.root, "confirm-dialog").textContent).toContain(t("stickers.removeBody"));
    byId(world.root, "confirm-ok").click();
    await flush();
    expect(removed).toEqual([{ stickerId: 5 }]);
    expect(world.root.querySelector('[data-testid="confirm-dialog"]')).toBeNull();
    expect(tiles(world.root)).toHaveLength(1);
  });

  it("a_cancelled_remove_keeps_the_sticker", async () => {
    const removed: unknown[] = [];
    const world = mountPanel({
      sticker_list: () => STICKERS,
      sticker_remove: (args) => removed.push(args),
    });
    await flush();
    await askToRemove(world);
    byId(world.root, "confirm-cancel").click();
    await flush();
    expect(removed).toEqual([]);
    expect(world.root.querySelector('[data-testid="confirm-dialog"]')).toBeNull();
    expect(tiles(world.root)).toHaveLength(2);
  });

  it("a_failed_remove_keeps_the_dialog_with_a_friendly_line", async () => {
    const warned: string[] = [];
    vi.spyOn(console, "warn").mockImplementation((...parts: unknown[]) => warned.push(parts.join(" ")));
    const world = mountPanel({
      sticker_list: () => STICKERS,
      sticker_remove: () => Promise.reject({ code: "service_down", message: "raw detail" }),
    });
    await flush();
    await askToRemove(world);
    byId(world.root, "confirm-ok").click();
    await flush();
    // The dialog stays and speaks the mapped copy; the failure is logged, not shown raw.
    expect(byId(world.root, "confirm-dialog")).not.toBeNull();
    expect(byId(world.root, "confirm-error").textContent).toBe(t("auth.error.generic"));
    expect(byId(world.root, "confirm-error").textContent).not.toContain("raw detail");
    expect(warned.length).toBeGreaterThan(0);
    expect(tiles(world.root)).toHaveLength(2);
  });

  it("a_cancelled_failed_remove_leaves_no_error_on_the_next_confirm", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const world = mountPanel({
      sticker_list: () => STICKERS,
      sticker_remove: () => Promise.reject({ code: "service_down", message: "raw detail" }),
    });
    await flush();
    await askToRemove(world);
    byId(world.root, "confirm-ok").click();
    await flush();
    expect(byId(world.root, "confirm-error")).not.toBeNull();
    byId(world.root, "confirm-cancel").click();
    await flush();
    await askToRemove(world);
    // The second ask opens clean: the first failure is not shown again.
    expect(world.root.querySelector('[data-testid="confirm-error"]')).toBeNull();
  });

  it("a_double_clicked_confirm_issues_one_remove", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const removed: unknown[] = [];
    const world = mountPanel({
      sticker_list: () => STICKERS,
      sticker_remove: (args) => {
        removed.push(args);
        return gate;
      },
    });
    await flush();
    await askToRemove(world);
    byId(world.root, "confirm-ok").click();
    await flush();
    byId(world.root, "confirm-ok").click();
    await flush();
    // One in-flight remove takes exactly one call, whatever the clicks.
    expect(removed).toEqual([{ stickerId: 5 }]);
    release();
    await flush();
    expect(world.root.querySelector('[data-testid="confirm-dialog"]')).toBeNull();
    expect(tiles(world.root)).toHaveLength(1);
  });
});
