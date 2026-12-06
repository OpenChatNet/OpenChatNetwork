// @vitest-environment jsdom
// The shared ObjectURL cache for inline media (V1.3 spec §4, ★1): one url
// per message, revoked at four points and no sooner.
import { afterEach, describe, expect, it, vi } from "vitest";
import { createRoot, type Accessor } from "solid-js";
import { clearMediaUrls, MEDIA_URL_CAP, releaseMediaUrls, useMediaGone, useMediaUrl, useStickerUrl } from "./mediaUrls";
import { flush, stubObjectUrls, stubTauri } from "./testShell";

afterEach(() => {
  clearMediaUrls();
  vi.restoreAllMocks();
});

/** Reads hooks in a root of their own, as a mounted row would. */
function probe<T>(run: () => T): { value: T; dispose: () => void } {
  let value!: T;
  const dispose = createRoot((dispose) => {
    value = run();
    return dispose;
  });
  return { value, dispose };
}

const mediaRow = (seq: number) =>
  probe(() => ({
    url: useMediaUrl(() => seq, () => "image/jpeg", () => true),
    gone: useMediaGone(() => seq, () => true),
  }));

/** Leaves `count` settled media entries in the cache with nobody holding them. */
async function fill(firstSeq: number, count: number): Promise<void> {
  const held = probe(() => {
    const rows: Accessor<string | null>[] = [];
    for (let seq = firstSeq; seq < firstSeq + count; seq += 1) {
      rows.push(useMediaUrl(() => seq, () => "image/jpeg", () => true));
    }
    return rows;
  });
  await flush();
  held.dispose();
}

describe("media urls", () => {
  it("hands_every_row_one_url_and_revokes_it_on_release", async () => {
    const urls = stubObjectUrls();
    stubTauri({ media_data: () => new Uint8Array([1, 2, 3]) });
    const a = mediaRow(1);
    const b = mediaRow(1);
    await flush();
    expect(a.value.url()).toBe("blob:test-1");
    expect(b.value.url()).toBe("blob:test-1");
    a.dispose();
    b.dispose();
    releaseMediaUrls();
    expect(urls.revoked).toEqual(["blob:test-1"]);
  });

  it("sticker_urls_survive_a_release_and_go_on_clear", async () => {
    const urls = stubObjectUrls();
    stubTauri({ sticker_data: () => new Uint8Array([1]), media_data: () => new Uint8Array([1]) });
    const sticker = probe(() => useStickerUrl(() => 7, () => "image/webp", () => true));
    const row = mediaRow(2);
    await flush();
    row.dispose();
    releaseMediaUrls();
    expect(urls.revoked).toEqual(["blob:test-2"]);
    expect(sticker.value()).toBe("blob:test-1");
    sticker.dispose();
    clearMediaUrls();
    expect(urls.revoked).toEqual(["blob:test-2", "blob:test-1"]);
  });

  it("drops_the_oldest_url_past_the_cap", async () => {
    const urls = stubObjectUrls();
    stubTauri({ media_data: () => new Uint8Array([1]) });
    await fill(1, MEDIA_URL_CAP);
    const late = mediaRow(500);
    await flush();
    expect(urls.revoked).toEqual(["blob:test-1"]);
    expect(late.value.url()).toBe(`blob:test-${MEDIA_URL_CAP + 1}`);
    late.dispose();
  });

  it("a_row_still_shown_asks_again_once_the_cap_dropped_its_url", async () => {
    const urls = stubObjectUrls();
    stubTauri({ media_data: () => new Uint8Array([1]) });
    await fill(1, MEDIA_URL_CAP - 1);
    const shown = mediaRow(700);
    await flush();
    const before = shown.value.url();
    expect(before).toBe(`blob:test-${MEDIA_URL_CAP}`);
    // Two hundred younger rows push the shown one out.
    await fill(1_000, MEDIA_URL_CAP);
    await flush();
    expect(urls.revoked).toContain(before);
    expect(shown.value.url()).not.toBe(before);
    expect(shown.value.url()).toMatch(/^blob:test-/);
    shown.dispose();
  });

  it("a_negative_local_seq_asks_for_nothing", async () => {
    const asked: number[] = [];
    stubTauri({
      media_data: (args) => {
        asked.push(Number(args?.localSeq));
        return new Uint8Array([1]);
      },
    });
    const row = mediaRow(-5);
    await flush();
    expect(row.value.url()).toBeNull();
    expect(row.value.gone()).toBe(false);
    expect(asked).toEqual([]);
    row.dispose();
  });

  it("an_empty_body_means_gone", async () => {
    const asked: number[] = [];
    stubTauri({
      media_data: (args) => {
        asked.push(Number(args?.localSeq));
        return new Uint8Array();
      },
    });
    const row = mediaRow(3);
    await flush();
    expect(row.value.url()).toBeNull();
    expect(row.value.gone()).toBe(true);
    expect(asked).toEqual([3]);
    row.dispose();
  });

  it("a_refused_read_is_not_gone_and_is_tried_again_by_the_next_row", async () => {
    const urls = stubObjectUrls();
    vi.spyOn(console, "warn").mockImplementation(() => {});
    let attempts = 0;
    stubTauri({
      media_data: () => {
        attempts += 1;
        return attempts === 1 ? Promise.reject({ code: "locked", message: "locked" }) : new Uint8Array([1]);
      },
    });
    const first = mediaRow(3);
    await flush();
    expect(first.value.url()).toBeNull();
    expect(first.value.gone()).toBe(false);
    first.dispose();
    const again = mediaRow(3);
    await flush();
    expect(attempts).toBe(2);
    expect(again.value.url()).toBe("blob:test-1");
    again.dispose();
  });

  it("a_read_that_lands_after_the_clear_makes_no_url", async () => {
    const urls = stubObjectUrls();
    let hand: ((bytes: Uint8Array) => void) | null = null;
    stubTauri({ media_data: () => new Promise<Uint8Array>((resolve) => void (hand = resolve)) });
    const row = mediaRow(3);
    const answer = hand!;
    clearMediaUrls();
    answer(new Uint8Array([1]));
    await flush();
    expect(urls.created).toEqual([]);
    expect(row.value.url()).toBeNull();
    row.dispose();
  });
});
