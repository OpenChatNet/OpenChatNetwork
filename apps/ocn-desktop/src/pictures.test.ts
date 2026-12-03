// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { createRoot, createSignal, type Accessor } from "solid-js";
import type { PictureDto } from "./bindings";
import {
  clearPictures,
  conversationSource,
  ownSource,
  pictureIn,
  usePicture,
  userSource,
  type PictureSource,
} from "./pictures";
import { CONVERSATION, flush } from "./testShell";

const PICTURE: PictureDto = { mime: "image/webp", bytes: [1, 2, 3] };
const OTHER: PictureDto = { mime: "image/jpeg", bytes: [9] };

/** Object URLs as counters: every created url is distinct, revocations are recorded. */
function stubObjectUrls(): { created: string[]; revoked: string[] } {
  let next = 0;
  const created: string[] = [];
  const revoked: string[] = [];
  Object.defineProperty(URL, "createObjectURL", {
    configurable: true,
    writable: true,
    value: () => {
      const url = `blob:test-${++next}`;
      created.push(url);
      return url;
    },
  });
  Object.defineProperty(URL, "revokeObjectURL", {
    configurable: true,
    writable: true,
    value: (url: string) => void revoked.push(url),
  });
  return { created, revoked };
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => void (resolve = r));
  return { promise, resolve };
}

const stamped = (stamp: string, picture: PictureDto): PictureSource => ({
  key: "c",
  stamp,
  load: async () => picture,
});

/** Every root mounted by a test: disposed before the cache is cleared, or a
 *  stale effect re-reads its source and refills the cache for the next test. */
const mounted: (() => void)[] = [];

/** `usePicture` under a root of its own: the accessor without a component tree. */
function mount(source: Accessor<PictureSource>): { url: Accessor<string | null>; dispose: () => void } {
  let url!: Accessor<string | null>;
  const dispose = createRoot((d) => {
    url = usePicture(source);
    return d;
  });
  mounted.push(dispose);
  return { url, dispose };
}

afterEach(() => {
  for (const dispose of mounted.splice(0)) dispose();
  clearPictures();
  vi.restoreAllMocks();
});

describe("picture sources", () => {
  it("stamps a conversation by its local and its synced picture, and the own picture by its stamp", () => {
    const none = { ...CONVERSATION, localAvatarUpdatedAtMs: null, profileUpdatedAtMs: null };
    expect(conversationSource(none).stamp).toBeNull();
    expect(conversationSource({ ...none, localAvatarUpdatedAtMs: 5 }).stamp).toBe("local:5 profile:-");
    expect(conversationSource({ ...none, profileUpdatedAtMs: 9 }).stamp).toBe("local:- profile:9");
    expect(conversationSource({ ...none, localAvatarUpdatedAtMs: 5, profileUpdatedAtMs: 9 }).stamp).toBe("local:5 profile:9");
    expect(conversationSource({ ...none, groupId: "g" }).key).toBe("g");
    expect(ownSource(null).stamp).toBeNull();
    expect(ownSource(7).key).toBe("own");
    expect(ownSource(7).stamp).toBe("7");
  });

  it("keys a group member's picture apart by user id, stamped by their sync", () => {
    expect(userSource("cd".repeat(32), null).stamp).toBeNull();
    expect(userSource("cd".repeat(32), 9).key).toBe(`user:${"cd".repeat(32)}`);
    expect(userSource("cd".repeat(32), 9).stamp).toBe("9");
    expect(userSource("ef".repeat(32), 9).key).not.toBe(userSource("cd".repeat(32), 9).key);
  });

  it("reads a blob into the bytes the shell takes", async () => {
    expect(await pictureIn(new Blob([new Uint8Array([1, 2, 3])], { type: "image/webp" }))).toEqual({
      mime: "image/webp",
      bytes: [1, 2, 3],
    });
  });
});

describe("object-url picture cache", () => {
  it("shows a picture as an object url, once per stamp", async () => {
    const urls = stubObjectUrls();
    const loads: string[] = [];
    const [source, setSource] = createSignal<PictureSource>({
      key: "c",
      stamp: "a",
      load: async () => {
        loads.push("a");
        return PICTURE;
      },
    });
    const { url } = mount(source);
    expect(url()).toBeNull();
    await flush();
    expect(url()).toBe("blob:test-1");
    expect(loads).toEqual(["a"]);
    // A new source object with the same stamp: the cached url stays.
    setSource({
      key: "c",
      stamp: "a",
      load: async () => {
        loads.push("again");
        return PICTURE;
      },
    });
    await flush();
    expect(url()).toBe("blob:test-1");
    expect(loads).toEqual(["a"]);
    expect(urls.created).toHaveLength(1);
  });

  it("revokes the old url when the stamp changes", async () => {
    const urls = stubObjectUrls();
    const [source, setSource] = createSignal(stamped("a", PICTURE));
    const { url } = mount(source);
    await flush();
    expect(url()).toBe("blob:test-1");
    setSource(stamped("b", OTHER));
    await flush();
    expect(url()).toBe("blob:test-2");
    expect(urls.revoked).toEqual(["blob:test-1"]);
  });

  it("shows nothing and loads nothing without a stamp", async () => {
    stubObjectUrls();
    let loads = 0;
    const { url } = mount(() => ({ key: "c", stamp: null, load: async () => {
        loads += 1;
        return PICTURE;
      } }));
    await flush();
    expect(url()).toBeNull();
    expect(loads).toBe(0);
  });

  it("clearing revokes what is cached and the next read loads again", async () => {
    const urls = stubObjectUrls();
    let loads = 0;
    const { url } = mount(() => ({ key: "own", stamp: "7", load: async () => {
        loads += 1;
        return PICTURE;
      } }));
    await flush();
    expect(url()).toBe("blob:test-1");
    clearPictures();
    await flush();
    expect(urls.revoked).toEqual(["blob:test-1"]);
    expect(url()).toBe("blob:test-2");
    expect(loads).toBe(2);
  });

  it("a load that lands after the clear is dropped, not shown", async () => {
    const urls = stubObjectUrls();
    const pending = deferred<PictureDto | null>();
    const { url, dispose } = mount(() => ({ key: "c", stamp: "late", load: () => pending.promise }));
    await flush();
    expect(url()).toBeNull();
    // The lock: the page that asked is gone, and the cache with it.
    dispose();
    clearPictures();
    pending.resolve(PICTURE);
    await flush();
    expect(url()).toBeNull();
    expect(urls.created).toEqual(["blob:test-1"]);
    // The url made after the clear is released at once.
    expect(urls.revoked).toEqual(["blob:test-1"]);
  });

  it("does not show a load whose stamp was replaced while the shell answered", async () => {
    const urls = stubObjectUrls();
    const slow = deferred<PictureDto | null>();
    const [source, setSource] = createSignal<PictureSource>({ key: "c", stamp: "old", load: () => slow.promise });
    const { url } = mount(source);
    await flush();
    expect(url()).toBeNull();
    setSource(stamped("new", OTHER));
    await flush();
    expect(url()).toBe("blob:test-1");
    slow.resolve(PICTURE);
    await flush();
    // The replaced stamp's picture stays away.
    expect(url()).toBe("blob:test-1");
    expect(urls.created).toEqual(["blob:test-1", "blob:test-2"]);
    expect(urls.revoked).toEqual(["blob:test-2"]);
  });

  it("shows nothing when the shell refuses the read, and tells the console only", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { url } = mount(() => ({
      key: "c",
      stamp: "s",
      load: async () => {
        throw new Error("session locked");
      },
    }));
    await flush();
    expect(url()).toBeNull();
    expect(warn).toHaveBeenCalled();
  });

  it("a refused read is not remembered: the next mount with the same stamp asks the shell again", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    stubObjectUrls();
    let asks = 0;
    let held: PictureDto | null = null;
    const source = (): PictureSource => ({
      key: "c",
      stamp: "s",
      load: async () => {
        asks += 1;
        if (held === null) throw new Error("pump window switching");
        return held;
      },
    });
    const first = mount(source);
    await flush();
    expect(first.url()).toBeNull();

    // The shell would answer now; only a fresh ask can find that out.
    held = PICTURE;
    const again = mount(source);
    await flush();
    expect(asks).toBe(2);
    expect(again.url()).toBe("blob:test-1");
  });

  it("shows nothing when the shell has no picture, and again when one arrives", async () => {
    stubObjectUrls();
    let held: PictureDto | null = null;
    const { url } = mount(() => ({ key: "c", stamp: "s", load: async () => held }));
    await flush();
    expect(url()).toBeNull();
    held = PICTURE;
    const other = mount(() => ({ key: "c2", stamp: "s", load: async () => held }));
    await flush();
    expect(other.url()).toBe("blob:test-1");
  });
});
