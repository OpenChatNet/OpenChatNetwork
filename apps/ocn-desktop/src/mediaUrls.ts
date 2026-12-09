// Object URLs for inline media (V1.3 spec §4, ★1). One URL per message /
// sticker for the whole app, kept in a cache: the timeline rebuilds every
// row on each refresh, so a row's cleanup must not revoke what the next
// row still shows. URLs go at four points — leaving a conversation, a
// conversation's history cleared or deleted, the lock screen, and past the
// cap (the oldest go first).
import { createEffect, createSignal, onCleanup, untrack, type Accessor } from "solid-js";
import { invokeBytes } from "./bindings";

/** URLs held at once; the oldest are dropped beyond it. */
export const MEDIA_URL_CAP = 200;

interface Entry {
  url: Accessor<string | null>;
  gone: Accessor<boolean>;
  /** Set when the cap dropped this entry: a row still showing it asks again. */
  evicted: Accessor<boolean>;
  setUrl(url: string | null): void;
  setGone(gone: boolean): void;
  setEvicted(): void;
  settled: Promise<string | null>;
}

const cache = new Map<string, Entry>();

/** The bytes of a sent or received picture / voice note; null when the row has none. Throws when refused. */
export async function readMedia(localSeq: number): Promise<Uint8Array | null> {
  const bytes = await invokeBytes("media_data", { localSeq });
  return bytes.byteLength === 0 ? null : bytes;
}

export async function readSticker(stickerId: number): Promise<Uint8Array | null> {
  const bytes = await invokeBytes("sticker_data", { stickerId });
  return bytes.byteLength === 0 ? null : bytes;
}

function revoke(entry: Entry): void {
  const url = entry.url();
  if (url !== null) URL.revokeObjectURL(url);
}

function entryFor(key: string, mime: string, read: () => Promise<Uint8Array | null>, reask: boolean): Entry {
  const held = cache.get(key);
  if (held) return held;
  const [url, setUrl] = createSignal<string | null>(null);
  const [gone, setGone] = createSignal(false);
  const [evicted, setEvicted] = createSignal(false);
  const entry: Entry = {
    url,
    gone,
    evicted,
    setUrl,
    setGone,
    setEvicted: () => setEvicted(true),
    settled: Promise.resolve(null),
  };
  cache.set(key, entry);
  // A re-ask (a row still showing a dropped entry) inserts without evicting:
  // it evicts somebody else, who asks again, forever — a live rotation.
  if (!reask) {
    // A Map iterates in insertion order: the first key is the oldest.
    const oldest = cache.keys().next().value;
    if (cache.size > MEDIA_URL_CAP && oldest !== undefined && oldest !== key) {
      const dropped = cache.get(oldest)!;
      cache.delete(oldest);
      revoke(dropped);
      dropped.setEvicted();
    }
  }
  entry.settled = load(key, entry, mime, read);
  return entry;
}

async function load(key: string, entry: Entry, mime: string, read: () => Promise<Uint8Array | null>): Promise<string | null> {
  try {
    const bytes = await read();
    // Released, cleared or dropped while the read was out: nothing to show, nothing to revoke.
    if (cache.get(key) !== entry) return null;
    if (bytes === null) {
      entry.setGone(true);
      return null;
    }
    const url = URL.createObjectURL(new Blob([new Uint8Array(bytes)], { type: mime }));
    entry.setUrl(url);
    return url;
  } catch (err) {
    // Not "gone": a refused read (locked, service down) is had again by the next row that needs it.
    console.warn(`media: could not read ${key}`, err);
    if (cache.get(key) === entry) cache.delete(key);
    return null;
  }
}

/** The shared entry behind `key`, or null while there is nothing to ask for (a negative sequence number, a row off screen). */
function useCached(
  key: () => string | null,
  mime: () => string,
  enabled: () => boolean,
  read: () => Promise<Uint8Array | null>,
): Accessor<Entry | null> {
  const [held, setHeld] = createSignal<Entry | null>(null);
  // The entry the last run held: its eviction (not a release or a clear) is what this run answers.
  let previous: Entry | null = null;
  createEffect(() => {
    const id = key();
    if (id === null || !enabled()) {
      setHeld(null);
      previous = null;
      return;
    }
    const reask = previous !== null && untrack(() => previous!.evicted()) && cache.get(id) !== previous;
    const entry = entryFor(id, untrack(mime), read, reask);
    previous = entry;
    // Reading `evicted()` keeps this effect on the entry: the cap dropping it asks for a fresh one.
    if (!entry.evicted()) setHeld(entry);
  });
  return held;
}

/** True while the element is in the viewport; true at once where nothing can tell (jsdom). */
export function useSeen(ref: () => HTMLElement | undefined): Accessor<boolean> {
  const [seen, setSeen] = createSignal(typeof IntersectionObserver === "undefined");
  createEffect(() => {
    const element = ref();
    if (element === undefined || typeof IntersectionObserver === "undefined") return;
    // Follows visibility both ways: a row that left the viewport gives its url back, and asks again when it is back.
    const observer = new IntersectionObserver((entries) => {
      for (const change of entries) setSeen(change.isIntersecting);
    });
    observer.observe(element);
    onCleanup(() => observer.disconnect());
  });
  return seen;
}

export function useMediaUrl(localSeq: () => number, mime: () => string, enabled: () => boolean): Accessor<string | null> {
  const held = useCached(
    () => (localSeq() > 0 ? `media:${localSeq()}` : null),
    mime,
    enabled,
    () => readMedia(localSeq()),
  );
  return () => held()?.url() ?? null;
}

/** The original of a picture sent as a file (docs/15 §8.1); null unless it is on this device. Throws when refused. */
export async function readOriginal(localSeq: number): Promise<Uint8Array | null> {
  const bytes = await invokeBytes("attachment_data", { localSeq });
  return bytes.byteLength === 0 ? null : bytes;
}

export function useMediaGone(localSeq: () => number, enabled: () => boolean): Accessor<boolean> {
  const held = useCached(
    () => (localSeq() > 0 ? `media:${localSeq()}` : null),
    () => "",
    enabled,
    () => readMedia(localSeq()),
  );
  return () => held()?.gone() ?? false;
}

/** Asked for only once the row was clicked: an original is not read for every row in view. */
export function useOriginalUrl(localSeq: () => number, mime: () => string, enabled: () => boolean): Accessor<string | null> {
  const held = useCached(
    () => (localSeq() > 0 ? `media:original:${localSeq()}` : null),
    mime,
    enabled,
    () => readOriginal(localSeq()),
  );
  return () => held()?.url() ?? null;
}

export function useStickerUrl(stickerId: () => number, mime: () => string, enabled: () => boolean): Accessor<string | null> {
  const held = useCached(
    () => (stickerId() > 0 ? `sticker:${stickerId()}` : null),
    mime,
    enabled,
    () => readSticker(stickerId()),
  );
  return () => held()?.url() ?? null;
}

/** Leaving a conversation, or clearing / deleting its history: the message urls go, the sticker library stays. */
export function releaseMediaUrls(): void {
  for (const [key, entry] of cache) {
    if (!key.startsWith("media:")) continue;
    cache.delete(key);
    revoke(entry);
  }
}

/** The lock screen: everything goes. */
export function clearMediaUrls(): void {
  for (const [key, entry] of cache) {
    cache.delete(key);
    revoke(entry);
  }
}
