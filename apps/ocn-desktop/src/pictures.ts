// Pictures as object URLs, in memory only (V1.1-B spec §11). The shell
// hands a picture back as bytes; the browser shows it only as an object
// URL, and every URL is revoked the moment it stops being the current
// picture of its key (replaced, or the lock clears the cache).
import { createEffect, createSignal, onCleanup, type Accessor } from "solid-js";
import { cmd, type ConversationDto, type PictureDto, type PictureIn } from "./bindings";

/** What decides whether a cached picture is still the right one. */
export interface PictureSource {
  /** Cache key: a conversation id, or `OWN_KEY`. */
  key: string;
  /** Changes whenever the picture may have changed; null = nothing to show. */
  stamp: string | null;
  load: () => Promise<PictureDto | null>;
}

export const OWN_KEY = "own";

/** A source that never shows or loads anything. */
export const NO_PICTURE: PictureSource = { key: "", stamp: null, load: () => Promise.resolve(null) };

/** Local picture first, then the synced profile (spec §6): both stamps decide. */
export function conversationSource(conversation: ConversationDto): PictureSource {
  const local = conversation.localAvatarUpdatedAtMs;
  const profile = conversation.profileUpdatedAtMs;
  return {
    key: conversation.groupId,
    stamp: local === null && profile === null ? null : `local:${local ?? "-"} profile:${profile ?? "-"}`,
    load: () => cmd.conversationPicture(conversation.groupId),
  };
}

export function ownSource(stamp: number | null): PictureSource {
  return { key: OWN_KEY, stamp: stamp === null ? null : String(stamp), load: () => cmd.ownPicture() };
}

/** A group member's synced picture (V1.2 spec §6.2): keyed by their user id, read through `user_picture`. */
export function userSource(userId: string, stamp: number | null): PictureSource {
  return { key: `user:${userId}`, stamp: stamp === null ? null : String(stamp), load: () => cmd.userPicture(userId) };
}

interface Entry {
  stamp: string | null;
  url: string | null;
  settled: Promise<string | null>;
}

const cache = new Map<string, Entry>();
/** Bumped by `clearPictures`: every mounted picture re-reads its source. */
const [generation, setGeneration] = createSignal(0);

/** The entry for a source; a changed stamp revokes the url it replaces. */
function entryFor(source: PictureSource): Entry {
  const held = cache.get(source.key);
  if (held && held.stamp === source.stamp) return held;
  if (held?.url) URL.revokeObjectURL(held.url);
  const entry: Entry = { stamp: source.stamp, url: null, settled: Promise.resolve(null) };
  cache.set(source.key, entry);
  entry.settled = load(source, entry);
  return entry;
}

async function load(source: PictureSource, entry: Entry): Promise<string | null> {
  if (source.stamp === null) return null;
  let picture: PictureDto | null;
  try {
    picture = await source.load();
  } catch (err) {
    // A refused read (the shell is locked, the conversation is gone): the
    // tone shows, the detail stays here. It is not remembered as "no
    // picture" — the next mount with the same stamp asks again.
    console.warn("picture not read:", err);
    if (cache.get(source.key) === entry) cache.delete(source.key);
    return null;
  }
  if (picture === null) return null;
  const blob = new Blob([new Uint8Array(picture.bytes)], { type: picture.mime });
  const url = URL.createObjectURL(blob);
  // The clear (or a newer stamp) may have landed while the shell answered:
  // then this url is nobody's, and is released at once.
  if (cache.get(source.key) !== entry) {
    URL.revokeObjectURL(url);
    return null;
  }
  entry.url = url;
  return url;
}

/**
 * The object URL for `source`, or null while nothing is shown. Tracks the
 * source's key and stamp: a change re-reads, a clear re-reads everything.
 */
export function usePicture(source: () => PictureSource): Accessor<string | null> {
  const [url, setUrl] = createSignal<string | null>(null);
  createEffect(() => {
    generation();
    const entry = entryFor(source());
    let alive = true;
    void entry.settled.then((loaded) => {
      if (alive) setUrl(loaded);
    });
    onCleanup(() => void (alive = false));
  });
  return url;
}

/** Drop every cached url and revoke it (the lock, §4.5). */
export function clearPictures(): void {
  for (const entry of cache.values()) {
    if (entry.url) URL.revokeObjectURL(entry.url);
  }
  cache.clear();
  setGeneration(generation() + 1);
}

/** A picked blob in the shape `set_own_profile` / `set_contact_avatar` take. */
export function pictureIn(blob: Blob): Promise<PictureIn> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve({ mime: blob.type, bytes: Array.from(new Uint8Array(reader.result as ArrayBuffer)) });
    reader.onerror = () => reject(reader.error ?? new Error("read failed"));
    reader.readAsArrayBuffer(blob);
  });
}
