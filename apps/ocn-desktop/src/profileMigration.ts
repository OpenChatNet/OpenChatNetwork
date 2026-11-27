// One-time move of the profile data the desktop UI round kept in
// localStorage into the store (V1.1-B spec §11.5). Runs after every
// unlock until nothing is left: a key that could not move stays for the
// next start, and nothing profile-shaped reads storage afterwards.
import { cmd, errorCode, errorMessage, type ConversationDto, type IdentityDto, type PictureIn } from "./bindings";
import { setSelfProfile } from "./profile";

const NICKNAME_KEY = "ocn.nickname";
const PICTURE_PREFIX = "ocn.avatar.";
const DATA_URL = /^data:image\/(webp|jpeg);base64,([A-Za-z0-9+/=]+)$/;

/** Refusals no retry can cure: that key is dropped, not kept (spec §11.5.3). */
const PERMANENT = new Set(["avatar_invalid", "avatar_too_large", "not_found"]);

/** The old data url as the bytes the shell takes; null for anything else. */
function decodeDataUrl(value: string | null): PictureIn | null {
  const match = value === null ? null : DATA_URL.exec(value);
  if (!match) return null;
  return { mime: `image/${match[1]}`, bytes: Array.from(atob(match[2]), (c) => c.charCodeAt(0)) };
}

function profileKeys(): string[] {
  const keys: string[] = [];
  try {
    for (let i = 0; i < localStorage.length; i += 1) {
      const key = localStorage.key(i);
      if (key === NICKNAME_KEY || (key !== null && key.startsWith(PICTURE_PREFIX))) keys.push(key);
    }
  } catch {
    // No storage to read: nothing to move.
  }
  return keys;
}

function read(key: string): string | null {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

function forget(key: string): void {
  try {
    localStorage.removeItem(key);
  } catch {
    console.warn(`profile migration: storage refused to drop ${key}`);
  }
}

function refused(command: string, err: unknown, permanent: boolean): boolean {
  console.warn(
    `profile migration: ${command} refused: code=${errorCode(err) || "(none)"} message=${errorMessage(err)}`,
  );
  return permanent;
}

/**
 * Move the nickname, the own picture and every contact picture of the
 * previous release into the store. Never throws: a refusal keeps what was
 * not moved yet and ends the run; the next start (or unlock) tries again.
 */
export async function migrateProfileStorage(
  identity: IdentityDto,
  conversations: ConversationDto[],
): Promise<void> {
  const keys = profileKeys();
  if (keys.length === 0) return;

  const ownPictureKey = PICTURE_PREFIX + identity.userId;
  const ownKeys = keys.filter((key) => key === NICKNAME_KEY || key === ownPictureKey);
  const hasProfile = identity.nickname !== null || identity.profileUpdatedAtMs !== null;

  if (ownKeys.length > 0) {
    // A store that already holds a profile is not touched (spec §11.5.1):
    // then both `import` values stay null and only the keys go.
    let nickname = hasProfile ? null : (read(NICKNAME_KEY)?.trim() || null);
    let picture = hasProfile ? null : decodeDataUrl(read(ownPictureKey));
    while (nickname !== null || picture !== null) {
      try {
        const answer = await cmd.setOwnProfile(nickname, picture);
        setSelfProfile({ nickname: answer.nickname, updatedAtMs: answer.profileUpdatedAtMs });
        break;
      } catch (err) {
        // A picture the shell will never take is left behind and the
        // nickname moves on its own; anything else keeps every key.
        const permanent = refused("set_own_profile", err, PERMANENT.has(errorCode(err)));
        if (picture !== null && permanent) {
          picture = null;
          continue;
        }
        return;
      }
    }
    forget(NICKNAME_KEY);
    forget(ownPictureKey);
  }

  const known = new Set(conversations.map((c) => c.groupId));
  for (const key of keys) {
    if (key === NICKNAME_KEY || key === ownPictureKey) continue;
    const id = key.slice(PICTURE_PREFIX.length);
    const picture = decodeDataUrl(read(key));
    // No such conversation, or not a picture: there is nothing to keep.
    if (!known.has(id) || picture === null) {
      forget(key);
      continue;
    }
    try {
      await cmd.setContactAvatar(id, picture);
    } catch (err) {
      if (!refused("set_contact_avatar", err, PERMANENT.has(errorCode(err)))) return;
    }
    forget(key);
  }
}
