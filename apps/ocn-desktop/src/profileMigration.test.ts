// @vitest-environment jsdom
// The one-time move of the previous release's localStorage profile data
// into the store (V1.1-B spec §11.5), driven through the real app.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { selfProfile, setSelfProfile } from "./profile";
import { GROUP, disposeApps, flush, flushUntil, installDomStubs, mountApp, type CommandTable } from "./testShell";

installDomStubs();

const SELF = "12".repeat(32);
const UNKNOWN = "ef".repeat(32);
const OWN_KEY = `ocn.avatar.${SELF}`;
const CONTACT_KEY = `ocn.avatar.${GROUP}`;
const base64 = (bytes: number[]) => btoa(String.fromCharCode(...bytes));
const webpUrl = (bytes: number[]) => `data:image/webp;base64,${base64(bytes)}`;
const jpegUrl = (bytes: number[]) => `data:image/jpeg;base64,${base64(bytes)}`;

/** The profile keys still in storage (the sidebar width is not one). */
function profileKeys(): string[] {
  const keys: string[] = [];
  for (let i = 0; i < localStorage.length; i += 1) {
    const key = localStorage.key(i)!;
    if (key === "ocn.nickname" || key.startsWith("ocn.avatar.")) keys.push(key);
  }
  return keys.sort();
}

/** A shell whose store holds no profile yet; every write is recorded. */
function freshShell() {
  const calls: { command: string; args: unknown }[] = [];
  const commands: CommandTable = {
    identity_info: () => ({ userId: SELF, backupConfirmed: true, nickname: null, profileUpdatedAtMs: null }),
    set_own_profile: (args) => {
      calls.push({ command: "set_own_profile", args });
      return { userId: SELF, backupConfirmed: true, nickname: args?.nickname ?? null, profileUpdatedAtMs: 1 };
    },
    set_contact_avatar: (args) => {
      calls.push({ command: "set_contact_avatar", args });
      return null;
    },
  };
  return { calls, commands };
}

beforeEach(() => localStorage.clear());

afterEach(() => {
  disposeApps();
  localStorage.clear();
  setSelfProfile(null);
  vi.restoreAllMocks();
});

describe("profile storage migration", () => {
  it("moves the nickname and the own picture into the store, forgets the keys, and runs once", async () => {
    localStorage.setItem("ocn.nickname", "Ada");
    localStorage.setItem(OWN_KEY, webpUrl([1, 2]));
    const { calls, commands } = freshShell();
    const app = await mountApp(commands);
    await flushUntil(() => profileKeys().length === 0);

    expect(calls).toEqual([
      { command: "set_own_profile", args: { nickname: "Ada", avatar: { mime: "image/webp", bytes: [1, 2] } } },
    ]);
    expect(selfProfile()).toEqual({ nickname: "Ada", updatedAtMs: 1 });

    // A later unlock finds nothing to move.
    app.emit("app://unlocked", null);
    await flush(40);
    expect(calls).toHaveLength(1);
  });

  it("a picture stored under a known conversation id becomes that contact's local picture; an unknown key is dropped", async () => {
    localStorage.setItem(CONTACT_KEY, webpUrl([3]));
    localStorage.setItem(`ocn.avatar.${UNKNOWN}`, webpUrl([4]));
    localStorage.setItem("ocn.avatar.not-an-id", webpUrl([5]));
    const { calls, commands } = freshShell();
    await mountApp(commands);
    await flushUntil(() => profileKeys().length === 0);

    expect(calls).toEqual([
      { command: "set_contact_avatar", args: { groupId: GROUP, avatar: { mime: "image/webp", bytes: [3] } } },
    ]);
  });

  it("a refusal keeps the unprocessed keys for the next start, and the next unlock tries again", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    localStorage.setItem("ocn.nickname", "Ada");
    localStorage.setItem(CONTACT_KEY, webpUrl([3]));
    const { calls, commands } = freshShell();
    let refuse = true;
    // The accepting call is recorded; the refused one is only the refusal.
    commands.set_own_profile = (args) => {
      if (refuse) return Promise.reject({ code: "store", message: "store: raw detail" });
      calls.push({ command: "set_own_profile", args });
      return { userId: SELF, backupConfirmed: true, nickname: "Ada", profileUpdatedAtMs: 1 };
    };
    const app = await mountApp(commands);
    await flush(40);

    expect(calls).toEqual([]);
    expect(profileKeys()).toEqual(["ocn.nickname", CONTACT_KEY].sort());
    expect(warn).toHaveBeenCalled();
    expect(app.root.textContent).not.toContain("raw detail");

    refuse = false;
    app.emit("app://unlocked", null);
    await flushUntil(() => profileKeys().length === 0);
    expect(calls.map((c) => c.command)).toEqual(["set_own_profile", "set_contact_avatar"]);
    expect(profileKeys()).toEqual([]);
  });

  it("a picture the shell will always refuse is dropped, not retried forever", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    localStorage.setItem("ocn.nickname", "Ada");
    localStorage.setItem(OWN_KEY, jpegUrl([1]));
    localStorage.setItem(CONTACT_KEY, webpUrl([3]));
    const { calls, commands } = freshShell();
    commands.set_own_profile = (args) => {
      calls.push({ command: "set_own_profile", args });
      return args?.avatar
        ? Promise.reject({ code: "avatar_too_large", message: "too big" })
        : { userId: SELF, backupConfirmed: true, nickname: "Ada", profileUpdatedAtMs: 1 };
    };
    commands.set_contact_avatar = (args) => {
      calls.push({ command: "set_contact_avatar", args });
      return Promise.reject({ code: "avatar_invalid", message: "bad picture" });
    };
    await mountApp(commands);
    await flushUntil(() => profileKeys().length === 0);

    expect(calls).toEqual([
      { command: "set_own_profile", args: { nickname: "Ada", avatar: { mime: "image/jpeg", bytes: [1] } } },
      { command: "set_own_profile", args: { nickname: "Ada", avatar: null } },
      { command: "set_contact_avatar", args: { groupId: GROUP, avatar: { mime: "image/webp", bytes: [3] } } },
    ]);
  });

  it("a store that already holds a profile is not overwritten: the old keys just go", async () => {
    localStorage.setItem("ocn.nickname", "Ada");
    localStorage.setItem(OWN_KEY, webpUrl([1]));
    const { calls, commands } = freshShell();
    commands.identity_info = () => ({ userId: SELF, backupConfirmed: true, nickname: "Grace", profileUpdatedAtMs: 9 });
    await mountApp(commands);
    await flushUntil(() => profileKeys().length === 0);
    expect(calls).toEqual([]);
    expect(profileKeys()).toEqual([]);
  });

  it("with nothing to move no command runs", async () => {
    const { calls, commands } = freshShell();
    await mountApp(commands);
    await flush(40);
    expect(calls).toEqual([]);
  });
});
