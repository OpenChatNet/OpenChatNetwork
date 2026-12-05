// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { initialOf } from "./avatar";
import { t } from "./i18n";
import { clearPictures } from "./pictures";
import { selfProfile, setSelfProfile } from "./profile";
import NavBar from "./components/NavBar";
import { GROUP, disposeApps, flush, flushUntil, installDomStubs, mountApp, stubTauri } from "./testShell";
import { render } from "solid-js/web";

installDomStubs();

/** Object URLs as counters (jsdom has none); every revocation is recorded. */
function stubObjectUrls(): { revoked: string[] } {
  let next = 0;
  const revoked: string[] = [];
  Object.defineProperty(URL, "createObjectURL", {
    configurable: true,
    writable: true,
    value: () => `blob:test-${++next}`,
  });
  Object.defineProperty(URL, "revokeObjectURL", {
    configurable: true,
    writable: true,
    value: (url: string) => void revoked.push(url),
  });
  return { revoked };
}

afterEach(() => {
  disposeApps();
  setSelfProfile(null);
  clearPictures();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const meButton = (root: HTMLElement) =>
  root.querySelector('[data-testid="nav-me"]') as HTMLButtonElement | null;

describe("nav rail", () => {
  it("reaches the me page from the own avatar, once: no logo, no shield", async () => {
    const { root } = await mountApp();
    const me = meButton(root);
    expect(me).not.toBeNull();
    expect(me!.getAttribute("title")).toBe(t("nav.me"));
    // Top group: the own avatar and the three pages. The shield button is gone.
    expect(root.querySelectorAll("aside > div:first-child > button")).toHaveLength(4);
    expect([...root.querySelectorAll("aside button")].some((b) => (b.textContent ?? "").trim() === "OCN")).toBe(false);
    // In the rail: the list behind it has avatars of its own.
    expect(root.querySelectorAll('aside [data-testid="avatar"]')).toHaveLength(1);

    me!.click();
    await flush();
    expect(root.textContent).toContain(t("me.title"));
  });

  it("draws the default avatar: a tone from the user id and the first character of the name", async () => {
    const { root } = await mountApp();
    const avatar = root.querySelector('[data-testid="nav-me"] [data-testid="avatar"]')!;
    expect(avatar.className).toContain("av-tone-3");
    expect(avatar.textContent).toBe(initialOf(t("me.defaultNickname")));
  });

  // jsdom lays nothing out, so the shape is pinned by the classes: a
  // button without a fixed box grows taller than its avatar (the inline
  // baseline) and the hover ring turns into an oval.
  it("keeps the me button a square the size of its avatar, so the ring stays round", async () => {
    const { root } = await mountApp();
    const cls = meButton(root)!.className;
    expect(cls).toContain("h-[42px]");
    expect(cls).toContain("w-[42px]");
    expect(cls).toContain("flex");
  });

  it("shows the own picture the shell holds, as an object url", async () => {
    stubObjectUrls();
    const { root } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: true, nickname: null, profileUpdatedAtMs: 7 }),
      own_picture: () => ({ mime: "image/webp", bytes: [1, 2, 3] }),
    });
    // The rail asks the shell, which answers a few hops after the mount.
    await flushUntil(() => root.querySelector('[data-testid="nav-me"] img') !== null);
    expect(root.querySelector('[data-testid="nav-me"] img')?.getAttribute("src")).toBe("blob:test-1");
  });

  it("shows the nickname the shell holds", async () => {
    const { root } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: true, nickname: "Alice", profileUpdatedAtMs: 7 }),
    });
    expect(root.querySelector('[data-testid="nav-me"] [data-testid="avatar"]')?.textContent).toBe("A");
  });

  it("keeps the backup dot on the avatar until the phrase is confirmed", async () => {
    const { root } = await mountApp({ identity_info: () => ({ userId: GROUP, backupConfirmed: false }) });
    expect(root.querySelector('[data-testid="nav-me"] [data-testid="backup-dot"]')).not.toBeNull();
  });

  it("reads the user id again after an unlock", async () => {
    const { root, emit } = await mountApp();
    expect(root.querySelector('[data-testid="nav-me"] [data-testid="avatar"]')?.className).toContain("av-tone-3");
    emit("app://locked", { reason: "manual" });
    await flush();
    expect(meButton(root)).toBeNull();
    emit("app://unlocked", null);
    await flush();
    expect(root.querySelector('[data-testid="nav-me"] [data-testid="avatar"]')?.className).toContain("av-tone-3");
  });

  it("shows neither the rail picture nor the nickname while locked, and releases the url (2026-11-30: the lock screen shows the own picture)", async () => {
    const urls = stubObjectUrls();
    const { root, emit } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: true, nickname: "Alice", profileUpdatedAtMs: 7 }),
      own_picture: () => ({ mime: "image/webp", bytes: [1, 2, 3] }),
    });
    await flushUntil(() => root.querySelector('[data-testid="nav-me"] img') !== null);
    expect(root.querySelector('[data-testid="nav-me"] img')).not.toBeNull();

    emit("app://locked", { reason: "manual" });
    await flushUntil(() => root.querySelector('[data-testid="lock-avatar"]') !== null);

    // The lock screen is all there is: no rail, no avatar of the app's
    // own, no nickname, and the url behind the rail picture is revoked,
    // not left to the page's lifetime. The lock screen's own picture is
    // read afresh behind the lock: another url, still shown.
    expect(meButton(root)).toBeNull();
    expect(root.querySelectorAll('[data-testid="avatar"]')).toHaveLength(0);
    expect(root.textContent).not.toContain("Alice");
    expect(urls.revoked).toContain("blob:test-1");
    expect(selfProfile()).toBeNull();
    const lockAvatar = root.querySelector('[data-testid="lock-avatar"]');
    expect(lockAvatar?.getAttribute("src")).toMatch(/^blob:test-/);
    expect(lockAvatar?.getAttribute("src")).not.toBe("blob:test-1");
    expect(urls.revoked).not.toContain(lockAvatar?.getAttribute("src"));
  });

  it("falls back to the default name and no picture without a user id", async () => {
    // `selfId` is null before the identity was read: the rail must not
    // ask the shell for a picture on its own.
    let asked = 0;
    stubTauri({
      own_picture: () => {
        asked += 1;
        return null;
      },
    });
    const root = document.createElement("div");
    document.body.appendChild(root);
    const dispose = render(
      () => (
        <NavBar page="chats" onPage={() => {}} onLockNow={() => {}} selfId={null} />
      ),
      root,
    );
    await flush();
    const avatar = root.querySelector('[data-testid="avatar"]')!;
    expect(avatar.textContent).toBe(initialOf(t("me.defaultNickname")));
    expect(avatar.querySelector("img")).toBeNull();
    expect(asked).toBe(0);
    dispose();
    root.remove();
  });

  it("the gear is a page button: it names the settings page and carries the selected state", async () => {
    const visited: string[] = [];
    // The rail's StatusDot asks the shell; nothing is rendered without it.
    stubTauri();
    const root = document.createElement("div");
    document.body.appendChild(root);
    const dispose = render(
      () => <NavBar page="settings" onPage={(p) => visited.push(p)} onLockNow={() => {}} selfId={null} />,
      root,
    );
    await flush();
    const gear = root.querySelector<HTMLButtonElement>('[data-testid="nav-settings"]')!;
    expect(gear.className).toContain("bg-[var(--accent-soft)]");
    gear.click();
    expect(visited).toEqual(["settings"]);
    dispose();
    root.remove();
  });
});
