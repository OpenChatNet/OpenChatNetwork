// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { clearAvatar, initialOf, setAvatar } from "./avatar";
import { t } from "./i18n";
import { setNickname } from "./profile";
import NavBar from "./components/NavBar";
import { GROUP, flush, installDomStubs, mountApp, stubTauri } from "./testShell";
import { memoryStorage } from "./testStorage";
import { render } from "solid-js/web";

installDomStubs();

afterEach(() => {
  setNickname("");
  clearAvatar(GROUP);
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
    expect(root.querySelectorAll('[data-testid="avatar"]')).toHaveLength(1);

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

  it("shows the picture stored for the user id", async () => {
    vi.stubGlobal("localStorage", memoryStorage());
    setAvatar(GROUP, "data:image/webp;base64,AAAA");
    const { root } = await mountApp();
    expect(root.querySelector('[data-testid="nav-me"] img')?.getAttribute("src")).toBe("data:image/webp;base64,AAAA");
  });

  it("shows the nickname on the rail", async () => {
    vi.stubGlobal("localStorage", memoryStorage());
    setNickname("Alice");
    const { root } = await mountApp();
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

  it("shows neither the stored picture nor the nickname while locked (user's ruling, 2026-11-27)", async () => {
    vi.stubGlobal("localStorage", memoryStorage());
    setAvatar(GROUP, "data:image/webp;base64,AAAA");
    setNickname("Alice");
    const { root, emit } = await mountApp();
    expect(root.querySelector('[data-testid="nav-me"] img')).not.toBeNull();

    emit("app://locked", { reason: "manual" });
    await flush();

    // The lock screen is all there is: no rail, no avatar, no picture.
    expect(root.querySelectorAll('[data-testid="avatar"]')).toHaveLength(0);
    expect(root.querySelector('img[src^="data:image/"]')).toBeNull();
    expect(root.textContent).not.toContain("Alice");
  });

  it("falls back to the default name and no picture without a user id", () => {
    // `selfId` is null before the identity was read: the rail must not
    // reach for a stored nickname or picture on its own.
    stubTauri();
    vi.stubGlobal("localStorage", memoryStorage());
    setAvatar("self", "data:image/webp;base64,AAAA");
    setNickname("Alice");
    const root = document.createElement("div");
    document.body.appendChild(root);
    const dispose = render(
      () => (
        <NavBar page="chats" onPage={() => {}} onOpenSettings={() => {}} onLockNow={() => {}} selfId={null} />
      ),
      root,
    );
    const avatar = root.querySelector('[data-testid="avatar"]')!;
    expect(avatar.textContent).toBe(initialOf(t("me.defaultNickname")));
    expect(avatar.querySelector("img")).toBeNull();
    dispose();
    root.remove();
  });
});
