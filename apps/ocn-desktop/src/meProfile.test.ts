// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { clearPictures } from "./pictures";
import { nickname, selfProfile, setSelfProfile } from "./profile";
import { t } from "./i18n";
import {
  GROUP,
  flush,
  installDomStubs,
  buttonNamed,
  flushUntil,
  disposeApps,
  mountApp,
  settlePicture,
  stubCanvas,
  stubClipboard,
  stubImage,
  titledButton,
  type CommandTable,
} from "./testShell";

installDomStubs();

/** Object URLs as counters (jsdom has none). */
function stubObjectUrls() {
  let next = 0;
  Object.defineProperty(URL, "createObjectURL", {
    configurable: true,
    writable: true,
    value: () => `blob:test-${++next}`,
  });
  Object.defineProperty(URL, "revokeObjectURL", { configurable: true, writable: true, value: () => {} });
}

afterEach(() => {
  disposeApps();
  setSelfProfile(null);
  clearPictures();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

async function openMe(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  titledButton(app.root, t("nav.me")).click();
  await flush();
  return app;
}

const byId = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

function pickFile(root: HTMLElement, file: Blob) {
  const input = byId(root, "avatar-input") as HTMLInputElement;
  Object.defineProperty(input, "files", { value: [file], configurable: true });
  input.dispatchEvent(new Event("change", { bubbles: true }));
}

const typeNickname = (root: HTMLElement, text: string) => {
  const input = byId(root, "nickname-input") as HTMLInputElement;
  input.value = text;
  input.dispatchEvent(new Event("input", { bubbles: true }));
  input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
};

/** A shell that keeps what `set_own_profile` was last given and answers `own_picture` from it. */
function profileShell() {
  const calls: { nickname: string | null; avatar: { mime: string; bytes: number[] } | null }[] = [];
  const commands: CommandTable = {
    set_own_profile: (args) => {
      calls.push({ nickname: (args?.nickname as string | null) ?? null, avatar: (args?.avatar as never) ?? null });
      return {
        userId: GROUP,
        backupConfirmed: true,
        nickname: args?.nickname ?? null,
        profileUpdatedAtMs: calls.length,
      };
    },
    own_picture: () => calls[calls.length - 1]?.avatar ?? null,
  };
  return { calls, commands };
}

describe("me page", () => {
  it("shows the short user id; copy puts the full id on the clipboard; toggle expands and collapses", async () => {
    const clipboard = stubClipboard();
    const { root } = await openMe();
    expect(byId(root, "me-profile")).not.toBeNull();
    expect(byId(root, "full-user-id")).toBeNull();

    byId(root, "copy-user-id")!.click();
    await flush();
    expect(clipboard.writes).toEqual([GROUP]);

    byId(root, "user-id-toggle")!.click();
    await flush();
    expect(byId(root, "full-user-id")?.textContent).toBe(GROUP);
    byId(root, "user-id-toggle")!.click();
    await flush();
    expect(byId(root, "full-user-id")).toBeNull();
  });

  it("does not claim a copy without a clipboard", async () => {
    // jsdom has no navigator.clipboard.
    const { root } = await openMe();
    byId(root, "copy-user-id")!.click();
    await flush();
    expect(root.textContent).not.toContain(t("me.userIdCopied"));
  });

  it("opens the identity card from the button, and closes it", async () => {
    const calls: unknown[] = [];
    const { root } = await openMe({
      my_qr: (args) => {
        calls.push(args);
        return { version: 1, size: 21, cells: new Array(441).fill(0), cardHex: "ab" };
      },
    });
    expect(calls).toEqual([]);
    byId(root, "show-my-card")!.click();
    await flush();
    expect(calls.length).toBe(1);
    expect(root.textContent).toContain(t("contacts.copyCard"));
  });

  it("the identity card never says copied without a clipboard", async () => {
    const { root } = await openMe({
      my_qr: () => ({ version: 1, size: 21, cells: new Array(441).fill(0), cardHex: "abcd" }),
    });
    byId(root, "show-my-card")!.click();
    await flush();
    buttonNamed(root, t("contacts.copyCard")).click();
    await flush();
    expect(root.textContent).not.toContain(t("contacts.copiedCard"));
  });

  it("the identity card says it could not be generated, not the raw error", async () => {
    const { root } = await openMe({
      my_qr: () => Promise.reject({ code: "service_down", message: "store: raw detail" }),
    });
    byId(root, "show-my-card")!.click();
    await flushUntil(() => root.textContent!.includes(t("qrModal.failed")));
    expect(root.textContent).not.toContain("raw detail");
    expect(root.textContent).not.toContain("service_down");
  });

  it("saves a nickname through the shell; the rail follows", async () => {
    const { calls, commands } = profileShell();
    const { root } = await openMe(commands);
    typeNickname(root, "Alice");
    await flush();
    expect(calls).toEqual([{ nickname: "Alice", avatar: null }]);
    expect(nickname()).toBe("Alice");
    expect(selfProfile()?.updatedAtMs).toBe(1);
    expect(root.textContent).toContain(t("me.nickname.saved"));
    const rail = root.querySelector('[data-testid="nav-me"] [data-testid="avatar"]');
    expect(rail?.getAttribute("aria-label")).toBe("Alice");
    expect(rail?.textContent).toBe("A");
  });

  it("keeps the name it had when the shell refuses, and shows a friendly line, not the raw error", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openMe({
      set_own_profile: () => Promise.reject({ code: "store", message: "store: raw detail" }),
    });
    typeNickname(root, "Alice");
    await flushUntil(() => root.textContent!.includes(t("me.profile.saveFailed")));
    expect(nickname()).toBeNull();
    expect(root.textContent).not.toContain("raw detail");
  });

  it("stores a picked picture through the shell and shows it until it is reset", async () => {
    stubObjectUrls();
    const { calls, commands } = profileShell();
    stubCanvas(4000);
    stubImage();
    const { root } = await openMe(commands);
    expect(byId(root, "avatar-reset")).toBeNull();

    pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
    await settlePicture();

    expect(calls).toEqual([{ nickname: null, avatar: { mime: "image/webp", bytes: expect.arrayContaining([expect.any(Number)]) } }]);
    expect(calls[0].avatar?.bytes).toHaveLength(4000);
    expect(root.querySelector('[data-testid="me-profile"] img')?.getAttribute("src")).toBe("blob:test-1");
    expect(byId(root, "avatar-reset")).not.toBeNull();

    byId(root, "avatar-reset")!.click();
    await flush();
    expect(calls[calls.length - 1]?.avatar).toBeNull();
    expect(root.querySelector('[data-testid="me-profile"] img')).toBeNull();
  });

  it("says so when the shell refuses the picture, and keeps the profile it had", async () => {
    stubObjectUrls();
    vi.spyOn(console, "warn").mockImplementation(() => {});
    stubCanvas(4000);
    stubImage();
    const { root } = await openMe({
      set_own_profile: () => Promise.reject({ code: "avatar_invalid", message: "profile: check failed" }),
    });
    pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
    await settlePicture();
    expect(root.textContent).toContain(t("me.avatar.invalid"));
    expect(root.textContent).not.toContain("check failed");
    expect(root.querySelector('[data-testid="me-profile"] img')).toBeNull();
  });

  it("says so when the picture cannot be made small enough", async () => {
    stubCanvas(20000);
    stubImage();
    const { root } = await openMe();
    pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
    await settlePicture();
    expect(root.textContent).toContain(t("me.avatar.tooLarge"));
    expect(selfProfile()?.updatedAtMs).toBeNull();
  });

  it("explains nothing a glance does not: no subtitle, note, or key facts (acceptance 2026-11-28)", async () => {
    // Reverses spec §11.1's note beside the card button, and drops the
    // page subtitle and the two key/encryption rows: a function that is
    // plain to see gets no caption.
    const { root } = await openMe();
    expect(root.querySelector("main > div")?.textContent).toBe(t("me.title"));
    for (const key of [
      "me.subtitle",
      "me.nickname.localOnly",
      "me.cardNicknameNote",
      "me.keyStorage",
      "me.keyStorageVal",
      "me.e2ee",
      "me.e2eeVal",
    ]) {
      expect(root.textContent, key).not.toContain(t(key));
    }
  });

  it("lays the profile out as a 72px picture, a bare name field, and one row of actions", async () => {
    const { root } = await openMe();
    const profile = byId(root, "me-profile")!;
    const picture = profile.querySelector('[data-testid="avatar"]') as HTMLElement;
    expect(picture.style.width).toBe("72px");
    expect(picture.style.height).toBe("72px");

    // The name sits in a bare field: an underline only while it has focus.
    const name = byId(root, "nickname-input")!;
    expect(name.className).toContain("border-b-2");
    expect(name.className).toContain("border-transparent");
    expect(name.className).toContain("focus:border-[var(--accent)]");
    expect(name.className).not.toMatch(/\bborder\[|\bborder \b|rounded-\[/);

    // Both actions in one row under the name; the picture is left of both.
    const actions = byId(root, "profile-actions")!;
    expect(actions.textContent).toContain(t("me.showCard"));
    expect(actions.contains(byId(root, "show-my-card"))).toBe(true);
    expect(actions.contains(byId(root, "avatar-reset"))).toBe(false);
    expect(actions.closest("[data-testid='me-profile']")).toBe(profile);
    expect(picture.compareDocumentPosition(name) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("says so when the file is not an image", async () => {
    vi.stubGlobal("createImageBitmap", async () => {
      throw new DOMException("The source image could not be decoded.", "InvalidStateError");
    });
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { root } = await openMe();
    pickFile(root, new File(["x"], "notes.txt", { type: "text/plain" }));
    await flush();
    expect(root.textContent).toContain(t("me.avatar.unreadable"));
  });
});
