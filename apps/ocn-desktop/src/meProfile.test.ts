// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { clearPictures } from "./pictures";
import { nickname, selfProfile, setSelfProfile } from "./profile";
import { PREVIEW_SIZE } from "./components/AvatarCropModal";
import { t } from "./i18n";
import { formatCardExpiry } from "./mapping";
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
  localStorage.removeItem("ocn.cardTier");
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

/** Pick a file and press Use in the crop preview: the centred square, as it opened. */
async function pickAndUse(root: HTMLElement) {
  pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
  await flushUntil(() => byId(root, "avatar-crop") !== null);
  byId(root, "avatar-crop-use")!.click();
}

const typeNickname = (root: HTMLElement, text: string) => {
  const input = byId(root, "nickname-input") as HTMLInputElement;
  input.value = text;
  input.dispatchEvent(new Event("input", { bubbles: true }));
  input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
};

/** Let the canvas tell which source square it was asked to draw. */
function recordDraws(draws: unknown[][]) {
  const ctx = { drawImage: (...args: unknown[]) => void draws.push(args) };
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(
    ctx as unknown as CanvasRenderingContext2D,
  );
}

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
        return { version: 1, size: 21, cells: new Array(441).fill(0), cardHex: "ab", expiresAtMs: new Date(2027, 0, 5).getTime() };
      },
    });
    expect(calls).toEqual([]);
    byId(root, "show-my-card")!.click();
    await flush();
    // Short is the default tier.
    expect(calls).toEqual([{ validity: "short" }]);
    expect(byId(root, "card-tier-short")?.getAttribute("aria-selected")).toBe("true");
    expect(root.textContent).toContain(t("qrModal.descShort"));
    expect(root.textContent).toContain(t("contacts.copyCard"));
  });

  it("the latest tier wins the card when a switch is still in flight", async () => {
    let answerShort: (card: unknown) => void = () => {};
    let answerLong: (card: unknown) => void = () => {};
    const card = (hex: string, at: Date) => ({
      version: 1,
      size: 21,
      cells: new Array(441).fill(0),
      cardHex: hex,
      expiresAtMs: at.getTime(),
    });
    const { root } = await openMe({
      my_qr: (args) =>
        args?.validity === "long"
          ? new Promise((resolve) => { answerLong = resolve; })
          : new Promise((resolve) => { answerShort = resolve; }),
    });
    byId(root, "show-my-card")!.click();
    await flush();
    (byId(root, "card-tier-long") as HTMLButtonElement).click();
    await flush();
    // The switch clears the previous tier's matrix while it is in flight.
    expect(byId(root, "card-valid-until")).toBeNull();
    const long = card("longhex", new Date(2027, 10, 30));
    answerLong(long);
    await flush();
    expect(byId(root, "card-valid-until")?.textContent).toBe(t("qrModal.validUntil", { date: formatCardExpiry(long.expiresAtMs) }));
    answerShort(card("shorthex", new Date(2026, 11, 7)));
    await flush();
    // The late short answer must not take the long card's place.
    expect(byId(root, "card-valid-until")?.textContent).toBe(t("qrModal.validUntil", { date: formatCardExpiry(long.expiresAtMs) }));
    expect(root.textContent).not.toContain("shorthex");
  });

  it("the long card is asked for on request, says when it runs out, and is remembered", async () => {
    const calls: unknown[] = [];
    const expiresAtMs = new Date(2027, 10, 30).getTime();
    const { root } = await openMe({
      my_qr: (args) => {
        calls.push(args);
        return { version: 1, size: 21, cells: new Array(441).fill(0), cardHex: "ab", expiresAtMs };
      },
    });
    byId(root, "show-my-card")!.click();
    await flush();
    (byId(root, "card-tier-long") as HTMLButtonElement).click();
    await flush();
    expect(calls).toEqual([{ validity: "short" }, { validity: "long" }]);
    expect(root.textContent).toContain(t("qrModal.descLong"));
    expect(byId(root, "card-valid-until")?.textContent).toBe(t("qrModal.validUntil", { date: formatCardExpiry(expiresAtMs) }));
    expect(localStorage.getItem("ocn.cardTier")).toBe("long");
  });

  it("an unknown saved tier falls back to the short card", async () => {
    localStorage.setItem("ocn.cardTier", "medium");
    const calls: unknown[] = [];
    const { root } = await openMe({
      my_qr: (args) => {
        calls.push(args);
        return { version: 1, size: 21, cells: new Array(441).fill(0), cardHex: "ab", expiresAtMs: 0 };
      },
    });
    byId(root, "show-my-card")!.click();
    await flush();
    expect(calls).toEqual([{ validity: "short" }]);
  });

  it("the identity card never says copied without a clipboard", async () => {
    const { root } = await openMe({
      my_qr: () => ({ version: 1, size: 21, cells: new Array(441).fill(0), cardHex: "abcd", expiresAtMs: new Date(2027, 0, 5).getTime() }),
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

    await pickAndUse(root);
    await settlePicture();

    expect(calls).toEqual([{ nickname: null, avatar: { mime: "image/webp", bytes: expect.arrayContaining([expect.any(Number)]) } }]);
    expect(calls[0].avatar?.bytes).toHaveLength(4000);
    // The preview held the first object URL; the stored picture gets the next.
    expect(root.querySelector('[data-testid="me-profile"] img')?.getAttribute("src")).toBe("blob:test-2");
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
    await pickAndUse(root);
    await settlePicture();
    expect(root.textContent).toContain(t("me.avatar.invalid"));
    expect(root.textContent).not.toContain("check failed");
    expect(root.querySelector('[data-testid="me-profile"] img')).toBeNull();
  });

  it("says so when the picture cannot be made small enough", async () => {
    stubCanvas(20000);
    stubImage();
    const { root } = await openMe();
    await pickAndUse(root);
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

  it("shows a picked picture in a round crop preview first, and stores nothing until Use", async () => {
    // Acceptance 2026-11-28: a picture of any size used to become the
    // avatar at once; now it opens in a preview the user positions.
    stubObjectUrls();
    const { calls, commands } = profileShell();
    stubCanvas(4000);
    stubImage();
    const { root } = await openMe(commands);

    pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
    await flushUntil(() => byId(root, "avatar-crop") !== null);

    expect(calls).toEqual([]);
    const frame = byId(root, "avatar-crop-frame") as HTMLElement;
    expect(frame.className).toContain("rounded-full");
    expect(frame.className).toContain("overflow-hidden");
    const preview = byId(root, "avatar-crop-preview") as HTMLElement;
    expect(preview.style.backgroundImage).toContain("blob:test-1");
    expect(byId(root, "avatar-crop-title")?.textContent).toBe(t("me.avatar.crop.title"));
    // No rotation: the slider is the one control besides the picture.
    expect(root.querySelectorAll('input[type="range"]')).toHaveLength(1);
    expect(byId(root, "avatar-crop-use")?.textContent).toBe(t("me.avatar.crop.use"));

    byId(root, "avatar-crop-use")!.click();
    await settlePicture();
    expect(calls).toHaveLength(1);
    expect(byId(root, "avatar-crop")).toBeNull();
    expect(root.querySelector('[data-testid="me-profile"] img')?.getAttribute("src")).toBe("blob:test-2");
  });

  it("keeps the picture it had when the crop preview is cancelled", async () => {
    stubObjectUrls();
    const { calls, commands } = profileShell();
    stubCanvas(4000);
    stubImage();
    const { root } = await openMe(commands);

    pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
    await flushUntil(() => byId(root, "avatar-crop") !== null);
    expect(byId(root, "avatar-crop-cancel")?.textContent).toBe(t("me.avatar.crop.cancel"));
    byId(root, "avatar-crop-cancel")!.click();
    await flush();

    expect(byId(root, "avatar-crop")).toBeNull();
    expect(calls).toEqual([]);
    expect(selfProfile()?.updatedAtMs).toBeNull();
  });

  it("stores the square the slider and the drag chose, not the centred one", async () => {
    stubObjectUrls();
    const { calls, commands } = profileShell();
    stubCanvas(4000);
    const draws: unknown[][] = [];
    recordDraws(draws);
    stubImage();
    const { root } = await openMe(commands);

    pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
    await flushUntil(() => byId(root, "avatar-crop") !== null);
    const preview = byId(root, "avatar-crop-preview") as HTMLElement;
    expect(preview.style.transform).toBe("translate(0px, 0px) scale(1)");

    const slider = byId(root, "avatar-crop-zoom") as HTMLInputElement;
    slider.value = "2";
    slider.dispatchEvent(new Event("input", { bubbles: true }));
    await flush();
    expect(preview.style.transform).toContain("scale(2)");

    // A drag of a quarter box to the left moves the picture with it.
    // (jsdom has no PointerEvent; a MouseEvent under that name carries the same coordinates.)
    preview.dispatchEvent(new MouseEvent("pointerdown", { bubbles: true, clientX: 100, clientY: 80 }));
    window.dispatchEvent(new MouseEvent("pointermove", { clientX: 100 - PREVIEW_SIZE / 4, clientY: 80 }));
    window.dispatchEvent(new MouseEvent("pointerup"));
    await flush();
    expect(preview.style.transform).toContain(`translate(${-PREVIEW_SIZE / 4}px, 0px)`);

    byId(root, "avatar-crop-use")!.click();
    await settlePicture();
    expect(calls).toHaveLength(1);
    // 300×200 zoomed to 2, a quarter of the box left: a 100px square at 75,50.
    expect(draws[0]).toEqual([expect.anything(), 75, 50, 100, 100, 0, 0, 128, 128]);
  });

  it("zooms in when the wheel turns up over the preview, and no further than 8", async () => {
    stubObjectUrls();
    stubCanvas(4000);
    stubImage();
    const { root } = await openMe();

    pickFile(root, new File(["x"], "pic.jpg", { type: "image/jpeg" }));
    await flushUntil(() => byId(root, "avatar-crop") !== null);
    const preview = byId(root, "avatar-crop-preview") as HTMLElement;
    for (let i = 0; i < 40; i += 1) {
      const wheel = new WheelEvent("wheel", { bubbles: true, cancelable: true, deltaY: -100 });
      preview.dispatchEvent(wheel);
      expect(wheel.defaultPrevented).toBe(true);
    }
    await flush();
    expect(preview.style.transform).toContain("scale(8)");
    expect((byId(root, "avatar-crop-zoom") as HTMLInputElement).value).toBe("8");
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
