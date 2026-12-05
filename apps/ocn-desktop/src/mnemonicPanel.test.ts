// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): whether the words are on
// screen, and when they leave it, is a rendering outcome.
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  buttonNamed,
  flush,
  flushUntil,
  GROUP,
  installDomStubs,
  mountApp,
  titledButton,
  type CommandTable,
} from "./testShell";
import { authUnavailableCopy } from "./guard";
import { t } from "./i18n";

installDomStubs();

const WORDS = Array.from({ length: 24 }, (_, i) => `word${i + 1}`);
const PHRASE = WORDS.join(" ");
const DTO = { phrase: PHRASE, protected: true };

async function openMe(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  titledButton(app.root, t("nav.me")).click();
  await flush();
  return app;
}

const revealButton = (root: HTMLElement) =>
  root.querySelector('[data-testid="reveal-phrase"]') as HTMLButtonElement;

const cells = (root: HTMLElement) =>
  [...root.querySelectorAll('[data-testid="phrase-cell"]')].map((c) => c.textContent ?? "");

/** Reveal, then press "Show": the words are on screen. */
async function revealAndShow(root: HTMLElement) {
  revealButton(root).click();
  await flush();
  buttonNamed(root, t("me.showWords")).click();
  await flush();
}

describe("mnemonic panel", () => {
  it("starts as one row without cells; reveal brings 24 masked cells with the countdown; Show brings the words up", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await openMe({
      reveal_mnemonic: (args) => {
        calls.push(args);
        return DTO;
      },
    });
    expect(cells(root)).toHaveLength(0);
    expect(revealButton(root).disabled).toBe(false);
    expect(root.textContent).not.toContain("word12");
    expect(root.textContent).not.toContain(t("me.secondsLeft", { seconds: 60 }));

    revealButton(root).click();
    await flush();
    expect(cells(root)).toHaveLength(24);
    expect(cells(root)[3]).toContain("4.");

    // §5.3: authenticated, but still masked until the user asks.
    expect(calls).toEqual([{ reason: t("me.authReasonReveal") }]);
    expect(root.textContent).not.toContain("word12");
    expect(root.textContent).toContain(t("me.secondsLeft", { seconds: 60 }));
    expect(revealButton(root).disabled).toBe(true);

    buttonNamed(root, t("me.showWords")).click();
    await flush();

    expect(cells(root)[11]).toContain("12.");
    expect(cells(root)[11]).toContain("word12");
    expect(root.textContent).toContain(t("me.secondsLeft", { seconds: 60 }));
    // The words are rendered, never parked in a field that selects or copies wholesale.
    for (const field of root.querySelectorAll("input, textarea")) {
      expect((field as HTMLInputElement).value).not.toContain(PHRASE);
    }
  });

  it("says so when the platform has no screenshot protection, and stays quiet when it has", async () => {
    // Windows beta (2026-12-01): the pump reports `protected: false`
    // instead of refusing; the user must learn screenshots are not blocked.
    const bare = await openMe({ reveal_mnemonic: () => ({ phrase: PHRASE, protected: false }) });
    revealButton(bare.root).click();
    await flush();
    expect(bare.root.textContent).toContain(t("auth.protectionUnsupported"));

    const guarded = await openMe({ reveal_mnemonic: () => DTO });
    revealButton(guarded.root).click();
    await flush();
    expect(guarded.root.textContent).not.toContain(t("auth.protectionUnsupported"));
  });

  it("shows 24 words when the phrase carries stray whitespace, with no cell stuck masked", async () => {
    // 2026-11-26 acceptance bug: a phrase restored with a doubled space
    // and a line break was split on single spaces — 25 cells, and the
    // empty one between them masked for good.
    const messy = `  ${WORDS.slice(0, 11).join(" ")}  ${WORDS[11]}\n ${WORDS.slice(12).join(" ")}\n`;
    const { root } = await openMe({
      reveal_mnemonic: () => ({ phrase: messy, protected: true }),
    });
    await revealAndShow(root);

    const shown = cells(root);
    expect(shown).toHaveLength(24);
    expect(shown.map((c) => c.replace(/^\d+\.\s*/, ""))).toEqual(WORDS);
    // Cell text is "<n>.<word>", so look for the mask inside each cell.
    expect(shown.some((c) => c.includes("••••••"))).toBe(false);
  });

  it("Hide puts the words away for good and tells the pump", async () => {
    const calls: string[] = [];
    const { root } = await openMe({
      reveal_mnemonic: () => DTO,
      hide_mnemonic: () => {
        calls.push("hide_mnemonic");
      },
    });
    await revealAndShow(root);

    buttonNamed(root, t("me.hideBtn")).click();
    await flush();

    expect(calls).toEqual(["hide_mnemonic"]);
    expect(root.textContent).not.toContain("word12");
    expect(root.textContent).toContain(t("me.concealed.user"));
    expect(root.querySelector('[data-testid="seconds-left"]')).toBeNull();
    expect(cells(root)).toHaveLength(0);
    expect(revealButton(root).disabled).toBe(false);
  });

  it("clears the words when the pump's deadline fires", async () => {
    const calls: string[] = [];
    const { root, emit } = await openMe({
      reveal_mnemonic: () => DTO,
      hide_mnemonic: () => {
        calls.push("hide_mnemonic");
      },
    });
    await revealAndShow(root);

    emit("app://mnemonic-concealed", { cause: "deadline" });
    await flush();

    expect(root.textContent).not.toContain("word12");
    expect(root.textContent).toContain(t("me.concealed.deadline"));
    // The pump already dropped its copy.
    expect(calls).toEqual([]);
    expect(revealButton(root).disabled).toBe(false);
  });

  it("leaving the page is Hide, masked or not", async () => {
    const calls: string[] = [];
    const { root } = await openMe({
      reveal_mnemonic: () => DTO,
      hide_mnemonic: () => {
        calls.push("hide_mnemonic");
      },
    });
    revealButton(root).click();
    await flush();

    titledButton(root, t("nav.chats")).click();
    await flush();

    expect(calls).toEqual(["hide_mnemonic"]);
  });

  it("refuses to show the words when protection could not be turned on", async () => {
    const { root } = await openMe({
      reveal_mnemonic: () => {
        throw { code: "protection_unavailable", message: "" };
      },
    });
    revealButton(root).click();
    await flush();

    expect(root.textContent).not.toContain("word12");
    expect(root.textContent).not.toContain(t("me.showWords"));
    expect(root.textContent).toContain(t("guard.error.protection_unavailable"));
  });

  it("says why and disables reveal when system authentication is unavailable", async () => {
    const calls: string[] = [];
    const { root } = await openMe({
      app_state: () => ({ locked: false, idleLockMinutes: 0, auth: "no_passcode" }),
      reveal_mnemonic: () => {
        calls.push("reveal_mnemonic");
        return DTO;
      },
    });
    expect(root.textContent).toContain(authUnavailableCopy("no_passcode"));
    expect(revealButton(root).disabled).toBe(true);

    revealButton(root).click();
    await flush();
    expect(calls).toEqual([]);
  });

  it("disables export with a reason when authentication is unavailable, and calls nothing", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await openMe({
      app_state: () => ({ locked: false, idleLockMinutes: 0, auth: "no_passcode" }),
      "plugin:dialog|save": () => {
        calls.push({});
        return null;
      },
      export_mnemonic: (args) => {
        calls.push(args);
        return "";
      },
    });

    const exportButton = buttonNamed(root, t("me.exportPhraseBtn"));
    expect(exportButton.disabled).toBe(true);
    expect(root.textContent).toContain(authUnavailableCopy("no_passcode"));

    exportButton.click();
    await flush();
    // Neither the save panel nor the pump command may run.
    expect(calls).toEqual([]);
    // §6.2: the export hint shows on the me page too.
    expect(root.textContent).toContain(t("auth.cloudHint"));
  });

  it("the spot check needs no authentication to open or to submit", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await mountApp({
      app_state: () => ({ locked: false, idleLockMinutes: 0, auth: "no_passcode" }),
      identity_info: () => ({ userId: GROUP, backupConfirmed: false }),
      confirm_backup: (args) => {
        calls.push(args);
      },
    });
    titledButton(root, t("nav.me")).click();
    await flush();

    // §7.4: the pump asks for authentication itself after three failures.
    const confirm = byId(root, "confirm-backup") as HTMLButtonElement;
    expect(confirm.disabled).toBe(false);

    // Positions 1 and 2 (Math.random pinned to 0).
    vi.spyOn(Math, "random").mockReturnValue(0);
    confirm.click();
    await flush();
    typeInto(root, "spot-word-a", "word1");
    typeInto(root, "spot-word-b", "word2");
    (byId(root, "spot-submit") as HTMLButtonElement).click();
    await flush();

    expect(calls).toEqual([
      { posA: 1, posB: 2, wordA: "word1", wordB: "word2", reason: t("me.spot.authReason") },
    ]);
    expect(root.textContent).toContain(t("me.spot.ok"));
  });

  it("export asks for the file first, then authenticates and reports", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const PATH = "/Users/me/Desktop/ocn-recovery-phrase.txt";
    const { root } = await openMe({
      "plugin:dialog|save": () => PATH,
      export_mnemonic: (args) => {
        calls.push(args);
        return PATH;
      },
    });

    buttonNamed(root, t("me.exportPhraseBtn")).click();
    await flush();

    expect(calls).toEqual([{ outPath: PATH, reason: t("auth.authReasonExport") }]);
    expect(root.textContent).toContain(t("auth.exportPhraseOk", { path: PATH }));
  });

  it("a cancelled save panel calls nothing else", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await openMe({
      "plugin:dialog|save": () => null,
      export_mnemonic: (args) => {
        calls.push(args);
        return "";
      },
    });

    buttonNamed(root, t("me.exportPhraseBtn")).click();
    await flush();

    expect(calls).toEqual([]);
    expect(root.querySelector('[data-testid="phrase-status"]')).toBeNull();
  });
});

  it("the 60-second deadline puts the words away even without the pump's event", async () => {
    vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval"] });
    const calls: string[] = [];
    const { root } = await openMe({
      reveal_mnemonic: () => DTO,
      hide_mnemonic: () => {
        calls.push("hide_mnemonic");
      },
    });
    await revealAndShow(root);
    expect(root.textContent).toContain("word12");

    vi.advanceTimersByTime(61_000);
    await flush();

    expect(root.textContent).not.toContain("word12");
    expect(root.textContent).toContain(t("me.concealed.deadline"));
    expect(cells(root)).toHaveLength(0);
    expect(calls).toEqual([]);
  });

  it("keeps confirm-backup on the row while the phrase is unconfirmed, and the hint under it", async () => {
    const { root } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: false }),
    });
    titledButton(root, t("nav.me")).click();
    await flush();
    expect(byId(root, "confirm-backup")).not.toBeNull();
    expect(root.textContent).toContain(t("me.backupState.hint"));
    expect(cells(root)).toHaveLength(0);
  });
afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const byId = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLInputElement | null;

function typeInto(root: HTMLElement, id: string, value: string) {
  const field = byId(root, id) as HTMLInputElement;
  field.value = value;
  field.dispatchEvent(new Event("input", { bubbles: true }));
}

describe("backup confirmation", () => {
  it("flags the unconfirmed backup on the rail until a correct spot check", async () => {
    let confirmed = false;
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: confirmed }),
      confirm_backup: (args) => {
        calls.push(args);
        confirmed = true;
      },
    });
    expect(root.querySelector('[data-testid="backup-dot"]')).not.toBeNull();

    titledButton(root, t("nav.me")).click();
    await flush();
    expect(byId(root, "backup-state")?.textContent).toContain(t("me.backupState.unconfirmed"));

    // Positions 1 and 2 (Math.random pinned to 0).
    vi.spyOn(Math, "random").mockReturnValue(0);
    (byId(root, "confirm-backup") as HTMLButtonElement).click();
    await flush();
    expect(root.textContent).toContain(t("me.spot.desc", { a: 1, b: 2 }));

    typeInto(root, "spot-word-a", "  Word1 ");
    typeInto(root, "spot-word-b", "word2");
    (byId(root, "spot-submit") as HTMLButtonElement).click();
    await flush();

    // Trimmed, and the two words only go to the pump with the prompt text.
    expect(calls).toEqual([
      { posA: 1, posB: 2, wordA: "Word1", wordB: "word2", reason: t("me.spot.authReason") },
    ]);
    expect(byId(root, "spot-word-a")).toBeNull();
    expect(root.textContent).toContain(t("me.spot.ok"));
    expect(byId(root, "backup-state")?.textContent).toContain(t("me.backupState.confirmed"));
    expect(root.querySelector('[data-testid="backup-dot"]')).toBeNull();
  });

  it("a wrong pair says so without telling which word, and keeps the dot", async () => {
    const { root } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: false }),
      confirm_backup: () => {
        throw { code: "spot_check_failed", message: "" };
      },
    });
    titledButton(root, t("nav.me")).click();
    await flush();

    (byId(root, "confirm-backup") as HTMLButtonElement).click();
    await flush();
    typeInto(root, "spot-word-a", "nope");
    typeInto(root, "spot-word-b", "nada");
    (byId(root, "spot-submit") as HTMLButtonElement).click();
    await flush();

    expect(root.textContent).toContain(t("guard.error.spot_check_failed"));
    // The dialog stays open so the typo can be fixed.
    expect(byId(root, "spot-word-a")).not.toBeNull();
    expect((byId(root, "spot-word-a") as HTMLInputElement).value).toBe("nope");
    expect(byId(root, "backup-state")?.textContent).toContain(t("me.backupState.unconfirmed"));
    expect(root.querySelector('[data-testid="backup-dot"]')).not.toBeNull();
  });

  it("cancelling the spot check drops what was typed", async () => {
    const { root } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: false }),
    });
    titledButton(root, t("nav.me")).click();
    await flush();

    (byId(root, "confirm-backup") as HTMLButtonElement).click();
    await flush();
    typeInto(root, "spot-word-a", "word7");
    (byId(root, "spot-cancel") as HTMLButtonElement).click();
    await flush();
    expect(byId(root, "spot-word-a")).toBeNull();

    (byId(root, "confirm-backup") as HTMLButtonElement).click();
    await flush();
    expect((byId(root, "spot-word-a") as HTMLInputElement).value).toBe("");
  });

  it("exporting the file counts as a backup and clears the dot", async () => {
    let confirmed = false;
    const PATH = "/Users/me/Desktop/ocn-recovery-phrase.txt";
    const { root } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: confirmed }),
      "plugin:dialog|save": () => PATH,
      export_mnemonic: () => {
        confirmed = true;
        return PATH;
      },
    });
    expect(root.querySelector('[data-testid="backup-dot"]')).not.toBeNull();

    titledButton(root, t("nav.me")).click();
    await flush();
    buttonNamed(root, t("me.exportPhraseBtn")).click();
    await flush();

    expect(byId(root, "backup-state")?.textContent).toContain(t("me.backupState.confirmed"));
    expect(byId(root, "confirm-backup")).toBeNull();
    expect(root.querySelector('[data-testid="backup-dot"]')).toBeNull();
  });

  it("turns the dot down when the pump comes back unlocked with a confirmed backup", async () => {
    let confirmed = false;
    const { root, emit } = await mountApp({
      identity_info: () => ({ userId: GROUP, backupConfirmed: confirmed }),
    });
    expect(root.querySelector('[data-testid="backup-dot"]')).not.toBeNull();

    // The user confirmed on another path (creation page) and unlocked.
    confirmed = true;
    emit("app://unlocked", null);
    // The start's load is still in flight and read the old state: the
    // unlock is answered by one more read after it.
    await flushUntil(() => root.querySelector('[data-testid="backup-dot"]') === null);

    expect(root.querySelector('[data-testid="backup-dot"]')).toBeNull();
  });
});
