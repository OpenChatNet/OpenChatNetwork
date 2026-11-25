// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption): whether the words are on
// screen, and when they leave it, is a rendering outcome.
import { describe, expect, it } from "vitest";
import {
  buttonNamed,
  flush,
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
  it("starts as 24 masked cells; reveal keeps them masked; Show brings the words up with the countdown", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await openMe({
      reveal_mnemonic: (args) => {
        calls.push(args);
        return DTO;
      },
    });
    expect(cells(root)).toHaveLength(24);
    expect(cells(root)[3]).toContain("4.");
    expect(root.textContent).not.toContain("word12");
    expect(root.textContent).not.toContain(t("me.secondsLeft", { seconds: 60 }));

    revealButton(root).click();
    await flush();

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
    expect(cells(root)).toHaveLength(24);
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
