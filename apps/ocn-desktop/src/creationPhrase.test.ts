// @vitest-environment jsdom
// Component test (M5.3 spec §11.6 exemption, V1.1-A spec §11.2): what the
// creation page shows after the pump puts the phrase away is a rendering
// outcome.
import { describe, expect, it } from "vitest";
import {
  buttonNamed,
  flush,
  flushUntil,
  installDomStubs,
  mountApp,
  titledButton,
  type CommandTable,
} from "./testShell";
import { t } from "./i18n";

installDomStubs();

const WORDS = Array.from({ length: 24 }, (_, i) => `word${i + 1}`);
const PHRASE = WORDS.join(" ");

/** Create an identity; `startup_state` flips to open once it exists. */
async function createIdentity(commands: CommandTable = {}, protectionOn = true) {
  let created = false;
  const app = await mountApp({
    startup_state: () => ({ state: created ? "open" : "onboarding" }),
    create_identity: () => {
      created = true;
      return { phrase: PHRASE, protected: protectionOn };
    },
    ...commands,
  });
  buttonNamed(app.root, t("auth.createBtn")).click();
  await flush();
  return app;
}

describe("creation page", () => {
  it("shows the numbered words with no checkbox to tick, and both buttons enter the app", async () => {
    const calls: string[] = [];
    const { root } = await createIdentity({
      mark_backup_written: () => {
        calls.push("written");
      },
      leave_creation_page: () => {
        calls.push("leave");
      },
    });
    expect(root.textContent).toContain("1.");
    expect(root.textContent).toContain("word24");
    expect(root.textContent).toContain(t("auth.protectionOn"));
    expect(root.querySelector('input[type="checkbox"]')).toBeNull();

    buttonNamed(root, t("auth.writtenBtn")).click();
    // Leaving runs mark_backup_written, leave_creation_page, then the
    // startup probe again — longer than a fixed flush can settle.
    await flushUntil(() =>
      [...root.querySelectorAll("button")].some(
        (b) => b.getAttribute("title") === t("nav.me"),
      ),
    );
    expect(calls).toEqual(["written", "leave"]);
    // The app opened behind the page that just went away.
    expect(titledButton(root, t("nav.me"))).toBeTruthy();
    expect(root.textContent).not.toContain("word24");
  });

  it("says so when protection could not be turned on, and still shows the words", async () => {
    const { root } = await createIdentity({}, false);
    expect(root.textContent).toContain(t("auth.protectionOff"));
    expect(root.textContent).toContain("word24");
  });

  it("shows 24 numbered words when the created phrase carries stray whitespace", async () => {
    // Same acceptance bug as the mnemonic panel: a single-space split
    // would hand the grid a 25th, empty word.
    const messy = ` ${WORDS.slice(0, 11).join(" ")}  ${WORDS[11]}\n${WORDS.slice(12).join(" ")} `;
    let created = false;
    const { root } = await mountApp({
      startup_state: () => ({ state: created ? "open" : "onboarding" }),
      create_identity: () => {
        created = true;
        return { phrase: messy, protected: true };
      },
    });
    buttonNamed(root, t("auth.createBtn")).click();
    await flush();

    const shown = [
      ...root.querySelectorAll('[data-testid="creation-words"] > div'),
    ].map((c) => c.textContent ?? "");
    expect(shown).toHaveLength(24);
    expect(shown.map((c) => c.replace(/^\d+\.\s*/, ""))).toEqual(WORDS);
  });

  it("clears the words when the pump puts the phrase away; both buttons stay", async () => {
    const calls: string[] = [];
    const { root, emit } = await createIdentity({
      leave_creation_page: () => {
        calls.push("leave");
      },
    });
    emit("app://mnemonic-concealed", { cause: "creationDeadline" });
    await flush();
    expect(root.textContent).not.toContain("word24");
    expect(root.textContent).toContain(t("auth.creationConcealed"));

    buttonNamed(root, t("auth.laterBtn")).click();
    await flush();
    expect(calls).toEqual(["leave"]);
    expect(root.textContent).not.toContain("word24");
  });

  it("export picks the file first: a cancelled panel calls nothing else", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await createIdentity({
      "plugin:dialog|save": () => null,
      export_mnemonic: (args) => {
        calls.push(args);
        return "/Users/me/Desktop/ocn-recovery-phrase.txt";
      },
    });
    buttonNamed(root, t("auth.exportPhraseBtn")).click();
    await flush();
    expect(calls).toEqual([]);
    expect(root.querySelector('[data-testid="creation-status"]')).toBeNull();
  });

  it("export authenticates, writes, and reports where the file went", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await createIdentity({
      "plugin:dialog|save": () => "/Users/me/Desktop/ocn-recovery-phrase.txt",
      export_mnemonic: (args) => {
        calls.push(args);
        return "/Users/me/Desktop/ocn-recovery-phrase.txt";
      },
    });
    buttonNamed(root, t("auth.exportPhraseBtn")).click();
    await flush();
    expect(calls).toEqual([
      {
        outPath: "/Users/me/Desktop/ocn-recovery-phrase.txt",
        reason: t("auth.authReasonExport"),
      },
    ]);
    expect(root.textContent).toContain(
      t("auth.exportPhraseOk", { path: "/Users/me/Desktop/ocn-recovery-phrase.txt" }),
    );
    expect(root.textContent).toContain(t("auth.cloudHint"));
  });

  it("disables export with a reason when authentication is unavailable, and the words stay", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const { root } = await createIdentity({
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

    // §7.2: the words themselves never depend on authentication.
    expect(root.textContent).toContain("word24");
    expect(root.textContent).toContain(t("auth.unavailable.no_passcode"));

    const exportButton = buttonNamed(root, t("auth.exportPhraseBtn"));
    expect(exportButton.disabled).toBe(true);
    exportButton.click();
    await flush();
    // Neither the save panel nor the pump command may run.
    expect(calls).toEqual([]);
  });

  it("a service fault takes the words off the screen and shows the fault overlay", async () => {
    const { root, emit } = await createIdentity({});
    expect(root.textContent).toContain("word24");

    emit("service://fatal", { reason: "test" });
    await flush();

    expect(root.textContent).not.toContain("word24");
    expect(root.textContent).toContain(t("app.serviceInterrupted"));
  });
});
