// @vitest-environment jsdom
import { describe, expect, it } from "vitest";
import { buttonNamed, flush, installDomStubs, mountApp } from "./testShell";
import { t } from "./i18n";

installDomStubs();

// The first 24 words of the BIP-39 English list, in the layout the app
// exports (header, numbered lines, plain phrase at the end).
const WORDS =
  "abandon ability able about above absent absorb abstract absurd abuse access accident accuse acid acoustic acrylic across act action active actor actual address adjust".split(
    " ",
  );
const PHRASE = WORDS.join(" ");
const EXPORTED = `OCN Recovery Phrase\nKeep this file offline.\n\n${WORDS.map((w, i) => `${String(i + 1).padStart(2, " ")}  ${w}\n`).join("")}\n${PHRASE}\n`;

/** The recovery page: onboarding, restore tab. */
async function openRestore() {
  const app = await mountApp({ startup_state: () => ({ state: "onboarding" }) });
  buttonNamed(app.root, t("auth.tabRestore")).click();
  await flush();
  return app;
}

function textarea(root: HTMLElement, placeholder: string): HTMLTextAreaElement {
  return root.querySelector<HTMLTextAreaElement>(`textarea[placeholder="${placeholder}"]`)!;
}

/** Picks a file for the hidden input behind the import button, as the OS panel would. */
async function pick(root: HTMLElement, testId: string, text: string) {
  const input = root.querySelector<HTMLInputElement>(`[data-testid="${testId}"]`)!;
  expect(input.type).toBe("file");
  expect(input.accept).toContain(".txt");
  // jsdom has no DataTransfer; the input reads `files` only.
  const file = new File([text], "phrase.txt", { type: "text/plain" });
  Object.defineProperty(input, "files", { value: [file], configurable: true });
  input.dispatchEvent(new Event("change", { bubbles: true }));
  // FileReader finishes on its own timer, queued after this one would
  // be; `flush` only drains microtasks.
  await new Promise((resolve) => setTimeout(resolve, 20));
  await flush();
}

describe("import the recovery phrase from a file", () => {
  it("fills the restore textarea from the exported file and nothing else happens", async () => {
    const app = await openRestore();
    const box = textarea(app.root, "word1 word2 ... word24");
    expect(box.value).toBe("");
    await pick(app.root, "phrase-file-restore", EXPORTED);
    expect(box.value).toBe(PHRASE);
    expect(buttonNamed(app.root, t("auth.restoreBtn")).disabled).toBe(false);
    // Filling is all it does: the restore runs only when asked.
    expect(app.root.textContent).not.toContain(t("auth.importPhraseNo24"));
  });

  it("replaces words already typed and lets the same file be picked again", async () => {
    const app = await openRestore();
    const box = textarea(app.root, "word1 word2 ... word24");
    box.value = "some old words";
    box.dispatchEvent(new Event("input", { bubbles: true }));
    await flush();
    await pick(app.root, "phrase-file-restore", PHRASE);
    expect(box.value).toBe(PHRASE);
    await pick(app.root, "phrase-file-restore", PHRASE);
    expect(box.value).toBe(PHRASE);
  });

  it("says so when the file holds no 24-word phrase and leaves the field alone", async () => {
    const app = await openRestore();
    await pick(app.root, "phrase-file-restore", "shopping list\n");
    expect(textarea(app.root, "word1 word2 ... word24").value).toBe("");
    expect(buttonNamed(app.root, t("auth.restoreBtn")).disabled).toBe(true);
    expect(app.root.textContent).toContain(t("auth.importPhraseNo24"));
    // Recovered by the next good file.
    await pick(app.root, "phrase-file-restore", PHRASE);
    expect(app.root.textContent).not.toContain(t("auth.importPhraseNo24"));
  });

  it("is on the backup tab too, for the phrase that decrypts the file", async () => {
    const app = await openRestore();
    buttonNamed(app.root, t("auth.tabBackup")).click();
    await flush();
    await pick(app.root, "phrase-file-backup", EXPORTED);
    expect(textarea(app.root, t("auth.backupMnemonicPlaceholder")).value).toBe(PHRASE);
  });
});
