// @vitest-environment jsdom
import { describe, expect, it } from "vitest";
import { phraseFromFileText, readPhraseFile } from "./phraseFile";

// The first 24 words of the BIP-39 English list.
const WORDS =
  "abandon ability able about above absent absorb abstract absurd abuse access accident accuse acid acoustic acrylic across act action active actor actual address adjust".split(
    " ",
  );
const PHRASE = WORDS.join(" ");

/** The layout `mnemonic_file::render` writes (src-tauri/src/mnemonic_file.rs):
 * three header lines, a blank, 24 numbered lines, a blank, the plain
 * phrase. The real header is bilingual; the text itself does not matter. */
function exportedFile(): string {
  const header = "OCN Recovery Phrase\nKeep this file offline.\nAnyone with it can restore the identity.\n";
  const numbered = WORDS.map((w, i) => `${String(i + 1).padStart(2, " ")}  ${w}\n`).join("");
  return `${header}\n${numbered}\n${PHRASE}\n`;
}

describe("phraseFromFileText", () => {
  it("reads the file the app exports: numbered lines, in number order", () => {
    expect(phraseFromFileText(exportedFile())).toEqual({ ok: true, phrase: PHRASE });
    // Even when the plain line at the end is gone.
    const lines = exportedFile().trimEnd().split("\n");
    lines.pop();
    expect(phraseFromFileText(`${lines.join("\n")}\n`)).toEqual({ ok: true, phrase: PHRASE });
    // Numbered lines shuffled on disk are put back in number order.
    // Layout: 3 header lines, a blank, then " 1  abandon", " 2  ability", ...
    const shuffled = exportedFile().trimEnd().split("\n");
    [shuffled[4], shuffled[5]] = [shuffled[5], shuffled[4]];
    expect(shuffled[4]).toMatch(/^\s*2\s/);
    expect(phraseFromFileText(`${shuffled.join("\n")}\n`)).toEqual({ ok: true, phrase: PHRASE });
  });

  it("reads a plain 24-word line, alone or among other text", () => {
    expect(phraseFromFileText(`${PHRASE}\n`)).toEqual({ ok: true, phrase: PHRASE });
    expect(phraseFromFileText(`my words:\n  ${PHRASE}  \nkeep safe\n`)).toEqual({ ok: true, phrase: PHRASE });
    // Split across lines: the whole text is 24 words.
    const split = `${WORDS.slice(0, 12).join(" ")}\n${WORDS.slice(12).join(" ")}`;
    expect(phraseFromFileText(split)).toEqual({ ok: true, phrase: PHRASE });
    // Windows line endings and a BOM.
    expect(phraseFromFileText(`﻿${PHRASE}\r\n`)).toEqual({ ok: true, phrase: PHRASE });
  });

  it("refuses anything without exactly 24 words, naming no word", () => {
    expect(phraseFromFileText("")).toEqual({ ok: false, reason: "not_24_words" });
    expect(phraseFromFileText(WORDS.slice(0, 23).join(" "))).toEqual({ ok: false, reason: "not_24_words" });
    expect(phraseFromFileText(`${PHRASE} extra`)).toEqual({ ok: false, reason: "not_24_words" });
    // A numbered list that stops at 23, with no plain phrase line to fall back on:
    // 3 header lines, a blank, 23 numbered lines, a blank.
    const short = exportedFile().trimEnd().split("\n").slice(0, -1).filter((l) => !/^\s*24\s/.test(l));
    expect(short).toHaveLength(28);
    expect(phraseFromFileText(`${short.join("\n")}\n`)).toEqual({ ok: false, reason: "not_24_words" });
  });
});

describe("readPhraseFile", () => {
  it("reads a text file as UTF-8 and parses it", async () => {
    const file = new File([exportedFile()], "ocn-recovery-phrase.txt", { type: "text/plain" });
    await expect(readPhraseFile(file)).resolves.toEqual({ ok: true, phrase: PHRASE });
    await expect(readPhraseFile(new File(["nothing here"], "notes.txt"))).resolves.toEqual({
      ok: false,
      reason: "not_24_words",
    });
  });

  it("turns a read failure into the same refusal", async () => {
    const file = new File([exportedFile()], "big.bin");
    Object.defineProperty(file, "size", { value: 10 * 1024 * 1024 + 1 });
    await expect(readPhraseFile(file)).resolves.toEqual({ ok: false, reason: "not_24_words" });
  });
});
