/**
 * Reading a recovery phrase from a text file (the recovery page's
 * "import from file"). Two shapes are accepted: the file the app exports
 * (`mnemonic_file::render`: a bilingual header, 24 numbered lines, then
 * the plain phrase) and any plain text holding exactly 24 words. The
 * result only fills the textarea — the words themselves are checked by
 * the backend like typed ones.
 */

/** The longest file worth reading; a phrase file is under 2 KB. */
const MAX_BYTES = 64 * 1024;

export type PhraseFileResult = { ok: true; phrase: string } | { ok: false; reason: "not_24_words" };

/** ` 1  abandon` → [1, "abandon"]; anything else → null. */
function numberedLine(line: string): [number, string] | null {
  const m = /^\s*(\d{1,2})\s+(\S+)\s*$/.exec(line);
  return m ? [Number(m[1]), m[2]] : null;
}

export function phraseFromFileText(text: string): PhraseFileResult {
  // A UTF-8 BOM left by some editors.
  const body = text.replace(/^﻿/, "");
  const lines = body.split(/\r?\n/);

  // Numbered lines: the exported layout. They must run 1..24 with no gap
  // or repeat; the order on disk does not matter.
  const numbered = new Map<number, string>();
  for (const line of lines) {
    const parsed = numberedLine(line);
    if (parsed && !numbered.has(parsed[0])) numbered.set(parsed[0], parsed[1]);
  }
  if (numbered.size === 24) {
    const words: string[] = [];
    for (let i = 1; i <= 24; i++) {
      const w = numbered.get(i);
      if (!w) break;
      words.push(w);
    }
    if (words.length === 24) return { ok: true, phrase: words.join(" ") };
  }

  // The first line that is exactly 24 words.
  for (const line of lines) {
    const words = line.trim().split(/\s+/).filter(Boolean);
    if (words.length === 24) return { ok: true, phrase: words.join(" ") };
  }

  // The whole text, when it is 24 words spread over several lines.
  const words = body.trim().split(/\s+/).filter(Boolean);
  if (words.length === 24) return { ok: true, phrase: words.join(" ") };

  return { ok: false, reason: "not_24_words" };
}

/** Read the file as UTF-8 text and parse it; a file that cannot be read
 * counts as one without a phrase. */
export function readPhraseFile(file: Blob): Promise<PhraseFileResult> {
  if (file.size > MAX_BYTES) return Promise.resolve({ ok: false, reason: "not_24_words" });
  return new Promise((resolve) => {
    const reader = new FileReader();
    reader.onabort = () => resolve({ ok: false, reason: "not_24_words" });
    reader.onerror = () => resolve({ ok: false, reason: "not_24_words" });
    reader.onload = () => resolve(phraseFromFileText(String(reader.result ?? "")));
    reader.readAsText(file, "utf-8");
  });
}
