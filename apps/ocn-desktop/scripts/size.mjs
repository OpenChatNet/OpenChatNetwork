import { gzipSync } from "node:zlib";
import { readFileSync, readdirSync, statSync } from "node:fs";
import { join } from "node:path";
const dist = "dist";
let total = 0;
for (const f of readdirSync(dist, { recursive: true })) {
  const p = join(dist, f);
  if (!statSync(p).isFile()) continue;
  total += gzipSync(readFileSync(p)).length;
}
console.log(`dist gzip total: ${total} bytes`);
// 90 KB (file and original-picture cards, docs/15 §8.3: the cards raised it
// from 88 KB, which the voice level meter in the recording bar set on
// 2026-12-06; V1.3.1 chat UI polish set 84 KB; V1.3 inline media raised that
// from 76 KB; before that 72 KB after V1.2 and 50 KB after V1.1, spec M5.3
// §11.8).
const BUDGET = 90 * 1024;
if (total >= BUDGET) { console.error(`FAIL: >= ${BUDGET / 1024}KB budget (file cards)`); process.exit(1); }
