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
// 92 KB (secure auto-update V1, spec 2026-12-10 §10: the About row, the
// update strip and their copy raised it from 90 KB, which the file and
// original-picture cards set on 2026-12-10, docs/15 §8.3; the voice level
// meter in the recording bar set 88 KB on 2026-12-06; V1.3.1 chat UI
// polish set 84 KB; V1.3 inline media raised that from 76 KB; before that
// 72 KB after V1.2 and 50 KB after V1.1, spec M5.3 §11.8). Raised for
// LAN direct file transfer (spec 2026-12-12 §8 ruling: the line follows
// what was measured, no slimming to fit). Measured 95409 bytes right after
// the feature's UI landed; one kilobyte of headroom.
const BUDGET = 95 * 1024;
if (total >= BUDGET) { console.error(`FAIL: >= ${BUDGET / 1024}KB budget (LAN direct transfer)`); process.exit(1); }
