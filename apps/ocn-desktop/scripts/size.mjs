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
// 86 KB (V1.3.1 chat UI polish, 2026-12-05: raised from 84 KB, which V1.3
// inline media set from 76 KB; before that 72 KB after V1.2 and 50 KB after
// V1.1, spec M5.3 §11.8). 84 KB stays the target to get back under.
const BUDGET = 86 * 1024;
if (total >= BUDGET) { console.error(`FAIL: >= ${BUDGET / 1024}KB budget (V1.3.1 chat UI polish)`); process.exit(1); }
