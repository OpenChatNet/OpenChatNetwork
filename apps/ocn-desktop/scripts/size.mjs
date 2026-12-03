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
// 76 KB (spec M5.3 §11.8: raised from 50 KB on 2026-12-01 after V1.1, and
// from 72 KB on 2026-12-03 after V1.2 added the group chat UI).
const BUDGET = 76 * 1024;
if (total >= BUDGET) { console.error(`FAIL: >= ${BUDGET / 1024}KB budget (spec M5.3 §11.8)`); process.exit(1); }
