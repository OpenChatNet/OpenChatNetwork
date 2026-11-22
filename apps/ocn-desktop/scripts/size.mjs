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
if (total >= 50 * 1024) { console.error("FAIL: >= 50KB budget (spec M5.3 R2)"); process.exit(1); }
