import { defineConfig } from "vitest/config";
import solid from "vite-plugin-solid";
export default defineConfig({
  plugins: [solid()],
  // Pure-function tests only (spec R4 strategy A): node environment by
  // default. One deliberate exception opts in per file with
  // `// @vitest-environment jsdom`: rendering outcomes (the gap bar) that no
  // pure-function test can see (acceptance ④, 2026-11-24).
  test: { environment: "node" },
  build: { target: "es2022", cssCodeSplit: false, assetsInlineLimit: 100000000 },
});
