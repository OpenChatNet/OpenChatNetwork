import { defineConfig } from "vitest/config";
import solid from "vite-plugin-solid";
export default defineConfig({
  plugins: [solid()],
  // Pure-function tests only (spec R4 strategy A): node environment,
  // no jsdom dependency.
  test: { environment: "node" },
  build: { target: "es2022", cssCodeSplit: false, assetsInlineLimit: 100000000 },
});
