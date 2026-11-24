import { afterEach, describe, expect, it } from "vitest";
import { shortHex, lifecycleErrorCopy, withGap, withoutGap } from "./mapping";
import { setLocalePref } from "./i18n";

afterEach(() => setLocalePref("auto"));

describe("shortHex", () => {
  it("renders first8…last8", () => {
    expect(shortHex("a".repeat(64))).toBe(`${"a".repeat(8)}...${"a".repeat(8)}`);
  });
});

describe("gap notice latch", () => {
  // `gap_detected` is reported once, by the sync pass that sees the gap —
  // often while the chat page is not mounted (the relay is unblocked on
  // the Relay page). The app latches it per group until resolve_gap
  // reports the gap gone.
  it("records a detected gap for its group without touching the others", () => {
    const gaps = withGap({ a: 9 }, "b", 717);
    expect(gaps).toEqual({ a: 9, b: 717 });
  });

  it("clears only the group whose gap was resolved", () => {
    expect(withoutGap({ a: 9, b: 717 }, "b")).toEqual({ a: 9 });
    expect(withoutGap({ a: 9 }, "b")).toEqual({ a: 9 });
  });
});

describe("lifecycleErrorCopy (I3)", () => {
  it("identity_mismatch gets dedicated recovery copy in the current locale", () => {
    setLocalePref("zh-CN");
    const zh = lifecycleErrorCopy("identity_mismatch", "raw message");
    expect(zh).toContain("不匹配");
    expect(zh).toContain("本地数据未被改动");

    setLocalePref("en");
    const en = lifecycleErrorCopy("identity_mismatch", "raw message");
    expect(en).toContain("does not match");
    expect(en).toContain("was not changed");
  });

  it("never shows the internal backup format name", () => {
    setLocalePref("zh-CN");
    const zh = lifecycleErrorCopy("identity_mismatch", "raw message");
    setLocalePref("en");
    const en = lifecycleErrorCopy("identity_mismatch", "raw message");
    expect(zh).not.toContain("OCNBK001");
    expect(en).not.toContain("OCNBK001");
  });

  it("an invalid recovery phrase gets actionable copy in both locales", () => {
    setLocalePref("zh-CN");
    expect(lifecycleErrorCopy("bad_mnemonic", "the recovery phrase is not valid")).toContain("24");
    setLocalePref("en");
    expect(lifecycleErrorCopy("bad_mnemonic", "the recovery phrase is not valid")).toContain("24");
  });

  it("a failed backup import gets actionable copy in both locales, not the generic line", () => {
    setLocalePref("zh-CN");
    const zh = lifecycleErrorCopy("backup_import_failed", "store: invalid header");
    expect(zh).toContain("备份");
    expect(zh).toContain("24");
    setLocalePref("en");
    const en = lifecycleErrorCopy("backup_import_failed", "store: invalid header");
    expect(en).toContain("backup");
    expect(en).toContain("24");
    expect(zh).not.toContain("invalid header");
    expect(en).not.toContain("invalid header");
    expect(en).not.toBe(lifecycleErrorCopy("some_internal_code", "x"));
  });

  it("unknown codes get friendly generic copy, never the raw message", () => {
    setLocalePref("en");
    const copy = lifecycleErrorCopy("some_internal_code", "store: invalid identifier");
    expect(copy).not.toContain("invalid identifier");
    expect(copy.length).toBeGreaterThan(0);
    expect(lifecycleErrorCopy("", "")).toBe(copy);
  });
});
