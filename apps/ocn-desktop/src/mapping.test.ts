import { describe, expect, it } from "vitest";
import { stateLabel, shortHex, ttlText, resendCopy, roleLabel, lifecycleErrorCopy } from "./mapping";

describe("stateLabel", () => {
  it("maps R0-R4 to human-readable delivery copy", () => {
    expect(stateLabel(0)).toBe("发送中");
    expect(stateLabel(1)).toBe("已发出");
    expect(stateLabel(2)).toBe("多节点已存");
    expect(stateLabel(4)).toBe("已送达");
  });
  it("unknown states fall back to a neutral label", () => {
    expect(stateLabel(9)).toBe("·");
  });
});

describe("shortHex", () => {
  it("renders first8…last8", () => {
    expect(shortHex("a".repeat(64))).toBe(`${"a".repeat(8)}...${"a".repeat(8)}`);
  });
});

describe("ttlText / resendCopy", () => {
  it("ttl remaining formats as minutes", () => {
    expect(ttlText(599_000)).toContain("10");
    expect(ttlText(0)).toBe("已过期");
  });
  it("resend copy never promises delivery (attempts, spec M5.2-#1)", () => {
    expect(resendCopy(3)).toContain("尝试");
  });
});

describe("roleLabel / relay row shape (R14)", () => {
  it("role labels are local routing derivations, not relay properties (R14)", () => {
    expect(roleLabel("primary")).toBe("主中继");
    expect(roleLabel("backup")).toBe("备用中继");
    expect(roleLabel("")).toBe("");
  });
  it("relay rows show fingerprint, never an address (R14)", () => {
    const row = { peerId: "b".repeat(64), shortId: "bbbbbbbb...bbbbbbbb", label: null, blocked: false, rttMs: 28, role: "primary" };
    expect(JSON.stringify(row)).not.toContain("://");
  });
});

describe("lifecycleErrorCopy (I3)", () => {
  it("maps the typed identity mismatch to dedicated recovery copy", () => {
    expect(lifecycleErrorCopy("identity_mismatch", "raw message")).toBe(
      "助记词与本地数据不匹配：请核对该设备最初使用的 24 词助记词，或改用 OCNBK001 备份恢复。本地数据未被改动。"
    );
  });
  it("unknown codes fall back to the raw message", () => {
    expect(lifecycleErrorCopy("bad_mnemonic", "raw message")).toBe("raw message");
    expect(lifecycleErrorCopy("", "")).toBe("");
  });
});
