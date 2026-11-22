import { describe, expect, it } from "vitest";
import { stateLabel, shortHex, ttlText, resendCopy } from "./mapping";

describe("stateLabel", () => {
  it("maps R0-R4 to prototype copy", () => {
    expect(stateLabel(0)).toBe("发送中");
    expect(stateLabel(1)).toBe("已缓存");
    expect(stateLabel(2)).toBe("已复制");
    expect(stateLabel(4)).toBe("已收妥");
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
