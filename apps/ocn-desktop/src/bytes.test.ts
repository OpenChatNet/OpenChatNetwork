import { describe, expect, it } from "vitest";
import { formatBytes } from "./bytes";

describe("formatBytes", () => {
  it("counts every step of the ladder and drops a trailing .0", () => {
    expect(formatBytes(0)).toBe("0 B");
    expect(formatBytes(1)).toBe("1 B");
    expect(formatBytes(1023)).toBe("1023 B");
    expect(formatBytes(1024)).toBe("1 KB");
    // one under a unit boundary rounds up to the next unit
    expect(formatBytes(1024 ** 2 - 1)).toBe("1 MB");
    expect(formatBytes(4200)).toBe("4.1 KB");
    expect(formatBytes(4_200_000)).toBe("4 MB");
    expect(formatBytes(12_600_000)).toBe("12 MB");
    expect(formatBytes(13_010_000)).toBe("12.4 MB");
    expect(formatBytes(38_100_000)).toBe("36.3 MB");
    expect(formatBytes(1024 ** 3)).toBe("1 GB");
    expect(formatBytes(1024 ** 4 * 3)).toBe("3 TB");
    // the ladder stops at TB
    expect(formatBytes(1024 ** 5)).toBe("1024 TB");
  });
});
