import { afterEach, describe, expect, it } from "vitest";
import { setLocalePref } from "./i18n";
import { dividerLabel, startsTimeGroup, TIME_DIVIDER_GAP_MS } from "./timeDivider";

afterEach(() => setLocalePref("auto"));

const at = (year: number, month: number, day: number, hours: number, minutes: number) =>
  new Date(year, month, day, hours, minutes).getTime();

describe("startsTimeGroup", () => {
  it("opens a group before the first message and at a gap of five minutes or more", () => {
    expect(TIME_DIVIDER_GAP_MS).toBe(5 * 60 * 1000);
    expect(startsTimeGroup(1_000, null)).toBe(true);
    expect(startsTimeGroup(1_000 + 5 * 60 * 1000, 1_000)).toBe(true);
    expect(startsTimeGroup(1_000 + 5 * 60 * 1000 - 1, 1_000)).toBe(false);
  });

  it("never opens a group for a message without a timestamp", () => {
    expect(startsTimeGroup(0, null)).toBe(false);
    expect(startsTimeGroup(0, 1_000)).toBe(false);
  });
});

describe("dividerLabel", () => {
  const now = at(2026, 10, 26, 15, 0);

  it("zh-CN: clock only today, a yesterday label before the clock yesterday, a date before it earlier", () => {
    setLocalePref("zh-CN");
    expect(dividerLabel(at(2026, 10, 26, 14, 22), now)).toBe("14:22");
    expect(dividerLabel(at(2026, 10, 25, 9, 5), now)).toBe("昨天 09:05");
    expect(dividerLabel(at(2026, 10, 20, 14, 22), now)).toBe("11月20日 14:22");
  });

  it("en: the same three shapes in English", () => {
    setLocalePref("en");
    expect(dividerLabel(at(2026, 10, 26, 14, 22), now)).toBe("14:22");
    expect(dividerLabel(at(2026, 10, 25, 9, 5), now)).toBe("Yesterday 09:05");
    expect(dividerLabel(at(2026, 10, 20, 14, 22), now)).toBe("Nov 20, 14:22");
  });

  it("tells the days apart across a year boundary", () => {
    setLocalePref("zh-CN");
    expect(dividerLabel(at(2026, 11, 31, 23, 59), at(2027, 0, 1, 0, 1))).toBe("昨天 23:59");
    expect(dividerLabel(at(2027, 0, 1, 0, 1), at(2027, 0, 1, 0, 1))).toBe("00:01");
  });
});
