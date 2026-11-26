import { afterEach, describe, expect, it } from "vitest";
import { dictionaryKeys, setLocalePref, t } from "./i18n";

afterEach(() => setLocalePref("auto"));

describe("i18n dictionaries", () => {
  it("zh-CN and en define exactly the same keys", () => {
    const zh = dictionaryKeys("zh-CN").sort();
    const en = dictionaryKeys("en").sort();
    expect(zh).toEqual(en);
  });

  it("no entry leaks an internal backup format name", () => {
    for (const locale of ["zh-CN", "en"] as const) {
      for (const key of dictionaryKeys(locale)) {
        expect(t(key), `${locale}:${key}`).not.toContain("OCNBK001");
      }
    }
  });

  it("the restore page warns that an old backup may not bring later messages back", () => {
    setLocalePref("zh-CN");
    const zh = t("auth.importOldHint");
    expect(zh).toContain("备份");
    expect(zh).toContain("无法取回");
  });

  it("the backup-age note speaks the user's language, not the protocol's", () => {
    setLocalePref("zh-CN");
    expect(t("me.scope.ageNote")).not.toMatch(/票据|ticket/);
    setLocalePref("en");
    expect(t("me.scope.ageNote")).not.toMatch(/ticket/i);
    expect(t("me.scope.ageNote")).toContain("90");
  });

  it("t() switches text with the locale", () => {
    setLocalePref("zh-CN");
    const zh = t("auth.error.identityMismatch");
    setLocalePref("en");
    const en = t("auth.error.identityMismatch");
    expect(zh).not.toBe(en);
    expect(en).not.toBe("auth.error.identityMismatch");
  });
});
