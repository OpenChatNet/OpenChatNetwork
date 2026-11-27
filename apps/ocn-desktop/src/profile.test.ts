import { afterEach, describe, expect, it } from "vitest";
import { NICKNAME_MAX, nickname, selfName, selfProfile, setSelfProfile } from "./profile";
import { t } from "./i18n";

afterEach(() => setSelfProfile(null));

describe("own profile mirror", () => {
  it("shows the default name until the shell reports a nickname", () => {
    expect(selfProfile()).toBeNull();
    expect(nickname()).toBeNull();
    expect(selfName()).toBe(t("me.defaultNickname"));
  });

  it("mirrors what the shell answered, stamp included", () => {
    setSelfProfile({ nickname: "Alice", updatedAtMs: 7 });
    expect(nickname()).toBe("Alice");
    expect(selfName()).toBe("Alice");
    expect(selfProfile()?.updatedAtMs).toBe(7);
    expect(NICKNAME_MAX).toBe(24);
  });

  it("is emptied on lock: no name, no stamp", () => {
    setSelfProfile({ nickname: "Alice", updatedAtMs: 7 });
    setSelfProfile(null);
    expect(nickname()).toBeNull();
    expect(selfName()).toBe(t("me.defaultNickname"));
    expect(selfProfile()).toBeNull();
  });
});
