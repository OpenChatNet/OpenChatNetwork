import { afterEach, describe, expect, it, vi } from "vitest";
import { NICKNAME_MAX, nickname, selfName, setNickname } from "./profile";
import { memoryStorage } from "./testStorage";
import { t } from "./i18n";

afterEach(() => vi.unstubAllGlobals());

describe("local nickname", () => {
  it("shows the default name until the user picks one", () => {
    vi.stubGlobal("localStorage", memoryStorage());
    expect(setNickname("")).toBe(true);
    expect(nickname()).toBeNull();
    expect(selfName()).toBe(t("me.defaultNickname"));
  });

  it("keeps a trimmed nickname of at most 24 characters", () => {
    vi.stubGlobal("localStorage", memoryStorage());
    expect(NICKNAME_MAX).toBe(24);
    expect(setNickname("  Alice the slightly too long name  ")).toBe(true);
    expect(nickname()).toBe("Alice the slightly too l");
    expect(selfName()).toBe("Alice the slightly too l");
    expect(localStorage.getItem("ocn.nickname")).toBe("Alice the slightly too l");
  });

  it("still knows a nickname an earlier session stored", async () => {
    const storage = memoryStorage();
    storage.setItem("ocn.nickname", "Alice");
    vi.stubGlobal("localStorage", storage);
    vi.resetModules();
    const fresh = await import("./profile");
    expect(fresh.selfName()).toBe("Alice");
  });

  it("reports a refused write and keeps the name it had", () => {
    const storage = memoryStorage();
    vi.stubGlobal("localStorage", storage);
    setNickname("Alice");
    vi.spyOn(storage, "setItem").mockImplementation(() => {
      throw new Error("QuotaExceededError");
    });
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect(setNickname("Bob")).toBe(false);
    expect(selfName()).toBe("Alice");
    expect(warn).toHaveBeenCalled();
    setNickname("");
  });
});
