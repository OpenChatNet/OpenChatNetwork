import { beforeEach, describe, expect, it } from "vitest";
import { NO_USAGE, clearBody, deleteBody, storageSummary, totalUsage, usageOf } from "./history";
import { setLocalePref, t } from "./i18n";

beforeEach(() => setLocalePref("zh-CN"));

describe("history confirm lines", () => {
  it("quotes name, count and size for one conversation", () => {
    const usage = { messages: 204, bytes: 4_200_000 };
    const clear = clearBody({ name: "张三" }, usage);
    expect(clear).toContain("「张三」");
    expect(clear).toContain("204 条");
    expect(clear).toContain("4 MB");
    expect(deleteBody({ name: "张三" }, usage)).toBe(
      t("history.delete.body", { name: "张三", count: 204, size: "4 MB" }),
    );
  });

  it("omits the count half when there is nothing to delete", () => {
    expect(deleteBody({ name: "张三" }, NO_USAGE)).toBe(t("history.delete.bodyEmpty", { name: "张三" }));
    expect(deleteBody({ conversations: 2 }, NO_USAGE)).toBe(t("history.deleteBatch.bodyEmpty", { conversations: 2 }));
  });

  it("uses the plural lines for a selection", () => {
    const usage = { messages: 1516, bytes: 12_700_000 };
    const clear = clearBody({ conversations: 2 }, usage);
    expect(clear).toContain("2 个会话");
    expect(clear).toContain("1516 条");
    expect(deleteBody({ conversations: 2 }, usage)).toContain("12.1 MB");
  });

  it("adds a selection up and reads one conversation out of the shell's answer", () => {
    expect(totalUsage([{ messages: 2, bytes: 200 }, { messages: 3, bytes: 50 }, NO_USAGE])).toEqual({
      messages: 5,
      bytes: 250,
    });
    const storage = {
      entries: [{ groupId: "ab", messages: 7, bytes: 700 }],
      chatBytes: 700,
      dbBytes: 38_100_000,
    };
    expect(usageOf(storage, "ab")).toEqual({ messages: 7, bytes: 700 });
    expect(usageOf(storage, "zz")).toBe(NO_USAGE);
    expect(usageOf(null, "ab")).toBe(NO_USAGE);
  });

  it("shows the database half only when the shell has a size", () => {
    const storage = { entries: [], chatBytes: 13_000_000, dbBytes: 38_100_000 };
    expect(storageSummary(storage)).toBe("聊天记录占用 12.4 MB · 数据库 36.3 MB");
    expect(storageSummary({ ...storage, dbBytes: null })).toBe("聊天记录占用 12.4 MB");
  });
});

describe("group delete line", () => {
  it("says deleting a group row is local only: nobody leaves the group", () => {
    const withHistory = deleteBody({ name: "周末", group: true }, { messages: 12, bytes: 2_000 });
    expect(withHistory).toContain("不会退出群聊");
    expect(withHistory).toContain("12 条");
    expect(deleteBody({ name: "周末", group: true }, NO_USAGE)).toContain("不会退出群聊");
    expect(deleteBody({ name: "张三" }, NO_USAGE)).not.toContain("群聊");
  });
});
