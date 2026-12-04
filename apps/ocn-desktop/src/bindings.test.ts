import { afterEach, describe, expect, it, vi } from "vitest";
import { cmd, isLockedError, onLockedError } from "./bindings";

type Invoke = (name: string, args?: Record<string, unknown>) => Promise<unknown>;

/** Stand-in for the injected Tauri global: only `core.invoke` is observed. */
function shell(invoke: Invoke) {
  vi.stubGlobal("window", { __TAURI__: { core: { invoke } } });
}

afterEach(() => vi.unstubAllGlobals());

describe("pickBackupFile", () => {
  it("asks the native dialog for one backup file and returns its path", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return "/Users/me/Documents/ocn-backup.ocnbk";
    });

    await expect(cmd.pickBackupFile("OCN backup")).resolves.toBe(
      "/Users/me/Documents/ocn-backup.ocnbk",
    );
    expect(calls).toEqual([
      [
        "plugin:dialog|open",
        {
          options: {
            multiple: false,
            directory: false,
            filters: [{ name: "OCN backup", extensions: ["ocnbk"] }],
          },
        },
      ],
    ]);
  });

  it("returns null when the dialog is cancelled", async () => {
    shell(async () => null);

    await expect(cmd.pickBackupFile("OCN backup")).resolves.toBeNull();
  });
});

describe("exportBackup", () => {
  it("passes the scope and hands back the size and the file actually written", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return { bytes: 1234, path: "/Users/me/Documents/ocn-backup-1.ocnbk" };
    });

    await expect(
      cmd.exportBackup("/Users/me/Documents/ocn-backup.ocnbk", false),
    ).resolves.toEqual({ bytes: 1234, path: "/Users/me/Documents/ocn-backup-1.ocnbk" });
    expect(calls).toEqual([
      [
        "export_backup",
        { outPath: "/Users/me/Documents/ocn-backup.ocnbk", includeHistory: false },
      ],
    ]);
  });
});

describe("lock wiring", () => {
  it("a command rejected with `locked` reaches the hook and still rejects", async () => {
    const hits: string[] = [];
    onLockedError(() => hits.push("locked"));
    try {
      shell(async () => {
        throw { code: "locked", message: "the app is locked" };
      });
      await expect(cmd.conversations()).rejects.toMatchObject({ code: "locked" });
      expect(hits).toEqual(["locked"]);
      expect(isLockedError({ code: "locked" })).toBe(true);
      expect(isLockedError({ code: "service_down" })).toBe(false);
    } finally {
      onLockedError(null);
    }
  });

  it("a throwing locked hook cannot swallow the original rejection", async () => {
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    const hits: string[] = [];
    onLockedError(() => {
      hits.push("locked");
      throw new Error("handler blew up");
    });
    try {
      shell(async () => {
        throw { code: "locked", message: "the app is locked" };
      });
      await expect(cmd.conversations()).rejects.toMatchObject({ code: "locked" });
      expect(hits).toEqual(["locked"]);
      expect(errorSpy).not.toHaveBeenCalled();
      expect(warnSpy).not.toHaveBeenCalled();
    } finally {
      onLockedError(null);
      errorSpy.mockRestore();
      warnSpy.mockRestore();
    }
  });

  it("pickPhraseFile opens a save dialog with the default file name", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return "/Users/me/Documents/ocn-recovery-phrase.txt";
    });
    await expect(cmd.pickPhraseFile()).resolves.toBe(
      "/Users/me/Documents/ocn-recovery-phrase.txt",
    );
    expect(calls).toEqual([
      ["plugin:dialog|save", { options: { defaultPath: "ocn-recovery-phrase.txt" } }],
    ]);
  });

  it("confirm_backup sends positions, words, and the prompt text in camelCase", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
    });
    await cmd.confirmBackup(4, 17, "Zephyr", " quixotic ", "confirm it is you");
    expect(calls).toEqual([
      [
        "confirm_backup",
        {
          posA: 4,
          posB: 17,
          wordA: "Zephyr",
          wordB: " quixotic ",
          reason: "confirm it is you",
        },
      ],
    ]);
  });

  it("the auth commands carry the prompt text under `reason`", async () => {
    const names: string[] = [];
    let last: unknown;
    shell(async (name, args) => {
      names.push(name);
      last = args;
    });
    await cmd.unlock("r");
    await cmd.revealMnemonic("r");
    await cmd.exportMnemonic("/tmp/p.txt", "r");
    await cmd.setIdleLock(5, "r");
    expect(names).toEqual(["unlock", "reveal_mnemonic", "export_mnemonic", "set_idle_lock"]);
    expect(last).toEqual({ minutes: 5, reason: "r" });
  });
});

describe("sessionFingerprint", () => {
  it("asks for the fingerprint of one conversation and hands back the hex", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return "11".repeat(32);
    });

    await expect(cmd.sessionFingerprint("ab".repeat(32))).resolves.toBe("11".repeat(32));
    expect(calls).toEqual([["session_fingerprint", { groupId: "ab".repeat(32) }]]);
  });
});

describe("pickBackupLocation", () => {
  it("offers the native save panel the bare file name and returns the path", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return "/Volumes/USB/keep.ocnbk";
    });

    await expect(cmd.pickBackupLocation("ocn-backup-2026-11-27-2035.ocnbk")).resolves.toBe(
      "/Volumes/USB/keep.ocnbk",
    );
    expect(calls).toEqual([
      ["plugin:dialog|save", { options: { defaultPath: "ocn-backup-2026-11-27-2035.ocnbk" } }],
    ]);
  });

  it("returns null when the panel is cancelled", async () => {
    shell(async () => null);
    await expect(cmd.pickBackupLocation("a.ocnbk")).resolves.toBeNull();
  });
});

describe("history commands", () => {
  it("send hex ids as camelCase arrays and hand back what went", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return { conversations: 2, messages: 25, bytes: 2_500_000 };
    });

    await expect(cmd.clearHistory(["ab", "cd"])).resolves.toEqual({
      conversations: 2,
      messages: 25,
      bytes: 2_500_000,
    });
    await cmd.deleteConversations(["ab"]);
    await cmd.showConversation("ab");
    await cmd.deleteContact("ab");
    expect(calls).toEqual([
      ["clear_history", { groupIds: ["ab", "cd"] }],
      ["delete_conversations", { groupIds: ["ab"] }],
      ["show_conversation", { groupId: "ab" }],
      ["delete_contact", { groupId: "ab" }],
    ]);
  });

  it("chat_storage hands back the entries and both sizes untouched", async () => {
    const answer = {
      entries: [{ groupId: "ab", messages: 1, bytes: 2 }],
      chatBytes: 2,
      dbBytes: null,
    };
    shell(async () => answer);
    await expect(cmd.chatStorage()).resolves.toEqual(answer);
  });
});

describe("bootstrap list commands", () => {
  it("reads the view, saves the text and resets through their own commands", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      if (name === "bootstrap_save") return { invalidLines: [3] };
      if (name === "bootstrap_view") return { source: "file", text: "/ip4/1.2.3.4/udp/4001/quic-v1" };
      return null;
    });

    await expect(cmd.bootstrapView()).resolves.toEqual({ source: "file", text: "/ip4/1.2.3.4/udp/4001/quic-v1" });
    await expect(cmd.bootstrapSave("# c\n/ip4/1.2.3.4/udp/4001/quic-v1\nbad\n")).resolves.toEqual({ invalidLines: [3] });
    await expect(cmd.bootstrapReset()).resolves.toBeNull();
    expect(calls).toEqual([
      ["bootstrap_view", undefined],
      ["bootstrap_save", { text: "# c\n/ip4/1.2.3.4/udp/4001/quic-v1\nbad\n" }],
      ["bootstrap_reset", undefined],
    ]);
  });
});

describe("gap state command", () => {
  it("reads the gapped conversations through its own command, no arguments", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      if (name === "gap_state") return { gaps: [{ groupId: "ab".repeat(32), throughSequence: 833 }] };
      return null;
    });

    await expect(cmd.gapState()).resolves.toEqual({ gaps: [{ groupId: "ab".repeat(32), throughSequence: 833 }] });
    expect(calls).toEqual([["gap_state", undefined]]);
  });
});

describe("addContact", () => {
  it("passes the card and the greeting, null when none was typed", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return { kind: "requested", userId: "ab".repeat(32) };
    });

    await cmd.addContact("abcd", "hi, it's me");
    await cmd.addContact("abcd");
    expect(calls).toEqual([
      ["add_contact", { cardHex: "abcd", greeting: "hi, it's me" }],
      ["add_contact", { cardHex: "abcd", greeting: null }],
    ]);
  });
});

describe("group commands", () => {
  it("send hex ids as camelCase and hand back what the shell answers", async () => {
    const calls: [string, unknown][] = [];
    const member = { userId: "ab".repeat(32), devicePk: "12".repeat(32), leafIndex: 0, name: "Ada", avatarUpdatedAtMs: null, isSelf: true };
    shell(async (name, args) => {
      calls.push([name, args]);
      if (name === "create_group") return "ef".repeat(32);
      if (name === "group_members") return [member];
      return null;
    });
    const g = "ab".repeat(32);
    const u = "cd".repeat(32);

    await expect(cmd.createGroup("Plans", [u])).resolves.toBe("ef".repeat(32));
    await cmd.inviteToGroup(g, u);
    await cmd.requestGroupJoin(g);
    await cmd.cancelGroupJoin(g);
    await expect(cmd.groupMembers(g)).resolves.toEqual([member]);
    await cmd.kickMember(g, u);
    await cmd.leaveGroup(g);
    await cmd.dissolveGroup(g);
    await cmd.renameGroup(g, "Trip");
    await expect(cmd.userPicture(u)).resolves.toBeNull();
    expect(calls).toEqual([
      ["create_group", { name: "Plans", memberUserIds: [u] }],
      ["invite_to_group", { groupId: g, memberUserId: u }],
      ["request_group_join", { targetGroupId: g }],
      ["cancel_group_join", { targetGroupId: g }],
      ["group_members", { groupId: g }],
      ["kick_member", { groupId: g, memberUserId: u }],
      ["leave_group", { groupId: g }],
      ["dissolve_group", { groupId: g }],
      ["rename_group", { groupId: g, name: "Trip" }],
      ["user_picture", { userId: u }],
    ]);
  });
});

describe("LAN discovery switch", () => {
  it("sends the switch as one boolean under `enabled`", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
    });
    await cmd.setLanDiscovery(true);
    expect(calls).toEqual([["set_lan_discovery", { enabled: true }]]);
  });
});
