import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ADD_CONTACT_NOTICE_CODES,
  addContactErrorCopy,
  addContactOutcomeCopy,
  deleteContactErrorCopy,
  exportErrorCopy,
  formatCardExpiry,
  formatInviteRemaining,
  formatRequestTime,
  GROUP_INVITE_STATUS,
  groupErrorCopy,
  inviteErrorCopy,
  inviteExpired,
  lanErrorCopy,
  lifecycleErrorCopy,
  REMOVED,
  removeInviteErrorCopy,
  retryErrorCopy,
  shortHex,
  suggestedBackupPath,
  SYSTEM_EVENT,
  withGap,
  withoutGap,
} from "./mapping";
import type { ConversationDto } from "./bindings";
import { setLocalePref, t } from "./i18n";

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

describe("inviteExpired", () => {
  const invite = (over: Partial<ConversationDto>): ConversationDto => ({
    groupId: "ab".repeat(32),
    kind: "dm",
    displayName: "Peer",
    pendingPeer: true,
    lastMessagePreview: null,
    lastMessageKind: null,
    lastMessageInbound: null,
    lastMessageAtMs: null,
    inviteExpiresAtMs: 1_000,
    remark: null,
    peerUserId: null,
    profileUpdatedAtMs: null,
    localAvatarUpdatedAtMs: null,
    ticketExpired: false,
  hidden: false,
  memberCount: 0,
  isOwner: false,
  removed: 0,
  lastMessageSenderName: null,
  lastMessageSystemEvent: null,
    ...over,
  });

  it("a pending invite is expired from its expiry instant on", () => {
    expect(inviteExpired(invite({}), 999)).toBe(false);
    expect(inviteExpired(invite({}), 1_000)).toBe(true);
    expect(inviteExpired(invite({}), 5_000)).toBe(true);
  });

  it("an established conversation is never expired", () => {
    expect(inviteExpired(invite({ pendingPeer: false }), 5_000)).toBe(false);
  });

  it("a conversation without an expiry is never expired", () => {
    expect(inviteExpired(invite({ inviteExpiresAtMs: null }), 5_000)).toBe(false);
  });
});

describe("retryErrorCopy", () => {
  it("no relay gets its own line, anything else the retry line; the raw message never shows", () => {
    setLocalePref("en");
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect(retryErrorCopy("no_relays", "raw detail")).toContain("No relay is connected");
    const failed = retryErrorCopy("mls", "mls: raw detail");
    expect(failed).toContain("Could not send");
    expect(failed).not.toContain("raw detail");
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });
});

describe("removeInviteErrorCopy", () => {
  it("a not-pending refusal gets its own friendly line, without the raw message", () => {
    setLocalePref("zh-CN");
    const zh = removeInviteErrorCopy("not_pending", "store: raw detail");
    expect(zh).toContain("已不在待加入列表");
    setLocalePref("en");
    const en = removeInviteErrorCopy("not_pending", "store: raw detail");
    expect(en).toContain("no longer pending");
    expect(zh).not.toContain("raw detail");
    expect(en).not.toContain("raw detail");
  });

  it("a store failure and an unknown code get the retry line, never the raw message", () => {
    setLocalePref("en");
    const retry = removeInviteErrorCopy("store", "disk I/O error");
    expect(retry).toContain("Could not remove");
    expect(retry).not.toContain("disk I/O error");
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect(removeInviteErrorCopy("some_internal_code", "disk I/O error")).toBe(retry);
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });

  it("a stopped service gets the app's existing fallback line", () => {
    setLocalePref("en");
    expect(removeInviteErrorCopy("service_down", "pump gone")).toBe(
      lifecycleErrorCopy("some_internal_code", "pump gone"),
    );
  });
});

describe("suggestedBackupPath", () => {
  it("names an export by local date and minute, with -lite for the scope without history", () => {
    const now = new Date(2026, 10, 26, 20, 5); // 26 Nov 2026, 20:05 local
    expect(suggestedBackupPath(true, now)).toBe("~/Documents/ocn-backup-2026-11-26-2005.ocnbk");
    expect(suggestedBackupPath(false, now)).toBe(
      "~/Documents/ocn-backup-2026-11-26-2005-lite.ocnbk",
    );
  });
});

describe("exportErrorCopy", () => {
  it("mapped codes get their own line", () => {
    setLocalePref("en");
    expect(exportErrorCopy("backup_busy", "raw")).toBe(t("me.exportBusy"));
    expect(exportErrorCopy("backup_too_many_copies", "raw")).toBe(t("me.exportTooMany"));
    expect(exportErrorCopy("invalid_extension", "raw")).toBe(t("me.badExtension"));
  });

  it("an unknown code gets the friendly line; the raw message goes to the console only", () => {
    setLocalePref("en");
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const copy = exportErrorCopy("internal", "sqlite error: disk I/O error");
    expect(copy).toBe(t("me.exportFailed"));
    expect(copy).not.toContain("sqlite");
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });
});

describe("deleteContactErrorCopy", () => {
  it("a contact that is already gone and any other failure get their own line, never the raw message", () => {
    setLocalePref("en");
    expect(deleteContactErrorCopy("not_found", "no conversation row")).toBe(t("contacts.delete.gone"));
    expect(deleteContactErrorCopy("service_down", "pump task gone")).toBe(t("contacts.delete.failed"));
    expect(deleteContactErrorCopy("", "Error: invoke failed")).toBe(t("contacts.delete.failed"));
  });
});

describe("addContactErrorCopy", () => {
  it("a malformed card, no relay and a refused submit get their own line, never the raw message", () => {
    setLocalePref("en");
    expect(addContactErrorCopy("card_malformed", "mls: bad card")).toBe(t("contacts.error.badCard"));
    expect(addContactErrorCopy("greeting_too_long", "greeting over 320 bytes")).toBe(t("contacts.error.greetingTooLong"));
    expect(addContactErrorCopy("no_relays", "no relays")).toBe(t("contacts.error.noRelays"));
    expect(addContactErrorCopy("submit_rejected", "every known relay rejected")).toBe(
      t("contacts.error.rejected"),
    );
    expect(addContactErrorCopy("service_down", "pump is down")).toBe(t("auth.error.generic"));
  });

  it("a repeat add and own card get their own line; the two repeats are news, not failures", () => {
    setLocalePref("en");
    expect(addContactErrorCopy("cannot_add_self", "a device cannot add its own card")).toBe(
      t("contacts.error.cannotAddSelf"),
    );
    expect(addContactErrorCopy("already_contact", "this contact already has a conversation")).toBe(
      t("contacts.error.alreadyContact"),
    );
    expect(addContactErrorCopy("invite_already_pending", "an invite to this contact is already waiting")).toBe(
      t("contacts.error.inviteAlreadyPending"),
    );
    expect(ADD_CONTACT_NOTICE_CODES.has("already_contact")).toBe(true);
    expect(ADD_CONTACT_NOTICE_CODES.has("invite_already_pending")).toBe(true);
    expect(ADD_CONTACT_NOTICE_CODES.has("cannot_add_self")).toBe(false);
  });

  it("a card the other side already spent gets its own line, on the error line", () => {
    setLocalePref("en");
    expect(addContactErrorCopy("card_used", "this card was already used for an accepted invite")).toBe(
      t("contacts.error.cardUsed"),
    );
    expect(ADD_CONTACT_NOTICE_CODES.has("card_used")).toBe(false);
  });

  it("an expired card and a pending application name their lines", () => {
    setLocalePref("en");
    expect(addContactErrorCopy("card_expired", "the card's invite ticket has expired")).toBe(
      t("contacts.error.cardExpired"),
    );
    expect(addContactErrorCopy("request_already_pending", "an application already waits")).toBe(
      t("contacts.notice.requestPending"),
    );
    expect(ADD_CONTACT_NOTICE_CODES.has("request_already_pending")).toBe(true);
  });

  it("an unknown code gets the generic line; the raw message goes to the console only", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const copy = addContactErrorCopy("store", "SQLITE_BUSY: database is locked");
    expect(copy).toBe(t("contacts.error.failed"));
    expect(copy).not.toContain("SQLITE_BUSY");
    expect(warn).toHaveBeenCalled();
  });
});

describe("addContactOutcomeCopy", () => {
  it("an application says so, naming the person by short id", () => {
    setLocalePref("en");
    expect(addContactOutcomeCopy({ kind: "requested", userId: "ab".repeat(32) })).toBe(
      t("contacts.notice.requested", { name: shortHex("ab".repeat(32)) }),
    );
  });
  it("an invite says nothing new: the old success line is shown for it", () => {
    setLocalePref("en");
    expect(addContactOutcomeCopy({ kind: "invited", groupId: "cd".repeat(32) })).toBe(
      t("contacts.addSuccess", { id: shortHex("cd".repeat(32)) }),
    );
  });
});

describe("formatInviteRemaining", () => {
  it("picks the unit by the time left, rounding up", () => {
    expect(formatInviteRemaining(30_000)).toBe(t("contacts.ttlMinutes", { min: 1 }));
    expect(formatInviteRemaining(5 * 60_000)).toBe(t("contacts.ttlMinutes", { min: 5 }));
    expect(formatInviteRemaining(59 * 60_000 + 1)).toBe(t("contacts.ttlHours", { n: 1 }));
    expect(formatInviteRemaining(3 * 3_600_000)).toBe(t("contacts.ttlHours", { n: 3 }));
    expect(formatInviteRemaining(23 * 3_600_000 + 1)).toBe(t("contacts.ttlDays", { n: 1 }));
    expect(formatInviteRemaining(72 * 3_600_000)).toBe(t("contacts.ttlDays", { n: 3 }));
  });

  it("says nothing once the invite is expired", () => {
    expect(formatInviteRemaining(0)).toBe("");
    expect(formatInviteRemaining(-1)).toBe("");
  });

  it("reads about three days, not ten minutes", () => {
    expect(t("chats.pendingBannerDesc")).toContain(t("contacts.ttlDays", { n: 3 }));
    expect(t("contacts.subtitle")).toContain(t("contacts.ttlDays", { n: 3 }));
    expect(t("contacts.addSuccess", { id: "x" })).toContain(t("contacts.ttlDays", { n: 3 }));
  });
});

describe("invite requests", () => {
  it("shows the clock for a request from today, the date otherwise", () => {
    const now = new Date(2026, 10, 29, 15, 30).getTime();
    expect(formatRequestTime(new Date(2026, 10, 29, 9, 5).getTime(), now)).toBe("09:05");
    expect(formatRequestTime(new Date(2026, 10, 28, 9, 5).getTime(), now)).toBe("2026-11-28");
    expect(formatRequestTime(new Date(2025, 11, 31, 23, 59).getTime(), now)).toBe("2025-12-31");
  });

  it("words a failed decision without the raw message", () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(inviteErrorCopy("accept_failed", "mls: BadEnvelope")).toBe(t("contacts.acceptFailed"));
    expect(inviteErrorCopy("service_down", "boom")).toBe(t("auth.error.generic"));
    expect(inviteErrorCopy("bad_id", "boom")).toBe(t("contacts.error.generic"));
    expect(error).toHaveBeenCalledTimes(3);
  });
});

describe("formatCardExpiry", () => {
  it("is the local calendar day, zero-padded", () => {
    expect(formatCardExpiry(new Date(2026, 0, 5, 23, 30).getTime())).toBe("2026-01-05");
    expect(formatCardExpiry(new Date(2026, 10, 30, 0, 5).getTime())).toBe("2026-11-30");
  });
});

describe("groupErrorCopy", () => {
  it("every typed group code gets its own line, and the raw message never shows", () => {
    setLocalePref("en");
    expect(groupErrorCopy("invalid_group_name", "mls: bad name")).toBe(t("group.error.invalidGroupName"));
    expect(groupErrorCopy("group_full", "x")).toBe(t("group.error.groupFull"));
    expect(groupErrorCopy("not_group_owner", "x")).toBe(t("group.error.notOwner"));
    expect(groupErrorCopy("already_group_member", "x")).toBe(t("group.error.alreadyMember"));
    expect(groupErrorCopy("group_removed", "x")).toBe(t("group.error.groupRemoved"));
    expect(groupErrorCopy("owner_cannot_leave", "x")).toBe(t("group.error.ownerLeave"));
    expect(groupErrorCopy("invalid_key_package", "mls: BadEnvelope")).toBe(t("group.error.failed"));
    expect(groupErrorCopy("not_a_dm", "x")).toBe(t("group.error.failed"));
    expect(groupErrorCopy("no_relays", "x")).toBe(t("group.error.noRelays"));
    expect(groupErrorCopy("not_found", "x")).toBe(t("group.error.notFound"));
    expect(groupErrorCopy("service_down", "pump gone")).toBe(t("auth.error.generic"));
  });

  it("an unknown code gets the friendly line; the raw message goes to the console only", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const copy = groupErrorCopy("store", "SQLITE_BUSY: database is locked");
    expect(copy).toBe(t("group.error.failed"));
    expect(copy).not.toContain("SQLITE_BUSY");
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });

  it("keeps the wire numbers in one place", () => {
    expect(GROUP_INVITE_STATUS).toEqual({ pending: 0, requested: 1, joined: 2, declined: 3, unresponsive: 4 });
    expect(SYSTEM_EVENT).toEqual({ created: 0, joined: 1, left: 2, removed: 3, renamed: 4, dissolved: 5, memberJoined: 6 });
    expect(REMOVED).toEqual({ no: 0, kicked: 1, dissolved: 2, leaving: 3 });
  });
});

describe("lanErrorCopy", () => {
  it("a start failure and a failed save get their own copy; anything else is generic, the code in the console", () => {
    setLocalePref("en");
    expect(lanErrorCopy("lan_discovery", "bind 0.0.0.0:5353 failed")).toBe(
      t("relays.lan.startFailed"),
    );
    expect(lanErrorCopy("settings", "permission denied")).toBe(t("relays.lan.saveFailed"));
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect(lanErrorCopy("internal", "boom")).toBe(t("relays.lan.failed"));
    expect(String(warn.mock.calls[0])).toContain("internal");
  });
});
