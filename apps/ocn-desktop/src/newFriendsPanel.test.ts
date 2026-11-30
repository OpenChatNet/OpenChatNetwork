// @vitest-environment jsdom
// Component test: the add-a-contact form (2026-11-29, one conversation per
// contact) — a refused repeat add is news on the status line, own card is
// an error line, and neither shows the raw message.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ContactRequestOutDto } from "./bindings";
import { t } from "./i18n";
import { shortHex } from "./mapping";
import { buttonNamed, flush, flushUntil, installDomStubs, mountApp, titledButton, type CommandTable } from "./testShell";

installDomStubs();

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const CARD = "ab".repeat(200);

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

/** The contacts page opens on New Friends. */
async function openNewFriends(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() => [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")));
  titledButton(app.root, t("nav.contacts")).click();
  await flush();
  return app;
}

async function addCard(root: HTMLElement, hex: string) {
  const textarea = root.querySelector("textarea") as HTMLTextAreaElement;
  textarea.value = hex;
  textarea.dispatchEvent(new Event("input", { bubbles: true }));
  await flush();
  buttonNamed(root, t("contacts.addBtn")).click();
  await flush();
}

const refused = (code: string) => () => Promise.reject({ code, message: "raw detail from the core" });

describe("add a contact", () => {
  it("an already-added contact is news on the status line, not an error", async () => {
    const { root } = await openNewFriends({ add_contact: refused("already_contact") });
    await addCard(root, CARD);
    await flushUntil(() => (root.textContent ?? "").includes(t("contacts.error.alreadyContact")));
    expect(byId(root, "add-contact-error")).toBeNull();
    expect(root.textContent).not.toContain("raw detail from the core");
  });

  it("an invite that already waits is news on the status line too", async () => {
    const { root } = await openNewFriends({ add_contact: refused("invite_already_pending") });
    await addCard(root, CARD);
    await flushUntil(() => (root.textContent ?? "").includes(t("contacts.error.inviteAlreadyPending")));
    expect(byId(root, "add-contact-error")).toBeNull();
  });

  it("own card is an error line; the card stays in the box", async () => {
    const { root } = await openNewFriends({ add_contact: refused("cannot_add_self") });
    await addCard(root, CARD);
    await flushUntil(() => byId(root, "add-contact-error") !== null);
    expect(byId(root, "add-contact-error")?.textContent).toBe(t("contacts.error.cannotAddSelf"));
    expect(root.textContent).not.toContain("raw detail from the core");
    expect((root.querySelector("textarea") as HTMLTextAreaElement).value).toBe(CARD);
  });

  it("a new-format card applies: the status line names the person", async () => {
    const { root } = await openNewFriends({
      add_contact: async () => ({ kind: "requested", userId: "ab".repeat(32) }),
    });
    await addCard(root, CARD);
    await flushUntil(() =>
      (root.textContent ?? "").includes(t("contacts.notice.requested", { name: shortHex("ab".repeat(32)) })),
    );
    expect(byId(root, "add-contact-error")).toBeNull();
    expect((root.querySelector("textarea") as HTMLTextAreaElement).value).toBe("");
  });

  it("an expired card is an error line in its own words", async () => {
    const { root } = await openNewFriends({ add_contact: refused("card_expired") });
    await addCard(root, CARD);
    await flushUntil(() => byId(root, "add-contact-error") !== null);
    expect(byId(root, "add-contact-error")?.textContent).toBe(t("contacts.error.cardExpired"));
  });

  it("a second application while the first waits is news, not an error", async () => {
    const { root } = await openNewFriends({ add_contact: refused("request_already_pending") });
    await addCard(root, CARD);
    await flushUntil(() => (root.textContent ?? "").includes(t("contacts.notice.requestPending")));
    expect(byId(root, "add-contact-error")).toBeNull();
  });
});

const OUTGOING: ContactRequestOutDto = {
  targetDevicePk: "12".repeat(32),
  targetUserId: "cd".repeat(32),
  shortId: "cdcdcdcd",
  nickname: "Ada",
  createdAtMs: Date.now() - 60_000,
};

describe("outgoing applications", () => {
  it("lists them with who and when, and withdraws without a confirm", async () => {
    const cancel = vi.fn(() => {});
    const list = vi.fn(() => (cancel.mock.calls.length === 0 ? [OUTGOING] : []));
    const { root } = await openNewFriends({ contact_requests: list, cancel_contact_request: cancel });
    const section = byId(root, "outgoing-requests");
    expect(section?.textContent).toContain(t("friends.outgoing.title"));
    expect(section?.textContent).toContain("Ada · cdcdcdcd");
    expect(section?.textContent).toContain(t("friends.outgoing.withdraw"));
    expect(byId(root, "confirm-dialog")).toBeNull();
    (byId(root, "outgoing-withdraw") as HTMLButtonElement).click();
    await flushUntil(() => byId(root, "outgoing-requests") === null);
    expect(cancel).toHaveBeenCalledWith({ targetDevicePk: OUTGOING.targetDevicePk });
    expect(list.mock.calls.length).toBe(2);
  });

  it("shows nothing when nothing is out", async () => {
    const { root } = await openNewFriends({ contact_requests: () => [] });
    expect(byId(root, "outgoing-requests")).toBeNull();
  });

  it("a failed withdraw says so without the raw message, and the row stays", async () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    const cancel = vi.fn(() => Promise.reject({ code: "store", message: "raw store detail" }));
    const { root } = await openNewFriends({ contact_requests: () => [OUTGOING], cancel_contact_request: cancel });
    (byId(root, "outgoing-withdraw") as HTMLButtonElement).click();
    await flushUntil(() => byId(root, "outgoing-withdraw-error") !== null);
    expect(byId(root, "outgoing-withdraw-error")?.textContent).toBe(t("friends.outgoing.withdrawFailed"));
    expect(root.textContent).not.toContain("raw store detail");
    expect(byId(root, "outgoing-row")).not.toBeNull();
    expect(error).toHaveBeenCalled();
  });

  it("a withdraw of an already-gone application stays silent and the row is gone", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const cancel = vi.fn(() => Promise.reject({ code: "not_found", message: "gone" }));
    const list = vi.fn(() => (cancel.mock.calls.length === 0 ? [OUTGOING] : []));
    const { root } = await openNewFriends({ contact_requests: list, cancel_contact_request: cancel });
    (byId(root, "outgoing-withdraw") as HTMLButtonElement).click();
    await flushUntil(() => byId(root, "outgoing-requests") === null);
    expect(byId(root, "outgoing-withdraw-error")).toBeNull();
  });
});
