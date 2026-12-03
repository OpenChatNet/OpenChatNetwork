// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { shortHex } from "./mapping";
import { t } from "./i18n";
import {
  buttonNamed,
  flush,
  flushUntil,
  GROUP,
  installDomStubs,
  mountApp,
  stubClipboard,
  titledButton,
  type CommandTable,
} from "./testShell";
import type { ConversationDto } from "./bindings";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const FP = "11".repeat(32);

async function openDrawer(commands: CommandTable = {}, conversations?: ConversationDto[]) {
  const app = await mountApp({ ...(conversations ? { conversations: () => conversations } : {}), ...commands });
  await flushUntil(() =>
    [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Robin")),
  );
  buttonNamed(app.root, "Robin").click();
  await flush();
  titledButton(app.root, t("chats.detailsTooltip")).click();
  await flush();
  return app.root;
}

const byId = (root: HTMLElement, id: string) =>
  root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

const established: ConversationDto = {
  groupId: GROUP,
  kind: "dm",
  displayName: "Robin",
  pendingPeer: false,
  lastMessagePreview: null,
  lastMessageKind: null,
  lastMessageInbound: null,
  lastMessageAtMs: null,
  inviteExpiresAtMs: null,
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
};

describe("session fingerprint block", () => {
  it("asks for the conversation's fingerprint, shows the short form, copies all of it, and expands on request", async () => {
    const calls: unknown[] = [];
    const clipboard = stubClipboard();
    const root = await openDrawer(
      {
        session_fingerprint: (args) => {
          calls.push(args);
          return FP;
        },
      },
      [established],
    );
    expect(calls).toEqual([{ groupId: GROUP }]);
    expect(byId(root, "fingerprint-short")?.textContent).toBe(shortHex(FP));
    expect(byId(root, "fingerprint-full")).toBeNull();

    byId(root, "copy-fingerprint")!.click();
    await flush();
    expect(clipboard.writes).toEqual([FP]);
    expect(byId(root, "copy-fingerprint")?.textContent).toBe(t("drawer.copied"));

    byId(root, "fingerprint-toggle")!.click();
    await flush();
    expect(byId(root, "fingerprint-full")?.textContent).toBe(FP);
  });

  it("says the fingerprint is unavailable right now, and keeps the raw error out of the page", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const root = await openDrawer(
      {
        session_fingerprint: () => {
          throw { code: "mls", message: "mls: UnknownGroup" };
        },
      },
      [established],
    );
    expect(byId(root, "fingerprint-unavailable")?.textContent).toBe(t("drawer.fingerprintUnavailable"));
    expect(root.textContent).not.toContain("UnknownGroup");
    expect(warn).toHaveBeenCalled();
  });

  it("asks nothing for a pending invite and says why", async () => {
    const calls: unknown[] = [];
    const root = await openDrawer(
      {
        session_fingerprint: (args) => {
          calls.push(args);
          return FP;
        },
      },
      [{ ...established, pendingPeer: true, inviteExpiresAtMs: Date.now() + 600_000 }],
    );
    expect(calls).toEqual([]);
    expect(byId(root, "fingerprint-pending")?.textContent).toBe(t("drawer.fingerprintPending"));
    expect(byId(root, "copy-fingerprint")).toBeNull();
  });

  it("does not claim a copy without a clipboard", async () => {
    // jsdom has no navigator.clipboard.
    const root = await openDrawer({ session_fingerprint: () => FP }, [established]);
    byId(root, "copy-fingerprint")!.click();
    await flush();
    expect(byId(root, "copy-fingerprint")?.textContent).toBe(t("drawer.copy"));
  });
});
