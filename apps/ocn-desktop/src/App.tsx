import { Match, Show, Switch, createEffect, createMemo, createSignal, onCleanup, onMount } from "solid-js";
import NavBar, { type Page } from "./components/NavBar";
import LockScreen from "./components/LockScreen";
import Modal from "./components/Modal";
import CreationPhrase from "./components/CreationPhrase";
import PhraseFileImport from "./components/PhraseFileImport";
import Chats from "./pages/Chats";
import Contacts from "./pages/Contacts";
import Relays, { forgetRelays } from "./pages/Relays";
import Me from "./pages/Me";
import Settings from "./pages/Settings";
import UpdateBar from "./components/UpdateBar";
import {
  cmd,
  errorCode,
  errorMessage,
  onChatEvent,
  onLocked,
  onLockedError,
  onServiceFatal,
  onUnlocked,
  onUpdate,
  type AuthAvailability,
  type ChatEvent,
  type ConversationDto,
  type IdentityDto,
  type UpdateDto,
} from "./bindings";
import { migrateProfileStorage } from "./profileMigration";
import { clearPictures } from "./pictures";
import { clearMediaUrls } from "./mediaUrls";
import { stopVoicePlayback } from "./components/VoiceMessage";
import { selfProfile, setSelfProfile } from "./profile";
import { createActivitySender, guardErrorCopy } from "./guard";
import { installContextMenuPolicy, type CopyMenuRequest } from "./contextMenuPolicy";
import ContextMenu from "./components/ContextMenu";
import logo from "./assets/logo.png";
import { lifecycleErrorCopy, updateRejected, withGap, withoutGap } from "./mapping";
import { t } from "./i18n";
import { historyFailed } from "./components/HistoryActions";

type Mode = "loading" | "onboarding" | "open" | "recovery";

/** Latched gap of the open conversation, or null when it has none. */
function openGapThrough(
  activeGroupId: string | null,
  gapByGroup: Record<string, number>,
): number | null {
  if (activeGroupId === null) return null;
  return gapByGroup[activeGroupId] ?? null;
}

export default function App() {
  const [mode, setMode] = createSignal<Mode>("loading");
  const [retryable, setRetryable] = createSignal(false);
  const [fatalReason, setFatalReason] = createSignal<string | null>(null);
  const [probeError, setProbeError] = createSignal("");
  const [page, setPage] = createSignal<Page>("chats");
  const [conversations, setConversations] = createSignal<ConversationDto[]>([]);
  const [activeGroupId, setActiveGroupId] = createSignal<string | null>(null);
  const [unreadByGroup, setUnreadByGroup] = createSignal<Record<string, number>>({});
  // Latched at app level on purpose: `gap_detected` fires once, and the
  // chat page is unmounted whenever another page is showing.
  const [gapByGroup, setGapByGroup] = createSignal<Record<string, number>>({});
  // V1.1-A §4.5: the pump owns the state; the UI only mirrors it.
  const [locked, setLocked] = createSignal(false);
  const [authAvail, setAuthAvail] = createSignal<AuthAvailability>("unknown");
  const [backupUnconfirmed, setBackupUnconfirmed] = createSignal(false);
  // Own user id, read with the identity: the key of the own avatar.
  const [selfId, setSelfId] = createSignal<string | null>(null);
  // The Copy menu (spec 2026-11-28 §3.5): what the right-click policy asked
  // for, or nothing.
  const [copyMenu, setCopyMenu] = createSignal<CopyMenuRequest | null>(null);

  // Secure auto-update V1 §6.2: the shell pushes every change on
  // `app://update`; the page mirrors it and runs the three commands one at
  // a time. No state carries a path (baseline 1).
  const [update, setUpdate] = createSignal<UpdateDto>({ status: "idle" });
  const [updateBusy, setUpdateBusy] = createSignal(false);
  // "Later" hides the strip for the state it was clicked in; the next
  // state shows it again.
  const [updateDismissed, setUpdateDismissed] = createSignal(false);
  let updateKey = "";
  createEffect(() => {
    const state = update();
    const key = state.status === "downloading" ? `downloading ${state.version}` : state.status;
    if (key !== updateKey) {
      updateKey = key;
      setUpdateDismissed(false);
    }
  });
  /** One update command at a time. A refusal shows its line, except the lock's and the pump's own. */
  const runUpdate = (run: () => Promise<unknown>) => {
    if (updateBusy()) return;
    const before = update();
    setUpdateBusy(true);
    void run()
      .then((answer) => {
        const dto = answer as UpdateDto | null | undefined;
        // Only a settled answer replaces the page's state: `checking` / `downloading`
        // come back only when the command met one already running (ruling R11).
        if (dto && dto.status !== "checking" && dto.status !== "downloading") setUpdate(dto);
      })
      .catch((err: unknown) => {
        const next = updateRejected(before, err);
        if (next) setUpdate(next);
      })
      .finally(() => setUpdateBusy(false));
  };

  const totalUnread = createMemo(() =>
    Object.values(unreadByGroup()).reduce((sum, n) => sum + n, 0),
  );

  const clearUnread = (groupId: string) => {
    setUnreadByGroup((prev) => {
      if (!prev[groupId]) return prev;
      const next = { ...prev };
      delete next[groupId];
      return next;
    });
  };

  const readConversations = async (): Promise<ConversationDto[] | null> => {
    try {
      const conversations = await cmd.conversations();
      // A refresh in flight when the lock lands must not write chat
      // data back behind the lock screen (§4.5).
      if (locked()) return null;
      setConversations(conversations);
      return conversations;
    } catch {
      // Transient pump-window hiccups surface through the pages;
      // list-level failures just keep the previous snapshot.
      return null;
    }
  };

  /** The read in flight, and whether another one was asked meanwhile. */
  let refreshInFlight: Promise<ConversationDto[] | null> | null = null;
  let refreshAgain = false;

  /**
   * Read the conversation list. A read in flight is shared, and the asks
   * that arrive meanwhile become exactly one more read: one profile save
   * announces every DM at once (spec §7), and each announcement must not
   * queue a list read of its own.
   * @returns The list read, or null when the lock landed first or the read failed.
   */
  const refreshConversations = async (): Promise<ConversationDto[] | null> => {
    if (refreshInFlight) {
      refreshAgain = true;
      return refreshInFlight;
    }
    const run = (async () => {
        try {
          let list = await readConversations();
          while (refreshAgain) {
            refreshAgain = false;
            list = await readConversations();
          }
          return list;
        } finally {
          refreshInFlight = null;
        }
      })();
      refreshInFlight = run;
      return run;
    };

    /**
     * The open-app load in flight. `unlock` says it already answers an
     * unlock: the unlock's reply and the pump's event share one load, and
     * an unlock that meets a load begun before it (a startup still reading)
     * is followed by exactly one more.
     */
    let openAppLoad: { done: Promise<void>; unlock: boolean } | null = null;
    let openAppAgain = false;

    /** §4.5: unmount every page, forget every chat in memory, lock. */
    const enterLock = () => {
      // A load that began before the lock belongs to the session that
      // ended: the next unlock starts a fresh one instead of joining it.
      openAppLoad = null;
      openAppAgain = false;
      setConversations([]);
      setActiveGroupId(null);
      setUnreadByGroup({});
      setGapByGroup({});
      setSelfId(null);
      setLocked(true);
      // §4.5 + V1.1-B spec §11: the profile mirror and every picture url go
      // with the chats; the urls are revoked, not just dropped. After the
      // lock, when no avatar is mounted: a mounted one re-reads on the clear,
      // and behind the lock the only picture the shell may be asked for is
      // the lock screen's own avatar.
      setSelfProfile(null);
      clearPictures();
      // The relay list the relays page remembers goes the same way.
      forgetRelays();
      // Inline media (V1.3): the timeline's picture and voice urls go the same way.
      clearMediaUrls();
      stopVoicePlayback();
      setCopyMenu(null);
    };

    /**
     * The gap bar's state lives in the store. The pump's first sync pass
     * emits `gap_detected` once, before this webview may be listening, or
     * while locked (emits are gated): read the state back instead of
     * waiting for the next tick. Merged, never replaced: a command queues
     * behind the sync pass, so an event already heard is at least as new.
     * A failed read keeps the last state and goes to the console.
     */
    const readGapState = async () => {
      try {
        const state = await cmd.gapState();
        setGapByGroup((prev) =>
          state.gaps.reduce((gaps, gap) => withGap(gaps, gap.groupId, gap.throughSequence), prev),
        );
      } catch (e) {
        console.warn(`gap state failed: code=${errorCode(e)} message=${errorMessage(e)}`);
      }
    };

    /**
     * §4.5: the lock screen's unlock button. When the pump confirms the
     * prompt, mirror the state it just granted, then run the open-app
     * reload (`loadOpenApp`, not the full startup probe). The pump's
     * `app://unlocked` event starts the same reload: the two share one
     * load — whichever comes first runs it, the other joins — so one
     * unlock reads the data once, and a missed event costs nothing. On a
     * rejection the availability is re-read: a lockout caused by the
     * failed prompt itself must turn the button into Retry.
     */
    const unlockFromLockScreen = async () => {
      try {
        await cmd.unlock(t("me.lock.authReasonUnlock"));
      } catch (e) {
        try {
          setAuthAvail((await cmd.appState()).auth);
        } catch {
          // Keep the last known availability.
        }
        throw e;
      }
      setLocked(false);
      // The pump already unlocked; a reload that fails is logged here and
      // swallowed on the event path, never shown as a failed unlock.
      await loadOpenApp(true).catch((e) =>
        console.warn(`open app reload failed: code=${errorCode(e)} message=${errorMessage(e)}`),
      );
    };

    /**
     * Everything the open app needs, shared by the startup probe and the
     * unlock. One load runs at a time: the unlock's reply and the pump's
     * `app://unlocked` event both ask for it, and the second ask joins the
     * first. A load the unlock did not start began earlier and read the
     * locked app, so the unlock's ask is answered by one more read after
     * it. The lock state is learned before `setMode("open")` on the
     * startup path, so a locked startup renders the lock screen first and
     * the main shell never flashes. Availability comes from `app_state`
     * alone: it must not depend on `identity_info` resolving.
     */
    const loadOpenApp = async (unlock = false): Promise<void> => {
      if (openAppLoad) {
        if (unlock && !openAppLoad.unlock) {
          openAppAgain = true;
          openAppLoad.unlock = true;
        }
        return openAppLoad.done;
      }
      const run = (async () => {
      do {
      openAppAgain = false;
      const app = await cmd.appState();
      setAuthAvail(app.auth);
      if (app.locked) {
        enterLock();
        setMode("open");
        return;
      }
      setLocked(false);
      setMode("open");
      // Three independent reads, asked together and each applied as it
      // lands: the identity, the list and the gap state do not wait on
      // each other.
      const identityReady = cmd.identityInfo().then((identity) => {
        setBackupUnconfirmed(!identity.backupConfirmed);
        setSelfId(identity.userId);
        setSelfProfile({ nickname: identity.nickname, updatedAtMs: identity.profileUpdatedAtMs });
        return identity;
      });
      const [identity, list] = await Promise.all([identityReady, refreshConversations(), readGapState()]);
      // The previous release's local data moves into the store once, in
      // the background and silently (V1.1-B spec §11.5). Only a list read
      // while open says which picture keys belong to a contact; none was
      // read, nothing moves — the keys wait for the next start.
      if (list) void migrateProfileStorage(identity, list);
      } while (openAppAgain);
    })();
    const done = run.finally(() => {
      if (openAppLoad?.done === done) openAppLoad = null;
    });
    openAppLoad = { done, unlock };
    return done;
  };

  /** The Me page saved the profile: mirror what the shell answered. */
  const onProfileChanged = (identity: IdentityDto) => {
    setSelfProfile({ nickname: identity.nickname, updatedAtMs: identity.profileUpdatedAtMs });
  };

  /** One-shot startup probe (spec §2): onboarding vs main UI vs recovery. */
  const probe = async () => {
    try {
      setProbeError("");
      const state = await cmd.startupState();
      if (state.state === "open") {
        setFatalReason(null);
        await loadOpenApp();
      } else if (state.state === "onboarding") {
        setMode("onboarding");
      } else {
        setRetryable(state.retryable);
        setMode("recovery");
      }
    } catch (e) {
      // A probe that failed while still loading must never leave the
      // app on the loading screen: drop to the recovery fallback, and
      // speak in friendly copy only (the raw detail goes to the console).
      if (mode() === "loading") setMode("recovery");
      setProbeError(guardErrorCopy(e));
    }
  };

  // Invite requests (spec 2026-11-29 §6): the owner of the "one arrived"
  // tick; the list itself lives in Contacts (ruling P7).
  const [requestsTick, setRequestsTick] = createSignal(0);
  const contactJoined = (groupId: string) => {
    setPage("chats");
    setActiveGroupId(groupId);
    clearUnread(groupId);
    // Their answering Welcome joined us and spent our application: the
    // outgoing list re-reads (the 72h expiry has no event of its own).
    setRequestsTick((n) => n + 1);
    void refreshConversations();
  };
  /** Accept's reply (ruling P6): the events of the join, built by the shell. */
  const requestAccepted = (events: ChatEvent[]) => {
    for (const e of events) {
      if (e.type === "contact_joined") contactJoined(e.groupId);
    }
    void refreshConversations();
  };
  /** Application accepted (spec 2026-11-29 §7.5): the applicant has not joined yet, so only the lists refresh — our own application to them, if any, just went. */
  const contactInvited = () => {
    setRequestsTick((n) => n + 1);
    void refreshConversations();
  };

  onMount(() => {
    // Spec 2026-11-28 §3.5: one listener on the document mutes the system
    // menu wherever the policy says it loses, and asks for the Copy menu
    // on a selection; an input keeps the system one.
    const uninstallContextMenuPolicy = installContextMenuPolicy(import.meta.env.DEV, setCopyMenu);
    onLockedError(() => enterLock());
    const fatalP = onServiceFatal((f) => setFatalReason(f.reason));
    const chatP = onChatEvent((e) => {
      // §4.5 defence in depth: the pump emits nothing while locked, but
      // the UI must not depend on that.
      if (locked()) return;
      if (e.type === "contact_joined") {
        contactJoined(e.groupId);
      } else if (e.type === "invite_received") {
        // 2026-11-29: somebody asked to add us. New Friends shows it; no
        // unread count and no page change (★5: no notification).
        setRequestsTick((n) => n + 1);
      } else if (e.type === "contact_invited") {
        contactInvited();
      } else if (e.type === "invite_accepted") {
        // 2026-11-29: the peer's notice established the conversation. A
        // line, not a message: nothing to count as unread.
        void refreshConversations();
      } else if (e.type === "group_created" || e.type === "group_joined") {
        // V1.2 spec §7.2: this side is in a new group — open it, the way
        // an accepted application opens the DM.
        void selectGroup(e.groupId);
      } else if (e.type === "group_left") {
        // We left, or dissolved: the shell hid the row. Close it if open.
        conversationRemoved(e.groupId);
      } else if (e.type === "removed_from_group") {
        // Kicked or dissolved by the owner: the row stays with its banner
        // and history (spec §6.5), so the open panel stays; only the list
        // and the unread count change.
        clearUnread(e.groupId);
        void refreshConversations();
      } else if (e.type === "group_updated" || e.type === "group_invite_changed") {
        // Membership, name or a card status: lines, not messages.
        void refreshConversations();
      } else if (e.type === "message_new") {
        if (e.inbound && (page() !== "chats" || activeGroupId() !== e.groupId)) {
          setUnreadByGroup((prev) => ({
            ...prev,
            [e.groupId]: (prev[e.groupId] ?? 0) + 1,
          }));
        }
        void refreshConversations();
      } else if (e.type === "conversation_updated") {
        void refreshConversations();
      } else if (e.type === "gap_detected") {
        setGapByGroup((prev) => withGap(prev, e.groupId, e.throughSequence));
      }
    });
    // §4.4: lock-state events, and the same reload after an unlock (no
    // fresh startup probe: the pump is already up).
    const lockedP = onLocked(() => enterLock());
    const unlockedP = onUnlocked(() => void loadOpenApp(true).catch(() => {}));
    const updateP = onUpdate(setUpdate);
    // §4.4: user input only, at most one signal per two seconds.
    const activity = createActivitySender(() => {
      void cmd.touchActivity().catch(() => {});
    });
    const INPUT_EVENTS = ["pointerdown", "keydown", "wheel"] as const;
    for (const type of INPUT_EVENTS) window.addEventListener(type, activity);
    onCleanup(() => {
      uninstallContextMenuPolicy();
      onLockedError(null);
      for (const type of INPUT_EVENTS) window.removeEventListener(type, activity);
      void fatalP.then((unlisten) => unlisten());
      void chatP.then((unlisten) => unlisten());
      void lockedP.then((unlisten) => unlisten());
      void unlockedP.then((unlisten) => unlisten());
      void updateP.then((unlisten) => unlisten());
    });
    // After the subscriptions: the hook is installed before the first
    // command runs, so a `locked` refusal during startup still latches.
    void probe();
  });

  /**
   * Opens a conversation. One that is off the chats list (spec 2026-11-28
   * §3.2) goes back on it first: Send a Message on the contact card is
   * one of the two ways back.
   */
  const selectGroup = async (groupId: string) => {
    if (conversations().find((c) => c.groupId === groupId)?.hidden) {
      try {
        await cmd.showConversation(groupId);
      } catch (err) {
        historyFailed("show_conversation", err);
        return;
      }
      await refreshConversations();
    }
    setPage("chats");
    setActiveGroupId(groupId);
    clearUnread(groupId);
  };

  /** One or more conversations were taken off the chats list: close the open one, and their unread counts go with them. */
  const conversationsRemoved = (groupIds: string[]) => {
    setActiveGroupId((current) => (current !== null && groupIds.includes(current) ? null : current));
    for (const groupId of groupIds) clearUnread(groupId);
    void refreshConversations();
  };

  /** A conversation was taken off the chats list: close it if it was open, and its unread count goes with it. */
  const conversationRemoved = (groupId: string) => conversationsRemoved([groupId]);

  const handlePageChange = (next: Page) => {
    setPage(next);
    if (next === "chats") {
      const current = activeGroupId();
      if (current) clearUnread(current);
    }
  };

  return (
    <>
      <Switch>
        <Match when={mode() === "loading"}>
          <div class="flex h-screen w-screen flex-col items-center justify-center gap-3 bg-[var(--bg-app)] text-[var(--text-secondary)]">
            <img src={logo} alt="OpenChatNetwork" class="h-12 w-12" />
            <div class="text-xs">{t("app.starting")}</div>
          </div>
        </Match>
        {/* §7.2: a service fault takes the creation words off the screen. */}
        <Match when={mode() === "onboarding" && fatalReason() === null}>
          <OnboardingOverlay probeError={probeError()} onDone={() => void probe()} />
        </Match>
        <Match when={mode() === "open" && locked() && fatalReason() === null}>
          <LockScreen
            auth={authAvail()}
            // Not a fresh probe: only the availability can have changed.
            onRetry={() =>
              void cmd
                .appState()
                .then((app) => setAuthAvail(app.auth))
                .catch(() => {})
            }
            onUnlock={() => unlockFromLockScreen()}
          />
        </Match>
        <Match when={mode() === "open" && fatalReason() === null}>
          <div class="flex h-screen w-screen overflow-hidden">
            <NavBar
              page={page()}
              onPage={handlePageChange}
              onLockNow={() => void cmd.lockNow().then(() => enterLock()).catch(() => {})}
              backupUnconfirmed={backupUnconfirmed()}
              selfId={selfId()}
              profileStamp={selfProfile()?.updatedAtMs ?? null}
              totalUnread={totalUnread()}
            />
            {/* Secure auto-update V1 §6.2: the strip sits above every page but Settings, which has its own About row. */}
            <div class="flex h-full min-w-0 flex-1 flex-col">
              <Show when={page() !== "settings" && !updateDismissed()}>
                <UpdateBar
                  variant="strip"
                  state={update()}
                  busy={updateBusy()}
                  onLater={() => setUpdateDismissed(true)}
                  onCheck={() => runUpdate(cmd.checkUpdate)}
                  onDownload={() => runUpdate(cmd.downloadUpdate)}
                  onInstall={() => runUpdate(cmd.openInstaller)}
                />
              </Show>
              <div class="flex min-h-0 min-w-0 flex-1 flex-col">
                <Switch>
                  <Match when={page() === "chats"}>
                    <Chats
                      selfId={selfId()}
                      conversations={conversations()}
                      activeGroupId={activeGroupId()}
                      unreadByGroup={unreadByGroup()}
                      gapThrough={openGapThrough(activeGroupId(), gapByGroup())}
                      onGapResolved={(groupId) =>
                        setGapByGroup((prev) => withoutGap(prev, groupId))
                      }
                      onSelect={selectGroup}
                      onAddContact={() => setPage("contacts")}
                      onConversationsChanged={() => void refreshConversations()}
                      onRemoved={conversationRemoved}
                    />
                  </Match>
                  <Match when={page() === "contacts"}>
                    <Contacts
                      conversations={conversations()}
                      unreadByGroup={unreadByGroup()}
                      onSelect={selectGroup}
                      onContactsChanged={() => void refreshConversations()}
                      onRemoved={conversationRemoved}
                      requestsTick={requestsTick()}
                      onAccepted={requestAccepted}
                    />
                  </Match>
                  <Match when={page() === "relays"}>
                    <Relays />
                  </Match>
                  <Match when={page() === "me"}>
                    <Me
                      userId={selfId()}
                      onProfileChanged={onProfileChanged}
                      onBackupConfirmed={() =>
                        void cmd
                          .identityInfo()
                          .then((info) => setBackupUnconfirmed(!info.backupConfirmed))
                          .catch(() => {})
                      }
                    />
                  </Match>
                  <Match when={page() === "settings"}>
                    <Settings
                      conversations={conversations()}
                      onConversationsChanged={() => void refreshConversations()}
                      onConversationsRemoved={conversationsRemoved}
                      update={update()}
                      updateBusy={updateBusy()}
                      onCheckUpdate={() => runUpdate(cmd.checkUpdate)}
                      onDownloadUpdate={() => runUpdate(cmd.downloadUpdate)}
                      onInstallUpdate={() => runUpdate(cmd.openInstaller)}
                    />
                  </Match>
                </Switch>
              </div>
            </div>
          </div>
        </Match>
        <Match when={true}>
          <RecoveryOverlay
            reason={fatalReason()}
            retryable={retryable()}
            probeError={probeError()}
            onRetry={() => void probe()}
            onDone={() => void probe()}
          />
        </Match>
      </Switch>
      {/* Spec 2026-11-28 §3.5: with text selected, a right-click opens this menu instead of the system one. */}
      <Show when={copyMenu()}>
        {(request) => {
          // Read once: the menu closes before the entry runs, and the request is gone by then.
          const opened = request();
          return (
            <ContextMenu
              state={{ x: opened.x, y: opened.y }}
              entries={[
                {
                  id: "copy",
                  label: t("contextMenu.copy"),
                  // No clipboard, or a refused write: nothing copied, nothing said.
                  onSelect: () => void navigator.clipboard?.writeText(opened.text).catch(() => {}),
                },
              ]}
              onClose={() => setCopyMenu(null)}
            />
          );
        }}
      </Show>
    </>
  );
}

// --- Overlays (owned by App.tsx per the task brief) ----------------------

const field =
  "w-full resize-none rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 text-[13px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]";
const primaryBtn =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)]";

/**
 * Identity lifecycle forms: fresh create (24-word mnemonic shown exactly
 * once), restore from mnemonic, encrypted backup import. Only the
 * pre-pump lifecycle commands live here (spec §2).
 */
function IdentityForms(props: {
  withCreate: boolean;
  onDone: () => void;
}) {
  const [tab, setTab] = createSignal<"create" | "restore" | "backup">(
    props.withCreate ? "create" : "restore",
  );
  const [restoreMnemonic, setRestoreMnemonic] = createSignal("");
  const [backupMnemonic, setBackupMnemonic] = createSignal("");
  const [backupPath, setBackupPath] = createSignal("");
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const [created, setCreated] = createSignal(false);
  const [phrase, setPhrase] = createSignal<string | null>(null);
  const [protectionOn, setProtectionOn] = createSignal(false);

  /** Leaving the creation page: our copy of the words goes first. */
  const leaveCreation = () => {
    setPhrase(null);
    props.onDone();
  };

  const run = async (op: () => Promise<void>) => {
    try {
      setBusy(true);
      setError("");
      await op();
    } catch (e) {
      setError(lifecycleErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setBusy(false);
    }
  };

  const onPickBackupFile = async () => {
    try {
      // Cancel leaves the field alone: a null path must not wipe a path
      // the user typed by hand.
      const picked = await cmd.pickBackupFile(t("auth.backupFileKind"));
      if (picked) setBackupPath(picked);
    } catch {
      // The panel itself failed (plugin missing / denied): fall back to
      // typing the path; the import button reports real path errors.
      console.warn("backup file panel unavailable");
    }
  };

  const tabBtn = (active: boolean) =>
    `flex-1 cursor-pointer rounded-lg px-2.5 py-1.5 text-[12px] font-medium transition ${
      active
        ? "bg-[var(--accent-soft)] text-[var(--accent)]"
        : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
    }`;

  return (
    <div class="flex flex-col gap-4">
      <Show when={!created()}>
        <div class="flex gap-1 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-1">
          <Show when={props.withCreate}>
            <button type="button" class={tabBtn(tab() === "create")} onClick={() => setTab("create")}>
              {t("auth.tabCreate")}
            </button>
          </Show>
          <button type="button" class={tabBtn(tab() === "restore")} onClick={() => setTab("restore")}>
            {t("auth.tabRestore")}
          </button>
          <button type="button" class={tabBtn(tab() === "backup")} onClick={() => setTab("backup")}>
            {t("auth.tabBackup")}
          </button>
        </div>
      </Show>

      <Show when={!created() && tab() === "create" && props.withCreate}>
        <div class="flex flex-col gap-3">
          <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
            {t("auth.createDesc")}
          </p>
          <button
            type="button"
            disabled={busy()}
            onClick={() =>
              void run(async () => {
                const dto = await cmd.createIdentity();
                setPhrase(dto.phrase);
                setProtectionOn(dto.protected);
                setCreated(true);
              })
            }
            class={primaryBtn}
          >
            {t("auth.createBtn")}
          </button>
        </div>
      </Show>

      <Show when={created()}>
        <CreationPhrase
          words={phrase()?.trim().split(/\s+/) ?? []}
          protectionOn={protectionOn()}
          // The pump put the phrase away: drop our copy of it too.
          onConcealed={() => setPhrase(null)}
          onDone={leaveCreation}
        />
      </Show>

      <Show when={!created() && tab() === "restore"}>
        <div class="flex flex-col gap-2.5">
          <label class="text-[12px] text-[var(--text-secondary)]">
            {t("auth.restoreLabel")}
          </label>
          <textarea
            rows={3}
            placeholder="word1 word2 ... word24"
            value={restoreMnemonic()}
            onInput={(e) => setRestoreMnemonic(e.currentTarget.value)}
            class={field}
          />
          <PhraseFileImport
            id="restore"
            disabled={busy()}
            onPhrase={setRestoreMnemonic}
            onError={setError}
          />
          <button
            type="button"
            disabled={busy() || restoreMnemonic().trim() === ""}
            onClick={() =>
              void run(async () => {
                await cmd.restoreIdentity(restoreMnemonic().trim());
                props.onDone();
              })
            }
            class={`${primaryBtn} disabled:cursor-not-allowed disabled:opacity-50`}
          >
            {t("auth.restoreBtn")}
          </button>
        </div>
      </Show>

      <Show when={!created() && tab() === "backup"}>
        <div class="flex flex-col gap-2.5">
          <label class="text-[12px] text-[var(--text-secondary)]">
            {t("auth.backupLabel")}
          </label>
          <textarea
            rows={2}
            placeholder={t("auth.backupMnemonicPlaceholder")}
            value={backupMnemonic()}
            onInput={(e) => setBackupMnemonic(e.currentTarget.value)}
            class={field}
          />
          <PhraseFileImport
            id="backup"
            disabled={busy()}
            onPhrase={setBackupMnemonic}
            onError={setError}
          />
          <div class="flex items-center gap-2">
            <input
              type="text"
              placeholder={t("auth.backupPathPlaceholder")}
              value={backupPath()}
              onInput={(e) => setBackupPath(e.currentTarget.value)}
              class={`${field} font-mono !text-[11.5px]`}
            />
            <button
              type="button"
              onClick={() => void onPickBackupFile()}
              class="flex-shrink-0 cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12px] text-[var(--text-primary)] hover:border-[var(--accent)]"
            >
              {t("auth.chooseFile")}
            </button>
          </div>
          <button
            type="button"
            disabled={busy() || backupMnemonic().trim() === "" || backupPath().trim() === ""}
            onClick={() =>
              void run(async () => {
                await cmd.importBackup(backupMnemonic().trim(), backupPath().trim());
                props.onDone();
              })
            }
            class={`${primaryBtn} disabled:cursor-not-allowed disabled:opacity-50`}
          >
            {t("auth.importBtn")}
          </button>
        </div>
        <p class="text-[12px] leading-relaxed text-[var(--text-secondary)]">
          {t("auth.importOldHint")}
        </p>
      </Show>

      <Show when={error()}>
        <div class="text-[12px] text-[var(--danger)]">{error()}</div>
      </Show>
    </div>
  );
}

function OnboardingOverlay(props: { probeError: string; onDone: () => void }) {
  return (
    <Modal title={t("app.welcome")}>
      <p class="mb-4 text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
        {t("app.welcomeDesc")}
      </p>
      <IdentityForms withCreate onDone={props.onDone} />
      <Show when={props.probeError}>
        <div class="mt-3 text-[12px] text-[var(--danger)]">{props.probeError}</div>
      </Show>
    </Modal>
  );
}

/** Full-screen recovery: startup keychain loss or runtime service://fatal. */
function RecoveryOverlay(props: {
  reason: string | null;
  retryable: boolean;
  probeError: string;
  onRetry: () => void;
  onDone: () => void;
}) {
  return (
    <Modal title={props.reason === null ? t("app.keychainUnavailable") : t("app.serviceInterrupted")}>
      <p class="mb-4 text-[12.5px] leading-relaxed text-[var(--warning)]">
        {props.reason === null
          ? t("app.keychainLostDesc")
          : t("app.serviceFatalDesc", { reason: props.reason })}
      </p>
      <Show when={props.retryable}>
        <button type="button" onClick={() => props.onRetry()} class={`${primaryBtn} mb-4`}>
          {t("app.retryUnlock")}
        </button>
      </Show>
      <IdentityForms withCreate={false} onDone={props.onDone} />
      <Show when={props.probeError}>
        <div class="mt-3 text-[12px] text-[var(--danger)]">{props.probeError}</div>
      </Show>
    </Modal>
  );
}
