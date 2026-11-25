import { For, Match, Show, Switch, createMemo, createSignal, onCleanup, onMount } from "solid-js";
import type { JSX } from "solid-js";
import NavBar, { type Page } from "./components/NavBar";
import SettingsModal from "./components/SettingsModal";
import LockScreen from "./components/LockScreen";
import Chats from "./pages/Chats";
import Contacts from "./pages/Contacts";
import Relays from "./pages/Relays";
import Me from "./pages/Me";
import {
  cmd,
  errorCode,
  errorMessage,
  onChatEvent,
  onLocked,
  onLockedError,
  onServiceFatal,
  onUnlocked,
  type AuthAvailability,
  type ConversationDto,
} from "./bindings";
import { createActivitySender } from "./guard";
import { lifecycleErrorCopy, withGap, withoutGap } from "./mapping";
import { t } from "./i18n";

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
  const [settingsOpen, setSettingsOpen] = createSignal(false);
  // V1.1-A §4.5: the pump owns the state; the UI only mirrors it.
  const [locked, setLocked] = createSignal(false);
  const [authAvail, setAuthAvail] = createSignal<AuthAvailability>("unknown");
  const [backupUnconfirmed, setBackupUnconfirmed] = createSignal(false);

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

  const refreshConversations = async () => {
    try {
      const conversations = await cmd.conversations();
      // A refresh in flight when the lock lands must not write chat
      // data back behind the lock screen (§4.5).
      if (locked()) return;
      setConversations(conversations);
    } catch {
      // Transient pump-window hiccups surface through the pages;
      // list-level failures just keep the previous snapshot.
    }
  };

  /** §4.5: unmount every page, forget every chat in memory, lock. */
  const enterLock = () => {
    setSettingsOpen(false);
    setConversations([]);
    setActiveGroupId(null);
    setUnreadByGroup({});
    setGapByGroup({});
    setLocked(true);
  };

  /**
   * §4.5: the lock screen's unlock button. When the pump confirms the
   * prompt, mirror the state it just granted — the pump's
   * `app://unlocked` event still runs the full probe; this covers a
   * missed event. On a rejection the availability is re-read: a lockout
   * caused by the failed prompt itself must turn the button into Retry.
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
    await refreshConversations();
  };

  /** One-shot startup probe (spec §2): onboarding vs main UI vs recovery. */
  const probe = async () => {
    try {
      setProbeError("");
      const state = await cmd.startupState();
      if (state.state === "open") {
        setFatalReason(null);
        // §4.5: the event may have been missed early in startup, so the
        // state is read here; startup and "after unlock" share this
        // path. The lock state is learned while still in "loading", so
        // a locked startup renders the lock screen first and the main
        // shell never flashes. Availability comes from `app_state`
        // alone: it must not depend on `identity_info` resolving.
        const app = await cmd.appState();
        setAuthAvail(app.auth);
        if (app.locked) {
          enterLock();
          setMode("open");
          return;
        }
        setLocked(false);
        setMode("open");
        const identity = await cmd.identityInfo();
        setBackupUnconfirmed(!identity.backupConfirmed);
        await refreshConversations();
      } else if (state.state === "onboarding") {
        setMode("onboarding");
      } else {
        setRetryable(state.retryable);
        setMode("recovery");
      }
    } catch (e) {
      setProbeError(errorMessage(e));
    }
  };

  onMount(() => {
    onLockedError(() => enterLock());
    const fatalP = onServiceFatal((f) => setFatalReason(f.reason));
    const chatP = onChatEvent((e) => {
      // §4.5 defence in depth: the pump emits nothing while locked, but
      // the UI must not depend on that.
      if (locked()) return;
      if (e.type === "contact_joined") {
        setPage("chats");
        setActiveGroupId(e.groupId);
        clearUnread(e.groupId);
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
    // §4.4: lock-state events, and the same reload after an unlock.
    const lockedP = onLocked(() => enterLock());
    const unlockedP = onUnlocked(() => void probe());
    // §4.4: user input only, at most one signal per two seconds.
    const activity = createActivitySender(() => {
      void cmd.touchActivity().catch(() => {});
    });
    const INPUT_EVENTS = ["pointerdown", "keydown", "wheel"] as const;
    for (const type of INPUT_EVENTS) window.addEventListener(type, activity);
    onCleanup(() => {
      onLockedError(null);
      for (const type of INPUT_EVENTS) window.removeEventListener(type, activity);
      void fatalP.then((unlisten) => unlisten());
      void chatP.then((unlisten) => unlisten());
      void lockedP.then((unlisten) => unlisten());
      void unlockedP.then((unlisten) => unlisten());
    });
    // After the subscriptions: the hook is installed before the first
    // command runs, so a `locked` refusal during startup still latches.
    void probe();
  });

  const selectGroup = (groupId: string) => {
    setPage("chats");
    setActiveGroupId(groupId);
    clearUnread(groupId);
  };

  const handlePageChange = (next: Page) => {
    setPage(next);
    if (next === "chats") {
      const current = activeGroupId();
      if (current) clearUnread(current);
    }
  };

  return (
    <Switch>
      <Match when={mode() === "loading"}>
        <div class="flex h-screen w-screen flex-col items-center justify-center gap-3 bg-[var(--bg-app)] text-[var(--text-secondary)]">
          <div class="flex h-12 w-12 items-center justify-center rounded-xl border border-[var(--accent)] bg-[var(--bg-surface)] text-sm font-bold text-[var(--accent)]">
            OCN
          </div>
          <div class="text-xs">{t("app.starting")}</div>
        </div>
      </Match>
      <Match when={mode() === "onboarding"}>
        <OnboardingOverlay probeError={probeError()} onDone={() => void probe()} />
      </Match>
      <Match when={mode() === "open" && locked() && fatalReason() === null}>
        <LockScreen
          auth={authAvail()}
          onRetry={() => void probe()}
          onUnlock={() => unlockFromLockScreen()}
        />
      </Match>
      <Match when={mode() === "open" && fatalReason() === null}>
        <div class="flex h-screen w-screen overflow-hidden">
          <NavBar
            page={page()}
            onPage={handlePageChange}
            onOpenSettings={() => setSettingsOpen(true)}
            onLockNow={() => void cmd.lockNow().catch(() => {})}
            backupUnconfirmed={backupUnconfirmed()}
            totalUnread={totalUnread()}
          />
          <Switch>
            <Match when={page() === "chats"}>
              <Chats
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
              />
            </Match>
            <Match when={page() === "contacts"}>
              <Contacts
                conversations={conversations()}
                activeGroupId={activeGroupId()}
                unreadByGroup={unreadByGroup()}
                onSelect={selectGroup}
                onContactsChanged={() => void refreshConversations()}
              />
            </Match>
            <Match when={page() === "relays"}>
              <Relays />
            </Match>
            <Match when={page() === "me"}>
              <Me />
            </Match>
          </Switch>
          <SettingsModal open={settingsOpen()} onClose={() => setSettingsOpen(false)} />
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
  );
}

// --- Overlays (owned by App.tsx per the task brief) ----------------------

/** Shared modal chrome. */
function Modal(props: { title: string; children: JSX.Element }) {
  return (
    <div class="fixed inset-0 z-[100] flex items-center justify-center bg-black/65 backdrop-blur-sm">
      <div class="max-h-[92vh] w-[430px] max-w-[92vw] overflow-y-auto rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-panel)] p-[22px]">
        <h3 class="mb-4 text-base font-semibold">{props.title}</h3>
        {props.children}
      </div>
    </div>
  );
}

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
  const [phrase, setPhrase] = createSignal<string | null>(null);
  const [savedChecked, setSavedChecked] = createSignal(false);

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
      <Show when={phrase() === null}>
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

      <Show when={phrase() === null && tab() === "create" && props.withCreate}>
        <div class="flex flex-col gap-3">
          <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
            {t("auth.createDesc")}
          </p>
          <button
            type="button"
            disabled={busy()}
            onClick={() =>
              void run(async () => {
                setSavedChecked(false);
                setPhrase((await cmd.createIdentity()).phrase);
              })
            }
            class={primaryBtn}
          >
            {t("auth.createBtn")}
          </button>
        </div>
      </Show>

      <Show when={phrase()}>
        {(words) => (
          <div class="flex flex-col gap-3">
            <p class="text-[12.5px] leading-relaxed text-[var(--warning)]">
              {t("auth.mnemonicOnceWarn")}
            </p>
            <div class="grid grid-cols-4 gap-2 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] p-3.5">
              <For each={words().split(" ")}>
                {(word, i) => (
                  <div class="rounded-md border border-[var(--border)] bg-[var(--bg-panel)] px-2 py-1.5 font-mono text-xs text-[var(--text-primary)]">
                    <span class="mr-1 text-[10.5px] text-[var(--text-muted)]">{i() + 1}.</span>
                    {word}
                  </div>
                )}
              </For>
            </div>
            <label class="flex cursor-pointer items-start gap-2 text-[12px] text-[var(--text-secondary)]">
              <input
                type="checkbox"
                checked={savedChecked()}
                onChange={(e) => setSavedChecked(e.currentTarget.checked)}
                class="mt-0.5 accent-[var(--accent)]"
              />
              <span>{t("auth.mnemonicConfirm")}</span>
            </label>
            <button
              type="button"
              disabled={!savedChecked()}
              onClick={() => props.onDone()}
              class={`${primaryBtn} disabled:cursor-not-allowed disabled:opacity-45`}
            >
              {t("auth.enterApp")}
            </button>
          </div>
        )}
      </Show>

      <Show when={phrase() === null && tab() === "restore"}>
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

      <Show when={phrase() === null && tab() === "backup"}>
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
