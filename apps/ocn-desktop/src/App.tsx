import { For, Match, Show, Switch, createSignal, onCleanup, onMount } from "solid-js";
import type { JSX } from "solid-js";
import NavBar, { type Page } from "./components/NavBar";
import Chats from "./pages/Chats";
import Contacts from "./pages/Contacts";
import Relays from "./pages/Relays";
import Me from "./pages/Me";
import {
  cmd,
  errorCode,
  errorMessage,
  onChatEvent,
  onServiceFatal,
  type ConversationDto,
} from "./bindings";
import { lifecycleErrorCopy } from "./mapping";

type Mode = "loading" | "onboarding" | "open" | "recovery";

export default function App() {
  const [mode, setMode] = createSignal<Mode>("loading");
  const [retryable, setRetryable] = createSignal(false);
  const [fatalReason, setFatalReason] = createSignal<string | null>(null);
  const [probeError, setProbeError] = createSignal("");
  const [page, setPage] = createSignal<Page>("chats");
  const [conversations, setConversations] = createSignal<ConversationDto[]>([]);
  const [activeGroupId, setActiveGroupId] = createSignal<string | null>(null);

  const refreshConversations = async () => {
    try {
      setConversations(await cmd.conversations());
    } catch {
      // Transient pump-window hiccups surface through the pages;
      // list-level failures just keep the previous snapshot.
    }
  };

  /** One-shot startup probe (spec §2): onboarding vs main UI vs recovery. */
  const probe = async () => {
    try {
      setProbeError("");
      const state = await cmd.startupState();
      if (state.state === "open") {
        setFatalReason(null);
        setMode("open");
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
    void probe();
    const fatalP = onServiceFatal((f) => setFatalReason(f.reason));
    const chatP = onChatEvent((e) => {
      if (e.type === "contact_joined") {
        // Jump to the new conversation; the refreshed list clears its
        // pending state (spec §3).
        setPage("chats");
        setActiveGroupId(e.groupId);
        void refreshConversations();
      } else if (e.type === "conversation_updated" || e.type === "message_new") {
        void refreshConversations();
      }
    });
    onCleanup(() => {
      void fatalP.then((unlisten) => unlisten());
      void chatP.then((unlisten) => unlisten());
    });
  });

  const selectGroup = (groupId: string) => {
    setPage("chats");
    setActiveGroupId(groupId);
  };

  return (
    <Show
      when={mode() === "open" && fatalReason() === null}
      fallback={
        <Show when={mode() === "onboarding"} fallback={
          <RecoveryOverlay
            reason={fatalReason()}
            retryable={retryable()}
            probeError={probeError()}
            onRetry={() => void probe()}
            onDone={() => void probe()}
          />
        }>
          <OnboardingOverlay probeError={probeError()} onDone={() => void probe()} />
        </Show>
      }
    >
      <div class="flex h-screen w-screen">
        <NavBar page={page()} onPage={setPage} />
        <Switch>
          <Match when={page() === "chats"}>
            <Chats
              conversations={conversations()}
              activeGroupId={activeGroupId()}
              onSelect={selectGroup}
            />
          </Match>
          <Match when={page() === "contacts"}>
            <Contacts
              conversations={conversations()}
              activeGroupId={activeGroupId()}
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
      </div>
    </Show>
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
 * once), restore from mnemonic, OCNBK001 backup import. Only the
 * pre-pump lifecycle commands live here (spec §2).
 */
function IdentityForms(props: {
  withCreate: boolean;
  onDone: () => void;
}) {
  const [mnemonic, setMnemonic] = createSignal("");
  const [backupPath, setBackupPath] = createSignal("");
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const [phrase, setPhrase] = createSignal<string | null>(null);

  const run = async (op: () => Promise<void>) => {
    try {
      setBusy(true);
      setError("");
      await op();
    } catch (e) {
      // Typed codes with dedicated recovery copy (I3: a wrong-but-valid
      // phrase over an existing store) win over the raw Rust message.
      setError(lifecycleErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setBusy(false);
    }
  };

  const onBackupFile = (e: Event & { currentTarget: HTMLInputElement }) => {
    const file = e.currentTarget.files?.[0];
    if (!file) return;
    // Tauri's WebView exposes the absolute path on the File object;
    // fall back to the bare name for manual correction.
    const path = (file as File & { path?: string }).path ?? file.name;
    setBackupPath(path);
  };

  return (
    <div class="flex flex-col gap-4">
      <Show when={props.withCreate && phrase() === null}>
        <button
          type="button"
          disabled={busy()}
          onClick={() =>
            void run(async () => {
              setPhrase((await cmd.createIdentity()).phrase);
            })
          }
          class={primaryBtn}
        >
          创建新身份 (生成 24 词助记词)
        </button>
      </Show>

      <Show when={phrase()}>
        {(words) => (
          <div class="flex flex-col gap-3">
            <p class="text-[12.5px] leading-relaxed text-[var(--warning)]">
              助记词仅此一次展示：请离线抄写并妥善保存，丢失后无法恢复身份。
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
            <button type="button" onClick={() => props.onDone()} class={primaryBtn}>
              我已安全抄写，进入 OCN
            </button>
          </div>
        )}
      </Show>

      <Show when={phrase() === null}>
        <div class="flex flex-col gap-2">
          <label class="text-[12px] text-[var(--text-secondary)]">
            从助记词恢复 (24 词，空格分隔)
          </label>
          <textarea
            rows={3}
            value={mnemonic()}
            onInput={(e) => setMnemonic(e.currentTarget.value)}
            class={field}
          />
          <button
            type="button"
            disabled={busy() || mnemonic().trim() === ""}
            onClick={() =>
              void run(async () => {
                await cmd.restoreIdentity(mnemonic().trim());
                props.onDone();
              })
            }
            class="cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            覆盖恢复本机身份
          </button>
        </div>

        <div class="flex flex-col gap-2">
          <label class="text-[12px] text-[var(--text-secondary)]">
            导入 OCNBK001 加密备份
          </label>
          <textarea
            rows={2}
            placeholder="备份文件的助记词 (24 词)"
            value={mnemonic()}
            onInput={(e) => setMnemonic(e.currentTarget.value)}
            class={field}
          />
          <div class="flex items-center gap-2">
            <input
              type="text"
              placeholder="备份文件路径 (.ocnbk)"
              value={backupPath()}
              onInput={(e) => setBackupPath(e.currentTarget.value)}
              class={`${field} font-mono !text-[11.5px]`}
            />
            <label class="flex-shrink-0 cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12px] text-[var(--text-primary)] hover:border-[var(--accent)]">
              选择文件
              <input type="file" class="hidden" onChange={onBackupFile} />
            </label>
          </div>
          <button
            type="button"
            disabled={busy() || mnemonic().trim() === "" || backupPath().trim() === ""}
            onClick={() =>
              void run(async () => {
                await cmd.importBackup(mnemonic().trim(), backupPath().trim());
                props.onDone();
              })
            }
            class="cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            导入备份并恢复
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
    <Modal title="欢迎使用 OCN">
      <p class="mb-4 text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
        密钥仅存于本机钥匙串；首次创建将生成 24 词助记词，请离线抄写保存。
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
    <Modal title={props.reason === null ? "身份凭证不可用" : "服务已中断"}>
      <p class="mb-4 text-[12.5px] leading-relaxed text-[var(--warning)]">
        {props.reason === null
          ? "本机钥匙串中未找到身份凭证，但存在历史数据；可解锁钥匙串重试，或从助记词 / OCNBK001 备份恢复。"
          : `后台服务不可恢复地停止 (${props.reason})。可从助记词或 OCNBK001 备份恢复会话。`}
      </p>
      <Show when={props.retryable}>
        <button type="button" onClick={() => props.onRetry()} class={`${primaryBtn} mb-4`}>
          已解锁钥匙串，重试
        </button>
      </Show>
      <IdentityForms withCreate={false} onDone={props.onDone} />
      <Show when={props.probeError}>
        <div class="mt-3 text-[12px] text-[var(--danger)]">{props.probeError}</div>
      </Show>
    </Modal>
  );
}
