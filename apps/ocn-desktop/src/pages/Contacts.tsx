import { For, Show, createSignal, onCleanup, onMount } from "solid-js";
import type { JSX } from "solid-js";
import {
  cmd,
  errorMessage,
  type ConversationDto,
  type PendingInviteDto,
  type QrMatrixDto,
} from "../bindings";
import { resendCopy, shortHex, ttlText } from "../mapping";
import { ConversationList } from "./Chats";

// Scanner-pays model: the QR card carries no relay hints — the peer
// scanning this QR pays for the invite route. add_contact takes only
// the pasted/loaded card hex; decoding happens in Rust.
export default function Contacts(props: {
  conversations: ConversationDto[];
  activeGroupId: string | null;
  onSelect: (groupId: string) => void;
  onContactsChanged: () => void;
}) {
  const [qr, setQr] = createSignal<QrMatrixDto | null>(null);
  const [invites, setInvites] = createSignal<PendingInviteDto[]>([]);
  const [cardInput, setCardInput] = createSignal("");
  const [addStatus, setAddStatus] = createSignal("");
  const [addError, setAddError] = createSignal("");
  const [resendStatus, setResendStatus] = createSignal("");
  const [copied, setCopied] = createSignal(false);

  const refresh = async () => {
    try {
      setQr(await cmd.myQr());
      setInvites(await cmd.pendingInvites());
    } catch (e) {
      setAddError(errorMessage(e));
    }
  };

  onMount(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(), 30_000);
    onCleanup(() => window.clearInterval(timer));
  });

  const addFromHex = async (hexText: string) => {
    const cardHex = hexText.trim().replace(/\s+/g, "");
    if (cardHex === "") return;
    try {
      setAddError("");
      const groupId = await cmd.addContact(cardHex);
      setAddStatus(`已提交 Welcome，等待对方确认 (${shortHex(groupId)})`);
      setCardInput("");
      props.onContactsChanged();
      await refresh();
    } catch (e) {
      setAddStatus("");
      setAddError(errorMessage(e));
    }
  };

  const onCardFile: JSX.EventHandlerUnion<HTMLInputElement, Event> = async (e) => {
    const input = e.currentTarget;
    const file = input.files?.[0];
    if (!file) return;
    await addFromHex(await file.text());
    input.value = "";
  };

  const resend = async () => {
    try {
      setResendStatus(resendCopy(await cmd.resendInvites()));
      await refresh();
    } catch (e) {
      setResendStatus(errorMessage(e));
    }
  };

  const copyCard = async () => {
    const card = qr()?.cardHex;
    if (!card) return;
    await navigator.clipboard?.writeText(card);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 2400);
  };

  return (
    <div class="flex h-full min-w-0 flex-1">
      <ConversationList
        conversations={props.conversations}
        activeGroupId={props.activeGroupId}
        mode="contacts"
        onSelect={props.onSelect}
      />

      <main class="flex flex-1 flex-col gap-6 overflow-y-auto bg-[var(--bg-app)] px-9 py-7">
        <div>
          <h1 class="text-xl font-semibold tracking-tight">联系人</h1>
          <p class="mt-1 text-[13px] text-[var(--text-secondary)]">
            出示身份卡或扫入对方身份卡建立单聊；邀请在对方确认前自动重发。
          </p>
        </div>

        {/* My identity card (scanner-pays: no relay hints on the card) */}
        <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
          <div class="flex items-center justify-between">
            <span class="text-[14.5px] font-semibold">我的身份卡 (identity_card)</span>
            <span class="inline-flex items-center rounded-full bg-[var(--accent-soft)] px-2 py-0.5 font-mono text-[11px] font-medium text-[var(--accent)]">
              扫码方支付 (scanner-pays)
            </span>
          </div>
          <Show
            when={qr()}
            fallback={
              <div class="py-6 text-center text-[12.5px] text-[var(--text-muted)]">
                正在生成身份卡...
              </div>
            }
          >
            {(q) => (
              <>
                <div class="mx-auto flex h-[174px] w-[174px] items-center justify-center rounded-xl bg-white p-3">
                  <div
                    class="grid h-full w-full"
                    style={{ "grid-template-columns": `repeat(${q().size}, 1fr)` }}
                  >
                    <For each={q().cells}>
                      {(cell) => <div class={cell ? "bg-[#090b0f]" : "bg-white"} />}
                    </For>
                  </div>
                </div>
                <div class="break-all rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[11px] leading-relaxed text-[var(--text-secondary)]">
                  {q().cardHex}
                </div>
                <button
                  type="button"
                  onClick={() => void copyCard()}
                  class="cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)]"
                >
                  {copied() ? "已复制身份卡" : "复制邀请码 / 导出名片"}
                </button>
              </>
            )}
          </Show>
        </section>

        {/* Add a contact from a scanned/loaded card */}
        <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
          <span class="text-[14.5px] font-semibold">添加联系人 (add_contact)</span>
          <textarea
            rows={3}
            placeholder="粘贴对方身份卡 hex (identity_card 二维码内容)..."
            value={cardInput()}
            onInput={(e) => setCardInput(e.currentTarget.value)}
            class="resize-none rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[12px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
          />
          <div class="flex items-center gap-2.5">
            <button
              type="button"
              onClick={() => void addFromHex(cardInput())}
              class="cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[13px] font-semibold text-[var(--accent-text)]"
            >
              扫入并提交 Welcome
            </button>
            <label class="cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)]">
              从文件载入
              <input
                type="file"
                class="hidden"
                onChange={(e) => void onCardFile(e)}
              />
            </label>
          </div>
          <Show when={addStatus()}>
            <div class="text-[12px] text-[var(--success)]">{addStatus()}</div>
          </Show>
          <Show when={addError()}>
            <div class="text-[12px] text-[var(--danger)]">{addError()}</div>
          </Show>
        </section>

        {/* Pending invites (TTL computed in Rust; mapping.ts only formats) */}
        <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
          <div class="flex items-center justify-between">
            <span class="text-[14.5px] font-semibold">待确认邀请 (pending_invites)</span>
            <button
              type="button"
              onClick={() => void resend()}
              class="cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-1.5 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)]"
            >
              手动重发邀请
            </button>
          </div>
          <Show when={resendStatus()}>
            <div class="text-[12px] text-[var(--text-secondary)]">{resendStatus()}</div>
          </Show>
          <Show
            when={invites().length > 0}
            fallback={
              <div class="py-2 text-center text-[12.5px] text-[var(--text-muted)]">
                暂无待确认邀请
              </div>
            }
          >
            <For each={invites()}>
              {(invite) => (
                <div class="flex items-center justify-between rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-2.5">
                  <div class="min-w-0">
                    <div class="font-mono text-[12px] text-[var(--text-primary)]">
                      {shortHex(invite.groupId)}
                    </div>
                    <div class="mt-0.5 text-[11px] text-[var(--text-muted)]">
                      Welcome 等待对方入群
                    </div>
                  </div>
                  <span class="ml-3 flex-shrink-0 rounded bg-amber-500/[0.16] px-2 py-1 text-[11px] font-semibold text-[var(--warning)]">
                    {ttlText(invite.ttlRemainingMs)}
                  </span>
                </div>
              )}
            </For>
          </Show>
        </section>
      </main>
    </div>
  );
}
