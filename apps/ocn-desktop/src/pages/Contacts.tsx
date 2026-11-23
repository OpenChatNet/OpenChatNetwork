import { For, Show, createSignal, onCleanup, onMount } from "solid-js";
import type { JSX } from "solid-js";
import {
  cmd,
  errorMessage,
  type ConversationDto,
  type PendingInviteDto,
  type QrMatrixDto,
} from "../bindings";
import { shortHex } from "../mapping";
import { t } from "../i18n";
import { ConversationList } from "./Chats";
import QrCanvas from "../components/QrCanvas";

function formatTtl(ms: number): string {
  if (ms <= 0) return t("contacts.ttlExpired");
  const min = Math.ceil(ms / 60_000);
  return t("contacts.ttlMinutes", { min });
}

export default function Contacts(props: {
  conversations: ConversationDto[];
  activeGroupId: string | null;
  unreadByGroup?: Record<string, number>;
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
      setAddStatus(t("contacts.addSuccess", { id: shortHex(groupId) }));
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
      const n = await cmd.resendInvites();
      setResendStatus(t("contacts.resendAttempted", { n }));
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
        unreadByGroup={props.unreadByGroup}
        mode="contacts"
        onSelect={props.onSelect}
      />

      <main class="flex flex-1 flex-col gap-6 overflow-y-auto bg-[var(--bg-app)] px-9 py-7">
        <div>
          <h1 class="text-xl font-semibold tracking-tight">{t("contacts.title")}</h1>
          <p class="mt-1 text-[13px] text-[var(--text-secondary)]">
            {t("contacts.subtitle")}
          </p>
        </div>

        {/* My identity card */}
        <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
          <div class="flex items-center justify-between">
            <span class="text-[14.5px] font-semibold">{t("contacts.myCard")}</span>
            <span class="inline-flex items-center rounded-full bg-[var(--accent-soft)] px-2 py-0.5 text-[11px] font-medium text-[var(--accent)]">
              {t("contacts.signedBadge")}
            </span>
          </div>
          <Show
            when={qr()}
            fallback={
              <div class="py-6 text-center text-[12.5px] text-[var(--text-muted)]">
                {t("contacts.generating")}
              </div>
            }
          >
            {(q) => (
              <>
                <div class="mx-auto flex h-[174px] w-[174px] items-center justify-center rounded-xl bg-white p-3">
                  <QrCanvas qr={q()} />
                </div>
                <div class="break-all rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[11px] leading-relaxed text-[var(--text-secondary)]">
                  {q().cardHex}
                </div>
                <button
                  type="button"
                  onClick={() => void copyCard()}
                  class="cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)]"
                >
                  {copied() ? t("contacts.copiedCard") : t("contacts.copyCard")}
                </button>
              </>
            )}
          </Show>
        </section>

        {/* Add a contact from a pasted/loaded card */}
        <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
          <span class="text-[14.5px] font-semibold">{t("contacts.addTitle")}</span>
          <textarea
            rows={3}
            placeholder={t("contacts.addPlaceholder")}
            value={cardInput()}
            onInput={(e) => setCardInput(e.currentTarget.value)}
            class="resize-none rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[12px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
          />
          <div class="flex items-center gap-2.5">
            <button
              type="button"
              disabled={cardInput().trim() === ""}
              onClick={() => void addFromHex(cardInput())}
              class="cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-45"
            >
              {t("contacts.addBtn")}
            </button>
            <label class="cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)]">
              {t("contacts.importFile")}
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

        {/* Pending invites */}
        <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
          <div class="flex items-center justify-between">
            <span class="text-[14.5px] font-semibold">{t("contacts.pendingTitle")}</span>
            <button
              type="button"
              onClick={() => void resend()}
              class="cursor-pointer rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3 py-1.5 text-[12.5px] font-medium text-[var(--text-primary)] hover:border-[var(--accent)] hover:text-[var(--accent)]"
            >
              {t("contacts.manualResend")}
            </button>
          </div>
          <Show when={resendStatus()}>
            <div class="text-[12px] text-[var(--text-secondary)]">{resendStatus()}</div>
          </Show>
          <Show
            when={invites().length > 0}
            fallback={
              <div class="py-2 text-center text-[12.5px] text-[var(--text-muted)]">
                {t("contacts.noPending")}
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
                      {t("contacts.pendingItemHint")}
                    </div>
                  </div>
                  <span class="ml-3 flex-shrink-0 rounded bg-amber-500/[0.16] px-2 py-1 text-[11px] font-semibold text-[var(--warning)]">
                    {formatTtl(invite.ttlRemainingMs)}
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
