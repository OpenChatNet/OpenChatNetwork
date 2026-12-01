import { For, Show, createSignal } from "solid-js";
import type { JSX } from "solid-js";
import { cmd, errorCode, errorMessage, type ChatEvent, type ContactRequestOutDto, type ConversationDto, type InviteRequestDto } from "../bindings";
import { ADD_CONTACT_NOTICE_CODES, addContactErrorCopy, addContactOutcomeCopy, formatInviteRemaining, formatRequestTime, shortHex } from "../mapping";
import { useNow } from "../clock";
import { t } from "../i18n";
import Avatar from "./Avatar";
import ConversationAvatar from "./ConversationAvatar";
import InviteRemoveButton from "./InviteRemoveButton";
import InviteRequestsPanel from "./InviteRequestsPanel";

const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";

/** New Friends: add a contact from a card, the invites we are asked to accept, and the invites waiting for the other side. */
export default function NewFriendsPanel(props: {
  conversations: ConversationDto[];
  requests: InviteRequestDto[];
  outgoing: ContactRequestOutDto[];
  onAccepted: (events: ChatEvent[]) => void;
  onRequestsChanged: () => void;
  onContactsChanged: () => void;
}) {
  const [cardInput, setCardInput] = createSignal("");
  const [greetingInput, setGreetingInput] = createSignal("");
  const [addStatus, setAddStatus] = createSignal("");
  const [addError, setAddError] = createSignal("");
  const [resendStatus, setResendStatus] = createSignal("");
  // Remove failures live here, not in the row's button: the re-read that
  // follows a failure replaces every row, and the line must outlive it.
  const [removeErrors, setRemoveErrors] = createSignal<Record<string, string>>({});
  // Withdraw failures likewise (the re-read recreates the row), keyed by the
  // application's device key.
  const [withdrawErrors, setWithdrawErrors] = createSignal<Record<string, string>>({});
  const now = useNow();
  const setRemoveError = (groupId: string, text: string) =>
    setRemoveErrors((all) => ({ ...all, [groupId]: text }));

  // A refused add: a repeat (already a contact, an invite already waiting)
  // is news for the status line; everything else is an error line. The raw
  // message never shows.
  const reportAddRefusal = (e: unknown) => {
    const code = errorCode(e);
    const line = addContactErrorCopy(code, errorMessage(e));
    const isNotice = ADD_CONTACT_NOTICE_CODES.has(code);
    setAddStatus(isNotice ? line : "");
    setAddError(isNotice ? "" : line);
  };

  // The greeting goes trimmed; empty is none.
  const greeting = () => greetingInput().trim() || undefined;

  const addFromHex = async (hexText: string) => {
    const cardHex = hexText.trim().replace(/\s+/g, "");
    if (cardHex === "") return;
    try {
      setAddError("");
      setAddStatus("");
      setAddStatus(addContactOutcomeCopy(await cmd.addContact(cardHex, greeting())));
      setCardInput("");
      setGreetingInput("");
      props.onContactsChanged();
    } catch (e) {
      reportAddRefusal(e);
    }
  };

  const onCardFile: JSX.EventHandlerUnion<HTMLInputElement, Event> = async (e) => {
    const input = e.currentTarget;
    const file = input.files?.[0];
    input.value = "";
    if (!file) return;
    try {
      setAddError("");
      setAddStatus("");
      setAddStatus(addContactOutcomeCopy(await cmd.addContact((await file.text()).trim(), greeting())));
      setCardInput("");
      setGreetingInput("");
      props.onContactsChanged();
    } catch (err) {
      reportAddRefusal(err);
    }
  };

  const resend = async () => {
    try {
      const n = await cmd.resendInvites();
      setResendStatus(t("contacts.resendAttempted", { n }));
    } catch (e) {
      console.warn("resend invites failed:", e);
      setResendStatus(t("chats.resend.failed"));
    }
  };

  return (
    <div class="mx-auto flex w-full max-w-[560px] flex-col gap-5 px-9 py-7">
      <div>
        <h1 class="text-xl font-semibold tracking-tight">{t("contacts.newFriends")}</h1>
        <p class="mt-1 text-[13px] text-[var(--text-secondary)]">{t("contacts.subtitle")}</p>
      </div>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">{t("contacts.addTitle")}</span>
        <textarea
          rows={3}
          placeholder={t("contacts.addPlaceholder")}
          value={cardInput()}
          onInput={(e) => setCardInput(e.currentTarget.value)}
          class="w-full resize-none rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[12px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
        />
        <textarea
          rows={2}
          maxLength={80}
          placeholder={t("friends.greetingPlaceholder")}
          value={greetingInput()}
          onInput={(e) => setGreetingInput(e.currentTarget.value)}
          class="w-full resize-none rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 text-[12.5px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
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
            <input type="file" data-testid="card-file-input" class="hidden" onChange={onCardFile} />
          </label>
        </div>
        <Show when={addStatus()}>
          <div class="text-[12px] text-[var(--success)]">{addStatus()}</div>
        </Show>
        <Show when={addError()}>
          <div data-testid="add-contact-error" class="text-[12px] text-[var(--danger)]">{addError()}</div>
        </Show>
      </section>

      <Show when={props.requests.length > 0}>
        <InviteRequestsPanel
          requests={props.requests}
          onAccepted={props.onAccepted}
          onChanged={props.onRequestsChanged}
        />
      </Show>

      <Show when={props.outgoing.length > 0}>
        <section
          data-testid="outgoing-requests"
          class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5"
        >
          <span class="text-[14.5px] font-semibold">{t("friends.outgoing.title")}</span>
          <For each={props.outgoing}>
            {(row) => (
              <OutgoingRow
                row={row}
                error={withdrawErrors()[row.targetDevicePk] ?? ""}
                onError={(text) => setWithdrawErrors((all) => ({ ...all, [row.targetDevicePk]: text }))}
                onChanged={props.onRequestsChanged}
              />
            )}
          </For>
        </section>
      </Show>

      <Show when={props.conversations.length > 0}>
        <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
          <div class="flex items-center justify-between">
            <span class="text-[14.5px] font-semibold">{t("contacts.pendingTitle")}</span>
            <button type="button" onClick={() => void resend()} class={QUIET_BTN}>
              {t("contacts.manualResend")}
            </button>
          </div>
          <Show when={resendStatus()}>
            <div class="text-[12px] text-[var(--text-secondary)]">{resendStatus()}</div>
          </Show>
          <For each={props.conversations}>
            {(invite) => (
              <PendingRow
                conversation={invite}
                nowMs={now()}
                error={removeErrors()[invite.groupId] ?? ""}
                onError={(text) => setRemoveError(invite.groupId, text)}
                onChanged={props.onContactsChanged}
              />
            )}
          </For>
        </section>
      </Show>
    </div>
  );
}

/** One waiting invite: who, how long left, remove. */
function PendingRow(props: {
  conversation: ConversationDto;
  nowMs: number;
  error?: string;
  onError: (text: string) => void;
  onChanged: () => void;
}) {
  const name = () => props.conversation.displayName ?? shortHex(props.conversation.groupId);
  const ttl = () => {
    const at = props.conversation.inviteExpiresAtMs;
    if (at === null) return "";
    if (at - props.nowMs <= 0) return t("contacts.ttlExpired");
    return formatInviteRemaining(at - props.nowMs);
  };
  return (
    <div
      data-testid="pending-row"
      class="flex flex-wrap items-center gap-3 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-2.5"
    >
      <ConversationAvatar conversation={props.conversation} name={name()} />
      <div class="min-w-0 flex-1">
        <div class="truncate text-[13px] font-medium text-[var(--text-primary)]">{name()}</div>
        <div class="mt-0.5 text-[11px] text-[var(--text-muted)]">{t("contacts.pendingItemHint")}</div>
      </div>
      <Show when={ttl()}>
        <span data-testid="pending-ttl" class="flex-shrink-0 rounded bg-amber-500/[0.16] px-2 py-1 text-[11px] font-semibold text-[var(--warning)]">
          {ttl()}
        </span>
      </Show>
      <InviteRemoveButton
        groupId={props.conversation.groupId}
        onRemoved={() => props.onChanged()}
        onChanged={props.onChanged}
        onError={props.onError}
      />
      <Show when={props.error}>
        <div data-testid="remove-invite-error" class="w-full text-[12px] text-[var(--danger)]">
          {props.error}
        </div>
      </Show>
    </div>
  );
}

/** One application we sent (spec 2026-11-29 §10.3): who, when, withdraw. No confirm — local, and the card can be scanned again. */
function OutgoingRow(props: { row: ContactRequestOutDto; error?: string; onError: (text: string) => void; onChanged: () => void }) {
  const [busy, setBusy] = createSignal(false);
  const row = () => props.row;
  const title = () => (row().nickname ? `${row().nickname} · ${row().shortId}` : row().shortId);
  const withdraw = async () => {
    setBusy(true);
    props.onError("");
    try {
      await cmd.cancelContactRequest(row().targetDevicePk);
    } catch (e) {
      // `not_found`: gone server-side already — the re-read removes the row, no
      // word needed. Any other refusal keeps the row with the friendly line;
      // the detail is console-only.
      const code = errorCode(e);
      console.error(`withdraw application failed: code=${code || "(none)"} message=${errorMessage(e)}`);
      if (code !== "not_found") props.onError(t("friends.outgoing.withdrawFailed"));
    } finally {
      setBusy(false);
      props.onChanged();
    }
  };
  return (
    <div
      data-testid="outgoing-row"
      class="flex flex-wrap items-center gap-3 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-2.5"
    >
      <Avatar id={row().targetUserId} name={row().nickname ?? row().shortId} round />
      <div class="min-w-0 flex-1">
        <div class="truncate text-[13px] font-medium text-[var(--text-primary)]">{title()}</div>
        <div class="mt-0.5 text-[11px] text-[var(--text-muted)]">
          {t("contacts.sentLine")} · {formatRequestTime(row().createdAtMs)}
        </div>
      </div>
      <button
        type="button"
        data-testid="outgoing-withdraw"
        disabled={busy()}
        onClick={() => void withdraw()}
        class={QUIET_BTN}
      >
        {t("friends.outgoing.withdraw")}
      </button>
      <Show when={props.error}>
        <p data-testid="outgoing-withdraw-error" class="w-full text-[12px] text-[var(--danger)]">
          {props.error}
        </p>
      </Show>
    </div>
  );
}
