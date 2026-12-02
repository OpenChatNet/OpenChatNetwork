import { For, Show, createSignal } from "solid-js";
import { cmd, errorCode, errorMessage, type ChatEvent, type InviteRequestDto } from "../bindings";
import { contextMenuDecision, contextMenuFacts } from "../contextMenuPolicy";
import { formatRequestTime, inviteErrorCopy } from "../mapping";
import { t } from "../i18n";
import Avatar from "./Avatar";
import ContextMenu, { type MenuEntry } from "./ContextMenu";

const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";
const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[13px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-45";

/** Received invites (spec 2026-11-29 §6/§7.1): who asked to add us, Accept / Decline. */
export default function InviteRequestsPanel(props: {
  requests: InviteRequestDto[];
  /** Accept succeeded: the owner opens the conversation from the events. */
  onAccepted: (events: ChatEvent[]) => void;
  /** A decision or a delete landed: the owner reads the list again. */
  onChanged: () => void;
}) {
  // The requests being decided: a row's buttons stay disabled until its own
  // command answers — one row's decision never frees another row's buttons.
  const [busy, setBusy] = createSignal<Record<string, true>>({});
  const isBusy = (pk: string) => busy()[pk] === true;
  // Decision failures live on the row (★4); the detail is console-only.
  const [errors, setErrors] = createSignal<Record<string, string>>({});
  const [menu, setMenu] = createSignal<{ pk: string; x: number; y: number } | null>(null);

  const decide = async (request: InviteRequestDto, accept: boolean) => {
    const pk = request.senderDevicePk;
    setBusy((all) => ({ ...all, [pk]: true }));
    setErrors((all) => ({ ...all, [pk]: "" }));
    try {
      if (accept) props.onAccepted(await cmd.acceptInvite(pk));
      else await cmd.declineInvite(pk);
    } catch (e) {
      // `not_pending`: decided elsewhere since the list was read — re-read, say
      // nothing. Any other refusal (accept or decline) shows the friendly line.
      const code = errorCode(e);
      if (code !== "not_pending") {
        setErrors((all) => ({ ...all, [pk]: inviteErrorCopy(code, errorMessage(e)) }));
      }
    } finally {
      setBusy((all) => {
        if (!(pk in all)) return all;
        const next = { ...all };
        delete next[pk];
        return next;
      });
      props.onChanged();
    }
  };

  /** The system menu or the Copy menu wins → no row menu; a pending row has Decline, so no menu either (§7.2). */
  const onRowContextMenu = (request: InviteRequestDto) => (e: MouseEvent) => {
    if (request.status !== "declined" || contextMenuDecision(contextMenuFacts(e), import.meta.env.DEV) !== "mute") return;
    e.preventDefault();
    setMenu({ pk: request.senderDevicePk, x: e.clientX, y: e.clientY });
  };
  const menuEntries = (): MenuEntry[] => {
    const opened = menu();
    if (!opened) return [];
    const pk = opened.pk;
    return [{ id: "delete-invite-request", label: t("contextMenu.deleteInviteRequest"), onSelect: () => void remove(pk) }];
  };
  /** No confirm dialog (§7.2). A failure is silent — the row stays — and the detail is console-only. */
  const remove = async (pk: string) => {
    try {
      await cmd.deleteInviteRequest(pk);
    } catch (e) {
      console.error(`delete invite request failed: code=${errorCode(e) || "(none)"} message=${errorMessage(e)}`);
    }
    props.onChanged();
  };

  return (
    <section data-testid="invite-requests" class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
      <span class="text-[14.5px] font-semibold">{t("contacts.receivedTitle")}</span>
      <For each={props.requests}>
        {(request) => (
          <RequestRow
            request={request}
            busy={isBusy(request.senderDevicePk)}
            error={errors()[request.senderDevicePk] ?? ""}
            onContextMenu={onRowContextMenu(request)}
            onAccept={() => void decide(request, true)}
            onDecline={() => void decide(request, false)}
          />
        )}
      </For>
      <Show when={menu()}>
        {(opened) => (
          <ContextMenu state={{ x: opened().x, y: opened().y }} entries={menuEntries()} onClose={() => setMenu(null)} />
        )}
      </Show>
    </section>
  );
}

/** One request: who, when, Accept / Decline — or "Declined" once declined. */
function RequestRow(props: {
  request: InviteRequestDto;
  busy: boolean;
  error: string;
  onContextMenu: (e: MouseEvent) => void;
  onAccept: () => void;
  onDecline: () => void;
}) {
  const request = () => props.request;
  const name = () => request().nickname ?? request().shortId;
  const title = () => (request().nickname ? `${request().nickname} · ${request().shortId}` : request().shortId);
  const declined = () => request().status === "declined";
  return (
    <div
      data-testid="invite-request-row"
      data-status={request().status}
      onContextMenu={props.onContextMenu}
      class="flex flex-wrap items-center gap-3 rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3.5 py-2.5"
    >
      <Avatar id={request().senderDevicePk} name={name()} round />
      <div class="min-w-0 flex-1">
        <div data-testid="invite-request-title" class="truncate text-[13px] font-medium text-[var(--text-primary)]">
          {title()}
        </div>
        <div class="mt-0.5 text-[11px] text-[var(--text-muted)]">
          {t(request().kind === "request" ? "friends.request.title" : "contacts.requestLine")} · {formatRequestTime(request().createdAtMs)}
        </div>
        <Show when={request().kind === "request" && request().greeting}>
          <div data-testid="invite-request-greeting" class="mt-1 line-clamp-3 whitespace-pre-wrap break-words text-[12px] text-[var(--text-secondary)]">
            {request().greeting}
          </div>
        </Show>
      </div>
      <Show
        when={declined()}
        fallback={
          <>
            <button type="button" data-testid="invite-accept" disabled={props.busy} onClick={props.onAccept} class={PRIMARY_BTN}>
              {t("contacts.accept")}
            </button>
            <button type="button" data-testid="invite-decline" disabled={props.busy} onClick={props.onDecline} class={QUIET_BTN}>
              {t("contacts.decline")}
            </button>
          </>
        }
      >
        <span data-testid="invite-request-declined" class="flex-shrink-0 rounded bg-[var(--bg-hover)] px-2 py-1 text-[11px] font-semibold text-[var(--text-secondary)]">
          {t("contacts.declined")}
        </span>
      </Show>
      <Show when={props.error}>
        <div data-testid="invite-accept-error" class="w-full text-[12px] text-[var(--danger)]">{props.error}</div>
      </Show>
    </div>
  );
}
