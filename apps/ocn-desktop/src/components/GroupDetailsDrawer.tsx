import { For, Show, createEffect, createSignal } from "solid-js";
import { cmd, errorCode, errorMessage, type ConversationDto, type GroupMemberDto } from "../bindings";
import { groupErrorCopy, shortHex } from "../mapping";
import { userSource, usePicture } from "../pictures";
import { t } from "../i18n";
import type { HistoryRequest } from "./HistoryActions";
import HistoryActions from "./HistoryActions";
import ConfirmDialog from "./ConfirmDialog";
import { pickCandidates } from "./ContactChecklist";
import ContactPickerModal from "./ContactPickerModal";
import FingerprintBlock from "./FingerprintBlock";
import Avatar from "./Avatar";
import ConversationAvatar from "./ConversationAvatar";

/** What asks for a confirm before it runs (V1.2 spec §5.2 / §5.5 / §5.6). */
type Pending = { kind: "kick"; member: GroupMemberDto } | { kind: "leave" } | { kind: "dissolve" };

const BTN = "cursor-pointer rounded-[10px] px-3.5 py-1.5 text-[12.5px] font-semibold disabled:cursor-not-allowed disabled:opacity-50";
const QUIET = `${BTN} border border-[var(--border-strong)] bg-[var(--bg-surface)] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]`;
const DANGER = `${BTN} border border-[var(--danger)]/40 bg-[var(--bg-surface)] text-[var(--danger)] hover:bg-[var(--danger)]/10`;

/** The confirm's wording for one pending removal. */
const confirmCopy = (p: Pending): { title: string; body: string; confirm: string } => {
  if (p.kind === "kick") {
    return {
      title: t("group.details.kickTitle", { name: p.member.name }),
      body: t("group.details.kickBody"),
      confirm: t("group.details.kick"),
    };
  }
  if (p.kind === "leave") {
    return { title: t("group.details.leaveTitle"), body: t("group.details.leaveBody"), confirm: t("group.details.leave") };
  }
  return {
    title: t("group.details.dissolveTitle"),
    body: t("group.details.dissolveBody"),
    confirm: t("group.details.dissolve"),
  };
};

/** One roster row with the member's own picture (keyed by their user id). */
function MemberAvatar(props: { member: GroupMemberDto }) {
  const url = usePicture(() => userSource(props.member.userId, props.member.avatarUpdatedAtMs));
  return <Avatar id={props.member.userId} name={props.member.name} size={30} round pictureUrl={url()} />;
}

/**
 * The right-hand drawer of a group (V1.2 spec §7.3): the name (the
 * owner edits it in place), the roster with Owner / Me badges, and what
 * this side may do — the owner invites, removes and dissolves; a member
 * leaves; everybody clears the history. Every removal asks first. A
 * group this side was removed from keeps the history and the name, and
 * offers only clear and delete (spec §6.5: delete is local only).
 */
export default function GroupDetailsDrawer(props: {
  conversation: ConversationDto;
  /** Every conversation, for the invite picker (contacts not in the group yet). */
  conversations: ConversationDto[];
  selfId: string | null;
  /** The name, the roster or the membership changed: the list reads again. */
  onChanged: () => void;
  /** The history was cleared: the timeline reads again. */
  onHistoryCleared: () => void;
  /** This side left, dissolved, or the row was deleted: the panel closes. */
  onLeft: (groupId: string) => void;
  onClose: () => void;
}) {
  const conv = () => props.conversation;
  const groupId = () => conv().groupId;
  const name = () => conv().displayName ?? shortHex(groupId());
  const live = () => conv().removed === 0;
  const owner = () => conv().isOwner;

  const [members, setMembers] = createSignal<GroupMemberDto[]>([]);
  const [rosterError, setRosterError] = createSignal(false);
  const [renameDraft, setRenameDraft] = createSignal("");
  const [renameSaved, setRenameSaved] = createSignal(false);
  const [renameBusy, setRenameBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const [pickerOpen, setPickerOpen] = createSignal(false);
  const [pickerBusy, setPickerBusy] = createSignal(false);
  const [pickerError, setPickerError] = createSignal("");
  const [pending, setPending] = createSignal<Pending | null>(null);
  const [pendingBusy, setPendingBusy] = createSignal(false);
  const [pendingError, setPendingError] = createSignal("");
  const [history, setHistory] = createSignal<HistoryRequest | null>(null);

  // The roster follows the count and the name: a kick, a join or a rename
  // comes back through `onChanged` as a new conversation row.
  createEffect(() => {
    void conv().memberCount;
    void conv().displayName;
    if (live()) void loadRoster();
  });

  const loadRoster = async () => {
    try {
      setMembers(await cmd.groupMembers(groupId()));
      setRosterError(false);
    } catch (e) {
      // Two-tier copy: the raw code and message stay in the console.
      console.warn(`[group] roster not read: code=${errorCode(e) || "none"} message=${errorMessage(e)}`);
      setRosterError(true);
    }
  };

  const rename = async () => {
    const next = renameDraft().trim();
    if (next === "" || next === name() || renameBusy()) return;
    setRenameBusy(true);
    setRenameSaved(false);
    setError("");
    try {
      await cmd.renameGroup(groupId(), next);
      setRenameSaved(true);
      props.onChanged();
    } catch (e) {
      // Two-tier copy: the raw code and message stay in the console.
      setError(groupErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setRenameBusy(false);
    }
  };

  const memberIds = () => members().map((m) => m.userId);
  const candidates = () => pickCandidates(props.conversations, memberIds());

  const invite = async (userIds: string[]) => {
    setPickerBusy(true);
    setPickerError("");
    try {
      // One invite each (spec §4.2): the first refusal stops the loop
      // and reads in the picker; the ones before it went out.
      for (const userId of userIds) await cmd.inviteToGroup(groupId(), userId);
      setPickerOpen(false);
      props.onChanged();
    } catch (e) {
      console.warn(`[group] invite failed: code=${errorCode(e) || "none"} message=${errorMessage(e)}`);
      setPickerError(groupErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setPickerBusy(false);
    }
  };

  const runPending = async () => {
    const p = pending();
    if (!p || pendingBusy()) return;
    setPendingBusy(true);
    setPendingError("");
    try {
      if (p.kind === "kick") {
        await cmd.kickMember(groupId(), p.member.userId);
        setPending(null);
        await loadRoster();
        props.onChanged();
      } else if (p.kind === "leave") {
        await cmd.leaveGroup(groupId());
        setPending(null);
        props.onLeft(groupId());
      } else {
        await cmd.dissolveGroup(groupId());
        setPending(null);
        props.onLeft(groupId());
      }
    } catch (e) {
      console.warn(`[group] ${p.kind} failed: code=${errorCode(e) || "none"} message=${errorMessage(e)}`);
      setPendingError(groupErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setPendingBusy(false);
    }
  };

  const historyDone = (kind: "clear" | "delete") => {
    setHistory(null);
    if (kind === "clear") props.onHistoryCleared();
    else props.onLeft(groupId());
  };

  return (
    <aside class="flex w-[290px] flex-shrink-0 flex-col gap-5 overflow-y-auto border-l border-[var(--border)] bg-[var(--bg-panel)] p-5">
      <div class="flex items-center justify-between">
        <h3 class="text-[14.5px] font-semibold">{t("group.details.title")}</h3>
        <button
          type="button"
          onClick={() => props.onClose()}
          class="flex h-7 w-7 cursor-pointer items-center justify-center rounded-lg text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
        >
          ✕
        </button>
      </div>

      <div class="flex flex-col items-center gap-2 rounded-xl border border-[var(--border)] bg-[var(--bg-surface)] p-4">
        <ConversationAvatar conversation={conv()} name={name()} size={56} round group />
        <Show
          when={owner() && live()}
          fallback={<div class="max-w-full truncate text-[15px] font-semibold">{name()}</div>}
        >
          <div class="flex w-full gap-2">
            <input
              type="text"
              data-testid="group-rename"
              maxLength={24}
              placeholder={name()}
              value={renameDraft()}
              onInput={(e) => {
                setRenameDraft(e.currentTarget.value);
                setRenameSaved(false);
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter") void rename();
              }}
              class="min-w-0 flex-1 rounded-lg border border-[var(--border)] bg-[var(--bg-panel)] px-2.5 py-1.5 text-[13px] text-[var(--text-primary)] outline-none focus:border-[var(--accent)]"
            />
            <button
              type="button"
              data-testid="group-rename-save"
              disabled={renameBusy() || renameDraft().trim() === ""}
              onClick={() => void rename()}
              class="flex-shrink-0 cursor-pointer rounded-lg bg-[var(--accent)] px-3 py-1.5 text-[12px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50"
            >
              {renameSaved() ? t("drawer.saved") : t("drawer.save")}
            </button>
          </div>
        </Show>
        <div class="text-[11.5px] text-[var(--text-muted)]">
          {conv().memberCount} {t("group.details.members")}
        </div>
        <Show when={error()}>
          <div data-testid="group-details-error" class="text-[12px] text-[var(--danger)]">
            {error()}
          </div>
        </Show>
      </div>

      <Show when={live()}>
        <div class="flex flex-col gap-2">
          <div class="text-[12px] font-medium text-[var(--text-secondary)]">
            {t("group.details.members")} ({conv().memberCount})
          </div>
          <Show when={rosterError()}>
            <div class="text-[12px] text-[var(--text-muted)]">{t("group.error.failed")}</div>
          </Show>
          <For each={members()}>
            {(m) => (
              <div data-testid={`group-member-${m.userId}`} class="flex items-center gap-2.5 rounded-[10px] px-1.5 py-1 hover:bg-[var(--bg-hover)]">
                <MemberAvatar member={m} />
                <div class="min-w-0 flex-1">
                  <div class="flex min-w-0 items-center gap-1.5">
                    <span class="truncate text-[13px] text-[var(--text-primary)]">{m.name}</span>
                    <Show when={m.isOwner}>
                      <span class="flex-shrink-0 rounded bg-[var(--accent-soft)] px-1.5 py-px text-[10px] font-semibold text-[var(--accent)]">
                        {t("group.details.owner")}
                      </span>
                    </Show>
                    <Show when={m.isSelf}>
                      <span class="flex-shrink-0 rounded bg-[var(--bg-hover)] px-1.5 py-px text-[10px] font-semibold text-[var(--text-secondary)]">
                        {t("group.details.me")}
                      </span>
                    </Show>
                  </div>
                  <div class="font-mono text-[10.5px] text-[var(--text-muted)]">{shortHex(m.devicePk)}</div>
                </div>
                <Show when={owner() && !m.isSelf}>
                  <button
                    type="button"
                    data-testid={`kick-${m.userId}`}
                    onClick={() => {
                      setPendingError("");
                      setPending({ kind: "kick", member: m });
                    }}
                    class={`${DANGER} px-2.5 py-1 text-[11.5px]`}
                  >
                    {t("group.details.kick")}
                  </button>
                </Show>
              </div>
            )}
          </For>
        </div>

        <div class="flex flex-col gap-2">
          <Show
            when={owner()}
            fallback={
              <button type="button" data-testid="group-details-leave" class={DANGER} onClick={() => { setPendingError(""); setPending({ kind: "leave" }); }}>
                {t("group.details.leave")}
              </button>
            }
          >
            <button type="button" data-testid="group-details-invite" class={QUIET} onClick={() => { setPickerError(""); setPickerOpen(true); }}>
              {t("group.details.invite")}
            </button>
            <button type="button" data-testid="group-details-dissolve" class={DANGER} onClick={() => { setPendingError(""); setPending({ kind: "dissolve" }); }}>
              {t("group.details.dissolve")}
            </button>
          </Show>
        </div>

        <FingerprintBlock groupId={groupId()} pending={false} />
      </Show>

      <div class="flex flex-col gap-2">
        <button type="button" data-testid="group-details-clear" class={QUIET} onClick={() => setHistory({ kind: "clear", conversation: conv() })}>
          {t("contextMenu.clearHistory")}
        </button>
        <Show when={!live()}>
          {/* Spec §6.5: for a group this side is out of, delete is local — and takes the dead MLS state with it. */}
          <button type="button" data-testid="group-details-delete" class={QUIET} onClick={() => setHistory({ kind: "delete", conversation: conv() })}>
            {t("contextMenu.deleteConversation")}
          </button>
        </Show>
      </div>

      <Show when={pickerOpen()}>
        <ContactPickerModal
          title={t("group.pick.title")}
          candidates={candidates()}
          submitLabel={t("group.pick.submit")}
          emptyText={t("group.pick.none")}
          busy={pickerBusy()}
          error={pickerError()}
          onSubmit={invite}
          onClose={() => setPickerOpen(false)}
        />
      </Show>
      {/* The wording is read inside the callback: a plain `const copy =
          confirmCopy()` in the body would freeze the empty strings — the
          component body runs once, the dialog mounts later. */}
      <Show when={pending()}>
        {(p) => (
          <ConfirmDialog
            title={confirmCopy(p()).title}
            body={confirmCopy(p()).body}
            confirmLabel={confirmCopy(p()).confirm}
            danger
            confirmDisabled={pendingBusy()}
            cancelDisabled={pendingBusy()}
            error={pendingError() || undefined}
            onConfirm={() => void runPending()}
            onCancel={() => setPending(null)}
          />
        )}
      </Show>
      <Show when={history()}>
        {(request) => (
          <HistoryActions request={request()} onClose={() => setHistory(null)} onDone={historyDone} />
        )}
      </Show>
    </aside>
  );
}
