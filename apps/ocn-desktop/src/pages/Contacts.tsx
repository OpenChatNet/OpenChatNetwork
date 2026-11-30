import { Show, createEffect, createSignal, on } from "solid-js";
import { cmd, errorCode, errorMessage, type ChatEvent, type ContactRequestOutDto, type ConversationDto, type InviteRequestDto } from "../bindings";
import { t } from "../i18n";
import { ConversationList } from "./Chats";
import ContactCard from "../components/ContactCard";
import NewFriendsPanel from "../components/NewFriendsPanel";

/** The selection that is not a contact: the entry pinned above the list. */
const NEW_FRIENDS = "new-friends";

/**
 * Contacts (desktop UI round, 2026-11-27): the list on the left, and on
 * the right either New Friends (add from a card, waiting invites) or the
 * card of the selected contact. Selecting never leaves the page; only
 * Send a Message does.
 */
export default function Contacts(props: {
  conversations: ConversationDto[];
  unreadByGroup?: Record<string, number>;
  /** Opens the conversation (the contact card's Send a Message). */
  onSelect: (groupId: string) => void;
  onContactsChanged: () => void;
  /** The conversation was taken off the chats list: the owner closes it if it was open. */
  onRemoved?: (groupId: string) => void;
  /** Bumped by the owner when an invite request arrives (ruling P7): the list is read again. */
  requestsTick?: number;
  /** An invite request was accepted: the owner opens the new conversation from the events. */
  onAccepted: (events: ChatEvent[]) => void;
}) {
  const [selected, setSelected] = createSignal(NEW_FRIENDS);
  const pending = () => props.conversations.filter((c) => c.pendingPeer);
  // The invite requests (spec 2026-11-29 §6): read here, where the badge lives.
  const [requests, setRequests] = createSignal<InviteRequestDto[]>([]);
  const refreshRequests = async () => {
    try {
      setRequests(await cmd.inviteRequests());
    } catch (e) {
      // Review Focus #5: what was last read stays on screen; the detail is console-only.
      console.warn(`invite requests read failed: code=${errorCode(e) || "(none)"} message=${errorMessage(e)}`);
    }
    // The applications we sent (spec 2026-11-29 §10.3): read with the
    // requests, and again whenever the list does — a chat event may have
    // answered one.
    void refreshOutgoing();
  };
  const [outgoing, setOutgoing] = createSignal<ContactRequestOutDto[]>([]);
  const refreshOutgoing = async () => {
    try {
      setOutgoing(await cmd.contactRequests());
    } catch (e) {
      console.warn(`outgoing applications read failed: code=${errorCode(e) || "(none)"} message=${errorMessage(e)}`);
    }
  };
  // On mount, and whenever the owner says a request arrived.
  createEffect(on(() => props.requestsTick, () => void refreshRequests()));
  // The badge counts what waits for a decision (★1), not the invites we sent.
  const awaitingDecision = () => requests().filter((r) => r.status === "pending").length;
  const selectedContact = () =>
    props.conversations.find((c) => c.groupId === selected() && !c.pendingPeer) ?? null;

  // A contact that left the list takes the selection back to the entry,
  // so no card outlives its conversation.
  createEffect(() => {
    if (selected() !== NEW_FRIENDS && !selectedContact()) setSelected(NEW_FRIENDS);
  });

  return (
    <div class="flex h-full min-w-0 flex-1">
      <ConversationList
        conversations={props.conversations}
        activeGroupId={selected()}
        unreadByGroup={props.unreadByGroup}
        mode="contacts"
        establishedOnly
        pinnedEntry={{
          label: t("contacts.newFriends"),
          badge: awaitingDecision(),
          active: selected() === NEW_FRIENDS,
          onSelect: () => setSelected(NEW_FRIENDS),
        }}
        onSelect={setSelected}
        onChanged={props.onContactsChanged}
        onRemoved={props.onRemoved}
      />
      <main class="flex min-w-0 flex-1 flex-col overflow-y-auto bg-[var(--bg-app)]">
        <Show
          when={selectedContact()}
          fallback={
            <NewFriendsPanel
              conversations={pending()}
              requests={requests()}
              outgoing={outgoing()}
              onAccepted={props.onAccepted}
              onRequestsChanged={() => void refreshRequests()}
              onContactsChanged={props.onContactsChanged}
            />
          }
        >
          {(contact) => (
            <ContactCard
              conversation={contact()}
              onSendMessage={() => props.onSelect(contact().groupId)}
              onChanged={props.onContactsChanged}
              onDeleted={props.onRemoved}
            />
          )}
        </Show>
      </main>
    </div>
  );
}
