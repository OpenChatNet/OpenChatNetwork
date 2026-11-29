import { Show, createEffect, createSignal } from "solid-js";
import type { ConversationDto } from "../bindings";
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
}) {
  const [selected, setSelected] = createSignal(NEW_FRIENDS);
  const pending = () => props.conversations.filter((c) => c.pendingPeer);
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
          badge: pending().length,
          active: selected() === NEW_FRIENDS,
          onSelect: () => setSelected(NEW_FRIENDS),
        }}
        onSelect={setSelected}
        onChanged={props.onContactsChanged}
        onRemoved={props.onRemoved}
      />
      <main class="flex min-w-0 flex-1 flex-col overflow-y-auto bg-[var(--bg-app)]">
        <Show when={selectedContact()} fallback={<NewFriendsPanel conversations={pending()} onContactsChanged={props.onContactsChanged} />}>
          {(contact) => (
            <ContactCard
              conversation={contact()}
              onSendMessage={() => props.onSelect(contact().groupId)}
              onChanged={props.onContactsChanged}
            />
          )}
        </Show>
      </main>
    </div>
  );
}
