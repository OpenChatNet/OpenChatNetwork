import { Show } from "solid-js";
import type { ConversationDto } from "../bindings";
import { conversationSource, usePicture } from "../pictures";
import Avatar from "./Avatar";
import GroupAvatar from "./GroupAvatar";

/** One person's picture (V1.1-B spec §6, §11.3), or their tone tile. */
function PersonalAvatar(props: { conversation: ConversationDto; name: string; size?: number; round?: boolean; class?: string }) {
  const url = usePicture(() => conversationSource(props.conversation));
  return <Avatar id={props.conversation.groupId} name={props.name} size={props.size} round={props.round} class={props.class} pictureUrl={url()} />;
}

/**
 * The picture one conversation shows now: the one chosen for the contact
 * on this device, else the one their profile synced, else the tone tile.
 * The cache follows the conversation's two stamps, so a list row, the
 * header and the drawer share one URL. A group (V1.2) shows its members
 * as a grid instead (`GroupAvatar`), the group icon until the roster is in.
 */
export default function ConversationAvatar(props: {
  conversation: ConversationDto;
  name: string;
  size?: number;
  round?: boolean;
  class?: string;
  group?: boolean;
}) {
  return (
    <Show when={props.group} fallback={<PersonalAvatar conversation={props.conversation} name={props.name} size={props.size} round={props.round} class={props.class} />}>
      <GroupAvatar groupId={props.conversation.groupId} memberCount={props.conversation.memberCount} size={props.size} class={props.class} />
    </Show>
  );
}
