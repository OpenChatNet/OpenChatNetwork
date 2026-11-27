import type { ConversationDto } from "../bindings";
import { conversationSource, usePicture } from "../pictures";
import Avatar from "./Avatar";

/**
 * The picture one conversation shows now (V1.1-B spec §6, §11.3): the one
 * chosen for the contact on this device, else the one their profile
 * synced, else the tone tile. The cache follows the conversation's two
 * stamps, so a list row, the header and the drawer share one URL.
 */
export default function ConversationAvatar(props: {
  conversation: ConversationDto;
  name: string;
  size?: number;
  round?: boolean;
  class?: string;
}) {
  const url = usePicture(() => conversationSource(props.conversation));
  return (
    <Avatar
      id={props.conversation.groupId}
      name={props.name}
      size={props.size}
      round={props.round}
      class={props.class}
      pictureUrl={url()}
    />
  );
}
