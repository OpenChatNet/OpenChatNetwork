import { Show } from "solid-js";
import { avatarPicture, avatarTone, initialOf } from "../avatar";

/**
 * One avatar: the picture stored for this id, or a tone tile with the
 * first character of the name. The tone follows the id, so a contact
 * keeps their colour in the list, the header and the bubbles.
 */
export default function Avatar(props: {
  id: string;
  name: string;
  size?: number;
  round?: boolean;
  class?: string;
}) {
  const size = () => props.size ?? 42;
  const picture = () => avatarPicture(props.id);
  return (
    <span
      data-testid="avatar"
      role="img"
      aria-label={props.name}
      class={`pointer-events-none inline-flex flex-shrink-0 select-none items-center justify-center overflow-hidden bg-[var(--av-bg)] font-semibold text-[var(--av-fg)] av-tone-${avatarTone(props.id)} ${
        props.round ? "rounded-full" : "rounded-[10px]"
      } ${props.class ?? ""}`}
      style={{ width: `${size()}px`, height: `${size()}px`, "font-size": `${Math.max(12, Math.round(size() * 0.4))}px` }}
    >
      <Show when={picture()} fallback={initialOf(props.name)}>
        {(url) => <img src={url()} alt="" class="h-full w-full object-cover" />}
      </Show>
    </span>
  );
}
