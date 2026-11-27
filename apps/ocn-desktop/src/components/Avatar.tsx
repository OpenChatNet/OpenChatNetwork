import { Show, createSignal } from "solid-js";
import { avatarTone, initialOf } from "../avatar";

/**
 * One avatar: the picture handed in as an object URL, or a tone tile with
 * the first character of the name. The tone follows the id, so a contact
 * keeps their colour in the list, the header and the bubbles.
 */
export default function Avatar(props: {
  id: string;
  name: string;
  size?: number;
  round?: boolean;
  class?: string;
  /** The object URL of the picture to show; null (or absent) for the tone tile. */
  pictureUrl?: string | null;
}) {
  const size = () => props.size ?? 42;
  // A URL the page cannot decode (a picture that passed every header
  // check and is still broken, spec §9) shows the tone — for that URL only.
  const [failed, setFailed] = createSignal<string | null>(null);
  const stored = () => (props.pictureUrl === failed() ? null : (props.pictureUrl ?? null));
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
      <Show when={stored()} fallback={initialOf(props.name)}>
        {(url) => (
          <img src={url()} alt="" onError={() => setFailed(url())} class="h-full w-full object-cover" />
        )}
      </Show>
    </span>
  );
}
