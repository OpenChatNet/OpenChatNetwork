import { For, Show, createEffect, createSignal, onCleanup } from "solid-js";
import { avatarTone } from "../avatar";
import { cmd, type GroupMemberDto } from "../bindings";
import { usePicture, userSource } from "../pictures";
import Avatar from "./Avatar";

/** The most a composite shows: a 3x3, like the reference apps. */
const MAX_CELLS = 9;

/** Columns for `count` members: 2x2 at the least, 3x2 from five, 3x3 from seven. */
export function gridColumns(count: number): number {
  return count <= 4 ? 2 : 3;
}

/** Rows for `count` members (see `gridColumns`). */
export function gridRows(count: number): number {
  return count <= 6 ? 2 : 3;
}

function MemberPicture(props: { member: GroupMemberDto; size: number }) {
  const url = usePicture(() => userSource(props.member.userId, props.member.avatarUpdatedAtMs));
  return <Avatar id={props.member.userId} name={props.member.name} size={props.size} pictureUrl={url()} class="rounded-none" />;
}

/**
 * A group's tile: the members' pictures in a grid of square cells, in roster
 * order. The grid is never smaller than 2x2 and every cell is square, so
 * the pictures are never stretched: the cells a short roster leaves are
 * filled with the group's tone. With no roster to show (not read yet, or
 * the shell refused) the tile is the group icon.
 */
export default function GroupAvatar(props: {
  groupId: string;
  /** Changes when the roster may have: a member joined or left. */
  memberCount: number;
  size?: number;
  class?: string;
}) {
  const size = () => props.size ?? 42;
  const [roster, setRoster] = createSignal<GroupMemberDto[] | null>(null);
  let lastGroup = "";
  createEffect(() => {
    const id = props.groupId;
    // The count is what this effect tracks: a join or a leave re-reads.
    props.memberCount;
    // Another group's tile through the same component: nothing of the old roster shows meanwhile.
    if (id !== lastGroup) {
      lastGroup = id;
      setRoster(null);
    }
    let alive = true;
    cmd.groupMembers(id).then(
      (members) => void (alive && setRoster(members)),
      (err) => console.warn("group roster not read:", err),
    );
    onCleanup(() => void (alive = false));
  });

  const shown = () => (roster() ?? []).slice(0, MAX_CELLS);
  const cols = () => gridColumns(shown().length);
  const rows = () => gridRows(shown().length);
  // One pixel of frame and one between cells: the cell edge inside it.
  const cell = () => Math.max(8, Math.floor((size() - cols() - 1) / cols()));

  return (
    <Show when={shown().length > 0} fallback={<Avatar id={props.groupId} name="" size={size()} class={props.class} group />}>
      <span
        data-testid="group-avatar"
        data-cols={cols()}
        data-rows={rows()}
        role="img"
        class={`grid gap-px overflow-hidden rounded-[10px] bg-[var(--av-bg)] p-px av-tone-${avatarTone(props.groupId)} ${props.class ?? ""}`}
        style={{ width: `${size()}px`, height: `${size()}px`, "grid-template-columns": `repeat(${cols()}, 1fr)`, "grid-template-rows": `repeat(${rows()}, 1fr)` }}
      >
        <For each={shown()}>
          {(m) => (
            <span data-testid="group-avatar-cell" class="flex items-center justify-center overflow-hidden">
              <MemberPicture member={m} size={cell()} />
            </span>
          )}
        </For>
        <For each={Array(cols() * rows() - shown().length)}>{() => <span data-testid="group-avatar-cell" />}</For>
      </span>
    </Show>
  );
}
