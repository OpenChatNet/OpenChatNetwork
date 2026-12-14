// Typed wrappers over the Tauri IPC boundary. Every command and DTO
// here mirrors `src-tauri/src/protocol.rs` / `commands.rs` — the Rust
// side serializes camelCase and Tauri 2 expects camelCase argument
// keys (its command macro defaults to ArgumentCase::Camel), so all
// keys below are camelCase. No @tauri-apps/api dependency: the shell
// injects the global API bundle (app.withGlobalTauri), which we
// consume through the minimal typed surface below.

/** Wire error from the Rust side (`CommandError`, protocol.rs). */
export interface CommandErrorDto {
  code: string;
  message: string;
}

// --- Minimal surface of the injected global API -------------------------

interface TauriGlobal {
  core: {
    /** `args` may be raw bytes (V1.3 spec §8.1): they go as the request body, `options.headers` as request headers. */
    invoke<T>(
      cmd: string,
      args?: Record<string, unknown> | ArrayBuffer | Uint8Array,
      options?: { headers?: Record<string, string> },
    ): Promise<T>;
  };
  /** `window.getCurrentWindow()` (synchronous); only what the entry point needs to reveal the window. */
  window?: {
    getCurrentWindow(): {
      setBackgroundColor(color: string): Promise<void>;
      show(): Promise<void>;
    };
  };
  event: {
    listen<T>(
      event: string,
      handler: (payload: { payload: T }) => void,
    ): Promise<() => void>;
  };
}

declare global {
  interface Window {
    __TAURI__?: TauriGlobal;
  }
}

function tauri(): TauriGlobal {
  const api = window.__TAURI__;
  if (!api) {
    // Outside the Tauri shell (e.g. a plain browser): fail loudly
    // instead of half-working on mock data.
    throw new Error("Tauri global API unavailable");
  }
  return api;
}

type LockedHandler = () => void;
let lockedHandler: LockedHandler | null = null;

/**
 * Called whenever a command is rejected with `locked` (§4.5): the event
 * `app://locked` is the fast path, this is the self-healing one. The
 * commands that are legal while locked never reject with `locked`.
 */
export function onLockedError(handler: LockedHandler | null): void {
  lockedHandler = handler;
}

export function isLockedError(err: unknown): boolean {
  return errorCode(err) === "locked";
}

/** Typed invoke: rejects with CommandErrorDto-shaped values. */
export function invoke<T>(
  cmd: string,
  args?: Record<string, unknown> | ArrayBuffer | Uint8Array,
  options?: { headers?: Record<string, string> },
): Promise<T> {
  return tauri().core.invoke<T>(cmd, args, options).catch((err: unknown) => {
    if (isLockedError(err)) {
      try {
        lockedHandler?.();
      } catch {
        // The handler is a courtesy call; the original rejection wins.
      }
    }
    throw err;
  });
}

/** Bytes as the request body, the metadata as headers (V1.3 spec §8.1). Tauri sets the content type itself. */
export function invokeRaw<T>(cmd: string, bytes: Uint8Array, headers: Record<string, string>): Promise<T> {
  return invoke<T>(cmd, bytes, { headers });
}

/** A command answering bytes (`media_data`, `sticker_data`): what is neither JSON nor text comes back as an ArrayBuffer. */
export async function invokeBytes(cmd: string, args?: Record<string, unknown>): Promise<Uint8Array> {
  const body = await invoke<ArrayBuffer | Uint8Array>(cmd, args);
  return body instanceof Uint8Array ? body : new Uint8Array(body);
}

// --- DTOs (camelCase wire shapes, protocol.rs) --------------------------

export interface ConversationDto {
  groupId: string;
  kind: string;
  /** The name the list shows: remark, then the synced nickname, then the short id. */
  displayName: string | null;
  /** The local remark alone; null when there is none. */
  remark: string | null;
  pendingPeer: boolean;
  lastMessagePreview: string | null;
  /** The last row is a line the UI words itself: the "invite accepted" line (2026-11-29), a group invite card, a group system line (V1.2), or inline media (V1.3) — not a message. */
  lastMessageKind: "invite_accepted" | "group_invite" | "system" | MediaKindDto | "file" | "picture_file" | null;
  /** Direction of that line: true = the peer accepted, false = this side did. */
  lastMessageInbound: boolean | null;
  lastMessageAtMs: number | null;
  /** When the pending invite stops being acceptable; null once the chat is established. */
  inviteExpiresAtMs: number | null;
  /** The other side of a DM; null for a group. */
  peerUserId: string | null;
  /** Stamp of the peer's synced profile; null when nothing is synced. */
  profileUpdatedAtMs: number | null;
  /** Stamp of the picture chosen for this contact here; null when there is none. */
  localAvatarUpdatedAtMs: number | null;
  /** This side's ticket ran out and only a new contact can restore the chat: the chat page shows the line and the jump. */
  ticketExpired: boolean;
  /** Off the chats list (spec 2026-11-28 §3.2): `conversations` still returns it; the chats page filters, Contacts shows it. */
  hidden: boolean;
  // --- Groups (V1.2 spec §6.4). A DM's values: 0, false, 0, null, null.
  /** Members right now; the list titles a group `name (N)`. */
  memberCount: number;
  /** This side created the group (the effective ticket's issuer). */
  isOwner: boolean;
  /** `REMOVED_*`: 0 still in, 1 kicked, 2 dissolved, 3 leaving (R27 — the leave proposal is queued, waiting for the owner's covering commit). */
  removed: number;
  /** Who sent the last message, or who acted on the last line: the list's prefix in a group. */
  lastMessageSenderName: string | null;
  /** The last row is a system line: its `SYSTEM_EVENT_*`. */
  lastMessageSystemEvent: number | null;
}

export interface TimelineItemDto {
  localSeq: number;
  /** `invite_accepted` (2026-11-29), a group invite card, a system line (V1.2): no body the UI shows, never a bubble. */
  kind: "chat" | "invite_accepted" | "group_invite" | "system";
  body: string;
  inbound: boolean;
  state: number;
  /** Delivery acks recorded for this message (spec §8 acceptance ③). Always 0 in a group. */
  acks: number;
  /** A picture, a sticker or a voice note rides the row instead of text (V1.3 spec §8.2): `body` is empty. */
  media: MediaMetaDto | null;
  /** A file or an original picture rides the row instead of text (docs/15 §8.1): `body` is empty. */
  attachment: AttachmentDto | null;
  createdAtMs: number;
  // --- Groups (V1.2 spec §6.2 / §7.1). Null on a DM's rows.
  /** The MLS-authenticated sender (hex); on a system line, who acted. */
  senderUserId: string | null;
  /** Remark > synced nickname > short id. */
  senderName: string | null;
  /** The sender's picture stamp (the picture cache's key); null = none synced. */
  senderAvatarUpdatedAtMs: number | null;
  /** Kind `group_invite`: the card. */
  groupInvite: GroupInviteDto | null;
  /** Kind `system`: `SYSTEM_EVENT_*` (0 created, 1 joined, 2 left, 3 removed, 4 renamed, 5 dissolved, 6 member_joined). */
  systemEvent: number | null;
  /** Kind `system`: who did it (hex). */
  actorUserId: string | null;
  /** Kind `system`: their name as this side shows it. */
  actorName: string | null;
  /** Kind `system`, renamed only: the old name. */
  fromName: string | null;
  /** Kind `system`, renamed only: the new name. `body` is empty on a system row — never its protobuf bytes (fix 2). */
  newName: string | null;
}

/** Inline media on a chat row (V1.3 spec §8.2). */
export type MediaKindDto = "image" | "sticker" | "voice";

export interface MediaMetaDto {
  kind: MediaKindDto;
  mime: string;
  /** Null on a voice note. */
  width: number | null;
  height: number | null;
  /** Milliseconds; null on a picture and a sticker. */
  durationMs: number | null;
}

/** A file message's facts for the card (docs/15 §7.2). */
export interface AttachmentDto {
  name: string;
  mime: string;
  plainSize: number;
  /** A plain file, or a picture sent as its original (then it has a thumb). */
  kind: "file" | "image";
  /** `expired`: not on this device and past its time on the relays; computed by the shell at read time. */
  state: "uploading" | "remote" | "downloading" | "ready" | "failed" | "expired";
  transferredBytes: number;
  /** 0 until the relays have the file. */
  expiresAtMs: number;
  /** 0 while nothing has failed. */
  failCode: number;
  /** Over the relay limit, so it only travels by LAN direct transfer (spec 2026-12-12 §8). */
  directOnly: boolean;
  /** On a row this device sent: peers that reported having the file. */
  receivedBy: number;
  /** On a row this device sent: the group's other members at read time. */
  memberCount: number;
  /** The thumb's mime (`media_data` answers its bytes); null without a thumb. */
  thumbMime: string | null;
}

/** What `attachment_info` answers for a picked file. */
export interface AttachmentInfoDto {
  name: string;
  mime: string;
  size: number;
}

export interface StickerInfoDto {
  stickerId: number;
  mime: string;
  width: number;
  height: number;
  addedAtMs: number;
}

export interface StickerAddedDto {
  stickerId: number;
  /** False when the very same bytes were already in the library. */
  added: boolean;
}

/** A group invite card on a DM's timeline (V1.2 spec §4.3). `status`: 0 pending, 1 requested, 2 joined, 3 declined, 4 unresponsive. */
export interface GroupInviteDto {
  targetGroupId: string;
  groupName: string;
  inviterName: string;
  status: number;
}

/** One member of a group (`group_members`, V1.2 spec §7.1). */
export interface GroupMemberDto {
  userId: string;
  devicePk: string;
  leafIndex: number;
  /** Remark > synced nickname > short id. */
  name: string;
  /** Their synced picture stamp, for `user_picture`. */
  avatarUpdatedAtMs: number | null;
  isSelf: boolean;
  /** The one whose ticket the group runs on: the drawer's "Owner" badge. */
  isOwner: boolean;
}

export interface GapSummaryDto {
  merged: number;
  gapsRemaining: boolean;
}

/** One conversation whose relay cursor carries a gap. */
export interface GapEntryDto {
  groupId: string;
  throughSequence: number;
}

/** What the gap bar shows after a start or an unlock: a store read. */
export interface GapStateDto {
  gaps: GapEntryDto[];
}

export interface QrMatrixDto {
  version: number;
  size: number;
  /** Row-major 0/1 modules (0 = light, 1 = dark), size * size entries. */
  cells: number[];
  /** When the card's invite ticket runs out. */
  expiresAtMs: number;
  cardHex: string;
}

/** Which card to show (spec 2026-11-29 §9). */
export type CardValidity = "short" | "long";

export interface PendingInviteDto {
  groupId: string;
  createdAtMs: number;
  ttlRemainingMs: number;
}

/** `invite_requests` row (spec 2026-11-29 §6). */
export interface InviteRequestDto {
  /** "welcome": an old-flow invite; "request": a friend application. */
  kind: "welcome" | "request";
  senderDevicePk: string;
  /** Eight hex chars, as `display_name_for`: the inviter's user id, or the device key without a valid card. */
  shortId: string;
  inviterUserId: string | null;
  nickname: string | null;
  /** The words an application came with; null for a welcome or none. */
  greeting: string | null;
  createdAtMs: number;
  status: "pending" | "declined";
}

/** One application we sent (spec 2026-11-29 §9). */
export interface ContactRequestOutDto {
  targetDevicePk: string;
  targetUserId: string;
  /** Eight hex chars of the user id, as every list shows it. */
  shortId: string;
  nickname: string | null;
  createdAtMs: number;
}

export type BootstrapViewDto = {
  /** "env" (read-only, it wins over the file), "file" or "builtIn". */
  source: "env" | "file" | "builtIn";
  text: string;
  /** The file's first effective line is `replace`: the built-in seed relay is not dialled (intranet deployments). */
  replacesSeed: boolean;
};

export interface BootstrapSaveDto {
  invalidLines: number[];
}

export interface RelayViewDto {
  peerId: string;
  shortId: string;
  label: string | null;
  blocked: boolean;
  /** An established connection to the relay right now. */
  connected: boolean;
  /** The last probe's latency; null when the relay did not answer or the sample expired. */
  rttMs: number | null;
  role: string;
  /** Found on the local network (mDNS), not through the public relays; the page tags it. */
  lan: boolean;
}

export interface IdentityDto {
  userId: string;
  /** Whether the user confirmed an offline copy of the phrase (§7.3). */
  backupConfirmed: boolean;
  /** The own nickname; null while the default name is in use. */
  nickname: string | null;
  /** Stamp of the own profile; null until it was first set. */
  profileUpdatedAtMs: number | null;
}

/** A picture on the wire: `bytes` is a JSON number array. */
export interface PictureDto {
  mime: string;
  bytes: number[];
}

export type PictureIn = PictureDto;

/** Why `unlock` cannot run here, straight from `AppStateDto.auth`. */
export type AuthAvailability =
  | "available"
  | "unsupported"
  | "no_passcode"
  | "locked_out"
  | "unknown";

/** The lock state, readable while locked (§4.6). */
export interface AppStateDto {
  locked: boolean;
  /** 0 = off, otherwise 5 or 15. */
  idleLockMinutes: number;
  auth: AuthAvailability;
}

export interface StatusDto {
  connectedRelays: number;
  /** A relay search is running (startup, the periodic tick, or the page's button). */
  searchingRelays: boolean;
  consecutiveFailures: number;
  lastError: string | null;
  /** LAN discovery (mDNS) is on right now. */
  lanDiscovery: boolean;
  /** The service turned it on by itself: no relay linked within the grace period. Shown, never persisted. */
  lanDiscoveryAuto: boolean;
  /** LAN direct file transfer is on right now (spec 2026-12-12 §8). */
  lanDirect: boolean;
  /** Direct-capable apps found on the LAN while the switch is on. */
  lanDirectPeers: number;
}

export type StartupStateDto =
  | { state: "onboarding" }
  | { state: "open" }
  | { state: "keychain_lost"; retryable: boolean };

export interface MnemonicDto {
  phrase: string;
  /** Whether window content protection is on while the words show. */
  protected: boolean;
}

/** `app://locked` payload. */
export interface LockedDto {
  reason: string;
}

/** `app://mnemonic-concealed` payload. */
export type ConcealedDto = { cause: "deadline" | "user" | "lock" | "creationDeadline" };

/** `app://update` payload and the answer of `check_update` / `download_update` (auto-update V1 §5.2). No state carries a path. */
export type UpdateDto =
  | { status: "idle" }
  | { status: "checking" }
  | { status: "none" }
  | { status: "available"; version: string; size: number; notesZh: string; notesEn: string }
  | { status: "downloading"; version: string; size: number; received: number }
  | { status: "ready"; version: string; size: number }
  | { status: "failed"; error: string; canDownload: boolean };

/** `chat://event` payload: snake_case type tag, camelCase fields. */
export type ChatEvent =
  | { type: "message_new"; groupId: string; localSeq: number; inbound: boolean }
  | { type: "message_state"; groupId: string; localSeq: number; state: number }
  /** An upload or download moved (docs/15 §6.5): the row's attachment is patched in place. */
  | { type: "attachment_state"; groupId: string; localSeq: number; state: number; transferredBytes: number; failCode: number }
  /** A LAN direct transfer moved (spec 2026-12-12 §8): the bytes so far and, on a sent row, who has the file. */
  | { type: "direct_state"; groupId: string; localSeq: number; transferredBytes: number; receivedBy: number }
  /** The outbound row `localSeq` carries the counter: the panel raises it in place. */
  | { type: "ack_count"; groupId: string; localSeq: number; messageId: string; acks: number }
  | { type: "gap_detected"; groupId: string; throughSequence: number }
  | { type: "conversation_updated"; groupId: string }
  | { type: "contact_joined"; groupId: string }
  /** The peer accepted our invite (2026-11-29): established; the line is in the timeline, nothing is unread. */
  | { type: "invite_accepted"; groupId: string; localSeq: number }
  /** Somebody sent us an invite; it waits in New Friends (2026-11-29). */
  | { type: "invite_received"; senderDevicePk: string }
  /** We accepted an application (spec 2026-11-29 §7.5): group exists, the applicant has not joined yet. */
  | { type: "contact_invited"; groupId: string }
  // --- Groups (V1.2 spec §3.4). None of these counts as unread.
  /** This side created a group (the reply to create_group carries the id; this is the echo). */
  | { type: "group_created"; groupId: string }
  | { type: "group_joined"; groupId: string }
  | { type: "group_left"; groupId: string }
  /** Membership, the name, or a system line changed: read the conversation and the open timeline again. */
  | { type: "group_updated"; groupId: string }
  /** An invite card landed in the DM `dmGroupId`, or its status changed (request / answer). */
  | { type: "group_invite_changed"; dmGroupId: string; targetGroupId: string }
  /** Kicked (`dissolved` false) or the owner dissolved the group; the page shows the banner. */
  | { type: "removed_from_group"; groupId: string; dissolved: boolean }
  /** The route changed; nothing for the page to do (the pump follows it). */
  | { type: "route_rotated"; groupId: string }
  | { type: "route_retired"; groupId: string; routeIdOld: string };

export const TIMELINE_PAGE = 50;
/** The most rows one read answers, whatever was asked for (commands.rs). */
export const TIMELINE_PAGE_MAX = 500;

/** `service://fatal` payload (FatalDto). */
export interface FatalDto {
  reason: string;
}

/** What one history action took (`HistoryClearedDto`, protocol.rs). */
export interface HistoryClearedDto {
  conversations: number;
  messages: number;
  bytes: number;
}

/** One conversation's history: rows and body bytes (`ChatStorageEntryDto`). */
export interface ChatStorageEntryDto {
  groupId: string;
  messages: number;
  bytes: number;
}

/** The chats list's share of the disk (`ChatStorageDto`); `dbBytes` is null without a database file. */
export interface ChatStorageDto {
  /** Established conversations that have a row, largest first. */
  entries: ChatStorageEntryDto[];
  chatBytes: number;
  dbBytes: number | null;
}

/** What scanning a card led to (spec 2026-11-29 §7.1): an invite out, or
 *  an application out to the holder of a new-format card. */
export type AddContactOutcome = { kind: "invited"; groupId: string } | { kind: "requested"; userId: string };

// --- Commands (names as registered in main.rs invoke_handler) -----------

export const cmd = {
  startupState: () => invoke<StartupStateDto>("startup_state"),
  createIdentity: () => invoke<MnemonicDto>("create_identity"),
  restoreIdentity: (mnemonic: string) =>
    invoke<void>("restore_identity", { mnemonic }),
  importBackup: (mnemonic: string, backupPath: string) =>
    invoke<void>("import_backup", { mnemonic, backupPath }),

  // --- App lock (V1.1-A). `reason` is the localized prompt text. ---
  appState: () => invoke<AppStateDto>("app_state"),
  unlock: (reason: string) => invoke<void>("unlock", { reason }),
  lockNow: () => invoke<void>("lock_now"),
  touchActivity: () => invoke<void>("touch_activity"),
  revealMnemonic: (reason: string) => invoke<MnemonicDto>("reveal_mnemonic", { reason }),
  hideMnemonic: () => invoke<void>("hide_mnemonic"),
  /**
   * Native save panel for the recovery phrase file. Same direct
   * `plugin:dialog` call as `pickBackupFile`; needs `dialog:allow-save`.
   * Resolves to the chosen path, or null when cancelled.
   */
  pickPhraseFile: () => cmd.pickBackupLocation("ocn-recovery-phrase.txt"),
  exportMnemonic: (outPath: string, reason: string) =>
    invoke<string>("export_mnemonic", { outPath, reason }),
  markBackupWritten: () => invoke<void>("mark_backup_written"),
  leaveCreationPage: () => invoke<void>("leave_creation_page"),
  confirmBackup: (posA: number, posB: number, wordA: string, wordB: string, reason: string) =>
    invoke<void>("confirm_backup", { posA, posB, wordA, wordB, reason }),
  setIdleLock: (minutes: number, reason: string) =>
    invoke<void>("set_idle_lock", { minutes, reason }),
  /**
   * Native open panel. A webview `<input type="file">` hands back a `File`
   * with no path on disk (the `path` property is Electron-only), so the
   * backend received a bare file name (acceptance ⑦, 2026-11-24). This is
   * the `plugin:dialog|open` command the official dialog plugin's JS
   * wrapper calls, invoked directly to stay dependency-free; needs the
   * dialog plugin registered in main.rs and `dialog:allow-open` in the
   * capability. Resolves to the absolute path, or null when cancelled.
   */
  /** The native save panel, offered `fileName`; null when cancelled. */
  pickBackupLocation: (fileName: string) =>
    invoke<string | null>("plugin:dialog|save", { options: { defaultPath: fileName } }),
  pickBackupFile: (filterName: string) =>
    invoke<string | null>("plugin:dialog|open", {
      options: {
        multiple: false,
        directory: false,
        filters: [{ name: filterName, extensions: ["ocnbk"] }],
      },
    }),

  conversations: () => invoke<ConversationDto[]>("conversations"),
  /** Rows per timeline read: the newest page, then the page before it. */
  timeline: (groupId: string, beforeSeq: number | null = null, limit = TIMELINE_PAGE) =>
    invoke<TimelineItemDto[]>("timeline", { groupId, beforeSeq, limit }),
  sendMessage: (groupId: string, body: string) =>
    invoke<number>("send_message", { groupId, body }),
  /** Send a message that failed again (acceptance 2026-11-28); answers its localSeq. */
  retryMessage: (localSeq: number) => invoke<number>("retry_message", { localSeq }),
  renameConversation: (groupId: string, displayName: string) =>
    invoke<void>("rename_conversation", { groupId, displayName }),
  /** Set the own nickname and/or picture: both come from this call alone (null = none). */
  setOwnProfile: (nickname: string | null, avatar: PictureIn | null) =>
    invoke<IdentityDto>("set_own_profile", { nickname, avatar }),
  /** Set or clear the picture chosen for one contact here (local only). */
  setContactAvatar: (groupId: string, avatar: PictureIn | null) =>
    invoke<ConversationDto>("set_contact_avatar", { groupId, avatar }),
  /** The picture one conversation shows now: the local one, else the synced one. */
  conversationPicture: (groupId: string) =>
    invoke<PictureDto | null>("conversation_picture", { groupId }),
  /** The own picture, null while none is set. Legal while locked: the lock screen shows it. */
  ownPicture: () => invoke<PictureDto | null>("own_picture"),
  /** 64 lowercase hex chars: who is in the conversation, hashed. Both sides derive the same. */
  sessionFingerprint: (groupId: string) =>
    invoke<string>("session_fingerprint", { groupId }),
  resolveGap: (groupId: string) =>
    invoke<GapSummaryDto>("resolve_gap", { groupId }),
  gapState: () => invoke<GapStateDto>("gap_state"),

  myQr: (validity: CardValidity) => invoke<QrMatrixDto>("my_qr", { validity }),
  /** `greeting`: the optional words sent with an application (null for none). */
  addContact: (cardHex: string, greeting?: string) =>
    invoke<AddContactOutcome>("add_contact", { cardHex, greeting: greeting ?? null }),
  pendingInvites: () => invoke<PendingInviteDto[]>("pending_invites"),
  resendInvites: () => invoke<number>("resend_invites"),
  /** Remove a not-yet-accepted invite and its conversation (local only). */
  removePendingInvite: (groupId: string) => invoke<void>("remove_pending_invite", { groupId }),

  /** The invite requests waiting in New Friends (spec 2026-11-29 §6). */
  inviteRequests: () => invoke<InviteRequestDto[]>("invite_requests"),
  /** Join the group of a pending request; answers the events of the join. */
  acceptInvite: (senderDevicePk: string) => invoke<ChatEvent[]>("accept_invite", { senderDevicePk }),
  /** Decline a pending request. Silent: nothing is sent. */
  declineInvite: (senderDevicePk: string) => invoke<void>("decline_invite", { senderDevicePk }),
  /** Remove a declined request from the list for good. */
  deleteInviteRequest: (senderDevicePk: string) => invoke<void>("delete_invite_request", { senderDevicePk }),

  /** The applications we sent that nobody answered yet (spec 2026-11-29 §9). */
  contactRequests: () => invoke<ContactRequestOutDto[]>("contact_requests"),
  /** Withdraw an application: its KeyPackage opens no Welcome from now on. */
  cancelContactRequest: (targetDevicePk: string) => invoke<void>("cancel_contact_request", { targetDevicePk }),

  /** Clear the stored history of the given conversations (spec 2026-11-28 §5.1); answers what went. */
  clearHistory: (groupIds: string[]) =>
    invoke<HistoryClearedDto>("clear_history", { groupIds }),
  /** Clear their history and take them off the chats list (spec §3.2). */
  deleteConversations: (groupIds: string[]) =>
    invoke<HistoryClearedDto>("delete_conversations", { groupIds }),
  /** Delete a contact: every chat with them and the history (2026-11-29). */
  deleteContact: (groupId: string) =>
    invoke<HistoryClearedDto>("delete_contact", { groupId }),
  /** Put one conversation back on the chats list (Send a Message on the contact card). */
  showConversation: (groupId: string) =>
    invoke<void>("show_conversation", { groupId }),
  /** What every conversation's history takes on disk (spec §3.4). */
  chatStorage: () => invoke<ChatStorageDto>("chat_storage"),

  // --- Groups (V1.2 spec §7.1). ---
  /** A group with the established contacts `memberUserIds`; answers its id. */
  createGroup: (name: string, memberUserIds: string[]) =>
    invoke<string>("create_group", { name, memberUserIds }),
  inviteToGroup: (groupId: string, memberUserId: string) =>
    invoke<void>("invite_to_group", { groupId, memberUserId }),
  /** Ask the owner of `targetGroupId` to add us (Join on the invite card). */
  requestGroupJoin: (targetGroupId: string) =>
    invoke<void>("request_group_join", { targetGroupId }),
  cancelGroupJoin: (targetGroupId: string) =>
    invoke<void>("cancel_group_join", { targetGroupId }),
  groupMembers: (groupId: string) =>
    invoke<GroupMemberDto[]>("group_members", { groupId }),
  kickMember: (groupId: string, memberUserId: string) =>
    invoke<void>("kick_member", { groupId, memberUserId }),
  leaveGroup: (groupId: string) => invoke<void>("leave_group", { groupId }),
  dissolveGroup: (groupId: string) => invoke<void>("dissolve_group", { groupId }),
  renameGroup: (groupId: string, name: string) =>
    invoke<void>("rename_group", { groupId, name }),
  /** One group member's synced picture; null while they have none. */
  userPicture: (userId: string) =>
    invoke<PictureDto | null>("user_picture", { userId }),

  relayPanel: () => invoke<RelayViewDto[]>("relay_panel"),
  /** Search for relays now; answers at once with the panel the service has.
   *  The search runs behind the reply and reports its end as a status event. */
  discoverRelays: () => invoke<RelayViewDto[]>("discover_relays"),
  setRelayBlocked: (peerId: string, blocked: boolean) =>
    invoke<void>("set_relay_blocked", { peerId, blocked }),
  /** Take a relay that holds no link off the list; answers with the refreshed panel. */
  removeRelay: (peerId: string) => invoke<RelayViewDto[]>("remove_relay", { peerId }),

  /** The relays page's LAN discovery switch; the session persists it. The
   *  state comes back through `serviceStatus` / `service://status`. */
  setLanDiscovery: (enabled: boolean) => invoke<void>("set_lan_discovery", { enabled }),

  /** Turns LAN direct file transfer on or off and persists it (spec 2026-12-12 §8). */
  setLanDirect: (enabled: boolean) => invoke<void>("set_lan_direct", { enabled }),

  // --- Bootstrap list editor (relays page). `relays.txt` only; a save
  // takes effect at the next start. ---
  bootstrapView: () => invoke<BootstrapViewDto>("bootstrap_view"),
  /** Empty `invalidLines` means written; otherwise the 1-based line
   * numbers to fix, and nothing was written. */
  bootstrapSave: (text: string) => invoke<BootstrapSaveDto>("bootstrap_save", { text }),
  /** Back to the built-in seed relay. */
  bootstrapReset: () => invoke<void>("bootstrap_reset"),

  identityInfo: () => invoke<IdentityDto>("identity_info"),
  /** `includeHistory` false exports contacts and sessions only. The path
   *  comes back numbered when the name was already taken. */
  exportBackup: (outPath: string, includeHistory: boolean) =>
    invoke<{ bytes: number; path: string }>("export_backup", { outPath, includeHistory }),

  /** Inline media (V1.3 spec §8.1). The bytes of `send_media` and `sticker_add` travel with `invokeRaw`. */
  sendSticker: (groupId: string, stickerId: number) => invoke<number>("send_sticker", { groupId, stickerId }),
  stickerList: () => invoke<StickerInfoDto[]>("sticker_list"),
  stickerRemove: (stickerId: number) => invoke<void>("sticker_remove", { stickerId }),
  /** Copies the bytes of a received picture or voice note to `outPath`. */
  saveMedia: (localSeq: number, outPath: string) => invoke<void>("save_media", { localSeq, outPath }),
  // --- Files and original pictures (docs/15 §7.1). Only a path crosses for sending. ---
  /** The native open panel, any file; null when cancelled. */
  pickAttachment: () => invoke<string | null>("plugin:dialog|open", { options: { multiple: false, directory: false } }),
  attachmentInfo: (path: string) => invoke<AttachmentInfoDto>("attachment_info", { path }),
  /** The original of a row that is on this device; empty otherwise. */
  attachmentData: (localSeq: number) => invokeBytes("attachment_data", { localSeq }),
  saveAttachment: (localSeq: number, outPath: string) => invoke<void>("save_attachment", { localSeq, outPath }),
  serviceStatus: () => invoke<StatusDto>("service_status"),
  /** A line for the shell's log (`tauri dev` shows it; the webview's own console does not reach it). */
  pageLog: (message: string) => invoke<void>("page_log", { message }),
  /** Native macOS voice recording (`AVAudioRecorder`); non-macOS answers `unsupported`. */
  voiceStart: () => invoke<void>("voice_start"),
  voiceLevel: () => invoke<number | null>("voice_level"),
  voiceStop: () => invokeBytes("voice_stop"),
  voiceCancel: () => invoke<void>("voice_cancel"),
  /** Secure auto-update (V1 §5.3). None of the three takes an argument: the shell opens only the package it verified itself. */
  appVersion: () => invoke<string>("app_version"),
  checkUpdate: () => invoke<UpdateDto>("check_update"),
  downloadUpdate: () => invoke<UpdateDto>("download_update"),
  openInstaller: () => invoke<void>("open_installer"),
};

// --- Event wiring --------------------------------------------------------

/** Subscribe to `chat://event`; returns an unlisten function. */
export function onChatEvent(handler: (event: ChatEvent) => void): Promise<() => void> {
  return tauri().event.listen<ChatEvent>("chat://event", (e) => handler(e.payload));
}

/** Subscribe to `service://status`; returns an unlisten function. */
export function onServiceStatus(handler: (status: StatusDto) => void): Promise<() => void> {
  return tauri().event.listen<StatusDto>("service://status", (e) => handler(e.payload));
}

/** Subscribe to `service://fatal`; returns an unlisten function. */
export function onServiceFatal(handler: (fatal: FatalDto) => void): Promise<() => void> {
  return tauri().event.listen<FatalDto>("service://fatal", (e) => handler(e.payload));
}

/** Subscribe to `app://locked` (§4.4); returns an unlisten function. */
export function onLocked(handler: (payload: LockedDto) => void): Promise<() => void> {
  return tauri().event.listen<LockedDto>("app://locked", (e) => handler(e.payload));
}

/** Subscribe to `app://unlocked`; returns an unlisten function. */
export function onUnlocked(handler: () => void): Promise<() => void> {
  return tauri().event.listen<null>("app://unlocked", () => handler());
}

/** Subscribe to `app://mnemonic-concealed`; returns an unlisten function. */
export function onMnemonicConcealed(handler: (payload: ConcealedDto) => void): Promise<() => void> {
  return tauri().event.listen<ConcealedDto>("app://mnemonic-concealed", (e) => handler(e.payload));
}

/** Subscribe to `app://update`; returns an unlisten function. */
export function onUpdate(handler: (update: UpdateDto) => void): Promise<() => void> {
  return tauri().event.listen<UpdateDto>("app://update", (e) => handler(e.payload));
}

/** Shape of values rejected from `cmd.*` / `invoke` (Tauri serializes
 * the Rust CommandError struct as-is). */
export function errorMessage(err: unknown): string {
  if (err && typeof err === "object" && "message" in err) {
    const message = (err as { message?: unknown }).message;
    if (typeof message === "string" && message.length > 0) return message;
  }
  return String(err);
}

/** Stable error code from a rejected `cmd.*` call, or "" when absent
 * (CommandError.code, protocol.rs — e.g. "backup_busy"). */
export function errorCode(err: unknown): string {
  if (err && typeof err === "object" && "code" in err) {
    const code = (err as { code?: unknown }).code;
    if (typeof code === "string") return code;
  }
  return "";
}
