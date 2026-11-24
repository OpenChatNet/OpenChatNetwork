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
    invoke<T>(cmd: string, args?: Record<string, unknown>): Promise<T>;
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

/** Typed invoke: rejects with CommandErrorDto-shaped values. */
export function invoke<T>(cmd: string, args?: Record<string, unknown>): Promise<T> {
  return tauri().core.invoke<T>(cmd, args);
}

// --- DTOs (camelCase wire shapes, protocol.rs) --------------------------

export interface ConversationDto {
  groupId: string;
  kind: string;
  displayName: string | null;
  pendingPeer: boolean;
  lastMessagePreview: string | null;
  lastMessageAtMs: number | null;
}

export interface TimelineItemDto {
  localSeq: number;
  body: string;
  inbound: boolean;
  state: number;
  /** Delivery acks recorded for this message (spec §8 acceptance ③). */
  acks: number;
  createdAtMs: number;
}

export interface GapSummaryDto {
  merged: number;
  gapsRemaining: boolean;
}

export interface QrMatrixDto {
  version: number;
  size: number;
  /** Row-major 0/1 modules (0 = light, 1 = dark), size * size entries. */
  cells: number[];
  cardHex: string;
}

export interface PendingInviteDto {
  groupId: string;
  createdAtMs: number;
  ttlRemainingMs: number;
}

export interface RelayViewDto {
  peerId: string;
  shortId: string;
  label: string | null;
  blocked: boolean;
  rttMs: number | null;
  role: string;
}

export interface IdentityDto {
  userId: string;
}

export interface StatusDto {
  connectedRelays: number;
  consecutiveFailures: number;
  lastError: string | null;
}

export type StartupStateDto =
  | { state: "onboarding" }
  | { state: "open" }
  | { state: "keychain_lost"; retryable: boolean };

export interface MnemonicDto {
  phrase: string;
}

/** `chat://event` payload: snake_case type tag, camelCase fields. */
export type ChatEvent =
  | { type: "message_new"; groupId: string; localSeq: number; inbound: boolean }
  | { type: "message_state"; groupId: string; localSeq: number; state: number }
  | { type: "ack_count"; groupId: string; messageId: string; acks: number }
  | { type: "gap_detected"; groupId: string; throughSequence: number }
  | { type: "conversation_updated"; groupId: string }
  | { type: "contact_joined"; groupId: string };

/** `service://fatal` payload (FatalDto). */
export interface FatalDto {
  reason: string;
}

// --- Commands (names as registered in main.rs invoke_handler) -----------

export const cmd = {
  startupState: () => invoke<StartupStateDto>("startup_state"),
  createIdentity: () => invoke<MnemonicDto>("create_identity"),
  restoreIdentity: (mnemonic: string) =>
    invoke<void>("restore_identity", { mnemonic }),
  importBackup: (mnemonic: string, backupPath: string) =>
    invoke<void>("import_backup", { mnemonic, backupPath }),
  /**
   * Native open panel. A webview `<input type="file">` hands back a `File`
   * with no path on disk (the `path` property is Electron-only), so the
   * backend received a bare file name (acceptance ⑦, 2026-11-24). This is
   * the `plugin:dialog|open` command the official dialog plugin's JS
   * wrapper calls, invoked directly to stay dependency-free; needs the
   * dialog plugin registered in main.rs and `dialog:allow-open` in the
   * capability. Resolves to the absolute path, or null when cancelled.
   */
  pickBackupFile: (filterName: string) =>
    invoke<string | null>("plugin:dialog|open", {
      options: {
        multiple: false,
        directory: false,
        filters: [{ name: filterName, extensions: ["ocnbk"] }],
      },
    }),

  conversations: () => invoke<ConversationDto[]>("conversations"),
  timeline: (groupId: string) =>
    invoke<TimelineItemDto[]>("timeline", { groupId }),
  sendMessage: (groupId: string, body: string) =>
    invoke<number>("send_message", { groupId, body }),
  renameConversation: (groupId: string, displayName: string) =>
    invoke<void>("rename_conversation", { groupId, displayName }),
  resolveGap: (groupId: string) =>
    invoke<GapSummaryDto>("resolve_gap", { groupId }),

  myQr: () => invoke<QrMatrixDto>("my_qr"),
  addContact: (cardHex: string) => invoke<string>("add_contact", { cardHex }),
  pendingInvites: () => invoke<PendingInviteDto[]>("pending_invites"),
  resendInvites: () => invoke<number>("resend_invites"),

  relayPanel: () => invoke<RelayViewDto[]>("relay_panel"),
  measureRtt: (peerId: string) => invoke<number>("measure_rtt", { peerId }),
  setRelayBlocked: (peerId: string, blocked: boolean) =>
    invoke<void>("set_relay_blocked", { peerId, blocked }),

  identityInfo: () => invoke<IdentityDto>("identity_info"),
  exportBackup: (outPath: string) => invoke<number>("export_backup", { outPath }),
  serviceStatus: () => invoke<StatusDto>("service_status"),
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
