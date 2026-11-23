// Pure display-mapping helpers (no policy decisions live here):
// labels for message relay states, id shortening, invite TTL and
// resend copy. All strings are locked by mapping.test.ts.

/** Delivery state labels R0/R1/R2/R4 (ruling: unknown states -> "·"). */
export function stateLabel(state: number): string {
  switch (state) {
    case 0:
      return "发送中";
    case 1:
      return "已发出";
    case 2:
      return "多节点已存";
    case 4:
      return "已送达";
    default:
      return "·";
  }
}

/** first8...last8 shortening for 64-char hex ids. */
export function shortHex(hex: string): string {
  return `${hex.slice(0, 8)}...${hex.slice(-8)}`;
}

/**
 * Invite TTL as user copy. The remaining milliseconds are computed in
 * Rust from the shared INVITE_TTL_MS; this only formats (never
 * recomputes policy). 0 (or less) -> expired.
 */
export function ttlText(ttlRemainingMs: number): string {
  if (ttlRemainingMs <= 0) return "已过期";
  const minutes = Math.ceil(ttlRemainingMs / 60_000);
  return `${minutes} 分钟后过期`;
}

/**
 * Resend result copy: attempts only, never delivery promises
 * (spec M5.2-#1).
 */
export function resendCopy(attempted: number): string {
  return `已尝试重发邀请 ${attempted} 次`;
}

/**
 * Relay routing-role chip label (R14). The role string arrives from
 * Rust ("primary" | "backup" | ""), derived from the send-relay order
 * — it is a local routing derivation, not a property of the relay
 * node. "" means the relay is outside the current send set and renders
 * no chip.
 */
export function roleLabel(role: string): string {
  switch (role) {
    case "primary":
      return "主中继";
    case "backup":
      return "备用中继";
    default:
      return "";
  }
}

/**
 * Recovery-screen error copy for identity lifecycle commands (I3). The
 * typed `identity_mismatch` code (wrong-but-valid phrase over an existing
 * store — the store is NOT re-keyed and stays intact) gets dedicated
 * copy; every other code falls back to the raw message from Rust.
 */
export function lifecycleErrorCopy(code: string, fallback: string): string {
  switch (code) {
    case "identity_mismatch":
      return "助记词与本地数据不匹配：请核对该设备最初使用的 24 词助记词，或改用 OCNBK001 备份恢复。本地数据未被改动。";
    default:
      return fallback;
  }
}
