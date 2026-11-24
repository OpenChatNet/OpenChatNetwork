//! Tauri command shims (glue, compile-checked): decode hex/UTF-8 args,
//! send the `Command`, await the oneshot `Reply`, unwrap the expected
//! variant. Wire-level correctness is locked by the executor/protocol
//! tests; the frontend wiring is Task 6/7.
//!
//! Identity lifecycle commands are the exception (spec §2): they run
//! against the pre-pump `Lifecycle` in the managed `ShellState`, never
//! through the mpsc channel, and spawn the pump task once an identity
//! is open.

use tauri::State;

use crate::protocol::{
    id32, unhex, Command, CommandError, ConversationDto, IdentityDto, PendingInviteDto,
    QrMatrixDto, RelayViewDto, Reply, StatusDto, TimelineItemDto,
};
use crate::service::{
    decide_startup, spawn_service_task, CommandTx, MnemonicDto, ShellState, StartupStateDto,
};

/// Every shim unwraps exactly one Reply variant; anything else means the
/// executor and shim disagree (a programming error, surfaced as internal).
fn mismatch() -> CommandError {
    CommandError::new("internal", "unexpected reply variant from the executor")
}

fn bad_id(field: &str) -> CommandError {
    CommandError::new("bad_hex", format!("{field} must be 64 hex chars"))
}

// --- Identity lifecycle (pre-pump, main.rs layer; spec §2) ---------------

/// Read-only startup probe: answered before/without any pump task, never
/// through the mpsc channel. The frontend renders onboarding vs main UI
/// vs the fatal recovery screen from this.
#[tauri::command]
pub fn startup_state(state: State<'_, ShellState>) -> StartupStateDto {
    decide_startup(
        state.lifecycle.keychain.as_ref(),
        &state.lifecycle.store_path,
    )
    .into()
}

/// Re-open the persisted identity and bring the pump task up. Called
/// once per process after a successful create/restore/import.
async fn start_session(state: &ShellState, app: &tauri::AppHandle) -> Result<(), CommandError> {
    let chat = state.lifecycle.open_persisted().await?;
    spawn_service_task(chat, app.clone(), &state.cmd_tx, state.pump_deps.clone());
    Ok(())
}

/// What a post-commit session-start failure becomes (None = no event):
/// a code-like fatal reason, never the raw error. Acceptance
/// 2026-11-23: a `start_session` Err propagated through `?` swallowed
/// the one-time mnemonic — the user was locked out of an identity they
/// never saw words for. The identity is already committed at that point,
/// so the failure is downgraded to a `service://fatal` event and the
/// command still returns its payload; a restart re-opens the identity.
fn post_commit_fatal(started: &Result<(), CommandError>) -> Option<String> {
    started
        .as_ref()
        .err()
        .map(|_| "session_start_failed".to_string())
}

/// Emit the downgrade event (fire-and-forget like every other emit).
fn emit_post_commit_fatal(app: &tauri::AppHandle, started: Result<(), CommandError>) {
    use tauri::Emitter;
    if let Some(reason) = post_commit_fatal(&started) {
        let _ = app.emit("service://fatal", crate::service::FatalDto { reason });
    }
}

/// Fresh identity: the 24-word mnemonic is returned exactly once (it is
/// already persisted to the keychain by the time it reaches the UI).
#[tauri::command]
pub async fn create_identity(
    state: State<'_, ShellState>,
    app: tauri::AppHandle,
) -> Result<MnemonicDto, CommandError> {
    let _guard = state.op_lock.lock().await;
    let mnemonic = state.lifecycle.create().await?;
    emit_post_commit_fatal(&app, start_session(&state, &app).await);
    Ok(mnemonic)
}

#[tauri::command]
pub async fn restore_identity(
    state: State<'_, ShellState>,
    app: tauri::AppHandle,
    mnemonic: String,
) -> Result<(), CommandError> {
    let _guard = state.op_lock.lock().await;
    state.lifecycle.restore(&mnemonic).await?;
    emit_post_commit_fatal(&app, start_session(&state, &app).await);
    Ok(())
}

#[tauri::command]
pub async fn import_backup(
    state: State<'_, ShellState>,
    app: tauri::AppHandle,
    mnemonic: String,
    backup_path: String,
) -> Result<(), CommandError> {
    let _guard = state.op_lock.lock().await;
    state
        .lifecycle
        .import_backup(&backup_path, &mnemonic)
        .await?;
    emit_post_commit_fatal(&app, start_session(&state, &app).await);
    Ok(())
}

// --- Conversations / timeline -------------------------------------------

#[tauri::command]
pub async fn conversations(
    state: State<'_, CommandTx>,
) -> Result<Vec<ConversationDto>, CommandError> {
    match state.call(Command::Conversations).await? {
        Reply::Conversations(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn timeline(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<Vec<TimelineItemDto>, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::Timeline { group_id }).await? {
        Reply::Timeline(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn send_message(
    state: State<'_, CommandTx>,
    group_id: String,
    body: String,
) -> Result<u64, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state
        .call(Command::SendMessage {
            group_id,
            body: body.into_bytes(),
        })
        .await?
    {
        Reply::Sent { local_seq } => Ok(local_seq),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn rename_conversation(
    state: State<'_, CommandTx>,
    group_id: String,
    display_name: String,
) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state
        .call(Command::RenameConversation {
            group_id,
            display_name,
        })
        .await?
    {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn resolve_gap(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<GapSummaryDto, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::ResolveGap { group_id }).await? {
        Reply::GapResolved {
            merged,
            gaps_remaining,
        } => Ok(GapSummaryDto {
            merged,
            gaps_remaining,
        }),
        _ => Err(mismatch()),
    }
}

// --- QR contact flow ------------------------------------------------------

#[tauri::command]
pub async fn my_qr(state: State<'_, CommandTx>) -> Result<QrMatrixDto, CommandError> {
    match state.call(Command::MyQr).await? {
        Reply::Qr(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

/// `card_hex`: the scanned identity card bytes as lowercase hex.
#[tauri::command]
pub async fn add_contact(
    state: State<'_, CommandTx>,
    card_hex: String,
) -> Result<String, CommandError> {
    let card_bytes = unhex(&card_hex)?;
    match state.call(Command::AddContact { card_bytes }).await? {
        Reply::AddContact { group_id } => Ok(group_id),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn pending_invites(
    state: State<'_, CommandTx>,
) -> Result<Vec<PendingInviteDto>, CommandError> {
    match state.call(Command::PendingInvites).await? {
        Reply::PendingInvites(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn resend_invites(state: State<'_, CommandTx>) -> Result<u64, CommandError> {
    match state.call(Command::ResendInvites).await? {
        Reply::Resent { attempted } => Ok(attempted),
        _ => Err(mismatch()),
    }
}

// --- Relay panel ----------------------------------------------------------

#[tauri::command]
pub async fn relay_panel(state: State<'_, CommandTx>) -> Result<Vec<RelayViewDto>, CommandError> {
    match state.call(Command::RelayPanel).await? {
        Reply::RelayPanel(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn measure_rtt(
    state: State<'_, CommandTx>,
    peer_id: String,
) -> Result<u64, CommandError> {
    let peer_id = id32(&peer_id).map_err(|_| bad_id("peer_id"))?;
    match state.call(Command::MeasureRtt { peer_id }).await? {
        Reply::Rtt { rtt_ms } => Ok(rtt_ms),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn set_relay_blocked(
    state: State<'_, CommandTx>,
    peer_id: String,
    blocked: bool,
) -> Result<(), CommandError> {
    let peer_id = id32(&peer_id).map_err(|_| bad_id("peer_id"))?;
    match state
        .call(Command::SetRelayBlocked { peer_id, blocked })
        .await?
    {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

// --- Identity / backup / status ------------------------------------------

#[tauri::command]
pub async fn identity_info(state: State<'_, CommandTx>) -> Result<IdentityDto, CommandError> {
    match state.call(Command::IdentityInfo).await? {
        Reply::Identity(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn export_backup(
    state: State<'_, CommandTx>,
    out_path: String,
) -> Result<u64, CommandError> {
    match state.call(Command::ExportBackup { out_path }).await? {
        Reply::Backup { bytes } => Ok(bytes),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn service_status(state: State<'_, CommandTx>) -> Result<StatusDto, CommandError> {
    match state.call(Command::ServiceStatus).await? {
        Reply::Status(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

/// resolve_gap outcome (camelCase on the wire).
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GapSummaryDto {
    pub merged: u32,
    pub gaps_remaining: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn post_commit_session_failure_downgrades_to_fatal_reason_not_error() {
        // Success: no event.
        assert_eq!(post_commit_fatal(&Ok(())), None);
        // Failure: a coded reason only — the raw error (which could carry
        // keychain/store detail) never reaches the event payload.
        let reason = post_commit_fatal(&Err(CommandError::new("internal", "boom")));
        assert_eq!(reason.as_deref(), Some("session_start_failed"));
    }
}
