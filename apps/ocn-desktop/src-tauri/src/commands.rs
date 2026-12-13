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

use crate::bootstrap;
use crate::presence::{AuthPorts, Grant};
use crate::protocol::{
    hex, id32, unhex, AddContactOutcome, AppStateDto, AttachmentInfoDto, BackupExportDto,
    CardValidityDto, ChatEventDto, ChatStorageDto, Command, CommandError, ContactRequestOutDto,
    ConversationDto, GroupMemberDto, HistoryClearedDto, IdentityDto, InviteRequestDto,
    PendingInviteDto, PictureDto, PictureIn, QrMatrixDto, RelayViewDto, Reply, SpotCheck,
    StatusDto, StickerAddedDto, StickerInfoDto, TimelineItemDto,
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

fn id32_list(ids: &[String], field: &str) -> Result<Vec<[u8; 32]>, CommandError> {
    ids.iter()
        .map(|id| id32(id).map_err(|_| bad_id(field)))
        .collect()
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
async fn start_session(
    state: &ShellState,
    app: &tauri::AppHandle,
    backup_confirmed: bool,
) -> Result<(), CommandError> {
    let chat = state.lifecycle.open_persisted().await?;
    if backup_confirmed {
        // §7.3: restore and import both required the phrase, so a copy
        // exists. Written before the pump reads the settings file.
        state
            .lifecycle
            .mark_backup_confirmed(&crate::protocol::hex(&chat.core().user_id()));
    }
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
    let mut mnemonic = state.lifecycle.create().await?;
    emit_post_commit_fatal(&app, start_session(&state, &app, false).await);
    // §7.2: the pump owns the creation-page protection from here. Best
    // effort: a pump that failed to start already reported `fatal`, and
    // the words must still reach the user (with protection reported off).
    // Anything other than the protection reply is logged (kind or code
    // only — never any part of the phrase) and reported as unprotected.
    match state.cmd_tx.call(Command::BeginCreationProtection).await {
        Ok(Reply::Protection(protected)) => mnemonic.protected = protected,
        Ok(_) => {
            tracing::warn!(
                "creation protection: the pump answered with a non-protection reply; \
                 showing the words without window protection"
            );
            mnemonic.protected = false;
        }
        Err(err) => {
            tracing::warn!(
                code = %err.code,
                "creation protection: the pump refused; showing the words without window protection"
            );
            mnemonic.protected = false;
        }
    }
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
    emit_post_commit_fatal(&app, start_session(&state, &app, true).await);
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
    emit_post_commit_fatal(&app, start_session(&state, &app, true).await);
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

/// Rows in a page of a conversation's timeline: what the panel opens on.
pub const TIMELINE_PAGE: u32 = 50;
/// The most one page holds, whatever the webview asks for.
const TIMELINE_PAGE_MAX: u32 = 500;

/// One page of the timeline, oldest first: the newest `limit` rows older
/// than `beforeSeq` (null: the newest page).
#[tauri::command]
pub async fn timeline(
    state: State<'_, CommandTx>,
    group_id: String,
    before_seq: Option<u64>,
    limit: Option<u32>,
) -> Result<Vec<TimelineItemDto>, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    let limit = limit.unwrap_or(TIMELINE_PAGE).clamp(1, TIMELINE_PAGE_MAX);
    match state.call(Command::Timeline { group_id, before_seq, limit }).await? {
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

/// One ASCII request header (V1.3 spec §8.1): the metadata of a
/// raw-body command rides beside the bytes, never inside them.
fn header<'a>(request: &'a tauri::ipc::Request<'_>, name: &str) -> Result<&'a str, CommandError> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| CommandError::new("internal", format!("missing {name} header")))
}

/// A header the page may leave out (a picture carries no duration).
fn optional_header<'a>(request: &'a tauri::ipc::Request<'_>, name: &str) -> Option<&'a str> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
}

/// Take back a header the page percent-encoded with
/// `encodeURIComponent` (a path or a file name: header values are ASCII,
/// user content is not). A lone or malformed `%` is left as it stands;
/// bytes that are not UTF-8 are refused.
fn percent_decode(raw: &str) -> Option<String> {
    let source = raw.as_bytes();
    let mut bytes = Vec::with_capacity(source.len());
    let mut at = 0;
    while at < source.len() {
        let pair = source.get(at + 1..at + 3).unwrap_or_default();
        if source[at] == b'%' && pair.len() == 2 && pair.iter().all(|byte| byte.is_ascii_hexdigit())
        {
            let high = (pair[0] as char).to_digit(16).unwrap();
            let low = (pair[1] as char).to_digit(16).unwrap();
            bytes.push((high * 16 + low) as u8);
            at += 3;
        } else {
            bytes.push(source[at]);
            at += 1;
        }
    }
    String::from_utf8(bytes).ok()
}

/// A required header the page percent-encoded (`x-ocn-path`,
/// `x-ocn-name`).
fn encoded_header(request: &tauri::ipc::Request<'_>, name: &str) -> Result<String, CommandError> {
    percent_decode(header(request, name)?)
        .ok_or_else(|| CommandError::new("internal", format!("{name} header is not UTF-8")))
}

/// A whole number out of a header.
fn header_number(request: &tauri::ipc::Request<'_>, name: &str) -> Result<u32, CommandError> {
    header(request, name)?
        .parse()
        .map_err(|_| CommandError::new("internal", format!("{name} header is not a number")))
}

/// A dimension out of a header word (V1.3 spec §8.1): `0` means "not
/// applicable" — a voice note carries no frame — and maps to `None`, so
/// `check_voice` sees a dimensionless note. Any other number is `Some(n)`.
fn dim_value(name: &str, raw: &str) -> Result<Option<u32>, CommandError> {
    match raw.parse::<u32>() {
        Ok(0) => Ok(None),
        Ok(n) => Ok(Some(n)),
        Err(_) => Err(CommandError::new("internal", format!("{name} header is not a number"))),
    }
}

/// A required dimension header (`x-ocn-width` / `x-ocn-height`): leaving
/// it out is the page's mistake (`internal`), `0` is "none".
fn dim_header(request: &tauri::ipc::Request<'_>, name: &str) -> Result<Option<u32>, CommandError> {
    dim_value(name, header(request, name)?)
}

/// An optional dimension header (`x-ocn-duration-ms`): absent, or `0`,
/// is `None`.
fn optional_dim_header(
    request: &tauri::ipc::Request<'_>,
    name: &str,
) -> Result<Option<u32>, CommandError> {
    match optional_header(request, name) {
        Some(raw) => dim_value(name, raw),
        None => Ok(None),
    }
}

/// The raw body of a request. A JSON body is the page's mistake: said so.
fn body_bytes(request: &tauri::ipc::Request<'_>) -> Result<Vec<u8>, CommandError> {
    match request.body() {
        tauri::ipc::InvokeBody::Raw(bytes) => Ok(bytes.clone()),
        tauri::ipc::InvokeBody::Json(_) => Err(CommandError::new(
            "internal",
            "this command takes raw bytes",
        )),
    }
}

/// The first 16 bytes as hex: what the media gate read. An MP4 file
/// starts with a box length and `ftyp`; nothing else is written before
/// the first audio sample reaches the recorder.
fn head_hex(data: &[u8]) -> String {
    data.iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A refused picture or voice note, as one log line: the gate answers
/// before anything is stored, so the page's bytes are the only trace.
fn log_refused_media(request: &tauri::ipc::Request<'_>, err: &CommandError) {
    let body = body_bytes(request).unwrap_or_default();
    tracing::warn!(
        code = %err.code,
        mime = optional_header(request, "x-ocn-mime").unwrap_or(""),
        duration_ms = optional_dim_header(request, "x-ocn-duration-ms")
            .ok()
            .flatten()
            .unwrap_or(0),
        bytes = body.len(),
        head = %head_hex(&body),
        "send_media was refused before anything was stored"
    );
}

/// Native macOS voice recording (`AVAudioRecorder`): starts recording after
/// verifying the app is unlocked. On non-macOS this returns `unsupported` so
/// the frontend falls back to WebView2 `MediaRecorder`.
#[tauri::command]
pub async fn voice_start(
    state: State<'_, CommandTx>,
    voice: State<'_, std::sync::Arc<crate::voice::VoiceState>>,
) -> Result<(), CommandError> {
    let t0 = std::time::Instant::now();
    match state.call(Command::AppState).await? {
        Reply::AppState(dto) if dto.locked => {
            return Err(CommandError::new("locked", "app is locked"));
        }
        Reply::AppState(_) => {}
        _ => return Err(mismatch()),
    }
    let lock_ms = t0.elapsed().as_millis() as u64;
    let voice = std::sync::Arc::clone(voice.inner());
    let res = tokio::task::spawn_blocking(move || voice.start())
        .await
        .map_err(|_| CommandError::new("failed", "voice start task failed"))?;
    let total_ms = t0.elapsed().as_millis() as u64;
    if total_ms > 300 {
        tracing::warn!(lock_ms, total_ms, "voice_start latency");
    }
    res
}

/// Hardware dB level (-160..0) of the active native recording, or `None`.
#[tauri::command]
pub async fn voice_level(
    voice: State<'_, std::sync::Arc<crate::voice::VoiceState>>,
) -> Result<Option<f32>, CommandError> {
    let voice = std::sync::Arc::clone(voice.inner());
    Ok(tokio::task::spawn_blocking(move || voice.level())
        .await
        .unwrap_or(None))
}

/// Stop the active native recording and return the finalized `.m4a` bytes.
#[tauri::command]
pub async fn voice_stop(
    voice: State<'_, std::sync::Arc<crate::voice::VoiceState>>,
) -> Result<tauri::ipc::Response, CommandError> {
    let voice = std::sync::Arc::clone(voice.inner());
    let bytes = tokio::task::spawn_blocking(move || voice.stop())
        .await
        .map_err(|_| CommandError::new("failed", "voice stop task failed"))??;
    Ok(tauri::ipc::Response::new(bytes))
}

/// Discard any active native recording and remove its temp file.
#[tauri::command]
pub async fn voice_cancel(
    voice: State<'_, std::sync::Arc<crate::voice::VoiceState>>,
) -> Result<(), CommandError> {
    let voice = std::sync::Arc::clone(voice.inner());
    let _ = tokio::task::spawn_blocking(move || voice.cancel()).await;
    Ok(())
}

// --- Secure auto-update (V1 spec §5.3) -----------------------------------
// None of the three update commands takes an argument: the package that
// gets opened is the one the shell verified, never a path from the page.

/// The version the updater compares a manifest against; the About
/// section shows it.
#[tauri::command]
pub fn app_version() -> &'static str {
    crate::updater::app_version()
}

/// One manifest check. Refused while the app is locked (rule F).
#[tauri::command]
pub async fn check_update(
    state: State<'_, CommandTx>,
    updater: State<'_, std::sync::Arc<crate::updater::UpdateState>>,
) -> Result<crate::updater::UpdateDto, CommandError> {
    crate::updater::require_unlocked(&state).await?;
    let updater = std::sync::Arc::clone(updater.inner());
    tokio::task::spawn_blocking(move || updater.check())
        .await
        .map_err(|_| CommandError::new("internal", "the update check task did not finish"))
}

/// Starts the installer download and answers when it is over; progress
/// arrives as `app://update` events. Refused while the app is locked.
#[tauri::command]
pub async fn download_update(
    state: State<'_, CommandTx>,
    updater: State<'_, std::sync::Arc<crate::updater::UpdateState>>,
) -> Result<crate::updater::UpdateDto, CommandError> {
    crate::updater::require_unlocked(&state).await?;
    let updater = std::sync::Arc::clone(updater.inner());
    tokio::task::spawn_blocking(move || updater.download())
        .await
        .map_err(|_| CommandError::new("internal", "the update download task did not finish"))
}

/// Starts the verified installer. Refused while the app is locked: the
/// lock screen is no way to start an executable.
#[tauri::command]
pub async fn open_installer(
    state: State<'_, CommandTx>,
    updater: State<'_, std::sync::Arc<crate::updater::UpdateState>>,
) -> Result<(), CommandError> {
    crate::updater::require_unlocked(&state).await?;
    let updater = std::sync::Arc::clone(updater.inner());
    tokio::task::spawn_blocking(move || updater.open_installer())
        .await
        .map_err(|_| CommandError::new("internal", "the installer task did not finish"))?
}

/// A line the page wants in the shell's log (a diagnosis of a refused
/// voice take reads `tauri dev`'s output: the webview's own console
/// never reaches it). Kept short; a page cannot flood the terminal.
#[tauri::command]
pub fn page_log(message: String) {
    let line: String = message.chars().take(500).collect();
    tracing::warn!("page: {line}");
}

/// A picture or a voice note (V1.3 spec §8.1): the bytes are the body,
/// the metadata the `x-ocn-*` headers.
#[tauri::command]
pub async fn send_media(
    state: State<'_, CommandTx>,
    request: tauri::ipc::Request<'_>,
) -> Result<u64, CommandError> {
    let media = ocn_chat::ChatMedia {
        kind: header_number(&request, "x-ocn-kind")? as i32,
        mime: header(&request, "x-ocn-mime")?.to_string(),
        data: body_bytes(&request)?,
        width: dim_header(&request, "x-ocn-width")?,
        height: dim_header(&request, "x-ocn-height")?,
        duration_ms: optional_dim_header(&request, "x-ocn-duration-ms")?,
    };
    let group_id = id32(header(&request, "x-ocn-group-id")?).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::SendMedia { group_id, media }).await {
        Ok(Reply::Sent { local_seq }) => Ok(local_seq),
        Ok(_) => Err(mismatch()),
        Err(err) => {
            log_refused_media(&request, &err);
            Err(err)
        }
    }
}

#[tauri::command]
pub async fn send_sticker(
    state: State<'_, CommandTx>,
    group_id: String,
    sticker_id: i64,
) -> Result<u64, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state
        .call(Command::SendSticker {
            group_id,
            sticker_id,
        })
        .await?
    {
        Reply::Sent { local_seq } => Ok(local_seq),
        _ => Err(mismatch()),
    }
}

/// One media message's bytes as a raw body; empty when the row carries
/// none (the UI words that, spec §10 `not_found`).
#[tauri::command]
pub async fn media_data(
    state: State<'_, CommandTx>,
    local_seq: u64,
) -> Result<tauri::ipc::Response, CommandError> {
    match state.call(Command::MediaData { local_seq }).await? {
        Reply::Media(bytes) => Ok(tauri::ipc::Response::new(bytes.unwrap_or_default())),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn sticker_list(
    state: State<'_, CommandTx>,
) -> Result<Vec<StickerInfoDto>, CommandError> {
    match state.call(Command::StickerList).await? {
        Reply::Stickers(stickers) => Ok(stickers),
        _ => Err(mismatch()),
    }
}

/// One sticker's bytes as a raw body; empty when it is gone.
#[tauri::command]
pub async fn sticker_data(
    state: State<'_, CommandTx>,
    sticker_id: i64,
) -> Result<tauri::ipc::Response, CommandError> {
    match state.call(Command::StickerData { sticker_id }).await? {
        Reply::Media(bytes) => Ok(tauri::ipc::Response::new(bytes.unwrap_or_default())),
        _ => Err(mismatch()),
    }
}

/// Collect a sticker: the picture is the body, `x-ocn-mime` / `x-ocn-width`
/// / `x-ocn-height` the headers.
#[tauri::command]
pub async fn sticker_add(
    state: State<'_, CommandTx>,
    request: tauri::ipc::Request<'_>,
) -> Result<StickerAddedDto, CommandError> {
    let command = Command::StickerAdd {
        mime: header(&request, "x-ocn-mime")?.to_string(),
        width: header_number(&request, "x-ocn-width")?,
        height: header_number(&request, "x-ocn-height")?,
        bytes: body_bytes(&request)?,
    };
    match state.call(command).await? {
        Reply::StickerAdded { sticker_id, added } => Ok(StickerAddedDto { sticker_id, added }),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn sticker_remove(
    state: State<'_, CommandTx>,
    sticker_id: i64,
) -> Result<(), CommandError> {
    match state.call(Command::StickerRemove { sticker_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn save_media(
    state: State<'_, CommandTx>,
    local_seq: u64,
    out_path: String,
) -> Result<(), CommandError> {
    match state
        .call(Command::SaveMedia {
            local_seq,
            out_path,
        })
        .await?
    {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

/// The user's retry of a failed send (acceptance 2026-11-28): the row
/// goes back in flight. Answers the row's local_seq.
#[tauri::command]
pub async fn retry_message(state: State<'_, CommandTx>, local_seq: u64) -> Result<u64, CommandError> {
    match state.call(Command::RetryMessage { local_seq }).await? {
        Reply::Sent { local_seq } => Ok(local_seq),
        _ => Err(mismatch()),
    }
}

/// docs/15 §7.1. A picked file's name, mime and size.
#[tauri::command]
pub async fn attachment_info(
    state: State<'_, CommandTx>,
    path: String,
) -> Result<AttachmentInfoDto, CommandError> {
    match state.call(Command::AttachmentInfo { path }).await? {
        Reply::AttachmentInfo(info) => Ok(info),
        _ => Err(mismatch()),
    }
}

/// docs/15 §7.1. A picture's bytes for the page to make a thumb of, as a
/// raw body; empty for anything the page should send as a plain file.
#[tauri::command]
pub async fn attachment_preview(
    state: State<'_, CommandTx>,
    path: String,
) -> Result<tauri::ipc::Response, CommandError> {
    match state.call(Command::AttachmentPreview { path }).await? {
        Reply::Media(bytes) => Ok(tauri::ipc::Response::new(bytes.unwrap_or_default())),
        _ => Err(mismatch()),
    }
}

/// docs/15 §7.1. A file as a message: the thumb is the raw body, its
/// facts the `x-ocn-*` headers. Answers the row's local_seq.
#[tauri::command]
pub async fn send_attachment(
    state: State<'_, CommandTx>,
    request: tauri::ipc::Request<'_>,
) -> Result<u64, CommandError> {
    let command = Command::SendAttachment {
        group_id: id32(header(&request, "x-ocn-group-id")?).map_err(|_| bad_id("group_id"))?,
        path: encoded_header(&request, "x-ocn-path")?,
        name: encoded_header(&request, "x-ocn-name")?,
        mime: header(&request, "x-ocn-mime")?.to_string(),
        kind: header_number(&request, "x-ocn-kind")?,
        thumb: body_bytes(&request)?,
        thumb_mime: optional_header(&request, "x-ocn-thumb-mime").map(str::to_string),
    };
    match state.call(command).await {
        Ok(Reply::Sent { local_seq }) => Ok(local_seq),
        Ok(_) => Err(mismatch()),
        Err(err) => {
            tracing::warn!(
                code = %err.code,
                mime = optional_header(&request, "x-ocn-mime").unwrap_or(""),
                name = %percent_decode(optional_header(&request, "x-ocn-name").unwrap_or("")).unwrap_or_default(),
                thumb_bytes = body_bytes(&request).map(|thumb| thumb.len()).unwrap_or(0),
                "send_attachment was refused before anything was stored"
            );
            Err(err)
        }
    }
}

/// docs/15 §7.1. The plain file of a READY original picture, as a raw
/// body; empty when the row has none to show.
#[tauri::command]
pub async fn attachment_data(
    state: State<'_, CommandTx>,
    local_seq: u64,
) -> Result<tauri::ipc::Response, CommandError> {
    match state.call(Command::AttachmentData { local_seq }).await? {
        Reply::Media(bytes) => Ok(tauri::ipc::Response::new(bytes.unwrap_or_default())),
        _ => Err(mismatch()),
    }
}

/// docs/15 §7.1. Copy a READY attachment's file where the user asked.
#[tauri::command]
pub async fn save_attachment(
    state: State<'_, CommandTx>,
    local_seq: u64,
    out_path: String,
) -> Result<(), CommandError> {
    match state
        .call(Command::SaveAttachment {
            local_seq,
            out_path,
        })
        .await?
    {
        Reply::Unit => Ok(()),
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
pub async fn set_own_profile(
    state: State<'_, CommandTx>,
    nickname: Option<String>,
    avatar: Option<PictureIn>,
) -> Result<IdentityDto, CommandError> {
    match state.call(Command::SetOwnProfile { nickname, avatar }).await? {
        Reply::Identity(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn set_contact_avatar(
    state: State<'_, CommandTx>,
    group_id: String,
    avatar: Option<PictureIn>,
) -> Result<ConversationDto, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::SetContactAvatar { group_id, avatar }).await? {
        Reply::Conversation(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn conversation_picture(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<Option<PictureDto>, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::ConversationPicture { group_id }).await? {
        Reply::Picture(picture) => Ok(picture),
        _ => Err(mismatch()),
    }
}

/// The user's own picture; null while none is set. Allowed while locked:
/// the lock screen shows it in place of the app logo.
#[tauri::command]
pub async fn own_picture(state: State<'_, CommandTx>) -> Result<Option<PictureDto>, CommandError> {
    match state.call(Command::OwnPicture).await? {
        Reply::Picture(picture) => Ok(picture),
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

/// 64 lowercase hex chars: the digest of who is in the conversation.
/// Every conversation whose relay cursor carries a gap (the gap bar
/// after a start or an unlock); a store read, no network.
#[tauri::command]
pub async fn gap_state(state: State<'_, CommandTx>) -> Result<GapStateDto, CommandError> {
    match state.call(Command::GapState).await? {
        Reply::GapState { gaps } => Ok(GapStateDto {
            gaps: gaps
                .into_iter()
                .map(|gap| GapEntryDto {
                    group_id: hex(&gap.group_id),
                    through_sequence: gap.through_sequence,
                })
                .collect(),
        }),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn session_fingerprint(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<String, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::SessionFingerprint { group_id }).await? {
        Reply::SessionFingerprint { fingerprint } => Ok(fingerprint),
        _ => Err(mismatch()),
    }
}

// --- Groups (V1.2 spec §7.1) ---------------------------------------------

#[tauri::command]
pub async fn create_group(
    state: State<'_, CommandTx>,
    name: String,
    member_user_ids: Vec<String>,
) -> Result<String, CommandError> {
    let member_user_ids = id32_list(&member_user_ids, "member_user_ids")?;
    match state.call(Command::CreateGroup { name, member_user_ids }).await? {
        Reply::GroupCreated { group_id } => Ok(hex(&group_id)),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn invite_to_group(
    state: State<'_, CommandTx>,
    group_id: String,
    member_user_id: String,
) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    let member_user_id = id32(&member_user_id).map_err(|_| bad_id("member_user_id"))?;
    match state.call(Command::InviteToGroup { group_id, member_user_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn request_group_join(
    state: State<'_, CommandTx>,
    target_group_id: String,
) -> Result<(), CommandError> {
    let target_group_id = id32(&target_group_id).map_err(|_| bad_id("target_group_id"))?;
    match state.call(Command::RequestGroupJoin { target_group_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn cancel_group_join(
    state: State<'_, CommandTx>,
    target_group_id: String,
) -> Result<(), CommandError> {
    let target_group_id = id32(&target_group_id).map_err(|_| bad_id("target_group_id"))?;
    match state.call(Command::CancelGroupJoin { target_group_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn group_members(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<Vec<GroupMemberDto>, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::GroupMembers { group_id }).await? {
        Reply::GroupMembers(members) => Ok(members),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn kick_member(
    state: State<'_, CommandTx>,
    group_id: String,
    member_user_id: String,
) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    let member_user_id = id32(&member_user_id).map_err(|_| bad_id("member_user_id"))?;
    match state.call(Command::KickMember { group_id, member_user_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn leave_group(state: State<'_, CommandTx>, group_id: String) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::LeaveGroup { group_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn dissolve_group(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::DissolveGroup { group_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn rename_group(
    state: State<'_, CommandTx>,
    group_id: String,
    name: String,
) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::RenameGroup { group_id, name }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn user_picture(
    state: State<'_, CommandTx>,
    user_id: String,
) -> Result<Option<PictureDto>, CommandError> {
    let user_id = id32(&user_id).map_err(|_| bad_id("user_id"))?;
    match state.call(Command::UserPicture { user_id }).await? {
        Reply::Picture(picture) => Ok(picture),
        _ => Err(mismatch()),
    }
}

// --- QR contact flow ------------------------------------------------------

#[tauri::command]
pub async fn my_qr(state: State<'_, CommandTx>, validity: CardValidityDto) -> Result<QrMatrixDto, CommandError> {
    match state.call(Command::MyQr { validity }).await? {
        Reply::Qr(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

/// `card_hex`: the scanned identity card bytes as lowercase hex.
/// `greeting`: the optional words sent with an application.
#[tauri::command]
pub async fn add_contact(
    state: State<'_, CommandTx>,
    card_hex: String,
    greeting: Option<String>,
) -> Result<AddContactOutcome, CommandError> {
    let card_bytes = unhex(&card_hex)?;
    match state.call(Command::AddContact { card_bytes, greeting }).await? {
        Reply::AddContact { outcome } => Ok(outcome),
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

/// Remove a not-yet-accepted invite and its conversation (local only).
#[tauri::command]
pub async fn remove_pending_invite(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state
        .call(Command::RemovePendingInvite { group_id })
        .await?
    {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

/// The invite requests waiting for a decision (spec 2026-11-29 §6).
#[tauri::command]
pub async fn invite_requests(
    state: State<'_, CommandTx>,
) -> Result<Vec<InviteRequestDto>, CommandError> {
    match state.call(Command::InviteRequests).await? {
        Reply::InviteRequests(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

/// The applications we sent that nobody answered yet (spec 2026-11-29 §9).
#[tauri::command]
pub async fn contact_requests(
    state: State<'_, CommandTx>,
) -> Result<Vec<ContactRequestOutDto>, CommandError> {
    match state.call(Command::ContactRequests).await? {
        Reply::ContactRequests(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

/// Withdraw an application: its KeyPackage opens no Welcome from now on.
#[tauri::command]
pub async fn cancel_contact_request(
    state: State<'_, CommandTx>,
    target_device_pk: String,
) -> Result<(), CommandError> {
    let target_device_pk = id32(&target_device_pk).map_err(|_| bad_id("target_device_pk"))?;
    match state.call(Command::CancelContactRequest { target_device_pk }).await? {
        Reply::ContactRequestCancelled => Ok(()),
        _ => Err(mismatch()),
    }
}

/// Join the group of a pending request; answers the join's events.
#[tauri::command]
pub async fn accept_invite(
    state: State<'_, CommandTx>,
    sender_device_pk: String,
) -> Result<Vec<ChatEventDto>, CommandError> {
    let sender_device_pk = id32(&sender_device_pk).map_err(|_| bad_id("sender_device_pk"))?;
    match state.call(Command::AcceptInvite { sender_device_pk }).await? {
        Reply::Accepted(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

/// Decline a pending request. Silent: nothing is sent to the inviter.
#[tauri::command]
pub async fn decline_invite(
    state: State<'_, CommandTx>,
    sender_device_pk: String,
) -> Result<(), CommandError> {
    let sender_device_pk = id32(&sender_device_pk).map_err(|_| bad_id("sender_device_pk"))?;
    match state.call(Command::DeclineInvite { sender_device_pk }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

/// Remove a declined request from the list for good.
#[tauri::command]
pub async fn delete_invite_request(
    state: State<'_, CommandTx>,
    sender_device_pk: String,
) -> Result<(), CommandError> {
    let sender_device_pk = id32(&sender_device_pk).map_err(|_| bad_id("sender_device_pk"))?;
    match state.call(Command::DeleteInviteRequest { sender_device_pk }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

/// Clear the stored history of the given conversations (spec 2026-11-28
/// §5.1); answers what went.
#[tauri::command]
pub async fn clear_history(
    state: State<'_, CommandTx>,
    group_ids: Vec<String>,
) -> Result<HistoryClearedDto, CommandError> {
    let group_ids = id32_list(&group_ids, "group_ids")?;
    match state.call(Command::ClearHistory { group_ids }).await? {
        Reply::HistoryCleared {
            conversations,
            messages,
            bytes,
        } => Ok(HistoryClearedDto {
            conversations,
            messages,
            bytes,
        }),
        _ => Err(mismatch()),
    }
}

/// Clear their history and take them off the chats list (spec §3.2).
#[tauri::command]
pub async fn delete_conversations(
    state: State<'_, CommandTx>,
    group_ids: Vec<String>,
) -> Result<HistoryClearedDto, CommandError> {
    let group_ids = id32_list(&group_ids, "group_ids")?;
    match state.call(Command::DeleteConversations { group_ids }).await? {
        Reply::ConversationsDeleted {
            conversations,
            messages,
            bytes,
        } => Ok(HistoryClearedDto {
            conversations,
            messages,
            bytes,
        }),
        _ => Err(mismatch()),
    }
}

/// Put one conversation back on the chats list (spec §3.2, Send a Message).
#[tauri::command]
pub async fn show_conversation(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<(), CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::ShowConversation { group_id }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

/// Delete a contact (2026-11-29): every chat with them and the history.
#[tauri::command]
pub async fn delete_contact(
    state: State<'_, CommandTx>,
    group_id: String,
) -> Result<HistoryClearedDto, CommandError> {
    let group_id = id32(&group_id).map_err(|_| bad_id("group_id"))?;
    match state.call(Command::DeleteContact { group_id }).await? {
        Reply::ContactDeleted {
            conversations,
            messages,
            bytes,
        } => Ok(HistoryClearedDto {
            conversations,
            messages,
            bytes,
        }),
        _ => Err(mismatch()),
    }
}

/// The chats list's share of the disk, per conversation (spec §3.4).
#[tauri::command]
pub async fn chat_storage(state: State<'_, CommandTx>) -> Result<ChatStorageDto, CommandError> {
    match state.call(Command::ChatStorage).await? {
        Reply::ChatStorage(dto) => Ok(dto),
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

/// The page's connect / search-again button: one search now, answered
/// with the refreshed panel.
#[tauri::command]
pub async fn discover_relays(state: State<'_, CommandTx>) -> Result<Vec<RelayViewDto>, CommandError> {
    match state.call(Command::DiscoverRelays).await? {
        Reply::RelayPanel(v) => Ok(v),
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

#[tauri::command]
pub async fn remove_relay(
    state: State<'_, CommandTx>,
    peer_id: String,
) -> Result<Vec<RelayViewDto>, CommandError> {
    let peer_id = id32(&peer_id).map_err(|_| bad_id("peer_id"))?;
    match state.call(Command::RemoveRelay { peer_id }).await? {
        Reply::RelayPanel(v) => Ok(v),
        _ => Err(mismatch()),
    }
}

/// The relays page's LAN discovery switch (docs/13 section 9.2): the
/// session persists it and the service applies it. What is on shows in
/// the status bar's status (`lanDiscovery` / `lanDiscoveryAuto`).
#[tauri::command]
pub async fn set_lan_discovery(
    state: State<'_, CommandTx>,
    enabled: bool,
) -> Result<(), CommandError> {
    match state.call(Command::SetLanDiscovery { enabled }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

/// The relays page's LAN direct file transfer switch (LAN direct transfer
/// spec §8): the session persists it and the service applies it. What is
/// on shows in the status bar's status (`lanDirect` / `lanDirectPeers`).
#[tauri::command]
pub async fn set_lan_direct(
    state: State<'_, CommandTx>,
    enabled: bool,
) -> Result<(), CommandError> {
    match state.call(Command::SetLanDirect { enabled }).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

// --- Bootstrap list editor -----------------------------------------------
//
// Files only (`relays.txt` in the config dir), so never through the pump:
// answered the same way before an identity exists. What is saved takes
// effect at the next start; the running service keeps its bootstrap.

/// What the editor shows: the `OCN_BOOTSTRAP` value when that env var is
/// set (read-only, it wins over the file), else `relays.txt` if there is
/// one, else the built-in seed relay as a starting point.
#[tauri::command]
pub fn bootstrap_view(state: State<'_, ShellState>) -> BootstrapViewDto {
    let env = std::env::var(crate::bootstrap::BOOTSTRAP_ENV).ok();
    bootstrap::view(env.as_deref(), &state.lifecycle.config_dir).into()
}

/// Write the list. A typo is not a rejection: the 1-based numbers of the
/// lines that are not multiaddrs come back and the file stays as it was.
#[tauri::command]
pub fn bootstrap_save(
    state: State<'_, ShellState>,
    text: String,
) -> Result<BootstrapSaveDto, CommandError> {
    match bootstrap::save(&state.lifecycle.config_dir, &text) {
        Ok(()) => Ok(BootstrapSaveDto { invalid_lines: Vec::new() }),
        Err(bootstrap::SaveError::InvalidLines(invalid_lines)) => {
            Ok(BootstrapSaveDto { invalid_lines })
        }
        Err(bootstrap::SaveError::NoAddress) => Err(CommandError::new(
            "bootstrap_no_address",
            "the list needs at least one relay address",
        )),
        Err(bootstrap::SaveError::Write(reason)) => Err(CommandError::new(
            "bootstrap_write_failed",
            format!("relays.txt could not be written: {reason}"),
        )),
    }
}

/// Back to the built-in seed relay: deletes `relays.txt`.
#[tauri::command]
pub fn bootstrap_reset(state: State<'_, ShellState>) -> Result<(), CommandError> {
    bootstrap::reset(&state.lifecycle.config_dir).map_err(|reason| {
        CommandError::new("bootstrap_write_failed", format!("relays.txt could not be removed: {reason}"))
    })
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
    include_history: bool,
) -> Result<BackupExportDto, CommandError> {
    match state.call(Command::ExportBackup { out_path, include_history }).await? {
        Reply::Backup { bytes, path } => Ok(BackupExportDto { bytes, path }),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn export_logs(
    state: State<'_, CommandTx>,
    out_path: String,
) -> Result<u64, CommandError> {
    match state.call(Command::ExportLogs { out_path }).await? {
        Reply::LogsExported { bytes } => Ok(bytes),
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

// --- App lock, phrase, export, backup confirmation (V1.1-A) -------------

/// The lock screen's read of the lock state (§4.6). Allowed while
/// locked; `auth` names the reason when unlocking is not possible.
#[tauri::command]
pub async fn app_state(state: State<'_, CommandTx>) -> Result<AppStateDto, CommandError> {
    match state.call(Command::AppState).await? {
        Reply::AppState(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

/// `reason` is the localized prompt text, chosen by the frontend (§9.1).
/// The fixed order lives in `AuthPorts::authorize`: availability, one
/// prompt at a time, system authentication on a worker thread, grant,
/// pump. A cancel returns before anything reaches the pump.
#[tauri::command]
pub async fn unlock(
    state: State<'_, ShellState>,
    reason: String,
) -> Result<(), CommandError> {
    let tx = state.cmd_tx.clone();
    match state
        .auth
        .authorize(&reason, |grant| async move {
            tx.call(Command::Unlock { grant }).await
        })
        .await?
    {
        Reply::Unlocked => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn lock_now(
    state: State<'_, CommandTx>,
    voice: State<'_, std::sync::Arc<crate::voice::VoiceState>>,
) -> Result<(), CommandError> {
    let v = std::sync::Arc::clone(voice.inner());
    let _ = tokio::task::spawn_blocking(move || v.cancel()).await;
    match state.call(Command::LockNow).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn touch_activity(state: State<'_, CommandTx>) -> Result<(), CommandError> {
    match state.call(Command::TouchActivity).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn reveal_mnemonic(
    state: State<'_, ShellState>,
    reason: String,
) -> Result<MnemonicDto, CommandError> {
    let tx = state.cmd_tx.clone();
    match state
        .auth
        .authorize(&reason, |grant| async move {
            tx.call(Command::RevealMnemonic { grant }).await
        })
        .await?
    {
        Reply::Mnemonic(dto) => Ok(dto),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn hide_mnemonic(state: State<'_, CommandTx>) -> Result<(), CommandError> {
    match state.call(Command::HideMnemonic).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

/// The save dialog runs in the frontend first (spec §6.1): cancelling it
/// calls nothing here, so the prompt is always next to the real write.
#[tauri::command]
pub async fn export_mnemonic(
    state: State<'_, ShellState>,
    out_path: String,
    reason: String,
) -> Result<String, CommandError> {
    let tx = state.cmd_tx.clone();
    match state
        .auth
        .authorize(&reason, |grant| async move {
            tx.call(Command::ExportMnemonic { out_path, grant }).await
        })
        .await?
    {
        Reply::MnemonicExported { out_path } => Ok(out_path),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn mark_backup_written(state: State<'_, CommandTx>) -> Result<(), CommandError> {
    match state.call(Command::MarkBackupWritten).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn leave_creation_page(state: State<'_, CommandTx>) -> Result<(), CommandError> {
    match state.call(Command::EndCreationProtection).await? {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

#[tauri::command]
pub async fn confirm_backup(
    state: State<'_, ShellState>,
    pos_a: u8,
    pos_b: u8,
    word_a: String,
    word_b: String,
    reason: String,
) -> Result<(), CommandError> {
    let tx = state.cmd_tx.clone();
    let check = SpotCheck {
        pos_a,
        word_a,
        pos_b,
        word_b,
    };
    run_spot_check(&state.auth, &reason, move |grant| {
        let tx = tx.clone();
        // Cloned per round: the closure must stay `Fn` (at most two
        // rounds), and the async block owns its own copy.
        let check = check.clone();
        async move { tx.call(Command::ConfirmBackup { check, grant }).await }
    })
    .await
}

#[tauri::command]
pub async fn set_idle_lock(
    state: State<'_, ShellState>,
    minutes: u8,
    reason: String,
) -> Result<(), CommandError> {
    let tx = state.cmd_tx.clone();
    match state
        .auth
        .authorize(&reason, |grant| async move {
            tx.call(Command::SetIdleLock { minutes, grant }).await
        })
        .await?
    {
        Reply::Unit => Ok(()),
        _ => Err(mismatch()),
    }
}

fn spot_check_failed() -> CommandError {
    // One overall verdict (§7.4): never which word was wrong.
    CommandError::new("spot_check_failed", "the two words did not match the recovery phrase")
}

/// At most two rounds (§7.4). The first attempt goes without a grant. The
/// pump answers `auth_required` after three consecutive failures; only
/// then does a fresh authentication precede the same check, grant attached.
/// The check travels inside `call` — the closure owns the copy it sends —
/// so this helper itself never reads the words (the pump does comparing,
/// and validity, on its side of the channel).
async fn run_spot_check<F, Fut>(
    auth: &AuthPorts,
    reason: &str,
    call: F,
) -> Result<(), CommandError>
where
    F: Fn(Option<Grant>) -> Fut,
    Fut: std::future::Future<Output = Result<Reply, CommandError>>,
{
    match call(None).await? {
        Reply::SpotCheck {
            correct: true, ..
        } => return Ok(()),
        Reply::SpotCheck {
            auth_required: true,
            ..
        } => {}
        Reply::SpotCheck { .. } => return Err(spot_check_failed()),
        _ => return Err(mismatch()),
    }
    match auth.authorize(reason, |grant| call(Some(grant))).await? {
        Reply::SpotCheck {
            correct: true, ..
        } => Ok(()),
        Reply::SpotCheck { .. } => Err(spot_check_failed()),
        _ => Err(mismatch()),
    }
}

/// The bootstrap editor's content: `source` is "env", "file" or "builtIn".
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapViewDto {
    pub source: &'static str,
    pub text: String,
    /// The file's first effective line is `replace`: the built-in seed
    /// relay is not dialled (intranet deployments, docs/13 section 9.3).
    pub replaces_seed: bool,
}

impl From<bootstrap::BootstrapView> for BootstrapViewDto {
    fn from(view: bootstrap::BootstrapView) -> Self {
        let source = match view.source {
            bootstrap::BootstrapSource::Env => "env",
            bootstrap::BootstrapSource::File => "file",
            bootstrap::BootstrapSource::BuiltIn => "builtIn",
        };
        Self {
            source,
            text: view.text,
            replaces_seed: view.replaces_seed,
        }
    }
}

/// A save's outcome: empty `invalidLines` means written; otherwise the
/// 1-based numbers of the lines to fix and nothing was written.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapSaveDto {
    pub invalid_lines: Vec<usize>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GapSummaryDto {
    pub merged: u32,
    pub gaps_remaining: bool,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GapEntryDto {
    pub group_id: String,
    pub through_sequence: u64,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GapStateDto {
    pub gaps: Vec<GapEntryDto>,
}

#[cfg(test)]
mod lock_command_tests {
    use super::*;
    use crate::presence::{AuthOutcome, AuthPorts, FakePresence, Grant, Step};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    type Script = Arc<Mutex<VecDeque<Reply>>>;
    type PumpReply = std::future::Ready<Result<Reply, CommandError>>;
    type Grants = Arc<Mutex<Vec<bool>>>;

    fn wrong() -> Reply {
        Reply::SpotCheck {
            correct: false,
            auth_required: false,
        }
    }

    fn authenticate_first() -> Reply {
        Reply::SpotCheck {
            correct: false,
            auth_required: true,
        }
    }

    fn right() -> Reply {
        Reply::SpotCheck {
            correct: true,
            auth_required: false,
        }
    }

    /// The pump's side of the conversation: each call pops the scripted
    /// reply and records whether a grant came with it.
    fn pump_side(script: Vec<Reply>) -> (impl Fn(Option<Grant>) -> PumpReply, Grants) {
        let script: Script = Arc::new(Mutex::new(script.into_iter().collect()));
        let grants = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&grants);
        let call = move |grant: Option<Grant>| {
            let reply = script.lock().unwrap().pop_front().expect("unscripted pump call");
            seen.lock().unwrap().push(grant.is_some());
            std::future::ready(Ok(reply))
        };
        (call, grants)
    }

    #[tokio::test]
    async fn right_first_answer_confirms_without_a_prompt() {
        let presence = Arc::new(FakePresence::available());
        let auth = AuthPorts::new(presence.clone());
        let (call, grants) = pump_side(vec![right()]);
        run_spot_check(&auth, "confirm your backup", call).await.unwrap();
        assert_eq!(presence.calls(), 0);
        assert_eq!(*grants.lock().unwrap(), vec![false]);
    }

    #[tokio::test]
    async fn wrong_answer_is_one_overall_error_without_a_prompt() {
        let presence = Arc::new(FakePresence::available());
        let auth = AuthPorts::new(presence.clone());
        let (call, _) = pump_side(vec![wrong()]);
        let err = run_spot_check(&auth, "confirm your backup", call)
            .await
            .unwrap_err();
        assert_eq!(err.code, "spot_check_failed");
        assert!(!err.message.contains("abandon"));
        assert_eq!(presence.calls(), 0);
    }

    #[tokio::test]
    async fn after_three_failures_the_check_prompts_then_resends_with_the_grant() {
        let presence = Arc::new(FakePresence::available());
        let auth = AuthPorts::new(presence.clone());
        let (call, grants) = pump_side(vec![authenticate_first(), right()]);
        run_spot_check(&auth, "confirm your backup", call).await.unwrap();
        assert_eq!(presence.calls(), 1);
        assert_eq!(*grants.lock().unwrap(), vec![false, true]);
    }

    #[tokio::test]
    async fn cancelled_prompt_on_the_second_round_never_resends() {
        let presence = Arc::new(FakePresence::available());
        presence.push(Step::Outcome(AuthOutcome::Cancelled));
        let auth = AuthPorts::new(presence.clone());
        let (call, grants) = pump_side(vec![authenticate_first()]);
        let err = run_spot_check(&auth, "confirm your backup", call)
            .await
            .unwrap_err();
        assert_eq!(err.code, "auth_cancelled");
        assert_eq!(*grants.lock().unwrap(), vec![false]);
    }

    #[tokio::test]
    async fn wrong_answer_after_the_prompt_is_still_just_wrong() {
        let presence = Arc::new(FakePresence::available());
        let auth = AuthPorts::new(presence.clone());
        let (call, _) = pump_side(vec![authenticate_first(), wrong()]);
        let err = run_spot_check(&auth, "confirm your backup", call)
            .await
            .unwrap_err();
        assert_eq!(err.code, "spot_check_failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Header values are ASCII (docs/15 §7.1): the page percent-encodes
    /// a path or a file name, and only well-formed `%XX` is taken back.
    #[test]
    fn percent_decode_takes_back_what_the_page_encodes() {
        assert_eq!(
            percent_decode("/Users/me/r%C3%A9sum%C3%A9%20v2.pdf").unwrap(),
            "/Users/me/résumé v2.pdf"
        );
        assert_eq!(
            percent_decode("plain-name.tar.gz").unwrap(),
            "plain-name.tar.gz"
        );
        assert_eq!(percent_decode("a%2Fb").unwrap(), "a/b");
        assert_eq!(percent_decode("%").unwrap(), "%");
        assert_eq!(percent_decode("%2").unwrap(), "%2");
        assert_eq!(percent_decode("%zz").unwrap(), "%zz");
        assert_eq!(percent_decode("%+f").unwrap(), "%+f");
        assert!(percent_decode("%ff").is_none(), "not UTF-8");
    }

    #[test]
    fn post_commit_session_failure_downgrades_to_fatal_reason_not_error() {
        // Success: no event.
        assert_eq!(post_commit_fatal(&Ok(())), None);
        // Failure: a coded reason only — the raw error (which could carry
        // keychain/store detail) never reaches the event payload.
        let reason = post_commit_fatal(&Err(CommandError::new("internal", "boom")));
        assert_eq!(reason.as_deref(), Some("session_start_failed"));
    }

    /// The dimension-header contract (V1.3 spec §8.1, Task 4 fix round):
    /// the page sends `0` for "not applicable" — a voice note's frame —
    /// and only `0` becomes `None`; a real number stays `Some(n)` and a
    /// non-number is the page's mistake (`internal`). The missing-header
    /// `internal` rule lives in `header` / `dim_header`, which a test
    /// cannot reach (a `tauri::ipc::Request` has no constructor); the
    /// shim passes the missing case straight into this mapping.
    #[test]
    fn dimension_headers_map_zero_to_none_and_numbers_to_some() {
        assert_eq!(dim_value("x-ocn-width", "0").unwrap(), None);
        assert_eq!(dim_value("x-ocn-height", "0").unwrap(), None);
        assert_eq!(dim_value("x-ocn-duration-ms", "0").unwrap(), None);
        assert_eq!(dim_value("x-ocn-width", "300").unwrap(), Some(300));
        assert_eq!(dim_value("x-ocn-height", "200").unwrap(), Some(200));
        assert_eq!(dim_value("x-ocn-duration-ms", "5000").unwrap(), Some(5_000));
        let err = dim_value("x-ocn-width", "many").unwrap_err();
        assert_eq!(err.code, "internal");
    }

    /// The refused-media log line reads the bytes the gate read: an MP4's
    /// `ftyp` box at offset 4, and at most 16 bytes however long the body.
    #[test]
    fn head_hex_shows_the_first_sixteen_bytes_and_nothing_more() {
        let mp4: &[u8] = &[
            0x00, 0x00, 0x00, 0x18, 0x66, 0x74, 0x79, 0x70, 0x4d, 0x34, 0x41, 0x20, 0x00, 0x00,
            0x00, 0x00, 0x6d, 0x6f, 0x6f, 0x76,
        ];
        assert_eq!(head_hex(mp4), "00 00 00 18 66 74 79 70 4d 34 41 20 00 00 00 00");
        assert_eq!(head_hex(&[0xff, 0xf1, 0x50]), "ff f1 50");
        assert_eq!(head_hex(&[]), "");
    }

    /// The About section shows the version the updater compares against (auto-update V1 §6.1).
    #[test]
    fn the_about_section_shows_the_version_the_updater_compares() {
        assert_eq!(app_version(), crate::updater::app_version());
        assert_eq!(app_version(), env!("CARGO_PKG_VERSION"));
    }
}
