//! The pump task: owns the `ServiceCore`, drains the command channel,
//! drives the 30s sync / 60s resend ticks, and pumps relay pushes onto
//! Tauri events. Sequential by design — `pump_once` holds `&mut` the
//! service — so commands and ticks are checked before each pump.

use std::path::PathBuf;
use std::time::Duration;

use ocn_chat::chat::ChatService;
use tauri::Emitter;
use tokio::sync::mpsc;

use crate::executor::{chat_error_code, ServiceCore};
use crate::protocol::{ChatEventDto, Command, CommandError, Envelope, Reply, StatusDto};

/// Periodic cache sync (resolve_gap over all conversations/routes).
pub const SYNC_TICK: Duration = Duration::from_secs(30);
/// Periodic invite resend (rebuilt welcomes inside INVITE_TTL_MS).
pub const RESEND_TICK: Duration = Duration::from_secs(60);
/// Command channel capacity: bursts of panel clicks must not block the UI.
const COMMAND_CHANNEL_CAPACITY: usize = 64;

/// Managed handle the #[tauri::command] shims send through.
#[derive(Clone)]
pub struct CommandTx(mpsc::Sender<Envelope>);

impl CommandTx {
    pub async fn call(&self, command: Command) -> Result<Reply, CommandError> {
        let (reply_to, rx) = tokio::sync::oneshot::channel();
        self.0
            .send(Envelope { command, reply_to })
            .await
            .map_err(|_| CommandError::new("service_down", "service task is not running"))?;
        rx.await
            .map_err(|_| CommandError::new("service_down", "service task dropped the command"))?
    }
}

/// Spawn the pump task and return the command handle to manage.
///
/// ChatService holds a rusqlite `Connection` (`!Sync`), so the sequential
/// pump loop is `!Send`: it runs on a dedicated thread under a `LocalSet`
/// (a single-threaded tokio runtime). That also pins the SQLite store to
/// one thread, which the sequential design wants anyway. Commands cross
/// via the mpsc channel; replies via oneshot — both `Send`.
pub fn spawn_service_task(
    chat: ChatService,
    store_dir: PathBuf,
    app: tauri::AppHandle,
) -> CommandTx {
    let (tx, mut rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
    std::thread::Builder::new()
        .name("ocn-pump".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("pump runtime");
            let local = tokio::task::LocalSet::new();
            local.spawn_local(async move {
                let mut core = ServiceCore::new(chat, store_dir);
                // Next-due deadlines instead of tokio::time::Interval: the locked
                // tokio has no try_tick, and the ruling's goal is "poll whether
                // due, never await" — comparing Instants does exactly that (no
                // futures dep). Both start in the past so the first loop iteration
                // runs an initial sync/resend pass, mirroring Interval semantics.
                let mut sync_next = tokio::time::Instant::now();
                let mut resend_next = tokio::time::Instant::now();
                let mut failures: u32 = 0;
                loop {
                    // Sequential tick-check-then-pump: pump_once holds &mut chat,
                    // so select! over both is impossible; check queues first.
                    match rx.try_recv() {
                        Ok(Envelope { command, reply_to }) => {
                            let _ = reply_to.send(core.execute(command).await);
                            continue;
                        }
                        Err(mpsc::error::TryRecvError::Disconnected) => break,
                        Err(mpsc::error::TryRecvError::Empty) => {}
                    }
                    if tokio::time::Instant::now() >= sync_next {
                        sync_next += SYNC_TICK;
                        core.sync_all().await;
                        continue;
                    }
                    if tokio::time::Instant::now() >= resend_next {
                        resend_next += RESEND_TICK;
                        core.resend_due().await;
                        continue;
                    }
                    match core.pump_once().await {
                        Ok(events) => {
                            failures = 0; // R13: success clears the counter
                            core.record_pump_success();
                            for event in events {
                                let _ = app.emit("chat://event", ChatEventDto::from(event));
                            }
                        }
                        Err(err) => {
                            failures += 1;
                            let code = chat_error_code(&err);
                            core.record_pump_failure(code);
                            let _ = app.emit(
                                "service://status",
                                StatusDto {
                                    connected_relays: core.connected_relays(),
                                    consecutive_failures: failures,
                                    last_error: Some(code.to_string()),
                                },
                            );
                        }
                    }
                }
            });
            rt.block_on(local);
        })
        .expect("spawn pump thread");
    CommandTx(tx)
}
