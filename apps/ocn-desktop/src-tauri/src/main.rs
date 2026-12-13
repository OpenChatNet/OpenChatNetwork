#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod bootstrap;
mod commands;
mod executor;
mod jobs;
mod keychain;
mod lan_direct;
mod lock;
mod logging;
mod mnemonic_file;
mod presence;
mod protection;
mod protocol;
mod pump;
mod qr;
mod service;
mod session;
mod settings;
mod updater;
mod voice;

use std::sync::Arc;

use tauri::Manager;

use crate::keychain::OsKeychain;
use crate::presence::AuthPorts;
use crate::protection::{ContentProtection, WindowProtection};
use crate::pump::PumpDeps;
use crate::service::{
    decide_startup, spawn_service_task, CommandTx, Lifecycle, ShellState, StartupState, STORE_FILE,
};

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {
            // The log file comes first: a start that fails below is on disk.
            crate::logging::init(app.path().app_log_dir().ok());
            tracing::info!(
                version = env!("CARGO_PKG_VERSION"),
                os = std::env::consts::OS,
                arch = std::env::consts::ARCH,
                "app starting"
            );
            let handle = app.handle().clone();
            let data_dir = handle.path().app_data_dir()?;
            std::fs::create_dir_all(&data_dir)?;

            // Startup lifecycle (spec §2), decided BEFORE any pump task
            // exists: keychain phrase → open the persisted identity and
            // spawn the pump; no phrase and no store → onboarding UI;
            // store without a phrase → fatal recovery screen (never
            // auto-create a new identity over an existing store). The
            // frontend reads the state via the read-only startup_state
            // command and drives create/restore/import, which spawn the
            // pump themselves once an identity is open.
            let cmd_tx = CommandTx::default();
            let presence = presence::system(app.handle());
            let protection: Arc<dyn ContentProtection> =
                Arc::new(WindowProtection { app: handle.clone() });
            let lifecycle = Lifecycle::new(
                OsKeychain,
                data_dir.join(STORE_FILE),
                data_dir.clone(),
                data_dir.join(settings::SETTINGS_FILE),
            );
            let pump_deps =
                PumpDeps::from_lifecycle(&lifecycle, Arc::clone(&presence), Arc::clone(&protection));
            if matches!(
                decide_startup(lifecycle.keychain.as_ref(), &lifecycle.store_path),
                StartupState::Open
            ) {
                let chat = tauri::async_runtime::block_on(lifecycle.open_persisted())
                    .map_err(|e| std::io::Error::other(e.message))?;
                spawn_service_task(chat, handle, &cmd_tx, pump_deps.clone());
            }

            app.manage(ShellState {
                lifecycle,
                pump_deps,
                auth: AuthPorts::new(presence),
                cmd_tx: cmd_tx.clone(),
                op_lock: tokio::sync::Mutex::new(()),
            });
            app.manage(cmd_tx);
            app.manage(std::sync::Arc::new(voice::VoiceState::new()));

            // Secure auto-update V1 (spec §5.4): last run's packages go now
            // (a verified path lives only in memory); one silent manifest
            // check follows 30 s later, whatever the lock state is (rule F).
            let updater = {
                // `handle` itself may have moved into the pump task above.
                let handle = app.handle().clone();
                std::sync::Arc::new(updater::UpdateState::new(
                    handle.clone(),
                    handle.path().app_cache_dir()?.join("updates"),
                ))
            };
            updater.clear_dir();
            app.manage(std::sync::Arc::clone(&updater));
            updater::spawn_startup_check(std::sync::Arc::clone(&updater));

            // The main window is created hidden (tauri.conf.json
            // `visible: false`) and the frontend shows it once it has
            // rendered, so the user never sees an empty frame while the
            // page loads. If the frontend never gets that far (a broken
            // bundle, a dev server that died), show it anyway rather than
            // leave the app with no window at all.
            let fallback = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_secs(8)).await;
                let on_main = fallback.clone();
                let _ = fallback.run_on_main_thread(move || {
                    if let Some(window) = on_main.get_webview_window("main") {
                        if !window.is_visible().unwrap_or(true) {
                            let _ = window.show();
                        }
                    }
                });
            });
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::startup_state,
            commands::create_identity,
            commands::restore_identity,
            commands::import_backup,
            commands::conversations,
            commands::timeline,
            commands::send_message,
            commands::retry_message,
            commands::rename_conversation,
            commands::set_own_profile,
            commands::set_contact_avatar,
            commands::conversation_picture,
            commands::own_picture,
            commands::resolve_gap,
            commands::gap_state,
            commands::session_fingerprint,
            commands::create_group,
            commands::invite_to_group,
            commands::request_group_join,
            commands::cancel_group_join,
            commands::group_members,
            commands::kick_member,
            commands::leave_group,
            commands::dissolve_group,
            commands::rename_group,
            commands::user_picture,
            commands::my_qr,
            commands::add_contact,
            commands::pending_invites,
            commands::resend_invites,
            commands::remove_pending_invite,
            commands::invite_requests,
            commands::accept_invite,
            commands::decline_invite,
            commands::delete_invite_request,
            commands::contact_requests,
            commands::cancel_contact_request,
            commands::clear_history,
            commands::delete_conversations,
            commands::show_conversation,
            commands::delete_contact,
            commands::chat_storage,
            commands::relay_panel,
            commands::discover_relays,
            commands::set_relay_blocked,
            commands::remove_relay,
            commands::set_lan_discovery,
            commands::set_lan_direct,
            commands::bootstrap_view,
            commands::bootstrap_save,
            commands::bootstrap_reset,
            commands::identity_info,
            commands::export_backup,
            commands::export_logs,
            commands::service_status,
            commands::app_state,
            commands::unlock,
            commands::lock_now,
            commands::touch_activity,
            commands::reveal_mnemonic,
            commands::hide_mnemonic,
            commands::export_mnemonic,
            commands::mark_backup_written,
            commands::leave_creation_page,
            commands::confirm_backup,
            commands::set_idle_lock,
            commands::send_media,
            commands::page_log,
            commands::send_sticker,
            commands::media_data,
            commands::sticker_list,
            commands::sticker_data,
            commands::sticker_add,
            commands::sticker_remove,
            commands::save_media,
            commands::attachment_info,
            commands::attachment_preview,
            commands::send_attachment,
            commands::attachment_data,
            commands::save_attachment,
            commands::voice_start,
            commands::voice_level,
            commands::voice_stop,
            commands::voice_cancel,
            commands::app_version,
            commands::check_update,
            commands::download_update,
            commands::open_installer,
        ])
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|_app, event| {
            if let tauri::RunEvent::Exit = event {
                tracing::info!("service stopped");
            }
        });
}
