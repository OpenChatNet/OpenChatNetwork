#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod bootstrap;
mod commands;
mod executor;
mod keychain;
mod lock;
mod mnemonic_file;
mod presence;
mod protection;
mod protocol;
mod pump;
mod qr;
mod service;
mod session;
mod settings;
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
    // Debug observability (acceptance ruling 2026-11-23: professional
    // detail belongs in the log channel, never in user-facing copy).
    // Silent by default (warn); RUST_LOG turns on the ocn_metrics dial/
    // kad lines and libp2p detail, e.g.
    //   RUST_LOG=ocn_metrics=info,libp2p=debug npx tauri dev
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn".into()),
        )
        .init();
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {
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
            commands::bootstrap_view,
            commands::bootstrap_save,
            commands::bootstrap_reset,
            commands::identity_info,
            commands::export_backup,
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
            commands::voice_start,
            commands::voice_level,
            commands::voice_stop,
            commands::voice_cancel,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
