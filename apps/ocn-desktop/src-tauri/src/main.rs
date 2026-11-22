#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod commands;
mod executor;
mod keychain;
mod protocol;
mod qr;
mod service;

use ocn_chat::chat::ChatService;
use tauri::Manager;

use crate::executor::client_config;
use crate::keychain::{Keychain, OsKeychain};
use crate::service::spawn_service_task;

fn main() {
    tauri::Builder::default()
        .setup(|app| {
            let handle = app.handle().clone();
            let data_dir = handle.path().app_data_dir()?;
            std::fs::create_dir_all(&data_dir)?;

            // Startup lifecycle (Task 5 owns the full welcome/create/
            // restore flow): restore from the OS keychain when a phrase
            // exists, otherwise open fresh. `client_config()` carries no
            // bootstrap relays yet — Task 5 wires discovery bootstrap.
            let mnemonic = OsKeychain.load().ok().flatten();
            let (chat, _fresh) = tauri::async_runtime::block_on(ChatService::open(
                mnemonic,
                client_config(),
                &data_dir.join("chat.db"),
            ))?;

            app.manage(spawn_service_task(chat, data_dir, handle));
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::create_identity,
            commands::restore_identity,
            commands::import_backup,
            commands::conversations,
            commands::timeline,
            commands::send_message,
            commands::resolve_gap,
            commands::my_qr,
            commands::add_contact,
            commands::pending_invites,
            commands::resend_invites,
            commands::relay_panel,
            commands::measure_rtt,
            commands::set_relay_blocked,
            commands::identity_info,
            commands::export_backup,
            commands::service_status,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
