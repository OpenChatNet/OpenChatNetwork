//! Chat-domain service layer (spec: docs/superpowers/specs/2026-11-21-m5-1-chat-service-design.md).
//!
//! Pure logic modules (identity, chat_payload, card, state, backup) plus
//! ChatCore/ChatService. Store access flows through `MlsService::store()`
//! (a' accessor form, spec Ruling 2): chat tables share the single SQLite
//! database with the MLS tables.

pub mod backup;
pub mod card;
pub mod chat;
pub mod chat_payload;
pub mod identity;
pub mod state;
