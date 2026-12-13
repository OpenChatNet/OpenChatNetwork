//! The LAN direct transfer's own reads and writes beside the attachment
//! rows (spec 2026-12-12 §9): who received a file this device sent, and
//! the received rows told apart from the own ones.
use std::collections::HashMap;

use super::store::{attachment_row_of, ClientStore, ClientStoreError, ChatAttachmentRow, ATTACHMENT_SELECT};

impl ClientStore {
    /// The attachment rows of messages this device received, in
    /// `transfer_state`, oldest first.
    pub fn chat_inbound_attachments_in_state(
        &self,
        transfer_state: i32,
    ) -> Result<Vec<ChatAttachmentRow>, ClientStoreError> {
        self.attachments_of_direction(transfer_state, "IS NOT NULL")
    }

    /// The attachment rows of messages this device sent, in
    /// `transfer_state`, oldest first.
    pub fn chat_own_attachments_in_state(
        &self,
        transfer_state: i32,
    ) -> Result<Vec<ChatAttachmentRow>, ClientStoreError> {
        self.attachments_of_direction(transfer_state, "IS NULL")
    }

    /// `direction` is SQL for `chat_outbound.sender_device_pk` (NULL = own row).
    /// The outbound side is an EXISTS subquery: a join would leave the
    /// bare `local_seq` of `ATTACHMENT_SELECT` ambiguous.
    fn attachments_of_direction(
        &self,
        transfer_state: i32,
        direction: &'static str,
    ) -> Result<Vec<ChatAttachmentRow>, ClientStoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(&format!(
                "{ATTACHMENT_SELECT} WHERE transfer_state = ?1 AND EXISTS \
                 (SELECT 1 FROM chat_outbound o WHERE o.local_seq = chat_attachments.local_seq \
                 AND o.sender_device_pk {direction}) ORDER BY local_seq"
            ))?;
            let rows = stmt
                .query_map([transfer_state], attachment_row_of)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    /// Count `device_pk` among the devices that received the own attachment
    /// `local_seq`. False when it was counted before.
    pub fn chat_attachment_add_receiver(
        &self,
        local_seq: u64,
        device_pk: &[u8; 32],
        now_ms: u64,
    ) -> Result<bool, ClientStoreError> {
        self.with_conn(|conn| {
            let added = conn.execute(
                "INSERT OR IGNORE INTO chat_attachment_receivers (local_seq, device_pk, received_at_ms) \
                 VALUES (?1, ?2, ?3)",
                rusqlite::params![local_seq, device_pk.as_slice(), now_ms],
            )?;
            Ok(added == 1)
        })
    }

    /// Per own attachment row of the conversation, how many devices
    /// received it. A row nobody received yet is in the map with 0.
    pub fn chat_attachment_received_counts(
        &self,
        group_id: [u8; 32],
    ) -> Result<HashMap<u64, u32>, ClientStoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT a.local_seq, COUNT(r.device_pk) FROM chat_attachments a \
                 JOIN chat_outbound o ON o.local_seq = a.local_seq \
                 LEFT JOIN chat_attachment_receivers r ON r.local_seq = a.local_seq \
                 WHERE o.group_id = ?1 AND o.sender_device_pk IS NULL GROUP BY a.local_seq",
            )?;
            let counts = stmt
                .query_map(rusqlite::params![group_id.as_slice()], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<HashMap<u64, u32>, _>>()?;
            Ok(counts)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{ATTACHMENT_READY, ATTACHMENT_REMOTE};

    const FILE_ID: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn ready_pair(store: &ClientStore) -> (u64, u64) {
        let own = store
            .chat_insert_outbound_attachment([4u8; 32], [9u8; 32], FILE_ID, b"meta", 10, 1)
            .unwrap();
        let got = store
            .chat_insert_inbound_attachment([4u8; 32], [10u8; 32], FILE_ID, b"meta", 10, &[3u8; 32], 1)
            .unwrap();
        store.chat_set_attachment_state(own, ATTACHMENT_READY, 10, 0, 2).unwrap();
        store.chat_set_attachment_state(got, ATTACHMENT_READY, 10, 0, 2).unwrap();
        (own, got)
    }

    #[test]
    fn inbound_and_own_rows_are_listed_apart() {
        let store = ClientStore::open_in_memory().unwrap();
        let (own, got) = ready_pair(&store);
        let own_rows: Vec<u64> = store
            .chat_own_attachments_in_state(ATTACHMENT_READY)
            .unwrap()
            .into_iter()
            .map(|row| row.local_seq)
            .collect();
        let got_rows: Vec<u64> = store
            .chat_inbound_attachments_in_state(ATTACHMENT_READY)
            .unwrap()
            .into_iter()
            .map(|row| row.local_seq)
            .collect();
        assert_eq!((own_rows, got_rows), (vec![own], vec![got]));
        assert!(store.chat_inbound_attachments_in_state(ATTACHMENT_REMOTE).unwrap().is_empty());
    }

    #[test]
    fn a_receiver_is_counted_once() {
        let store = ClientStore::open_in_memory().unwrap();
        let (own, _) = ready_pair(&store);
        let counts = store.chat_attachment_received_counts([4u8; 32]).unwrap();
        assert_eq!(counts.get(&own), Some(&0), "a sent file starts at nobody");
        assert!(store.chat_attachment_add_receiver(own, &[7u8; 32], 5).unwrap());
        assert!(!store.chat_attachment_add_receiver(own, &[7u8; 32], 6).unwrap(), "the same device again");
        assert!(store.chat_attachment_add_receiver(own, &[8u8; 32], 7).unwrap());
        assert_eq!(
            store.chat_attachment_received_counts([4u8; 32]).unwrap().get(&own),
            Some(&2)
        );
        assert!(store.chat_attachment_received_counts([5u8; 32]).unwrap().is_empty(), "another conversation");
    }

    #[test]
    fn receivers_go_with_their_row() {
        let store = ClientStore::open_in_memory().unwrap();
        let (own, _) = ready_pair(&store);
        store.chat_attachment_add_receiver(own, &[7u8; 32], 5).unwrap();
        store.chat_clear_history(&[[4u8; 32]]).unwrap();
        assert!(store.chat_attachment_received_counts([4u8; 32]).unwrap().is_empty());
        let left: u64 = store
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM chat_attachment_receivers", [], |row| row.get(0))
                    .map_err(ClientStoreError::Sqlite)
            })
            .unwrap();
        assert_eq!(left, 0, "no receiver outlives the file it received");
    }
}
