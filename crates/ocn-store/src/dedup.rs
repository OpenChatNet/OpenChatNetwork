use std::time::Duration;

pub struct DedupCache {
    inner: moka::sync::Cache<[u8; 32], Vec<u8>>,
}

impl DedupCache {
    pub fn new(ttl: Duration, max_entries: u64) -> Self {
        Self {
            inner: moka::sync::Cache::builder()
                .time_to_live(ttl)
                .max_capacity(max_entries)
                .build(),
        }
    }

    pub fn get(&self, message_id: &[u8; 32]) -> Option<Vec<u8>> {
        self.inner.get(message_id)
    }

    pub fn insert(&self, message_id: [u8; 32], receipt_bytes: Vec<u8>) {
        self.inner.insert(message_id, receipt_bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_receipt_is_returned_for_known_message() {
        let cache = DedupCache::new(Duration::from_secs(120), 1_000);
        cache.insert([1u8; 32], b"receipt".to_vec());
        assert_eq!(cache.get(&[1u8; 32]), Some(b"receipt".to_vec()));
    }

    #[test]
    fn unknown_message_is_a_miss() {
        let cache = DedupCache::new(Duration::from_secs(120), 1_000);
        assert_eq!(cache.get(&[2u8; 32]), None);
    }

    #[test]
    fn entry_expires_after_ttl() {
        let cache = DedupCache::new(Duration::from_millis(50), 1_000);
        cache.insert([3u8; 32], b"receipt".to_vec());
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(cache.get(&[3u8; 32]), None);
    }
}
