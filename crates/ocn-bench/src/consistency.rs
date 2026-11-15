//! 完备性判据（docs/12 §4.4「零丢失零重复」，与 M3.5.6 harness 的
//! assert_same_messages 同款口径）：每个 relay 库的 message_id 集合 ==
//! 发送集合。local_sequence 烧号不是缺陷。

use std::collections::HashSet;
use std::path::Path;

pub fn count_messages(db: &Path) -> i64 {
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0)).unwrap()
}

#[derive(Debug)]
pub struct ConsistencyReport {
    pub zero_loss: bool,
    pub per_relay: Vec<(String, usize, usize)>, // (relay, 缺失, 多出)
}

pub fn compare(sent: &[[u8; 32]], relays: &[(String, Vec<[u8; 32]>)]) -> ConsistencyReport {
    let sent_set: HashSet<[u8; 32]> = sent.iter().copied().collect();
    let per_relay: Vec<(String, usize, usize)> = relays
        .iter()
        .map(|(relay, ids)| {
            let relay_set: HashSet<[u8; 32]> = ids.iter().copied().collect();
            let missing = sent_set.difference(&relay_set).count();
            let extra = relay_set.difference(&sent_set).count();
            (relay.clone(), missing, extra)
        })
        .collect();
    let zero_loss = per_relay.iter().all(|&(_, missing, extra)| missing == 0 && extra == 0);
    ConsistencyReport { zero_loss, per_relay }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_sets_pass() {
        let sent = vec![[1u8; 32], [2; 32]];
        let relays = vec![("r0".into(), sent.clone()), ("r1".into(), sent.clone())];
        assert!(compare(&sent, &relays).zero_loss);
    }

    #[test]
    fn missing_and_extra_fail() {
        let sent = vec![[1u8; 32], [2; 32]];
        let relays = vec![
            ("r0".into(), vec![[1u8; 32]]),                    // 缺 [2;32]
            ("r1".into(), vec![[1u8; 32], [2; 32], [9; 32]]), // 多 [9;32]（重复消息的另一直接证据）
        ];
        let report = compare(&sent, &relays);
        assert!(!report.zero_loss);
        assert_eq!(report.per_relay[0], ("r0".into(), 1, 0));
        assert_eq!(report.per_relay[1], ("r1".into(), 0, 1));
    }
}
