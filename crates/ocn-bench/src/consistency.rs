//! 完备性判据（docs/12 §4.4「零丢失零重复」，与 M3.5.6 harness 的
//! assert_same_messages 同款口径）：每个 relay 库的 message_id 集合 ==
//! 发送集合。local_sequence 烧号不是缺陷。
//! Task 5 先落 count_messages（worker 测试用）；compare 在 Task 8 补齐。

use std::path::Path;

pub fn count_messages(db: &Path) -> i64 {
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0)).unwrap()
}
