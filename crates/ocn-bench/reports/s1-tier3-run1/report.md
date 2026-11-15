# OCN M3.6.0 容量基线报告 — s1 tier3

| 机型 | CPU | 内存 | macOS | 磁盘 | Rust | commit |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| MacBookPro13,2 | Intel(R) Core(TM) i5-6267U CPU @ 2.90GHz (4 核) | 8589934592 | 12.7.6 | PCI-Express | rustc 1.99.1 (58cf8f9c3 2026-10-13) | a5a31d6 |


> 延迟口径：应用层端到端（submit 返回前 → recv_push 返回后），含两端排队；时钟 = 同机 CLOCK_MONOTONIC_RAW（mono_ns），按 MessageID 唯一配对。非网络层延迟。
## 场景参数

- scenario: s1
- tier: 3
- routes: 1
- rate: 10 msg/s
- payload: 1024 B
- clients/relay: 1（1 sender + 1 receiver/对）
- duration: 300s
- repeat: 1

## 结果

- 组网完成：Some(10) ms
- 发送消息：1
- 接收事件：1
- worker 异常退出：0
- 一致性（零丢失零重复）：true
- 接收重复：0（重复率 0.0%）
- victim（relay-1）gaps+recovery 终值：0（同步触发 rs_page：0）

| relay | 缺失 | 多出 |
|---|---|---|
| relay-0 | 0 | 0 |

## 插桩指标行计数（stderr）

| relay | sched_metrics | batch_write | rs_page |
|---|---|---|---|
