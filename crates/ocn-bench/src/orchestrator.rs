//! orchestrator：S1 场景贯通（docs/12 §4.1）——拉起真实 relay 二进制 +
//! worker 子进程、事件泵、资源采样、收敛等待、一致性报告。
//! 只编排，不进被测进程内部（容量实验不受 cargo test 生命周期约束）。

use std::collections::HashSet;
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::time::Duration;

use libp2p::Multiaddr;
use tokio::sync::mpsc;

use crate::consistency::{compare, ConsistencyReport};
use crate::observe::dir_size_bytes;
use crate::report::{MachineInfo, RunPaths};
use crate::topology::{ensure_relay_bin, RelayProcess, PORT_BASE};
use crate::worker::{mono_ns, WorkerPlan, WorkerRole};

/// CLI 场景参数 + 场景/档位（serde Serialize——报告与后续 repeat 复用）。
#[derive(Debug, Clone, serde::Serialize)]
pub struct ScenarioCfg {
    pub scenario: String,
    pub tier: usize,
    pub routes: usize,
    pub rate_per_sec: f64,
    pub payload_bytes: usize,
    pub clients_per_relay: usize,
    pub duration_secs: u64,
    pub repeat: usize,
    pub output_dir: String,
    pub relay_bin: Option<String>,
    /// M3.6.1：bootstrap 种子数（前 N 个 relay 为种子；D2 扇出轴）。默认 1
    /// = M3.6.0 形态（relay-0 唯一种子）。
    pub seeds: usize,
    /// M3.6.2 H3 探针：worker 发现+握手 deadline（默认 60000 = 既有行为）。
    pub discover_deadline_ms: u64,
    /// M3.6.2 H1 探针：每 relay 直连订阅者数（默认 0，≤4；spec §2.2）。
    pub dummy_subscribers: usize,
}

pub struct RunResult {
    pub sent_ids: Vec<[u8; 32]>,
    pub per_relay_message_ids: Vec<(String, Vec<[u8; 32]>)>,
    pub received_events: Vec<(String, u64, [u8; 32])>,
    pub build_complete_ms: Option<u64>,
    pub crashes: usize,
    /// s4 churn：计划内重启次数（不算 crash；docs/12 §4.3 S4）。
    pub planned_restarts: usize,
    /// received 事件中 message_id 的重复计数——GossipSub 与补偿同步协作
    /// 的直接观测量（docs/12 §4.4 S5）。
    pub receiver_duplicates: usize,
    /// victim relay（#1）sched 指标终值的 gaps+recovery——注入缺口必须
    /// 留下可观测痕迹（「fault bite」证据原则）。
    pub sched_gaps_at_victim: u64,
}

/// worker stdout 事件行（docs/12 §1.3 schema；ts_ns 均为 mono_ns 基准）。
#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct WorkerEventLine {
    kind: String,
    ts_ns: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    relay: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    route: Option<String>,
}

/// 收敛 deadline 必须 ≥ relay 侧最坏补齐延迟：成功 sync 后 (peer,route)
/// 有 fresh_after_success_ms=300s 免巡检窗口（scheduler.rs），窗口过期后
/// 还要等 ≤60s 的巡检网格对齐——最坏 ~360s（s5loop-5 实测 300.5s 补齐，
/// 300s deadline 下 ~1/6 概率 flake）。480s 留余量。
const CONVERGENCE_DEADLINE_SECS: u64 = 480;

/// worker 进程用哪个可执行：正式路径 = current_exe 自复制；cargo test 下
/// current_exe 是 libtest/集成测试 harness（拒绝 `--plan`），回退为显式
/// 构建 target/m36bench/ocn-bench（与 ensure_relay_bin 同款约定）。
/// 判据 = 可执行文件名不是 "ocn-bench"（覆盖 libtest `ocn_bench-*` 与
/// 集成测试 `smoke-*` 等一切 harness 命名）。
fn bench_exe() -> Result<PathBuf, String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let is_bench_bin = exe
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == "ocn-bench");
    if is_bench_bin {
        return Ok(exe);
    }
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../");
    let status = std::process::Command::new("cargo")
        .args(["build", "--profile", "m36bench", "--bin", "ocn-bench", "-p", "ocn-bench"])
        .current_dir(&workspace_root)
        .status()
        .map_err(|e| format!("spawn cargo build: {e}"))?;
    if !status.success() {
        return Err("cargo build --profile m36bench (ocn-bench) failed".into());
    }
    Ok(workspace_root.join("target/m36bench/ocn-bench"))
}

pub async fn run_scenario(cfg: &ScenarioCfg, run_paths: &RunPaths) -> Result<RunResult, String> {
    let machine = MachineInfo::capture();
    let bin = ensure_relay_bin(&cfg.relay_bin);
    let run_dir = &run_paths.dir;

    // 1) 拓扑：tier 个 relay，端口 PORT_BASE+i；前 cfg.seeds 个是种子
    //    （不拨号），其余拨全部种子（M3.6.1 --seeds；seeds=1 退化为
    //    M3.6.0 形态「relay-0 唯一种子」）。直接调用 run_scenario 的测试
    //    可能未过 validate_seeds——min() 防越界。
    let seeds = cfg.seeds.min(cfg.tier);
    let seed_addrs: Vec<Multiaddr> = (0..seeds)
        .map(|i| format!("/ip4/127.0.0.1/udp/{}/quic-v1", PORT_BASE + i as u16).parse().unwrap())
        .collect();
    let mut relays: Vec<RelayProcess> = Vec::new();
    for i in 0..cfg.tier {
        let data_dir = run_dir.join(format!("relay-{i}"));
        let bootstrap: Vec<Multiaddr> = if i < seeds {
            Vec::new()
        } else {
            seed_addrs.clone()
        };
        let relay = RelayProcess::spawn(&bin, &data_dir, PORT_BASE + i as u16, &bootstrap)
            .map_err(|e| format!("relay-{i} spawn: {e}"))?;
        relays.push(relay);
    }

    // 2) worker 计划：每 relay clients_per_relay 对（1 sender + 1 receiver）。
    //    发送预算 = ceil(rate × duration)，均分给全部 sender；interval 取
    //    duration 的 80% / share——留 20% 启动偏斜余量，条数仍精确锁定。
    let senders = cfg.clients_per_relay * cfg.tier;
    let total_send = (cfg.rate_per_sec * cfg.duration_secs as f64).ceil().max(1.0) as usize;
    let base_share = total_send / senders;
    let remainder = total_send % senders;
    let duration_ms = cfg.duration_secs * 1_000;
    let interval_ms = |share: usize| share_interval_ms(duration_ms, share);

    let route_seeds: Vec<String> = (0..cfg.routes).map(|j| hex32(0x42 + j as u8)).collect();
    // M3.6.1 口径：s 系列 worker 拨「自己」的 relay（M3.6.0 行为，负载分摊）；
    // d1 worker 拨全部种子（发现路径测量口径——发现必须经由 KAD 而非
    // 直接指派）。差异在 attribution.md 注明。
    let s_series = cfg.scenario.starts_with('s');
    let d1 = cfg.scenario == "d1";
    let seed_bootstrap: Vec<String> = seed_addrs.iter().map(|a| a.to_string()).collect();
    let mut plans: Vec<(String, PathBuf)> = Vec::new(); // (label, plan path)
    let mut sender_idx = 0;
    for (i, relay) in relays.iter().enumerate() {
        let bootstrap: Vec<String> = if s_series {
            vec![relay.listen_addr.to_string()]
        } else {
            seed_bootstrap.clone()
        };
        for k in 0..cfg.clients_per_relay {
            let sender_label = format!("relay-{i}-sender-{k}");
            let share = base_share + usize::from(sender_idx < remainder);
            plans.push((
                sender_label.clone(),
                write_plan(run_dir, &WorkerPlan {
                    data_dir: run_dir.join(format!("w-relay{i}-sender{k}")).to_str().unwrap().into(),
                    bootstrap: bootstrap.clone(),
                    routes: route_seeds.clone(),
                    admin_seed: hex32(0x07),
                    device_seed: hex32(0xA0 + (i * cfg.clients_per_relay + k) as u8),
                    role: WorkerRole::Send,
                    // d1 静态建网：零负载——发现+握手+订阅后即 done
                    // （建网即测，排除数据面干扰，spec §4 D1）。
                    send_count: if d1 { 0 } else { share },
                    interval_ms: if d1 { 0 } else { interval_ms(share) },
                    payload_bytes: cfg.payload_bytes,
                    relay_peer_id: Some(relays[i].peer_id.to_string()),
                    duration_cap_ms: duration_ms,
                    discover_deadline_ms: cfg.discover_deadline_ms,
                })?,
            ));
            sender_idx += 1;
            let receiver_label = format!("relay-{i}-receiver-{k}");
            plans.push((
                receiver_label,
                write_plan(run_dir, &WorkerPlan {
                    data_dir: run_dir.join(format!("w-relay{i}-recv{k}")).to_str().unwrap().into(),
                    bootstrap: bootstrap.clone(),
                    routes: route_seeds.clone(),
                    admin_seed: hex32(0x07),
                    device_seed: hex32(0xC0 + (i * cfg.clients_per_relay + k) as u8),
                    role: WorkerRole::Receive,
                    send_count: 0,
                    interval_ms: 0,
                    payload_bytes: cfg.payload_bytes,
                    relay_peer_id: Some(relays[i].peer_id.to_string()),
                    // receiver 必须活过整个收敛窗口：重启后的 relay 要先由
                    // client 重订阅恢复 topic 成员资格（实测重连+重订阅
                    // ~10s），再等 scheduler 60s 周期巡检反熵补齐。提前自然
                    // 退出的 receiver 会让重启 relay 困在「无成员资格」状态。
                    duration_cap_ms: duration_ms
                        + CONVERGENCE_DEADLINE_SECS * 1_000
                        + 10_000,
                    discover_deadline_ms: cfg.discover_deadline_ms,
                })?,
            ));
            for k in 0..cfg.dummy_subscribers {
                let (label, plan) = dummy_worker_plan(
                    run_dir, i, k,
                    &relay.listen_addr.to_string(), &relays[i].peer_id.to_string(),
                    cfg, &route_seeds, duration_ms,
                );
                plans.push((label, write_plan(run_dir, &plan)?));
            }
        }
    }

    // 3) spawn worker 进程（current_exe + worker 子命令），stdout piped。
    // 先解析/构建 worker 可执行再起表：cargo test 下这步要构建 m36bench
    // 二进制（分钟级），不能算进运行时钟。
    let bench_bin = bench_exe()?;
    let start_ns = mono_ns();
    let mut sampler = crate::observe::Sampler::new(&run_paths.samples_path);
    sampler.add(std::process::id(), "orchestrator");
    for (i, relay) in relays.iter().enumerate() {
        sampler.add(relay.pid, &format!("relay-{i}"));
    }
    let mut events_out = std::io::BufWriter::new(
        std::fs::File::create(&run_paths.events_path).map_err(|e| format!("events.jsonl: {e}"))?,
    );

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut pump_handles = Vec::new();
    let mut worker_pids: Vec<(String, u32)> = Vec::new();
    for (label, plan_path) in &plans {
        // M3.6.1：worker stderr 落盘（client 侧 W1-W3 ocn_metrics 行的
        // 载体，Task 9 discovery 分析按此命名扫描）。
        let stderr_path = run_dir.join(format!(
            "worker-{}.stderr",
            label.replace(['/', ':'], "_"),
        ));
        let stderr_file = std::fs::OpenOptions::new()
            .create(true).write(true).truncate(false)
            .open(&stderr_path)
            .map_err(|e| format!("worker stderr file {stderr_path:?}: {e}"))?;
        let child = std::process::Command::new(&bench_bin)
            .args(["worker", "--plan"])
            .arg(plan_path)
            .stdout(std::process::Stdio::piped())
            .stderr(stderr_file)
            .spawn()
            .map_err(|e| format!("{label} spawn: {e}"))?;
        worker_pids.push((label.clone(), child.id()));
        sampler.add(child.id(), label);
        let tx = tx.clone();
        let label = label.clone();
        let stdout = child.stdout.expect("piped stdout");
        pump_handles.push(tokio::task::spawn_blocking(move || {
            let mut done_seen = false;
            let reader = std::io::BufReader::new(stdout);
            for line in reader.lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str::<WorkerEventLine>(&line) {
                    if event.kind == "done" {
                        done_seen = true;
                    }
                    let _ = tx.send((label.clone(), event));
                }
            }
            done_seen
        }));
    }
    drop(tx);

    // 4) 主循环：事件泵 + 1s 采样 + 5s 磁盘。负载时长从组网完成起算；
    //    组网未成兜底 2×duration + 120s 强制退出。
    let total_workers = build_gate_workers(&plans);
    let mut handshaked = 0usize;
    let mut sent_ids: Vec<[u8; 32]> = Vec::new();
    let mut received_events: Vec<(String, u64, [u8; 32])> = Vec::new();
    let mut done_workers: HashSet<String> = HashSet::new();
    let mut build_ns: Option<u64> = None;
    let mut crashes = 0usize;
    // s4 churn（docs/12 §4.3）：负载期每 interval 重启 max(1, tier/10) 个
    // relay（轮转序）。同 data-dir/端口重启 → PeerId 不变（key 持久化）。
    // 生产 30s/10%；duration < 60s 的压缩场景用 10s（测试时限适配）。
    let churn = cfg.scenario.starts_with("s4");
    let churn_interval_ms: u64 = if cfg.duration_secs < 60 { 10_000 } else { 30_000 };
    let churn_batch = (cfg.tier / 10).max(1);
    let mut churn_rotation = 0usize;
    let mut planned_restarts = 0usize;
    let mut next_churn_ms: u64 = churn_interval_ms;
    // s5 断档恢复（docs/12 §4.4）：负载 1/3 时刻对 victim（relay #1）的 DB
    // 持外部排他写锁 20s——被注入 relay 的写入阻塞满 busy_timeout 后
    // SQLITE_BUSY 失败，制造真实缺口；释放后靠反熵补齐。
    let s5 = cfg.scenario.starts_with("s5");
    let mut s5_lock_handle: Option<tokio::task::JoinHandle<()>> = None;
    const S5_HOLD_MS: u64 = 20_000;
    let hard_cap_ns = Duration::from_millis(duration_ms * 2 + 120_000).as_nanos() as u64;

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut tick_count = 0u64;
    // sender 完成宽限：负载时一到，等全部 sender 发完再收（churn 重启窗口
    // 会拖慢发送——被我们 kill 掉的未完成 sender 不是真 crash）。上限
    // duration + 60s， receivers 随后统一 kill。
    let senders_total = plans.iter().filter(|(l, _)| l.contains("-sender-")).count();
    let grace_ns: u64 = 60_000_000_000;
    loop {
        let load_elapsed = build_ns.map_or(0, |b| mono_ns().saturating_sub(b));
        let senders_done = done_workers.iter().filter(|l| l.contains("-sender-")).count();
        let load_over = build_ns.is_some() && load_elapsed >= duration_ms * 1_000_000;
        let grace_over = build_ns.is_some() && load_elapsed >= duration_ms * 1_000_000 + grace_ns;
        if (load_over && senders_done == senders_total)
            || grace_over
            || mono_ns().saturating_sub(start_ns) >= hard_cap_ns
        {
            break;
        }
        tokio::select! {
            event = rx.recv() => {
                match event {
                    Some((label, event)) => {
                        use std::io::Write;
                        let mut line = serde_json::to_string(&event).unwrap();
                        line.push('\n');
                        let _ = events_out.write_all(line.as_bytes());
                        match event.kind.as_str() {
                            "handshaked" => {
                                handshaked += 1;
                                if handshaked == total_workers && build_ns.is_none() {
                                    build_ns = Some(mono_ns());
                                }
                            }
                            "sent" => {
                                if let Some(id) = event.message_id.as_deref().and_then(hex_to_32) {
                                    sent_ids.push(id);
                                }
                            }
                            "received" => {
                                if let Some(id) = event.message_id.as_deref().and_then(hex_to_32) {
                                    received_events.push((label.clone(), event.ts_ns, id));
                                }
                            }
                            "done" => {
                                done_workers.insert(label);
                            }
                            _ => {}
                        }
                    }
                    None => break,
                }
            }
            _ = tick.tick() => {
                tick_count += 1;
                sampler.tick(mono_ns());
                // 到点重启轮转序中的下一批 relay（同 data-dir/端口 → PeerId
                // 不变；worker 的 submit 重试穿越重启窗口）。
                if churn {
                    if let Some(built) = build_ns {
                        if mono_ns().saturating_sub(built) / 1_000_000 >= next_churn_ms {
                            next_churn_ms += churn_interval_ms;
                            for _ in 0..churn_batch {
                                let i = churn_rotation % cfg.tier;
                                churn_rotation += 1;
                                let data_dir = run_dir.join(format!("relay-{i}"));
                                let bootstrap: Vec<Multiaddr> = if i < seeds {
                                    Vec::new()
                                } else {
                                    seed_addrs.clone()
                                };
                                relays[i].stop();
                                match RelayProcess::spawn(&bin, &data_dir, PORT_BASE + i as u16, &bootstrap) {
                                    Ok(relay) => {
                                        sampler.add(relay.pid, &format!("relay-{i}"));
                                        relays[i] = relay;
                                        planned_restarts += 1;
                                    }
                                    Err(e) => {
                                        eprintln!("ocn-bench: churn restart relay-{i} failed: {e}");
                                    }
                                }
                            }
                        }
                    }
                }
                // s5：到 duration/3 一次性注入 20s 排他锁（fire-and-forget，
                // 主循环结束后、收敛等待前 join——锁先释放再判收敛）。
                if s5 && s5_lock_handle.is_none() {
                    if let Some(built) = build_ns {
                        if mono_ns().saturating_sub(built) / 1_000_000 >= duration_ms / 3 {
                            let db = run_dir.join("relay-1/database/relay.db");
                            s5_lock_handle = Some(tokio::task::spawn_blocking(move || {
                                hold_db_exclusive(&db, Duration::from_millis(S5_HOLD_MS));
                            }));
                        }
                    }
                }
                if tick_count % 5 == 0 {
                    use std::io::Write;
                    for (i, _) in relays.iter().enumerate() {
                        let dir = run_dir.join(format!("relay-{i}"));
                        let line = format!(
                            "{{\"t\":\"disk\",\"ts_ns\":{},\"label\":\"relay-{i}\",\"bytes\":{}}}\n",
                            mono_ns(),
                            dir_size_bytes(&dir)
                        );
                        let _ = events_out.write_all(line.as_bytes());
                    }
                    let _ = events_out.flush();
                }
            }
        }
    }

    // 5) 收敛等待：「等待，不丢弃」在测量侧的镜像——轮询各 relay DB
    //    message_id 集合两两一致且 ⊇ sent，300s deadline。
    //    workers（尤其 receiver）此时必须仍然存活：重启后的 relay 要靠
    //    client 重订阅恢复 topic 成员资格，再靠 scheduler 60s 周期巡检
    //    反熵补齐（无新流量也能触发）。在收敛前杀 worker 会把重启 relay
    //    困在「无成员资格」状态——巡检无候选，永不收敛（s4dbg4 实测：
    //    relay-2 31s 重启、worker 38s 被杀 → 缺 51 条 300s 不补）。
    //    收敛期 receiver 的 received 事件进通道但无人消费——延迟测量
    //    口径以负载期为限，收敛期投递不计入。
    //    s5 前置：排他锁必须已释放（否则 victim 写入永远失败，收敛判空）。
    if let Some(handle) = s5_lock_handle {
        let _ = handle.await;
    }
    let sent_set: HashSet<[u8; 32]> = sent_ids.iter().copied().collect();
    let db_paths: Vec<(String, PathBuf)> = relays
        .iter()
        .enumerate()
        .map(|(i, _)| (format!("relay-{i}"), run_dir.join(format!("relay-{i}/database/relay.db"))))
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(CONVERGENCE_DEADLINE_SECS);
    let per_relay_message_ids: Vec<(String, Vec<[u8; 32]>)> = loop {
        let ids: Vec<(String, Vec<[u8; 32]>)> = db_paths
            .iter()
            .map(|(label, db)| (label.clone(), read_message_ids(db)))
            .collect();
        let converged = !ids.is_empty()
            && ids.iter().all(|(_, relay_ids)| {
                let set: HashSet<[u8; 32]> = relay_ids.iter().copied().collect();
                sent_set.difference(&set).count() == 0
            })
            && ids.windows(2).all(|w| {
                w[0].1.iter().copied().collect::<HashSet<_>>()
                    == w[1].1.iter().copied().collect::<HashSet<_>>()
            });
        if converged || std::time::Instant::now() > deadline {
            break ids;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    };

    // 6) 收敛结束：kill workers，join pump 收尸。receiver 由 orchestrator
    //    主动 kill，无 done 属正常；sender 的 done 在自然完成时发出——
    //    没 done 的 sender 记 crash。
    for (_, pid) in &worker_pids {
        unsafe { libc::kill(*pid as i32, libc::SIGKILL); }
    }
    for handle in pump_handles {
        let _ = handle.await;
    }
    for (label, _) in &worker_pids {
        if label.contains("-sender-") && !done_workers.contains(label) {
            crashes += 1;
        }
    }
    use std::io::Write;
    let _ = events_out.flush();
    sampler.flush();

    // 7) relay stderr 指标事件计数（Task 6 插桩 → Task 7 解析）。
    //    victim（relay #1）的 sched 终值 gaps+recovery 即注入缺口的
    //    可观测痕迹；计数器单调累加，取最后一条即终值。
    let mut metrics_summary: Vec<(String, usize, usize, usize)> = Vec::new(); // (relay, sched, batch, rs)
    let mut sched_gaps_at_victim: u64 = 0;
    let mut victim_sync_count: usize = 0;
    for (i, relay) in relays.iter().enumerate() {
        let events = crate::collect::parse_stderr_file(&relay.stderr_path);
        let sched = events.iter().filter(|e| matches!(e, crate::collect::MetricEvent::SchedMetrics { .. })).count();
        let batch = events.iter().filter(|e| matches!(e, crate::collect::MetricEvent::BatchWrite { .. })).count();
        let rs = events.iter().filter(|e| matches!(e, crate::collect::MetricEvent::RsPage { .. })).count();
        if i == 1 {
            victim_sync_count = rs;
            if let Some(crate::collect::MetricEvent::SchedMetrics { gaps, recovery, .. }) =
                events.iter().rev().find(|e| matches!(e, crate::collect::MetricEvent::SchedMetrics { .. }))
            {
                sched_gaps_at_victim = gaps + recovery;
            }
        }
        metrics_summary.push((format!("relay-{i}"), sched, batch, rs));
    }
    // received 事件重复计数：总数 - 去重后基数（docs/12 §4.4 重复率分子）。
    let received_unique: HashSet<[u8; 32]> = received_events.iter().map(|(_, _, id)| *id).collect();
    let receiver_duplicates = received_events.len() - received_unique.len();

    for relay in relays.iter_mut() {
        relay.stop();
    }

    // M3.6.1：每 run 自动产 discovery.md（七段 + 四层，spec §2/§6）。
    // churn 重启后 relays 的 peer_id 不变（密钥随 data_dir 持久）。
    // 分析失败不判 run 失败——测量数据仍在（stderr/events 原始行未动）。
    let relay_peer_ids: Vec<String> = relays.iter().map(|r| r.peer_id.to_string()).collect();
    if let Err(e) = crate::discovery::write_discovery_md(&run_paths.dir, &relay_peer_ids) {
        eprintln!("ocn-bench: discovery.md: {e}");
    }

    // 8) 一致性 + 报告。
    let report = compare(&sent_ids, &per_relay_message_ids);
    write_report(run_paths, cfg, &machine, &RunResult {
        sent_ids: sent_ids.clone(),
        per_relay_message_ids: per_relay_message_ids.clone(),
        received_events: received_events.clone(),
        build_complete_ms: build_ns.map(|b| (b - start_ns) / 1_000_000),
        crashes,
        planned_restarts,
        receiver_duplicates,
        sched_gaps_at_victim,
    }, &report, &metrics_summary, victim_sync_count);

    Ok(RunResult {
        sent_ids,
        per_relay_message_ids,
        received_events,
        build_complete_ms: build_ns.map(|b| (b - start_ns) / 1_000_000),
        crashes,
        planned_restarts,
        receiver_duplicates,
        sched_gaps_at_victim,
    })
}

/// 矩阵轴解析（docs/12 §4.3）：s2 展开为 低(10)/中(50)/高(200) msg/s
/// 三份；s3 展开为 Route 1/16/64 三份（tier 固定 10）；其余单份。
/// 每份的 scenario 字符串带轴后缀（如 s2-rate50），RunPaths 目录名随之
/// 区分；seeds 轴（D2 复用 d1 tier50）由 create 的 seeds 参数入名。
/// seeds 与 tier 的关系校验（run 组装层；cli 层只查 seeds >= 1）。
/// seeds > tier 意味着「全员种子、无人拨号」，网络永不连通。
pub fn validate_seeds(seeds: usize, tier: usize) -> Result<(), String> {
    if seeds >= 1 && seeds <= tier {
        Ok(())
    } else {
        Err(format!("--seeds must be within 1..={tier}"))
    }
}

pub fn resolve_scenario(scenario: &str, tier: usize, cli: &ScenarioCfg) -> Vec<ScenarioCfg> {
    let variant = |scenario: &str, tier: usize, rate: f64, routes: usize| {
        let mut cfg = cli.clone();
        cfg.scenario = scenario.into();
        cfg.tier = tier;
        cfg.rate_per_sec = rate;
        cfg.routes = routes;
        cfg
    };
    match scenario {
        "s2" => vec![
            variant("s2-rate10", tier, 10.0, cli.routes),
            variant("s2-rate50", tier, 50.0, cli.routes),
            variant("s2-rate200", tier, 200.0, cli.routes),
        ],
        // s3 固定 tier 10（docs/12 §4.3：Route 轴与档位轴解耦）。
        "s3" => vec![
            variant("s3-routes1", 10, cli.rate_per_sec, 1),
            variant("s3-routes16", 10, cli.rate_per_sec, 16),
            variant("s3-routes64", 10, cli.rate_per_sec, 64),
        ],
        // d1（M3.6.1 静态建网）与 s1/s4/s5：单变体。
        _ => vec![cli.clone()],
    }
}

/// CLI 入口：run 子命令 → 组装 ScenarioCfg → 逐变体逐 repeat 跑 → 退出码
/// 0=全过 / 1=一致性失败 / 2=运行错误 / 3=复现方差超差（取最差，变体间
/// 不互相中止）。
// CLI 入口逐旗标聚合参数（clap 侧本就平铺）——参数数豁免。
#[allow(clippy::too_many_arguments)]
pub async fn run_cli(
    scenario: String,
    tier: usize,
    routes: usize,
    rate_per_sec: f64,
    payload_bytes: usize,
    clients_per_relay: usize,
    duration_secs: u64,
    repeat: usize,
    output_dir: &str,
    relay_bin: &Option<String>,
    seeds: usize,
    discover_deadline_ms: u64,
    dummy_subscribers: usize,
) -> i32 {
    if let Err(e) = validate_seeds(seeds, tier) {
        eprintln!("ocn-bench: {e}");
        return 2;
    }
    let cfg = ScenarioCfg {
        scenario: scenario.clone(),
        tier,
        routes,
        rate_per_sec,
        payload_bytes,
        clients_per_relay,
        duration_secs,
        repeat,
        output_dir: output_dir.into(),
        relay_bin: relay_bin.clone(),
        seeds,
        discover_deadline_ms,
        dummy_subscribers,
    };
    // 矩阵轴（docs/12 §4.3）：s2/s3 展开为多份，每份独立 run 目录。
    // 单个变体失败不得中止其余变体——退出码累计取最差（2>3>1 数值序），
    // 战役完整性优先（测量记录必须覆盖全矩阵）。
    let mut exit_code = 0i32;
    for cfg in resolve_scenario(&scenario, tier, &cfg) {
    let mut run_dirs: Vec<PathBuf> = Vec::new();
    for run_idx in 1..=cfg.repeat.max(1) {
        let paths = match RunPaths::create(&cfg.output_dir, &cfg.scenario, cfg.tier, run_idx, cfg.seeds) {
            Ok(paths) => paths,
            Err(e) => {
                eprintln!("ocn-bench: run dir: {e}");
                exit_code = exit_code.max(2);
                break;
            }
        };
        run_dirs.push(paths.dir.clone());
        match run_scenario(&cfg, &paths).await {
            Ok(result) => {
                let report = compare(&result.sent_ids, &result.per_relay_message_ids);
                println!(
                    "run {run_idx}: sent={} crashes={} build_complete_ms={:?} zero_loss={}",
                    result.sent_ids.len(),
                    result.crashes,
                    result.build_complete_ms,
                    report.zero_loss
                );
                if !report.zero_loss {
                    for (relay, missing, extra) in &report.per_relay {
                        eprintln!("  {relay}: missing={missing} extra={extra}");
                    }
                    // 该变体已无一致性问题之外的信息量，跳过剩余 repeat。
                    exit_code = exit_code.max(1);
                    break;
                }
            }
            Err(e) => {
                eprintln!("ocn-bench: run {run_idx} failed: {e}");
                exit_code = exit_code.max(2);
                break;
            }
        }
    }
    // --repeat 方差判定（docs/12 §4.6）：>1 份 run 时汇总指标对比，
    // 任一指标相对差异 >20% → REPRO_FAIL（退出码 3，区别于一致性 1）。
    if cfg.repeat > 1 && run_dirs.len() > 1 {
        let summaries: Vec<_> = run_dirs.iter().map(|d| crate::report::extract_summary(d)).collect();
        let (lines, ok) = crate::report::variance_verdict(&summaries);
        for line in &lines {
            println!("variance: {line}");
        }
        let verdict = if ok { "REPRO_OK" } else { "REPRO_FAIL" };
        println!("{} repeat={} verdict: {verdict}", cfg.scenario, cfg.repeat);
        if let Some(last) = run_dirs.last() {
            let _ = std::fs::write(
                last.join("verdict.txt"),
                format!("{verdict}\n{}\n", lines.join("\n")),
            );
        }
        if !ok {
            exit_code = exit_code.max(3);
        }
    }
    }
    exit_code
}

/// build_complete 分母 = 真实 worker 数：dummy 直连订阅者（标签含 -dummy-）
/// 不计入（spec §8.1 探针自证断言不依赖 dummy 自身 handshaked；Review Focus
/// #1——dummy 挂不上不得把 build 翻成 None 或虚高，H1 判定才可归因于机制）。
fn build_gate_workers(plans: &[(String, PathBuf)]) -> usize {
    plans.iter().filter(|(label, _)| !label.contains("-dummy-")).count()
}

/// H1 探针（spec §2.2）：dummy 直连订阅者——bootstrap 即目标 relay 地址，
/// 不经 KAD 发现路径，单纯制造 topic 成员资格（B8 机制检验：巡检候选集
/// 来自订阅表，无成员 relay 不被补齐）。标签不含 -sender-（不进 crash 计数）。
#[allow(clippy::too_many_arguments)]
fn dummy_worker_plan(
    run_dir: &Path,
    i: usize,
    k: usize,
    listen_addr: &str,
    relay_peer_id: &str,
    cfg: &ScenarioCfg,
    route_seeds: &[String],
    duration_ms: u64,
) -> (String, WorkerPlan) {
    let label = format!("relay-{i}-dummy-{k}");
    let plan = WorkerPlan {
        data_dir: run_dir.join(format!("w-relay{i}-dummy{k}")).to_str().unwrap().into(),
        bootstrap: vec![listen_addr.to_string()],
        routes: route_seeds.to_vec(),
        admin_seed: hex32(0x07),
        // u64 直接派生 64 位 hex——与 sender 0xA0/recv 0xC0 段错开且不回绕
        // （tier50×4 全组合唯一，见 dummy_device_seeds_distinct_at_tier50_x4）。
        device_seed: format!("{:064x}", 0xd000_0000u64 + (i * 5 + k) as u64),
        role: WorkerRole::Receive,
        send_count: 0,
        interval_ms: 0,
        payload_bytes: cfg.payload_bytes,
        relay_peer_id: Some(relay_peer_id.to_string()),
        duration_cap_ms: duration_ms + CONVERGENCE_DEADLINE_SECS * 1_000 + 10_000,
        discover_deadline_ms: cfg.discover_deadline_ms,
    };
    (label, plan)
}

fn write_plan(run_dir: &Path, plan: &WorkerPlan) -> Result<PathBuf, String> {
    let path = run_dir.join(format!("worker-{}.json", plan.data_dir.replace('/', "_")));
    std::fs::write(&path, serde_json::to_string(plan).unwrap())
        .map_err(|e| format!("write plan {path:?}: {e}"))?;
    Ok(path)
}

fn read_message_ids(db: &Path) -> Vec<[u8; 32]> {
    use rusqlite::OpenFlags;
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        db,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return Vec::new();
    };
    let Ok(mut stmt) = conn.prepare("SELECT message_id FROM messages") else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map([], |row| {
        let bytes: Vec<u8> = row.get(0)?;
        let mut id = [0u8; 32];
        if bytes.len() == 32 {
            id.copy_from_slice(&bytes);
        }
        Ok(id)
    }) else {
        return Vec::new();
    };
    rows.filter_map(Result::ok).collect()
}

fn write_report(
    run_paths: &RunPaths,
    cfg: &ScenarioCfg,
    machine: &MachineInfo,
    result: &RunResult,
    report: &ConsistencyReport,
    metrics_summary: &[(String, usize, usize, usize)],
    victim_sync_count: usize,
) {
    use std::io::Write;
    let mut md = String::new();
    md.push_str(&format!("# OCN M3.6.0 容量基线报告 — {} tier{}\n\n", cfg.scenario, cfg.tier));
    md.push_str(&machine.to_header_md());
    // 延迟口径（docs/12 §1.4 + 计划 Review Focus #3）：worker 时间戳在应用
    // 层（recv_push 返回后），高负载下含排队——不假装是网络延迟。
    md.push_str("\n\n> 延迟口径：应用层端到端（submit 返回前 → recv_push 返回后），\
                 含两端排队；时钟 = 同机 CLOCK_MONOTONIC_RAW（mono_ns），\
                 按 MessageID 唯一配对。非网络层延迟。");
    md.push_str(&format!("\n## 场景参数\n\n- scenario: {}\n- tier: {}\n- routes: {}\n- rate: {} msg/s\n- payload: {} B\n- clients/relay: {}（1 sender + 1 receiver/对）\n- duration: {}s\n- repeat: {}\n",
        cfg.scenario, cfg.tier, cfg.routes, cfg.rate_per_sec, cfg.payload_bytes, cfg.clients_per_relay, cfg.duration_secs, cfg.repeat));
    md.push_str(&format!("\n## 结果\n\n- 组网完成：{:?} ms\n- 发送消息：{}\n- 接收事件：{}\n- worker 异常退出：{}\n- 一致性（零丢失零重复）：{}\n- 接收重复：{}（重复率 {:.1}%）\n- victim（relay-1）gaps+recovery 终值：{}（同步触发 rs_page：{}）\n\n| relay | 缺失 | 多出 |\n|---|---|---|\n",
        result.build_complete_ms, result.sent_ids.len(), result.received_events.len(), result.crashes, report.zero_loss,
        result.receiver_duplicates,
        if result.received_events.is_empty() { 0.0 } else { result.receiver_duplicates as f64 * 100.0 / result.received_events.len() as f64 },
        result.sched_gaps_at_victim, victim_sync_count));
    for (relay, missing, extra) in &report.per_relay {
        md.push_str(&format!("| {relay} | {missing} | {extra} |\n"));
    }
    md.push_str("\n## 插桩指标行计数（stderr）\n\n| relay | sched_metrics | batch_write | rs_page |\n|---|---|---|---|\n");
    for (relay, sched, batch, rs) in metrics_summary {
        md.push_str(&format!("| {relay} | {sched} | {batch} | {rs} |\n"));
    }
    if let Ok(mut file) = std::fs::File::create(&run_paths.report_md_path) {
        let _ = file.write_all(md.as_bytes());
    }
}

/// s5 注入：对 victim 的 SQLite 库持排他写锁 `hold` 时长（docs/12 §4.4；
/// M3.5.6 tests/common WriteLock 的多进程等价）。WAL 下 `BEGIN IMMEDIATE`
/// 立即取得写锁：读者不受影响，被注入 relay 的 StoreWriter 写入阻塞满
/// busy_timeout 后以 SQLITE_BUSY 失败。持锁与注入抢锁是竞态：
/// busy_timeout=0 的 BEGIN IMMEDIATE 撞上在飞写入立即 BUSY，带重试获取。
/// 必须在 blocking task 上跑（持锁睡眠会阻塞 executor 线程）。
fn hold_db_exclusive(db_path: &Path, hold: Duration) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let conn = loop {
        let conn = rusqlite::Connection::open(db_path).expect("open victim db");
        conn.busy_timeout(Duration::ZERO).expect("busy_timeout 0");
        match conn.execute_batch("BEGIN IMMEDIATE;") {
            Ok(()) => break conn,
            Err(rusqlite::Error::SqliteFailure(e, _))
                if e.code == rusqlite::ErrorCode::DatabaseBusy =>
            {
                assert!(std::time::Instant::now() < deadline, "s5 lock never acquired");
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("s5 lock acquire failed: {e}"),
        }
    };
    std::thread::sleep(hold);
    // Drop 回滚释放（conn 离开作用域）。
    drop(conn);
}

fn hex32(b: u8) -> String {
    [b; 32].iter().map(|x| format!("{x:02x}")).collect()
}

/// sender 的发送间隔：duration 的 80% / share——留 20% 启动偏斜余量。
/// share=0 合法（发送预算 < sender 数时的零预算 worker），不得除零。
fn share_interval_ms(duration_ms: u64, share: usize) -> u64 {
    (duration_ms * 4 / 5 / share.max(1) as u64).max(1)
}

fn hex_to_32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

#[cfg(test)]
// 场景测试经 SERIAL 锁强制串行（端口段互斥；锁生命周期=测试全程，
// 单锁无重入、无死锁面）——await_holding_lock 告警定向豁免。
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;

    fn test_cfg(scenario: &str, tier: usize) -> ScenarioCfg {
        ScenarioCfg {
            scenario: scenario.into(),
            tier,
            routes: 1,
            rate_per_sec: 10.0,
            payload_bytes: 1024,
            clients_per_relay: 1,
            duration_secs: 300,
            repeat: 1,
            output_dir: "reports".into(),
            relay_bin: None,
            seeds: 1,
            discover_deadline_ms: 60_000,
            dummy_subscribers: 0,
        }
    }

    #[test]
    fn build_gate_excludes_dummy_plans() {
        // Review Focus #1 / spec §8.1：build_complete 分母只含真实 worker——
        // dummy 直连订阅者挂不上或慢挂不得翻转 build 判定（探针自身扰动）。
        // 实证：r3-h1 tier50 曾出现 handshaked 120/150（30 个真实 worker fatal），
        // 分母含 dummy 会让「dummy 没挂上」与「机制假」不可区分。
        let plans: Vec<(String, PathBuf)> = vec![
            ("relay-0-sender-0".to_string(), PathBuf::from("a")),
            ("relay-0-receiver-0".to_string(), PathBuf::from("b")),
            ("relay-1-dummy-0".to_string(), PathBuf::from("c")),
            ("relay-4-dummy-3".to_string(), PathBuf::from("d")),
        ];
        assert_eq!(super::build_gate_workers(&plans), 2);
        assert_eq!(super::build_gate_workers(&[]), 0);
    }

    #[test]
    fn dummy_plans_attach_directly_and_skip_kad() {
        // H1 探针（spec §2.2）：dummy 直连目标 relay——bootstrap 即其地址
        // （非 seed_bootstrap），不经 KAD；标签不含 -sender-（不进 crash 计数）。
        let tmp = tempfile::tempdir().unwrap();
        let cfg = test_cfg("d1", 2);
        let route_seeds: Vec<String> = vec!["4242".repeat(16)];
        let (label, plan) = super::dummy_worker_plan(
            tmp.path(), 1, 0,
            "/ip4/127.0.0.1/udp/41001/quic-v1", "12D3KooTARGET",
            &cfg, &route_seeds, 300_000,
        );
        assert_eq!(label, "relay-1-dummy-0");
        assert!(!label.contains("-sender-"));
        assert_eq!(plan.bootstrap, vec!["/ip4/127.0.0.1/udp/41001/quic-v1".to_string()],
            "dummy must attach directly to its relay, not via seed bootstrap");
        assert_eq!(plan.relay_peer_id, Some("12D3KooTARGET".to_string()));
        assert_eq!(plan.role, WorkerRole::Receive);
        assert_eq!(plan.send_count, 0);
        // 计划 JSON 往返（schema 契约，与既有 plan 测试同款）。
        let round: WorkerPlan =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(round, plan);
    }

    #[test]
    fn dummy_device_seeds_distinct_at_tier50_x4() {
        // device_seed 派生不得回绕（tier50×4 全组合唯一）。
        let cfg = test_cfg("d1", 50);
        let route_seeds: Vec<String> = vec!["4242".repeat(16)];
        let mut seeds: Vec<String> = Vec::new();
        for k in 0..4 {
            let (_, plan) = super::dummy_worker_plan(
                std::path::Path::new("/tmp"), 49, k,
                "/ip4/127.0.0.1/udp/41049/quic-v1", "12D3KooT",
                &cfg, &route_seeds, 300_000,
            );
            seeds.push(plan.device_seed);
        }
        let unique: std::collections::HashSet<_> = seeds.iter().collect();
        assert_eq!(unique.len(), 4, "device seeds must be distinct: {seeds:?}");
    }

    #[test]
    fn s2_expands_to_three_rates() {
        let base = test_cfg("s2", 10);
        let runs = resolve_scenario("s2", 10, &base);
        let rates: Vec<f64> = runs.iter().map(|c| c.rate_per_sec).collect();
        assert_eq!(rates, vec![10.0, 50.0, 200.0]);
        assert!(runs.iter().all(|c| c.tier == 10));
    }

    #[test]
    fn s3_expands_to_three_route_counts() {
        let base = test_cfg("s3", 10);
        let runs = resolve_scenario("s3", 10, &base);
        let routes: Vec<usize> = runs.iter().map(|c| c.routes).collect();
        assert_eq!(routes, vec![1, 16, 64]);
        assert!(runs.iter().all(|c| c.tier == 10));
    }

    #[test]
    fn s1_returns_single() {
        let base = test_cfg("s1", 30);
        assert_eq!(resolve_scenario("s1", 30, &base).len(), 1);
    }

    #[tokio::test]
    async fn s4_churn_survives_restart() {
        let _guard = crate::test_lock::SERIAL.lock().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        // 3 relay、短周期重启（参数压缩以适配测试时限；语义同 30s/10%）。
        let cfg = ScenarioCfg {
            scenario: "s4".into(), tier: 3, routes: 1, rate_per_sec: 5.0,
            payload_bytes: 64, clients_per_relay: 1, duration_secs: 35,
            repeat: 1, output_dir: tmp.path().to_str().unwrap().into(), relay_bin: None,
            seeds: 1, discover_deadline_ms: 60_000, dummy_subscribers: 0,
        };
        let paths = crate::report::RunPaths::create(&cfg.output_dir, "s4", 3, 1, 1).unwrap();
        let result = run_scenario(&cfg, &paths).await.expect("scenario");
        assert!(result.planned_restarts >= 1, "churn must actually restart a relay");
        assert_eq!(result.crashes, 0, "planned restart is not a crash");
        let report = crate::consistency::compare(&result.sent_ids, &result.per_relay_message_ids);
        assert!(report.zero_loss, "churn must not lose messages: {report:?}");
    }

    #[tokio::test]
    async fn s5_gap_recovers_full_set() {
        let _guard = crate::test_lock::SERIAL.lock().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let cfg = ScenarioCfg {
            scenario: "s5".into(), tier: 3, routes: 1, rate_per_sec: 5.0,
            payload_bytes: 64, clients_per_relay: 1, duration_secs: 40,
            repeat: 1, output_dir: tmp.path().to_str().unwrap().into(), relay_bin: None,
            seeds: 1, discover_deadline_ms: 60_000, dummy_subscribers: 0,
        };
        let paths = crate::report::RunPaths::create(&cfg.output_dir, "s5", 3, 1, 1).unwrap();
        let result = run_scenario(&cfg, &paths).await.expect("scenario");
        // 缺口必须真实发生：victim 的 sched 指标要有 gap 迹象（recovery/gaps
        // 之一 >0），否则组合场景退化为普通 S1（「fault bite」证据原则，
        // M3.5.6 终审教训）。
        assert!(result.sched_gaps_at_victim > 0 || result.receiver_duplicates > 0,
            "injected gap must leave an observable trace");
        // 注入窗口内的 Rejected(RelayUnavailable) 是「稍后重试」而非策略
        // 拒绝——worker 必须穿越注入窗口发完全部预算。
        assert_eq!(result.crashes, 0, "sender must survive the injection window");
        let report = crate::consistency::compare(&result.sent_ids, &result.per_relay_message_ids);
        assert!(report.zero_loss, "gap must heal to full set: {report:?}");
    }

    #[tokio::test]
    async fn s1_minimal_end_to_end() {
        let _guard = crate::test_lock::SERIAL.lock().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let cfg = ScenarioCfg {
            scenario: "s1".into(),
            tier: 3,
            routes: 1,
            rate_per_sec: 5.0,
            payload_bytes: 64,
            clients_per_relay: 1,
            duration_secs: 20,
            repeat: 1,
            output_dir: tmp.path().to_str().unwrap().into(),
            relay_bin: None,
            seeds: 1,
            discover_deadline_ms: 60_000,
            dummy_subscribers: 0,
        };
        let paths = crate::report::RunPaths::create(&cfg.output_dir, "s1", 3, 1, 1).unwrap();
        let result = run_scenario(&cfg, &paths).await.expect("scenario");
        assert!(result.build_complete_ms.is_some(), "network must form");
        assert_eq!(result.crashes, 0);
        // 发送条数语义锁定：send_count = ceil(rate × duration) = 100。
        assert_eq!(result.sent_ids.len(), 100);
        let report = crate::consistency::compare(&result.sent_ids, &result.per_relay_message_ids);
        assert!(report.zero_loss, "3-relay S1 must converge: {report:?}");
        assert!(paths.report_md_path.exists());
        // M3.6.1：worker stderr 落盘 + W1 行可解析（Task 7）。
        let files: Vec<String> = std::fs::read_dir(&paths.dir).unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("worker-") && n.ends_with(".stderr"))
            .collect();
        assert!(!files.is_empty(), "worker stderr files must exist: {:?}", files);
        let mut saw_metrics = false;
        for f in &files {
            for line in std::fs::read_to_string(paths.dir.join(f)).unwrap().lines() {
                if line.contains("\"t\":\"dial\"") || line.contains("\"t\":\"conn_established\"") {
                    saw_metrics = true;
                }
            }
        }
        assert!(saw_metrics, "at least one W1 line must be captured");
        // M3.6.1：每 run 自动产 discovery.md（Task 10）——段表含
        // dial+quic（段1+2 合并）与 W3 降级口径注明。
        let discovery_md = paths.dir.join("discovery.md");
        assert!(discovery_md.exists(), "discovery.md must be produced per run");
        let text = std::fs::read_to_string(&discovery_md).unwrap();
        assert!(text.contains("dial+quic"), "stage table present");
        assert!(text.contains("降级口径"), "W3 caveat line present");
    }

    #[test]
    fn d1_returns_single_variant() {
        let cli = test_cfg("d1", 50);
        assert_eq!(resolve_scenario("d1", 50, &cli).len(), 1);
    }

    #[test]
    fn seeds_clamped_to_tier_at_run_assembly() {
        // seeds > tier 是参数错误：解析层可过（--seeds 独立于 tier 校验），
        // run 组装层必须拒绝。
        assert_eq!(validate_seeds(3, 10), Ok(()));
        assert!(validate_seeds(11, 10).is_err());
    }

    #[test]
    fn share_interval_ms_zero_share_does_not_panic() {
        // 发送预算 < sender 数时 base_share=0（如 --tier 30 --rate-per-sec 1
        // --duration-secs 20 → 20 < 30）：share=0 的 sender 是合法的零预算
        // worker，interval 计算不得除零。
        let iv = share_interval_ms(20_000, 0);
        assert!(iv >= 1, "interval must stay positive, got {iv}");
        // 常规路径不受影响：80% 窗口均分。
        assert_eq!(share_interval_ms(20_000, 4), 4_000);
    }

    #[test]
    fn report_labels_latency_scope_and_clock() {
        // Review Focus #3：报告必须明示延迟口径——应用层端到端（submit
        // 返回前→recv_push 返回后）与 mono_ns 时钟源，不假装是网络延迟。
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = test_cfg("s1", 3);
        cfg.output_dir = tmp.path().to_str().unwrap().into(); // 不落 stray reports/
        let paths = crate::report::RunPaths::create(&cfg.output_dir, "s1", 3, 1, 1).unwrap();
        let result = RunResult {
            sent_ids: vec![[0u8; 32]],
            per_relay_message_ids: vec![("relay-0".into(), vec![[0u8; 32]])],
            received_events: vec![("relay-0".into(), 1, [0u8; 32])],
            build_complete_ms: Some(10),
            crashes: 0,
            planned_restarts: 0,
            receiver_duplicates: 0,
            sched_gaps_at_victim: 0,
        };
        let report = crate::consistency::compare(&result.sent_ids, &result.per_relay_message_ids);
        write_report(&paths, &cfg, &crate::report::MachineInfo::capture(), &result,
            &report, &[], 0);
        let md = std::fs::read_to_string(&paths.report_md_path).unwrap();
        assert!(md.contains("应用层端到端"), "report must label latency scope, got:\n{md}");
        assert!(md.contains("CLOCK_MONOTONIC_RAW"), "report must name the clock source, got:\n{md}");
    }
}
