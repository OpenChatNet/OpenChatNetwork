//! orchestrator: end-to-end S1 scenario (docs/12 §4.1) — launching real relay
//! binaries + worker subprocesses, event pump, resource sampling, convergence
//! wait, consistency report.
//! Orchestration only, never inside the processes under test (capacity
//! experiments are not bound by the cargo test lifecycle).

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

/// CLI scenario parameters + scenario/tier (serde Serialize — reused by the report and later repeats).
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
    /// M3.6.1: number of bootstrap seeds (the first N relays are seeds; D2 fan-out
    /// axis). Default 1 = the M3.6.0 shape (relay-0 as the only seed).
    pub seeds: usize,
    /// M3.6.2 H3 probe: worker discover+handshake deadline (default 60000 = existing behavior).
    pub discover_deadline_ms: u64,
    /// M3.6.2 H1 probe: number of direct subscribers per relay (default 0, <=4; spec §2.2).
    pub dummy_subscribers: usize,
}

pub struct RunResult {
    pub sent_ids: Vec<[u8; 32]>,
    pub per_relay_message_ids: Vec<(String, Vec<[u8; 32]>)>,
    pub received_events: Vec<(String, u64, [u8; 32])>,
    pub build_complete_ms: Option<u64>,
    pub crashes: usize,
    /// s4 churn: number of planned restarts (not counted as crashes; docs/12 §4.3 S4).
    pub planned_restarts: usize,
    /// Duplicate count of message_ids among received events — the direct observable
    /// of GossipSub and compensatory sync working together (docs/12 §4.4 S5).
    pub receiver_duplicates: usize,
    /// Final gaps+recovery of the victim relay's (#1) sched metrics — the injected
    /// gap must leave an observable trace ("fault bite" evidence principle).
    pub sched_gaps_at_victim: u64,
}

/// Worker stdout event line (docs/12 §1.3 schema; ts_ns all on the mono_ns basis).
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

/// The convergence deadline must be >= the worst-case backfill latency on the relay
/// side: after a successful sync, (peer,route) gets a fresh_after_success_ms=300s
/// patrol-free window (scheduler.rs); after the window expires, waiting for the
/// <=60s patrol grid alignment adds up — worst case ~360s (s5loop-5 measured a
/// 300.5s backfill; at a 300s deadline the flake probability is ~1/6). 480s leaves headroom.
const CONVERGENCE_DEADLINE_SECS: u64 = 480;

/// Which executable worker processes use: the formal path = current_exe self-copy;
/// under cargo test, current_exe is the libtest/integration test harness (rejects
/// `--plan`), falling back to explicitly building target/m36bench/ocn-bench (same
/// convention as ensure_relay_bin).
/// Criterion = the executable file name is not "ocn-bench" (covers every harness
/// naming such as libtest `ocn_bench-*` and integration test `smoke-*`).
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

    // 1) Topology: tier relays, ports PORT_BASE+i; the first cfg.seeds are seeds
    //    (no dialing), the rest dial all seeds (M3.6.1 --seeds; seeds=1 degrades to
    //    the M3.6.0 shape "relay-0 as the only seed"). Tests calling run_scenario
    //    directly may not have passed validate_seeds — min() guards out-of-range.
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

    // 2) Worker plans: clients_per_relay pairs (1 sender + 1 receiver) per relay.
    //    Send budget = ceil(rate × duration), split evenly across all senders; the
    //    interval takes 80% of duration / share — leaving 20% headroom for startup
    //    skew while the message count stays exactly locked.
    let senders = cfg.clients_per_relay * cfg.tier;
    let total_send = (cfg.rate_per_sec * cfg.duration_secs as f64).ceil().max(1.0) as usize;
    let base_share = total_send / senders;
    let remainder = total_send % senders;
    let duration_ms = cfg.duration_secs * 1_000;
    let interval_ms = |share: usize| share_interval_ms(duration_ms, share);

    let route_seeds: Vec<String> = (0..cfg.routes).map(|j| hex32(0x42 + j as u8)).collect();
    // M3.6.1 accounting: s-series workers dial "their own" relay (M3.6.0 behavior,
    // load spreading); d1 workers dial all seeds (discovery path measurement
    // accounting — discovery must go through KAD, not direct assignment). The
    // difference is noted in attribution.md.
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
                    // d1 static network formation: zero load — done right after
                    // discover+handshake+subscribe (network formation is the test,
                    // excluding data-plane interference, spec §4 D1).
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
                    // The receiver must outlive the whole convergence window: a
                    // restarted relay first needs the client to re-subscribe to
                    // restore topic membership (measured reconnect+re-subscribe
                    // ~10s), then waits for the scheduler's 60s periodic patrol
                    // anti-entropy backfill. A receiver exiting early on its own
                    // would leave the restarted relay stuck in the "no membership"
                    // state.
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

    // 3) Spawn worker processes (current_exe + worker subcommand), stdout piped.
    // Resolve/build the worker executable before starting the fleet: under cargo
    // test this step builds the m36bench binary (minutes), so it must not count
    // toward the run clock.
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
        // M3.6.1: worker stderr to disk (the carrier of client-side W1-W3
        // ocn_metrics lines; Task 9 discovery analysis scans by this naming).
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

    // 4) Main loop: event pump + 1s sampling + 5s disk. Load duration counts from
    //    network formation completion; if formation never happens, a fallback of
    //    2×duration + 120s forces exit.
    let total_workers = build_gate_workers(&plans);
    let mut handshaked = 0usize;
    let mut sent_ids: Vec<[u8; 32]> = Vec::new();
    let mut received_events: Vec<(String, u64, [u8; 32])> = Vec::new();
    let mut done_workers: HashSet<String> = HashSet::new();
    let mut build_ns: Option<u64> = None;
    let mut crashes = 0usize;
    // s4 churn (docs/12 §4.3): during the load phase, restart max(1, tier/10) relays
    // per interval (round-robin order). Restarting with the same data-dir/port →
    // PeerId unchanged (key persistence).
    // Production: 30s/10%; compressed scenarios with duration < 60s use 10s (test
    // time-limit adaptation).
    let churn = cfg.scenario.starts_with("s4");
    let churn_interval_ms: u64 = if cfg.duration_secs < 60 { 10_000 } else { 30_000 };
    let churn_batch = (cfg.tier / 10).max(1);
    let mut churn_rotation = 0usize;
    let mut planned_restarts = 0usize;
    let mut next_churn_ms: u64 = churn_interval_ms;
    // s5 gap recovery (docs/12 §4.4): at 1/3 of the load phase, hold an external
    // exclusive write lock on the victim's (relay #1) DB for 20s — the injected
    // relay's writes block through the full busy_timeout and then fail with
    // SQLITE_BUSY, creating a real gap; after release, anti-entropy backfills it.
    let s5 = cfg.scenario.starts_with("s5");
    let mut s5_lock_handle: Option<tokio::task::JoinHandle<()>> = None;
    const S5_HOLD_MS: u64 = 20_000;
    let hard_cap_ns = Duration::from_millis(duration_ms * 2 + 120_000).as_nanos() as u64;

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut tick_count = 0u64;
    // Sender completion grace: once the load window ends, wait for all senders to
    // finish before collecting (churn restart windows slow sending — an unfinished
    // sender we kill ourselves is not a real crash). Upper bound duration + 60s;
    // receivers are then killed uniformly.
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
                // When due, restart the next batch of relays in round-robin order
                // (same data-dir/port → PeerId unchanged; workers' submit retries
                // ride through the restart window).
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
                // s5: at duration/3, inject the 20s exclusive lock once
                // (fire-and-forget; joined after the main loop and before the
                // convergence wait — the lock is released before convergence is judged).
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

    // 5) Convergence wait: the measurement-side mirror of "wait, don't drop" —
    //    poll the message_id sets of all relay DBs until they are pairwise equal
    //    and ⊇ sent, 300s deadline.
    //    Workers (receivers especially) must still be alive at this point: a
    //    restarted relay needs the client's re-subscription to restore topic
    //    membership, then the scheduler's 60s periodic patrol anti-entropy backfill
    //    (triggerable even without new traffic). Killing workers before convergence
    //    would leave restarted relays stuck in the "no membership" state — the
    //    patrol has no candidates and never converges (measured in s4dbg4:
    //    relay-2 restarted at 31s, worker killed at 38s → 51 messages missing,
    //    never backfilled within 300s).
    //    During convergence, receivers' received events enter the channel but
    //    nobody consumes them — the latency measurement scope is bounded by the
    //    load phase; deliveries during convergence are not counted.
    //    s5 precondition: the exclusive lock must already be released (otherwise
    //    victim writes fail forever and the convergence check sees emptiness).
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

    // 6) Convergence over: kill workers, join pumps to reap them. Receivers are
    //    actively killed by the orchestrator — no done is expected; a sender's done
    //    is emitted on natural completion — a sender without done is recorded as a
    //    crash.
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

    // 7) Relay stderr metric event counts (Task 6 instrumentation → Task 7 parsing).
    //    The victim's (relay #1) final sched gaps+recovery is the observable trace of
    //    the injected gap; counters accumulate monotonically, so the last line is the
    //    final value.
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
    // Received event duplicate count: total - deduplicated cardinality (docs/12 §4.4 duplication rate numerator).
    let received_unique: HashSet<[u8; 32]> = received_events.iter().map(|(_, _, id)| *id).collect();
    let receiver_duplicates = received_events.len() - received_unique.len();

    for relay in relays.iter_mut() {
        relay.stop();
    }

    // M3.6.1: produce discovery.md automatically per run (seven sections + four
    // layers, spec §2/§6).
    // After churn restarts, the relays' peer_ids are unchanged (keys persist with
    // the data_dir).
    // Analysis failure does not fail the run — the measurement data is still there
    // (the raw stderr/events lines are untouched).
    let relay_peer_ids: Vec<String> = relays.iter().map(|r| r.peer_id.to_string()).collect();
    if let Err(e) = crate::discovery::write_discovery_md(&run_paths.dir, &relay_peer_ids) {
        eprintln!("ocn-bench: discovery.md: {e}");
    }

    // 8) Consistency + report.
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

/// Matrix axis resolution (docs/12 §4.3): s2 expands into three variants —
/// low(10)/mid(50)/high(200) msg/s; s3 expands into Route 1/16/64 (tier fixed at
/// 10); everything else is a single variant.
/// Each variant's scenario string carries an axis suffix (e.g. s2-rate50), and the
/// RunPaths directory name distinguishes accordingly; the seeds axis (D2 reuses d1
/// tier50) enters the name via create's seeds parameter.
/// Validation of the seeds-vs-tier relationship (run assembly layer; the cli layer
/// only checks seeds >= 1).
/// seeds > tier means "everyone a seed, nobody dials" — the network never connects.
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
        // s3 fixes tier at 10 (docs/12 §4.3: the Route axis is decoupled from the tier axis).
        "s3" => vec![
            variant("s3-routes1", 10, cli.rate_per_sec, 1),
            variant("s3-routes16", 10, cli.rate_per_sec, 16),
            variant("s3-routes64", 10, cli.rate_per_sec, 64),
        ],
        // d1 (M3.6.1 static network formation) and s1/s4/s5: single variant.
        _ => vec![cli.clone()],
    }
}

/// CLI entry: run subcommand → assemble ScenarioCfg → run per variant per repeat →
/// exit code 0=all pass / 1=consistency failure / 2=run error / 3=reproduction
/// variance out of bounds (take the worst; variants do not abort each other).
// The CLI entry aggregates parameters flag by flag (the clap side is flat anyway) — too-many-arguments exemption.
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
    // Matrix axes (docs/12 §4.3): s2/s3 expand into multiple variants, each with its
    // own run directory.
    // One variant failing must not abort the others — exit codes accumulate taking
    // the worst (numeric order 2>3>1); campaign completeness comes first (the
    // measurement record must cover the whole matrix).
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
                    // This variant now carries no information beyond the consistency
                    // problem, so skip the remaining repeats.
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
    // --repeat variance verdict (docs/12 §4.6): with more than 1 run, compare
    // summarized metrics; any metric with relative difference >20% → REPRO_FAIL
    // (exit code 3, distinct from consistency's 1).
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

/// The build_complete denominator = the real worker count: dummy direct subscribers
/// (labels containing -dummy-) are not counted (spec §8.1 — the probe's self-evidence
/// assertion does not depend on the dummies' own handshaked; Review Focus #1 — dummies
/// failing to attach must not flip build to None or inflate it, so the H1 verdict stays
/// attributable to the mechanism).
fn build_gate_workers(plans: &[(String, PathBuf)]) -> usize {
    plans.iter().filter(|(label, _)| !label.contains("-dummy-")).count()
}

/// H1 probe (spec §2.2): dummy direct subscribers — the bootstrap is the target
/// relay's address, bypassing the KAD discovery path, purely to create topic
/// membership (B8 mechanism check: the patrol candidate set comes from the
/// subscription table, a relay without members is not backfilled). Labels contain
/// no -sender- (kept out of the crash count).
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
        // u64 directly derives 64-digit hex — offset from the sender 0xA0 / recv 0xC0
        // ranges and without wraparound (unique across all tier50×4 combinations, see
        // dummy_device_seeds_distinct_at_tier50_x4).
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
    md.push_str(&format!("# OCN M3.6.0 capacity baseline report — {} tier{}\n\n", cfg.scenario, cfg.tier));
    md.push_str(&machine.to_header_md());
    // Latency accounting (docs/12 §1.4 + plan Review Focus #3): worker timestamps are
    // at the application layer (after recv_push returns) and include queuing under high
    // load — not pretending to be network latency.
    md.push_str("\n\n> Latency accounting: application-layer end to end (before submit returns → after recv_push returns),\
                 including queuing at both ends; clock = same-machine CLOCK_MONOTONIC_RAW (mono_ns),\
                 paired uniquely by MessageID. Not network-layer latency.");
    md.push_str(&format!("\n## Scenario parameters\n\n- scenario: {}\n- tier: {}\n- routes: {}\n- rate: {} msg/s\n- payload: {} B\n- clients/relay: {} (1 sender + 1 receiver per pair)\n- duration: {}s\n- repeat: {}\n",
        cfg.scenario, cfg.tier, cfg.routes, cfg.rate_per_sec, cfg.payload_bytes, cfg.clients_per_relay, cfg.duration_secs, cfg.repeat));
    md.push_str(&format!("\n## Results\n\n- network formed: {:?} ms\n- messages sent: {}\n- received events: {}\n- workers exited abnormally: {}\n- consistency (zero loss, zero duplication): {}\n- receive duplicates: {} (duplication rate {:.1}%)\n- victim (relay-1) final gaps+recovery: {} (sync-triggered rs_page: {})\n\n| relay | missing | extra |\n|---|---|---|\n",
        result.build_complete_ms, result.sent_ids.len(), result.received_events.len(), result.crashes, report.zero_loss,
        result.receiver_duplicates,
        if result.received_events.is_empty() { 0.0 } else { result.receiver_duplicates as f64 * 100.0 / result.received_events.len() as f64 },
        result.sched_gaps_at_victim, victim_sync_count));
    for (relay, missing, extra) in &report.per_relay {
        md.push_str(&format!("| {relay} | {missing} | {extra} |\n"));
    }
    md.push_str("\n## Instrumentation metric line counts (stderr)\n\n| relay | sched_metrics | batch_write | rs_page |\n|---|---|---|---|\n");
    for (relay, sched, batch, rs) in metrics_summary {
        md.push_str(&format!("| {relay} | {sched} | {batch} | {rs} |\n"));
    }
    if let Ok(mut file) = std::fs::File::create(&run_paths.report_md_path) {
        let _ = file.write_all(md.as_bytes());
    }
}

/// s5 injection: hold an exclusive write lock on the victim's SQLite DB for `hold`
/// (docs/12 §4.4; the multi-process equivalent of M3.5.6 tests/common WriteLock).
/// Under WAL, `BEGIN IMMEDIATE` takes the write lock immediately: readers are
/// unaffected, while the injected relay's StoreWriter writes block through the full
/// busy_timeout and then fail with SQLITE_BUSY. Holding the lock and the injection
/// racing for it is a race: a BEGIN IMMEDIATE with busy_timeout=0 that hits in-flight
/// writes gets BUSY immediately, so acquisition retries.
/// Must run on a blocking task (sleeping while holding the lock would block an
/// executor thread).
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
    // Drop rolls back and releases (conn leaves scope).
    drop(conn);
}

fn hex32(b: u8) -> String {
    [b; 32].iter().map(|x| format!("{x:02x}")).collect()
}

/// Sender send interval: 80% of duration / share — leaving 20% headroom for startup skew.
/// share=0 is legal (a zero-budget worker when the send budget < sender count); must not divide by zero.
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
// Scenario tests are forced serial via the SERIAL lock (port range mutual exclusion;
// lock lifetime = the whole test, a single lock with no reentrancy and no deadlock
// surface) — targeted exemption for the await_holding_lock warning.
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
        // Review Focus #1 / spec §8.1: the build_complete denominator contains only
        // real workers — dummy direct subscribers failing to attach or attaching slowly
        // must not flip the build verdict (probe self-disturbance).
        // Evidence: r3-h1 tier50 once showed handshaked 120/150 (30 real workers fatal);
        // with dummies in the denominator, "dummy didn't attach" and "mechanism is fake"
        // would be indistinguishable.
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
        // H1 probe (spec §2.2): dummies connect directly to their target relay — the
        // bootstrap is its address (not seed_bootstrap), bypassing KAD; labels contain
        // no -sender- (kept out of the crash count).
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
        // Plan JSON round trip (schema contract, same style as the existing plan tests).
        let round: WorkerPlan =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(round, plan);
    }

    #[test]
    fn dummy_device_seeds_distinct_at_tier50_x4() {
        // device_seed derivation must not wrap around (unique across all tier50×4 combinations).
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
        // 3 relays, short restart period (parameters compressed to fit test time
        // limits; same semantics as 30s/10%).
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
        // The gap must actually happen: the victim's sched metrics must show gap traces
        // (one of recovery/gaps >0), otherwise the composed scenario degrades to a plain
        // S1 ("fault bite" evidence principle, M3.5.6 final-review lesson).
        assert!(result.sched_gaps_at_victim > 0 || result.receiver_duplicates > 0,
            "injected gap must leave an observable trace");
        // Rejected(RelayUnavailable) inside the injection window is a "retry later",
        // not a policy rejection — the worker must ride through the injection window
        // and send its full budget.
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
        // Send count semantics locked: send_count = ceil(rate × duration) = 100.
        assert_eq!(result.sent_ids.len(), 100);
        let report = crate::consistency::compare(&result.sent_ids, &result.per_relay_message_ids);
        assert!(report.zero_loss, "3-relay S1 must converge: {report:?}");
        assert!(paths.report_md_path.exists());
        // M3.6.1: worker stderr on disk + W1 lines parseable (Task 7).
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
        // M3.6.1: discovery.md produced automatically per run (Task 10) — the section
        // table includes dial+quic (sections 1+2 merged) and the W3 degraded-accounting note.
        let discovery_md = paths.dir.join("discovery.md");
        assert!(discovery_md.exists(), "discovery.md must be produced per run");
        let text = std::fs::read_to_string(&discovery_md).unwrap();
        assert!(text.contains("dial+quic"), "stage table present");
        assert!(text.contains("degraded accounting"), "W3 caveat line present");
    }

    #[test]
    fn d1_returns_single_variant() {
        let cli = test_cfg("d1", 50);
        assert_eq!(resolve_scenario("d1", 50, &cli).len(), 1);
    }

    #[test]
    fn seeds_clamped_to_tier_at_run_assembly() {
        // seeds > tier is a parameter error: the parsing layer may accept it (--seeds is
        // validated independently of tier), the run assembly layer must reject it.
        assert_eq!(validate_seeds(3, 10), Ok(()));
        assert!(validate_seeds(11, 10).is_err());
    }

    #[test]
    fn share_interval_ms_zero_share_does_not_panic() {
        // When the send budget < sender count, base_share=0 (e.g. --tier 30
        // --rate-per-sec 1 --duration-secs 20 → 20 < 30): a sender with share=0 is a
        // legal zero-budget worker and the interval computation must not divide by zero.
        let iv = share_interval_ms(20_000, 0);
        assert!(iv >= 1, "interval must stay positive, got {iv}");
        // The regular path is unaffected: even split of the 80% window.
        assert_eq!(share_interval_ms(20_000, 4), 4_000);
    }

    #[test]
    fn report_labels_latency_scope_and_clock() {
        // Review Focus #3: the report must state the latency accounting explicitly —
        // application-layer end to end (before submit returns → after recv_push
        // returns) and the mono_ns clock source; not pretending to be network latency.
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = test_cfg("s1", 3);
        cfg.output_dir = tmp.path().to_str().unwrap().into(); // do not drop a stray reports/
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
        assert!(md.contains("application-layer end to end"), "report must label latency scope, got:\n{md}");
        assert!(md.contains("CLOCK_MONOTONIC_RAW"), "report must name the clock source, got:\n{md}");
    }
}
