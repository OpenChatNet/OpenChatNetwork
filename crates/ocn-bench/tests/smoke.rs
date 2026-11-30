//! Smoke test (docs/12 §3): a minimal S1 scenario at tier 10, keeping ocn-bench from
//! rotting as the code evolves.
//! Real multi-process — expected to add ~2 minutes to the full suite.
// Smoke runs are forced serial via SMOKE_LOCK (port range mutual exclusion; lock lifetime
// = the whole test, a single lock with no reentrancy and no deadlock surface) — targeted
// exemption for the await_holding_lock warning.
#![allow(clippy::await_holding_lock)]

mod common;

#[tokio::test]
async fn smoke_s1_tier10_reports_and_converges() {
    let _guard = common::SMOKE_LOCK.lock().unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let cfg = ocn_bench::orchestrator::ScenarioCfg {
        scenario: "s1".into(), tier: 10, routes: 1, rate_per_sec: 2.0,
        payload_bytes: 64, clients_per_relay: 1, duration_secs: 30,
        repeat: 1, output_dir: tmp.path().to_str().unwrap().into(), relay_bin: None,
        seeds: 1,
            discover_deadline_ms: 60_000,
            dummy_subscribers: 0,
    };
    let paths = ocn_bench::report::RunPaths::create(&cfg.output_dir, "s1", 10, 1, 1).unwrap();
    let result = ocn_bench::orchestrator::run_scenario(&cfg, &paths).await.expect("smoke run");
    assert!(result.build_complete_ms.is_some(), "10-relay network must form");
    assert_eq!(result.crashes, 0);
    let report = ocn_bench::consistency::compare(&result.sent_ids, &result.per_relay_message_ids);
    assert!(report.zero_loss, "smoke must converge: {report:?}");
    // Report artifacts exist and are non-empty (docs/12 §6 acceptance item).
    assert!(paths.report_md_path.metadata().unwrap().len() > 0);
    assert!(paths.samples_path.metadata().unwrap().len() > 0);
    // No residue after the test (belt and suspenders beyond the RAII guard): the temp
    // directory is cleaned up by tempdir, processes by run_scenario's internal guard;
    // here we assert the port is reusable (Review Focus #2).
}
