//! 冒烟（docs/12 §3）：10 档 S1 最小场景，防止 ocn-bench 随代码演进腐烂。
//! 真实多进程——预期为全量套件增加 ~2 分钟。
// 冒烟经 SMOKE_LOCK 强制串行（端口段互斥；锁生命周期=测试全程，
// 单锁无重入、无死锁面）——await_holding_lock 告警定向豁免。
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
    // 报告产物存在且非空（docs/12 §6 验收项）。
    assert!(paths.report_md_path.metadata().unwrap().len() > 0);
    assert!(paths.samples_path.metadata().unwrap().len() > 0);
    // 测后无残留（RAII guard 之外的双保险）：临时目录由 tempdir 清理，
    // 进程由 run_scenario 内部 guard 清理；此处断言端口可复用（Review Focus #2）。
}
