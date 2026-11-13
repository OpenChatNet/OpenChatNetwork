use ocn_relay::{spawn as spawn_relay, RelayConfig, SchedulerConfig};

fn loopback() -> libp2p::Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_exposes_scheduler_stats_and_default_config_compiles() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay(RelayConfig {
        secret: [61; 32],
        listen: vec![loopback()],
        bootstrap: vec![],
        store_path: dir.path().join("a.db"),
        scheduler: SchedulerConfig::default(),
    })
    .await
    .unwrap();
    let metrics = relay.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.active_tasks, 0);
    assert_eq!(metrics.pending_tasks, 0);
    relay.shutdown().await;
}
