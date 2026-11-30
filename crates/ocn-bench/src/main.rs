fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match ocn_bench::cli::parse(&args) {
        Ok(cli) => match cli.command {
            ocn_bench::cli::Command::Worker { plan_path } => {
                // The worker process must install a subscriber, otherwise the client's
                // ocn_metrics lines are dropped (tracing without a subscriber = no-op).
                // By default only ocn_metrics is allowed through — libp2p/tokio info
                // noise is not written to disk (size discipline).
                tracing_subscriber::fmt()
                    .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("ocn_metrics=info")))
                    .with_writer(std::io::stderr)
                    .init();
                let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
                if let Err(e) = rt.block_on(ocn_bench::worker::run_worker(&plan_path)) {
                    eprintln!("ocn-bench worker: {e}");
                    std::process::exit(1);
                }
            }
            ocn_bench::cli::Command::Run {
                scenario,
                tier,
                routes,
                rate_per_sec,
                payload_bytes,
                clients_per_relay,
                duration_secs,
                repeat,
                output_dir,
                relay_bin,
                seeds,
                discover_deadline_ms,
                dummy_subscribers,
            } => {
                let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
                let code = rt.block_on(ocn_bench::orchestrator::run_cli(
                    scenario,
                    tier,
                    routes,
                    rate_per_sec,
                    payload_bytes,
                    clients_per_relay,
                    duration_secs,
                    repeat,
                    &output_dir,
                    &relay_bin,
                    seeds,
                    discover_deadline_ms,
                    dummy_subscribers,
                ));
                std::process::exit(code);
            }
        },
        Err(e) => {
            eprintln!("ocn-bench: {e}");
            std::process::exit(2);
        }
    }
}
