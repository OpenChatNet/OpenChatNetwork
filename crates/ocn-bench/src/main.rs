fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match ocn_bench::cli::parse(&args) {
        Ok(cli) => match cli.command {
            ocn_bench::cli::Command::Worker { plan_path } => {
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
