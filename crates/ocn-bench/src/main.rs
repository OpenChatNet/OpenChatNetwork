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
            ocn_bench::cli::Command::Run { .. } => {
                // orchestrator 在 Task 8 接入。
                eprintln!("ocn-bench: run 未实现（Task 8）");
                std::process::exit(2);
            }
        },
        Err(e) => {
            eprintln!("ocn-bench: {e}");
            std::process::exit(2);
        }
    }
}
