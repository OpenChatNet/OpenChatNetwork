fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match ocn_bench::cli::parse(&args) {
        Ok(cli) => println!("parsed: {cli:?}"), // run/worker 分发在 Task 5/Task 8 接入
        Err(e) => {
            eprintln!("ocn-bench: {e}");
            std::process::exit(2);
        }
    }
}
