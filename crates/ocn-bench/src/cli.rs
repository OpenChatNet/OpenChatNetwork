//! ocn-bench CLI parsing. Two subcommands: orchestrator (run) and worker (a
//! standalone client process spawned by the orchestrator, docs/12 §1 — capacity
//! experiments are not bound by the cargo test lifecycle).

#[derive(Debug, Clone, PartialEq)]
pub struct CliArgs {
    /// Subcommand: run (orchestrator) or worker.
    pub command: Command,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    Run {
        scenario: String,        // s1|s2|s3|s4|s5|d1
        tier: usize,             // number of relays
        routes: usize,
        rate_per_sec: f64,       // total send rate across senders
        payload_bytes: usize,
        clients_per_relay: usize,
        duration_secs: u64,
        repeat: usize,
        output_dir: String,
        relay_bin: Option<String>, // override the auto build (default: cargo build --profile m36bench)
        seeds: usize,            // M3.6.1: number of bootstrap seeds (d1/D2 fan-out axis; default 1)
        discover_deadline_ms: u64, // M3.6.2 H3 probe: worker discover+handshake deadline (default 60000)
        dummy_subscribers: usize, // M3.6.2 H1 probe: number of direct subscribers (default 0, <=4)
    },
    Worker {
        plan_path: String, // worker plan JSON file
    },
}

const USAGE: &str = "usage: ocn-bench run --scenario <s1|s2|s3|s4|s5|d1> --tier <n> \
[--routes <n>] [--rate-per-sec <f>] [--payload-bytes <n>] \
[--clients-per-relay <n>] [--duration-secs <n>] [--repeat <n>] \
[--output-dir <dir>] [--relay-bin <path>] [--seeds <n>] \
[--discover-deadline-ms <ms>] [--dummy-subscribers <n>] | \
ocn-bench worker --plan <path.json>";

pub fn parse(args: &[String]) -> Result<CliArgs, String> {
    let mut iter = args.iter();
    let command = iter.next().ok_or_else(|| format!("missing command\n{USAGE}"))?;
    match command.as_str() {
        "run" => parse_run(iter.as_slice()),
        "worker" => parse_worker(iter.as_slice()),
        other => Err(format!("unknown command {other}\n{USAGE}")),
    }
}

fn parse_run(args: &[String]) -> Result<CliArgs, String> {
    // Defaults = docs/12 §4.2 baseline scenario.
    let mut scenario = None;
    let mut tier: usize = 10;
    let mut routes: usize = 1;
    let mut rate_per_sec: f64 = 10.0;
    let mut payload_bytes: usize = 1024;
    let mut clients_per_relay: usize = 1;
    let mut duration_secs: u64 = 300;
    let mut repeat: usize = 1;
    let mut output_dir = "reports".to_string();
    let mut relay_bin = None;
    let mut seeds: usize = 1;
    let mut discover_deadline_ms: u64 = 60_000;
    let mut dummy_subscribers: usize = 0;

    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        let value = iter
            .next()
            .ok_or_else(|| format!("missing value for {flag}\n{USAGE}"))?
            .clone();
        match flag.as_str() {
            "--scenario" => scenario = Some(value),
            "--tier" => tier = parse_num(flag, &value)?,
            "--routes" => routes = parse_num(flag, &value)?,
            "--rate-per-sec" => {
                rate_per_sec = value
                    .parse()
                    .map_err(|_| format!("bad {flag}: {value}\n{USAGE}"))?;
            }
            "--payload-bytes" => payload_bytes = parse_num(flag, &value)?,
            "--clients-per-relay" => clients_per_relay = parse_num(flag, &value)?,
            "--duration-secs" => duration_secs = parse_num(flag, &value)?,
            "--repeat" => repeat = parse_num(flag, &value)?,
            "--output-dir" => output_dir = value,
            "--relay-bin" => relay_bin = Some(value),
            "--seeds" => seeds = parse_num(flag, &value)?,
            "--discover-deadline-ms" => discover_deadline_ms = parse_num(flag, &value)?,
            "--dummy-subscribers" => dummy_subscribers = parse_num(flag, &value)?,
            other => return Err(format!("unknown flag {other}\n{USAGE}")),
        }
    }

    let scenario = scenario.ok_or_else(|| format!("--scenario is required\n{USAGE}"))?;
    if !["s1", "s2", "s3", "s4", "s5", "d1"].contains(&scenario.as_str()) {
        return Err(format!("unknown scenario {scenario} (s1..s5, d1)\n{USAGE}"));
    }
    if tier == 0 {
        return Err(format!("--tier must be >= 1\n{USAGE}"));
    }
    if clients_per_relay == 0 {
        return Err(format!("--clients-per-relay must be >= 1\n{USAGE}"));
    }
    if seeds == 0 {
        return Err(format!("--seeds must be >= 1\n{USAGE}"));
    }
    if discover_deadline_ms < 1_000 {
        return Err(format!("--discover-deadline-ms must be >= 1000\n{USAGE}"));
    }
    if dummy_subscribers > 4 {
        return Err(format!("--dummy-subscribers must be <= 4 (probe knob, not load)\n{USAGE}"));
    }
    Ok(CliArgs {
        command: Command::Run {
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
        },
    })
}

fn parse_worker(args: &[String]) -> Result<CliArgs, String> {
    let mut plan_path = None;
    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        let value = iter
            .next()
            .ok_or_else(|| format!("missing value for {flag}\n{USAGE}"))?
            .clone();
        match flag.as_str() {
            "--plan" => plan_path = Some(value),
            other => return Err(format!("unknown flag {other}\n{USAGE}")),
        }
    }
    Ok(CliArgs {
        command: Command::Worker {
            plan_path: plan_path.ok_or_else(|| format!("--plan is required\n{USAGE}"))?,
        },
    })
}

fn parse_num<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .map_err(|_| format!("bad {flag}: {value}\n{USAGE}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_run_with_defaults() {
        let cli = parse(&args(&["run", "--scenario", "s1", "--tier", "10"])).unwrap();
        let Command::Run {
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
            ..
        } = cli.command
        else {
            panic!("expected run");
        };
        assert_eq!((scenario.as_str(), tier), ("s1", 10));
        // Defaults (docs/12 §4.2 baseline scenario): 1 route, 10 msg/s, 1KiB, 1 client
        // per relay, 300s, repeat 1, reports/ output.
        assert_eq!(
            (routes, payload_bytes, clients_per_relay, duration_secs, repeat),
            (1, 1024, 1, 300, 1)
        );
        assert!((rate_per_sec - 10.0).abs() < 1e-9);
        assert_eq!(output_dir, "reports");
        assert!(relay_bin.is_none());
        assert_eq!(seeds, 1);
    }

    #[test]
    fn parses_worker() {
        let cli = parse(&args(&["worker", "--plan", "/tmp/p.json"])).unwrap();
        assert_eq!(
            cli.command,
            Command::Worker {
                plan_path: "/tmp/p.json".into()
            }
        );
    }

    #[test]
    fn rejects_unknown_scenario() {
        assert!(parse(&args(&["run", "--scenario", "s9", "--tier", "3"])).is_err());
    }

    #[test]
    fn parses_d1_and_seeds() {
        let cli = parse(&args(&["run", "--scenario", "d1", "--tier", "50", "--seeds", "3"])).unwrap();
        match cli.command {
            Command::Run { scenario, seeds, .. } => {
                assert_eq!(scenario, "d1");
                assert_eq!(seeds, 3);
            }
            _ => panic!("run command"),
        }
    }

    #[test]
    fn seeds_defaults_to_one_and_validated() {
        let cli = parse(&args(&["run", "--scenario", "d1", "--tier", "10"])).unwrap();
        match cli.command {
            Command::Run { seeds, .. } => assert_eq!(seeds, 1),
            _ => panic!("run command"),
        }
        assert!(parse(&args(&["run", "--scenario", "d1", "--tier", "10", "--seeds", "0"])).is_err());
    }

    #[test]
    fn rejects_tier_zero() {
        assert!(parse(&args(&["run", "--scenario", "s1", "--tier", "0"])).is_err());
    }

    #[test]
    fn rejects_zero_clients_per_relay() {
        // clients_per_relay=0 → division by zero panic on total_send/senders in the
        // orchestrator (exit code 101 instead of the documented 2) — must be
        // rejected at the parsing layer.
        assert!(parse(&args(&["run", "--scenario", "s1", "--tier", "3",
            "--clients-per-relay", "0"])).is_err());
    }

    #[test]
    fn parse_run_discover_deadline_ms() {
        let cli = parse(&args(&["run", "--scenario", "d1", "--tier", "50",
            "--discover-deadline-ms", "180000"])).unwrap();
        match cli.command {
            Command::Run { discover_deadline_ms, .. } => assert_eq!(discover_deadline_ms, 180_000),
            _ => panic!("run command"),
        }
    }

    #[test]
    fn parse_run_dummy_subscribers_caps_at_four() {
        // Probe knob: more than 4 dummies becomes load disturbance, breaking the H1 criterion (spec §2.2).
        assert!(parse(&args(&["run", "--scenario", "d1", "--tier", "10",
            "--dummy-subscribers", "5"])).is_err());
        let cli = parse(&args(&["run", "--scenario", "d1", "--tier", "10",
            "--dummy-subscribers", "1"])).unwrap();
        match cli.command {
            Command::Run { dummy_subscribers, .. } => assert_eq!(dummy_subscribers, 1),
            _ => panic!("run command"),
        }
    }

    #[test]
    fn parse_run_rejects_tiny_discover_deadline() {
        // A deadline under 1s makes every worker spuriously fail, polluting the measurement.
        assert!(parse(&args(&["run", "--scenario", "d1", "--tier", "10",
            "--discover-deadline-ms", "999"])).is_err());
    }
}
