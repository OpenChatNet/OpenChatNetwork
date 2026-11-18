//! Hand-rolled CLI parsing in the ocn-bench `cli.rs` style (no clap).
//! Seven subcommands per docs/03 §11.1. Bare flags (starting with `--`,
//! no subcommand) are parsed as `Run` — the legacy invocation used by
//! ocn-bench and existing scripts.

const USAGE: &str = "usage: ocn-relay <COMMAND> [OPTIONS]

commands:
  config init [--data-dir <dir>]       write a default config.toml and directory skeleton
  identity show [--data-dir <dir>]     print this node's PeerId and public key
  run [--config <path>] [--data-dir <dir>] [--listen <multiaddr>]... [--bootstrap <multiaddr>]...
                                       run the relay daemon in the foreground
  status [--config <path>]             query the local admin API for health
  peers [--config <path>]              list connected peers via the admin API
  routes [--config <path>]             list active routes via the admin API
  doctor [--config <path>]             run local self-checks

legacy invocation (no subcommand, used by ocn-bench):
  ocn-relay --data-dir <dir> [--listen <multiaddr>]... [--bootstrap <multiaddr>]...";

#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    ConfigInit { data_dir: Option<String> },
    IdentityShow { data_dir: Option<String> },
    Run { config: Option<String>, data_dir: Option<String>, listen: Vec<String>, bootstrap: Vec<String> },
    Status { config: Option<String> },
    Peers { config: Option<String> },
    Routes { config: Option<String> },
    Doctor { config: Option<String> },
}

pub fn parse(args: &[String]) -> Result<Command, String> {
    let first = args.first().ok_or_else(|| USAGE.to_string())?;
    if first.starts_with("--") {
        let Command::Run { config, data_dir, listen, bootstrap } = parse_run(args)? else {
            unreachable!("parse_run always returns Run")
        };
        // Legacy invocation carries no config; surface an explicit error if
        // someone tries legacy mode with --config.
        if config.is_some() {
            return Err(format!("--config requires the run subcommand\n{USAGE}"));
        }
        return Ok(Command::Run { config: None, data_dir, listen, bootstrap });
    }
    match first.as_str() {
        "config" if args.get(1).map(String::as_str) == Some("init") => {
            let data_dir = take_value(&args[2..], "--data-dir")?;
            Ok(Command::ConfigInit { data_dir })
        }
        "identity" if args.get(1).map(String::as_str) == Some("show") => {
            let data_dir = take_value(&args[2..], "--data-dir")?;
            Ok(Command::IdentityShow { data_dir })
        }
        "run" => parse_run(&args[1..]),
        "status" | "peers" | "routes" | "doctor" => {
            let config = take_value(&args[1..], "--config")?;
            let cmd = match first.as_str() {
                "status" => Command::Status { config },
                "peers" => Command::Peers { config },
                "routes" => Command::Routes { config },
                _ => Command::Doctor { config },
            };
            Ok(cmd)
        }
        "config" | "identity" => Err(format!("expected init/show after {first}\n{USAGE}")),
        other => Err(format!("unknown command {other}\n{USAGE}")),
    }
}

/// Parse run-style flags from `slice`. Rejects unknown flags.
fn parse_run(slice: &[String]) -> Result<Command, String> {
    let mut config = None;
    let mut data_dir = None;
    let mut listen = Vec::new();
    let mut bootstrap = Vec::new();
    let mut i = 0;
    while i < slice.len() {
        let flag = slice[i].as_str();
        let value = slice
            .get(i + 1)
            .ok_or_else(|| format!("missing value for {flag}\n{USAGE}"))?
            .clone();
        match flag {
            "--config" => config = Some(value),
            "--data-dir" => data_dir = Some(value),
            "--listen" => listen.push(value),
            "--bootstrap" => bootstrap.push(value),
            other => return Err(format!("unknown flag {other}\n{USAGE}")),
        }
        i += 2;
    }
    Ok(Command::Run { config, data_dir, listen, bootstrap })
}

/// Extract the value of the single allowed flag from a query subcommand's
/// trailing args (e.g. `status --config x.toml`). Empty args -> None.
fn take_value(slice: &[String], allowed: &str) -> Result<Option<String>, String> {
    match slice {
        [] => Ok(None),
        [flag, value] if flag == allowed => Ok(Some(value.clone())),
        [flag, ..] => Err(format!("unknown flag {flag}\n{USAGE}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_every_subcommand() {
        assert!(matches!(parse(&args(&["config", "init"])), Ok(Command::ConfigInit { .. })));
        assert!(matches!(parse(&args(&["identity", "show"])), Ok(Command::IdentityShow { .. })));
        assert!(matches!(parse(&args(&["status"])), Ok(Command::Status { .. })));
        assert!(matches!(parse(&args(&["peers"])), Ok(Command::Peers { .. })));
        assert!(matches!(parse(&args(&["routes"])), Ok(Command::Routes { .. })));
        assert!(matches!(parse(&args(&["doctor"])), Ok(Command::Doctor { .. })));
    }

    #[test]
    fn run_takes_config_and_flags() {
        let cmd = parse(&args(&["run", "--config", "c.toml", "--listen", "/ip4/127.0.0.1/tcp/1", "--bootstrap", "/ip4/127.0.0.1/tcp/2"])).unwrap();
        match cmd {
            Command::Run { config, listen, bootstrap, .. } => {
                assert_eq!(config.as_deref(), Some("c.toml"));
                assert_eq!(listen, vec!["/ip4/127.0.0.1/tcp/1"]);
                assert_eq!(bootstrap, vec!["/ip4/127.0.0.1/tcp/2"]);
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn legacy_flags_without_subcommand_mean_run() {
        // ocn-bench spawns the binary exactly like this; it must keep working.
        let cmd = parse(&args(&["--data-dir", "/tmp/x", "--listen", "/ip4/127.0.0.1/tcp/1"])).unwrap();
        assert!(matches!(cmd, Command::Run { config: None, data_dir: Some(ref d), .. } if d == "/tmp/x"));
    }

    #[test]
    fn optional_data_dir_flags() {
        assert!(matches!(
            parse(&args(&["config", "init", "--data-dir", "/tmp/d"])),
            Ok(Command::ConfigInit { data_dir: Some(ref d) }) if d == "/tmp/d"
        ));
        assert!(matches!(
            parse(&args(&["identity", "show"])),
            Ok(Command::IdentityShow { data_dir: None })
        ));
    }

    #[test]
    fn unknown_command_and_unknown_flag_are_errors() {
        assert!(parse(&args(&["frobnicate"])).is_err());
        assert!(parse(&args(&["status", "--nonsense"])).is_err());
        assert!(parse(&[]).is_err());
    }

    #[test]
    fn missing_flag_value_is_an_error() {
        assert!(parse(&args(&["run", "--config"])).is_err());
        assert!(parse(&args(&["--data-dir"])).is_err());
    }
}
