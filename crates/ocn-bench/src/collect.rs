//! stderr 插桩行解析（docs/12 §1 collect）。
//! 关键约束（Review Focus #1）：relay 的 tracing fmt 会给行加前缀
//! （`2026-11-14T.. INFO ocn_metrics: {...}`），解析从首个 `{"t":` 起。

#[derive(Debug, serde::Deserialize, PartialEq)]
#[serde(tag = "t")]
pub enum MetricEvent {
    #[serde(rename = "sched_metrics")]
    SchedMetrics {
        active: usize,
        pending: usize,
        ok: u64,
        fail: u64,
        gaps: u64,
        #[serde(default)]
        recovery: u64,
        rejected: u64,
    },
    #[serde(rename = "batch_write")]
    BatchWrite { batches: u64, msgs: u64, max_ms: u64, total_ms: u64 },
    #[serde(rename = "rs_page")]
    RsPage { ms: u64 },
}

/// 定位首个 `{"t":` 子串，从那里到行尾反序列化；失败或无子串 → None。
/// 刻意不用 deny_unknown_fields：formatter 字段集是超集（peers_active
/// 等），多余字段必须忽略而非报错。
pub fn parse_metrics_line(line: &str) -> Option<MetricEvent> {
    let start = line.find("{\"t\":")?;
    serde_json::from_str(&line[start..]).ok()
}

/// 逐行读 stderr 文件，收集全部指标事件（非指标行忽略；打不开返回空）。
pub fn parse_stderr_file(path: &std::path::Path) -> Vec<MetricEvent> {
    use std::io::BufRead;
    let Ok(file) = std::fs::File::open(path) else { return Vec::new() };
    std::io::BufReader::new(file)
        .lines()
        .map_while(Result::ok)
        .filter_map(|line| parse_metrics_line(&line))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_with_tracing_prefix() {
        let raw = "2026-11-14T10:00:00.123456Z  INFO ocn_metrics: {\"t\":\"sched_metrics\",\"active\":1,\"pending\":2,\"ok\":4,\"fail\":5,\"recovery\":6,\"gaps\":7,\"rejected\":10}";
        assert_eq!(parse_metrics_line(raw),
            Some(MetricEvent::SchedMetrics { active: 1, pending: 2, ok: 4, fail: 5, gaps: 7, recovery: 6, rejected: 10 }));
    }

    #[test]
    fn parses_bare_json_line() {
        assert_eq!(parse_metrics_line("{\"t\":\"rs_page\",\"ms\":250}"),
            Some(MetricEvent::RsPage { ms: 250 }));
    }

    #[test]
    fn ignores_non_metrics_lines() {
        assert_eq!(parse_metrics_line("some ordinary tracing line"), None);
        assert_eq!(parse_metrics_line(""), None);
    }

    #[test]
    fn round_trips_scheduler_formatter_output() {
        // 与 Task 6 的 ocn-relay formatter 互检：手工构造的最小 sched_metrics 行
        // 必须能被本解析器吃下（schema 漂移在此失败）。
        let line = "{\"t\":\"sched_metrics\",\"active\":0,\"pending\":0,\"ok\":0,\"fail\":0,\"gaps\":0,\"rejected\":0}";
        assert!(matches!(parse_metrics_line(line), Some(MetricEvent::SchedMetrics { .. })));
    }
}
