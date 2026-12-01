//! The text `EXPLAIN ANALYZE` returns: the statement's plan, each node
//! followed by what it did when the statement ran.

use super::plan_node_stats::{PlanNodeStats, StatementRunStats};
use crate::PlanNode;
use dispatch::CpuAndIoCounters;
use std::fmt::Write;
use std::time::Duration;

/// How much further than its plan node a line about what the node did is
/// indented. A node's inputs are indented by two, so these lines do not read
/// as inputs.
const WORK_LINE_INDENT: &str = "    ";

/// Render the plan under `statement`, one node per line as `EXPLAIN` prints
/// it, each node followed by what it did according to `run`, and then the
/// statement's times. A line with a node holds the rows the node produced
/// and the CPU time of its operators, summed over the workers; the lines
/// under it hold its IO and how often each of its stats was reported.
pub(crate) fn render_analyzed_plan(
    statement: &PlanNode,
    run: &StatementRunStats,
    planning_time: Duration,
    execution_time: Duration,
) -> String {
    let mut rendered = String::new();
    let mut next_plan_node_id = 0;
    write_plan_node(statement, 0, &mut next_plan_node_id, run, &mut rendered);
    for (name, time) in [
        ("Planning Time", planning_time),
        ("Execution Time", execution_time),
        ("CPU Time Outside Plan Nodes", run.cpu_outside_plan_nodes),
    ] {
        writeln!(rendered, "{name}: {}", format_milliseconds(time))
            .expect("writing to a string cannot fail");
    }
    rendered
}

/// Write `plan_node` and the nodes under it. Ids go to the nodes in the
/// order they are written, which is the order they are compiled in, so
/// `next_plan_node_id` is the id `plan_node` was compiled with.
fn write_plan_node(
    plan_node: &PlanNode,
    depth: usize,
    next_plan_node_id: &mut usize,
    run: &StatementRunStats,
    rendered: &mut String,
) {
    let stats = &run.plan_nodes[*next_plan_node_id];
    *next_plan_node_id += 1;
    let indent = "  ".repeat(depth);
    writeln!(
        rendered,
        "{indent}{}{}",
        plan_node.operator,
        describe_rows_and_cpu(stats)
    )
    .expect("writing to a string cannot fail");
    for work_line in describe_io(&stats.cpu_and_io)
        .into_iter()
        .chain(describe_reported_stats(stats))
    {
        writeln!(rendered, "{indent}{WORK_LINE_INDENT}{work_line}")
            .expect("writing to a string cannot fail");
    }
    for input in &plan_node.inputs {
        write_plan_node(input, depth + 1, next_plan_node_id, run, rendered);
    }
}

/// What follows a plan node on its own line: ` (rows=3 cpu=0.120 ms)`, with
/// no rows for a node that sends none, and nothing at all for a node that
/// no operator was created for.
fn describe_rows_and_cpu(stats: &PlanNodeStats) -> String {
    let cpu = stats.cpu_and_io.cpu;
    match stats.rows {
        Some(rows) => format!(" (rows={rows} cpu={})", format_milliseconds(cpu)),
        None if cpu.is_zero() => String::new(),
        None => format!(" (cpu={})", format_milliseconds(cpu)),
    }
}

/// One line per kind of IO the node did: over HTTP, from the disk cache, and
/// on the local filesystem.
fn describe_io(counters: &CpuAndIoCounters) -> Vec<String> {
    let mut lines = Vec::new();
    if counters.http_requests > 0 {
        let mut line = format!(
            "http: {} requests, {}, {} waiting for reads",
            counters.http_requests,
            format_bytes(counters.http_bytes),
            format_milliseconds(counters.http_get_time),
        );
        if !counters.http_upload_time.is_zero() {
            write!(
                line,
                ", {} waiting for uploads",
                format_milliseconds(counters.http_upload_time)
            )
            .expect("writing to a string cannot fail");
        }
        if counters.http_reissues > 0 {
            write!(line, ", {} reads issued again", counters.http_reissues)
                .expect("writing to a string cannot fail");
        }
        lines.push(line);
    }
    if counters.disk_cache_requests > 0 {
        lines.push(format!(
            "disk cache: {} reads, {}, {} waiting",
            counters.disk_cache_requests,
            format_bytes(counters.disk_cache_bytes),
            format_milliseconds(counters.disk_cache_time),
        ));
    }
    if counters.disk_requests > 0 {
        let mut line = format!(
            "disk: {} operations, {}",
            counters.disk_requests,
            format_bytes(counters.disk_bytes),
        );
        for (wait, waited_for) in [
            (counters.disk_read_time, "reads"),
            (counters.disk_write_time, "writes"),
        ] {
            if !wait.is_zero() {
                write!(
                    line,
                    ", {} waiting for {waited_for}",
                    format_milliseconds(wait)
                )
                .expect("writing to a string cannot fail");
            }
        }
        lines.push(line);
    }
    lines
}

/// One line holding what each stat reported for the node adds up to, such
/// as `files in table: 3, files selected: 1, row group read: 1`, or no line
/// for a node no stat was reported for. A stat is named as its reporter
/// named it, with spaces for the underscores.
fn describe_reported_stats(stats: &PlanNodeStats) -> Option<String> {
    if stats.reported_stat_totals.is_empty() {
        return None;
    }
    let counts: Vec<String> = stats
        .reported_stat_totals
        .iter()
        .map(|(name, count)| format!("{}: {count}", name.replace('_', " ")))
        .collect();
    Some(counts.join(", "))
}

fn format_milliseconds(time: Duration) -> String {
    format!("{:.3} ms", time.as_secs_f64() * 1000.0)
}

/// `bytes` in the largest unit that leaves at least one whole unit: `512 B`,
/// `1.5 KB`, `84.2 MB`.
fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_with_rows_shows_them_before_its_cpu_time() {
        let stats = PlanNodeStats {
            rows: Some(3),
            cpu_and_io: CpuAndIoCounters {
                cpu: Duration::from_micros(120),
                ..CpuAndIoCounters::default()
            },
            ..PlanNodeStats::default()
        };

        let described = describe_rows_and_cpu(&stats);

        assert_eq!(described, " (rows=3 cpu=0.120 ms)");
    }

    #[test]
    fn a_node_no_operator_was_created_for_shows_nothing() {
        let described = describe_rows_and_cpu(&PlanNodeStats::default());

        assert_eq!(described, "");
    }

    #[test]
    fn io_is_described_only_for_the_kinds_the_node_did() {
        let counters = CpuAndIoCounters {
            http_requests: 12,
            http_bytes: 3 * 1024 * 1024 / 2,
            http_get_time: Duration::from_millis(40),
            ..CpuAndIoCounters::default()
        };

        let lines = describe_io(&counters);

        assert_eq!(
            lines,
            vec!["http: 12 requests, 1.5 MB, 40.000 ms waiting for reads"]
        );
    }

    #[test]
    fn a_disk_line_leaves_out_a_wait_that_did_not_happen() {
        let counters = CpuAndIoCounters {
            disk_requests: 1,
            disk_bytes: 4096,
            disk_read_time: Duration::from_micros(72),
            ..CpuAndIoCounters::default()
        };

        let lines = describe_io(&counters);

        assert_eq!(
            lines,
            vec!["disk: 1 operations, 4.0 KB, 0.072 ms waiting for reads"]
        );
    }

    #[test]
    fn reported_stats_are_listed_by_name_with_their_counts() {
        let stats = PlanNodeStats {
            reported_stat_totals: [("row_group_read", 3), ("row_group_from_memory", 2)].into(),
            ..PlanNodeStats::default()
        };

        let described = describe_reported_stats(&stats);

        assert_eq!(
            described.as_deref(),
            Some("row group from memory: 2, row group read: 3")
        );
    }
}
