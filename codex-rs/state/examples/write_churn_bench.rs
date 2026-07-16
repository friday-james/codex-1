//! A/B benchmark: physical disk writes of the SQLite log sink under the old
//! flush policy (2s interval / 128-row batches) vs the new one (60s / 1 MiB /
//! severity). Not part of the shipped crate — run each phase in its own
//! process so write accounting cannot cross-contaminate:
//!
//!   cargo run -p codex-state --release --example write_churn_bench -- old
//!   cargo run -p codex-state --release --example write_churn_bench -- new
//!
//! Traffic model is taken from live measurements of an idle Codex TUI session
//! (codex-cli 0.144.3, Linux): ~5.3 rows/s at ~1.2 KiB of retained content per
//! row, against a thread partition already at its retention cap, which is the
//! steady state of a long-lived session.

use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use codex_state::LogEntry;
use codex_state::StateRuntime;
use codex_state::log_db::LogDbLayer;
use codex_state::log_db::LogSinkQueueConfig;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

const PHASE_SECS: u64 = 180;
const ROWS_PER_SEC: f64 = 5.3;
const BODY_BYTES: usize = 1200;

fn process_write_bytes() -> u64 {
    let io = std::fs::read_to_string("/proc/self/io").expect("read /proc/self/io");
    io.lines()
        .find_map(|line| line.strip_prefix("write_bytes: "))
        .expect("write_bytes present")
        .trim()
        .parse()
        .expect("write_bytes parses")
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs() as i64
}

fn cap_filler_entry(i: usize) -> LogEntry {
    LogEntry {
        // Recent timestamps so startup maintenance retention does not remove
        // the prefill, but older than every timed-phase row.
        ts: now_secs() - 2_000 + i as i64,
        ts_nanos: 0,
        level: "TRACE".to_string(),
        target: "bench::prefill".to_string(),
        message: None,
        feedback_log_body: Some("x".repeat(10 * 1024)),
        thread_id: Some("bench-thread".to_string()),
        process_uuid: Some("bench-process".to_string()),
        module_path: Some("bench".to_string()),
        file: Some("bench.rs".to_string()),
        line: Some(1),
    }
}

#[tokio::main]
async fn main() {
    let label = std::env::args().nth(1).expect("usage: write_churn_bench <old|new>");
    let config = match label.as_str() {
        "old" => LogSinkQueueConfig {
            queue_capacity: 512,
            batch_size: 128,
            flush_interval: Duration::from_secs(2),
            flush_bytes: usize::MAX,
        },
        "new" => LogSinkQueueConfig::default(),
        other => panic!("unknown phase {other}"),
    };

    let home = std::env::temp_dir().join(format!("codex-write-bench-{label}"));
    let _ = std::fs::remove_dir_all(&home);
    let runtime = StateRuntime::init(home.clone(), "bench-provider".to_string())
        .await
        .expect("init state runtime");

    // Fill the thread partition past its retention cap (10 MiB / 1000 rows)
    // so the timed phase runs at steady state, where every insert batch is
    // subject to the windowed prune DELETE — as in a long-lived session.
    for chunk_start in (0..1100).step_by(100) {
        let entries: Vec<LogEntry> = (chunk_start..chunk_start + 100)
            .map(cap_filler_entry)
            .collect();
        runtime
            .insert_logs(&entries)
            .await
            .expect("prefill insert");
    }

    // Settle the prefill before the measured window: closing the last pool
    // connection checkpoints and removes the WAL, so prefill writeback is
    // attributed before the start snapshot.
    drop(runtime);
    tokio::time::sleep(Duration::from_secs(3)).await;
    let runtime = StateRuntime::init(home.clone(), "bench-provider".to_string())
        .await
        .expect("reopen state runtime");

    let layer = LogDbLayer::start_with_config(runtime.clone(), config);
    let subscriber = tracing_subscriber::registry().with(
        layer
            .clone()
            .with_filter(
                tracing_subscriber::filter::Targets::new()
                    .with_default(tracing::Level::TRACE),
            ),
    );
    let guard = subscriber.set_default();

    let body: String = "y".repeat(BODY_BYTES);
    let period = Duration::from_secs_f64(1.0 / ROWS_PER_SEC);
    let total_rows = (PHASE_SECS as f64 * ROWS_PER_SEC) as u64;

    let start_bytes = process_write_bytes();
    let started = tokio::time::Instant::now();
    let mut ticker = tokio::time::interval(period);
    for _ in 0..total_rows {
        ticker.tick().await;
        tracing::info_span!("bench-turn", thread_id = "bench-thread").in_scope(|| {
            tracing::trace!(target: "bench::idle_stream", "{body}");
        });
    }
    // End both phases fully persisted so the comparison is fair.
    layer.flush().await;
    let elapsed = started.elapsed();
    let end_bytes = process_write_bytes();
    drop(guard);
    drop(runtime);
    let _ = std::fs::remove_dir_all(&home);

    let bytes = end_bytes - start_bytes;
    let secs = elapsed.as_secs();
    let gb_per_day = bytes as f64 * 86_400.0 / secs as f64 / 1e9;
    println!("{label} policy: {bytes} bytes in {secs}s -> {gb_per_day:.2} GB/day");
}
