use std::error::Error;
use std::net::SocketAddr;
use std::num::ParseIntError;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use prometheus::{register_int_gauge, IntGauge};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};

const MEMORY_LINE_LEN: usize = 100_000;
const METRICS_ADDR: &str = "127.0.0.1:9898";
const OPS_PER_THREAD: u64 = 1_000;
const STAGE_COOLDOWN: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct RuntimeMetrics {
    thread_count: IntGauge,
    think_time_ms: IntGauge,
    loop_count: IntGauge,
    iops: IntGauge,
    avg_latency_us: IntGauge,
    total_ops: IntGauge,
    total_latency_us: IntGauge,
}

impl RuntimeMetrics {
    fn new() -> Result<Self, prometheus::Error> {
        Ok(Self {
            thread_count: register_int_gauge!("threadcount", "Active thread count for the current stage")?,
            think_time_ms: register_int_gauge!("thinktime_ms", "Configured think time in milliseconds")?,
            loop_count: register_int_gauge!("loopcount", "Configured loop count for the current stage")?,
            iops: register_int_gauge!("iops", "Operations completed over the last one second interval")?,
            avg_latency_us: register_int_gauge!("latency_us", "Average latency in microseconds over the last interval")?,
            total_ops: register_int_gauge!("total_operations", "Total operations completed in the current stage")?,
            total_latency_us: register_int_gauge!("total_latency_us", "Accumulated latency in microseconds in the current stage")?,
        })
    }
}

struct SharedState {
    stage_thread_count: AtomicI64,
    stage_think_time_ms: AtomicI64,
    stage_loop_count: AtomicI64,
    stage_ops: AtomicU64,
    stage_latency_us: AtomicU64,
    shutdown: AtomicBool,
}

impl SharedState {
    fn new() -> Self {
        Self {
            stage_thread_count: AtomicI64::new(0),
            stage_think_time_ms: AtomicI64::new(0),
            stage_loop_count: AtomicI64::new(0),
            stage_ops: AtomicU64::new(0),
            stage_latency_us: AtomicU64::new(0),
            shutdown: AtomicBool::new(false),
        }
    }

    fn begin_stage(&self, thread_count: usize, think_time_ms: u64, loop_count: usize) {
        self.stage_thread_count
            .store(thread_count as i64, Ordering::Relaxed);
        self.stage_think_time_ms
            .store(think_time_ms as i64, Ordering::Relaxed);
        self.stage_loop_count
            .store(loop_count as i64, Ordering::Relaxed);
        self.stage_ops.store(0, Ordering::Relaxed);
        self.stage_latency_us.store(0, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Config {
    think_time_ms: u64,
    loop_count: usize,
    ops_per_thread: u64,
    thread_counts: Vec<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IntervalSnapshot {
    interval_ops: u64,
    interval_latency_us: u64,
    avg_latency_us: i64,
}

fn operation_on_buffer(loop_count: usize, memory_line: &[u64], rng: &mut SmallRng) -> u64 {
    let start = Instant::now();
    let mut sink = 0_u64;

    for _ in 0..loop_count {
        let index = rng.gen_range(0..MEMORY_LINE_LEN);
        sink ^= memory_line[index];
    }

    std::hint::black_box(sink);
    start.elapsed().as_micros() as u64
}

fn interval_snapshot(
    total_ops: u64,
    total_latency_us: u64,
    previous_ops: u64,
    previous_latency_us: u64,
) -> IntervalSnapshot {
    let interval_ops = total_ops.saturating_sub(previous_ops);
    let interval_latency_us = total_latency_us.saturating_sub(previous_latency_us);
    let avg_latency_us = if interval_ops == 0 {
        0
    } else {
        (interval_latency_us / interval_ops) as i64
    };

    IntervalSnapshot {
        interval_ops,
        interval_latency_us,
        avg_latency_us,
    }
}

fn thread_counts() -> impl Iterator<Item = usize> {
    (10..=100).rev().step_by(10)
}

fn parse_config(args: &[String]) -> Result<Config, String> {
    if args.len() < 3 || args.len() > 5 {
        return Err(format!(
            "usage: {} <loopcount> <thinktime_ms> [threadcount] [ops_per_thread]",
            args.first().map_or("operation", String::as_str)
        ));
    }

    let loop_count = parse_arg::<usize>(&args[1], "loopcount")?;
    let think_time_ms = parse_arg::<u64>(&args[2], "thinktime_ms")?;
    let thread_counts = if let Some(raw_thread_count) = args.get(3) {
        let thread_count = parse_arg::<usize>(raw_thread_count, "threadcount")?;
        if thread_count == 0 {
            return Err("threadcount must be greater than 0".to_string());
        }
        vec![thread_count]
    } else {
        thread_counts().collect()
    };
    let ops_per_thread = if let Some(raw_ops_per_thread) = args.get(4) {
        let ops_per_thread = parse_arg::<u64>(raw_ops_per_thread, "ops_per_thread")?;
        if ops_per_thread == 0 {
            return Err("ops_per_thread must be greater than 0".to_string());
        }
        ops_per_thread
    } else {
        OPS_PER_THREAD
    };

    if loop_count == 0 {
        return Err("loopcount must be greater than 0".to_string());
    }

    Ok(Config {
        think_time_ms,
        loop_count,
        ops_per_thread,
        thread_counts,
    })
}

fn parse_arg<T>(raw: &str, name: &str) -> Result<T, String>
where
    T: std::str::FromStr<Err = ParseIntError>,
{
    raw.parse::<T>()
        .map_err(|_| format!("invalid {}: {}", name, raw))
}

fn spawn_metrics_emitter(
    shared: Arc<SharedState>,
    metrics: RuntimeMetrics,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut previous_ops = 0_u64;
        let mut previous_latency = 0_u64;

        while !shared.shutdown.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_secs(1));

            let thread_count = shared.stage_thread_count.load(Ordering::Relaxed);
            let think_time_ms = shared.stage_think_time_ms.load(Ordering::Relaxed);
            let loop_count = shared.stage_loop_count.load(Ordering::Relaxed);
            let total_ops = shared.stage_ops.load(Ordering::Relaxed);
            let total_latency_us = shared.stage_latency_us.load(Ordering::Relaxed);

            let snapshot =
                interval_snapshot(total_ops, total_latency_us, previous_ops, previous_latency);

            metrics.thread_count.set(thread_count);
            metrics.think_time_ms.set(think_time_ms);
            metrics.loop_count.set(loop_count);
            metrics.iops.set(snapshot.interval_ops as i64);
            metrics.avg_latency_us.set(snapshot.avg_latency_us);
            metrics.total_ops.set(total_ops as i64);
            metrics.total_latency_us.set(total_latency_us as i64);

            println!(
                "threadcount={} thinktime_ms={} loopcount={} iops={} latency_us={}",
                thread_count,
                think_time_ms,
                loop_count,
                snapshot.interval_ops,
                snapshot.avg_latency_us
            );

            previous_ops = total_ops;
            previous_latency = total_latency_us;
        }
    })
}

fn run_stage(
    shared: Arc<SharedState>,
    thread_count: usize,
    think_time_ms: u64,
    loop_count: usize,
    ops_per_thread: u64,
) {
    shared.begin_stage(thread_count, think_time_ms, loop_count);

    let mut handles = Vec::with_capacity(thread_count);
    for worker_id in 0..thread_count {
        let shared = Arc::clone(&shared);
        handles.push(thread::spawn(move || {
            let mut rng = SmallRng::seed_from_u64(
                ((thread_count as u64) << 32) ^ ((loop_count as u64) << 16) ^ worker_id as u64,
            );
            let memory_line = vec![worker_id as u64; MEMORY_LINE_LEN];

            for _ in 0..ops_per_thread {
                let latency_us = operation_on_buffer(loop_count, &memory_line, &mut rng);
                shared.stage_ops.fetch_add(1, Ordering::Relaxed);
                shared
                    .stage_latency_us
                    .fetch_add(latency_us, Ordering::Relaxed);

                if think_time_ms > 0 {
                    thread::sleep(Duration::from_millis(think_time_ms));
                }
            }
        }));
    }

    for handle in handles {
        let _ = handle.join();
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().collect::<Vec<_>>();
    let config = parse_config(&args).map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidInput, message))?;

    let metrics_addr: SocketAddr = METRICS_ADDR.parse()?;
    let exporter = prometheus_exporter::start(metrics_addr)?;
    let _exporter = exporter;
    let metrics = RuntimeMetrics::new()?;

    let shared = Arc::new(SharedState::new());
    let emitter = spawn_metrics_emitter(Arc::clone(&shared), metrics);

    for &thread_count in &config.thread_counts {
        run_stage(
            Arc::clone(&shared),
            thread_count,
            config.think_time_ms,
            config.loop_count,
            config.ops_per_thread,
        );
        thread::sleep(STAGE_COOLDOWN);
    }

    shared.shutdown.store(true, Ordering::Relaxed);
    let _ = emitter.join();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn begin_stage_resets_accumulators_and_sets_parameters() {
        let state = SharedState::new();
        state.stage_ops.store(77, Ordering::Relaxed);
        state.stage_latency_us.store(990, Ordering::Relaxed);

        state.begin_stage(40, 20, 31);

        assert_eq!(state.stage_thread_count.load(Ordering::Relaxed), 40);
        assert_eq!(state.stage_think_time_ms.load(Ordering::Relaxed), 20);
        assert_eq!(state.stage_loop_count.load(Ordering::Relaxed), 31);
        assert_eq!(state.stage_ops.load(Ordering::Relaxed), 0);
        assert_eq!(state.stage_latency_us.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn interval_snapshot_computes_iops_and_average_latency() {
        let snapshot = interval_snapshot(150, 9_000, 100, 4_000);

        assert_eq!(
            snapshot,
            IntervalSnapshot {
                interval_ops: 50,
                interval_latency_us: 5_000,
                avg_latency_us: 100,
            }
        );
    }

    #[test]
    fn interval_snapshot_handles_zero_interval_ops() {
        let snapshot = interval_snapshot(100, 4_000, 100, 4_000);

        assert_eq!(
            snapshot,
            IntervalSnapshot {
                interval_ops: 0,
                interval_latency_us: 0,
                avg_latency_us: 0,
            }
        );
    }

    #[test]
    fn parameter_sweeps_match_design_ranges() {
        assert_eq!(thread_counts().collect::<Vec<_>>(), vec![100, 90, 80, 70, 60, 50, 40, 30, 20, 10]);
    }

    #[test]
    fn operation_on_buffer_reports_nonzero_latency() {
        let mut rng = SmallRng::seed_from_u64(7);
        let memory_line = vec![1_u64; MEMORY_LINE_LEN];
        let latency_us = operation_on_buffer(10, &memory_line, &mut rng);

        assert!(latency_us > 0);
    }

    #[test]
    fn parse_config_accepts_loopcount_and_thinktime() {
        let args = vec![
            "operation".to_string(),
            "31".to_string(),
            "100".to_string(),
        ];

        let config = parse_config(&args).unwrap();

        assert_eq!(
            config,
            Config {
                loop_count: 31,
                think_time_ms: 100,
                ops_per_thread: OPS_PER_THREAD,
                thread_counts: thread_counts().collect(),
            }
        );
    }

    #[test]
    fn parse_config_rejects_missing_args() {
        let args = vec!["operation".to_string()];

        let err = parse_config(&args).unwrap_err();

        assert!(err.contains("usage: operation <loopcount> <thinktime_ms> [threadcount] [ops_per_thread]"));
    }

    #[test]
    fn parse_config_rejects_zero_loopcount() {
        let args = vec![
            "operation".to_string(),
            "0".to_string(),
            "100".to_string(),
        ];

        let err = parse_config(&args).unwrap_err();

        assert_eq!(err, "loopcount must be greater than 0");
    }

    #[test]
    fn parse_config_accepts_optional_threadcount_and_ops() {
        let args = vec![
            "operation".to_string(),
            "1000".to_string(),
            "0".to_string(),
            "8".to_string(),
            "10000".to_string(),
        ];

        let config = parse_config(&args).unwrap();

        assert_eq!(
            config,
            Config {
                loop_count: 1000,
                think_time_ms: 0,
                ops_per_thread: 10_000,
                thread_counts: vec![8],
            }
        );
    }
}
