//! Benchmark-only Tokio scheduling / tick / write delay probe.
//! Copied to `src/probe.rs` in the disposable Arena process.
//! Deps: `std`, `tokio` (full). No other crates.

use std::io::{self, Write};
use std::sync::Once;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant as StdInstant, SystemTime, UNIX_EPOCH};

use tokio::time::{Instant, MissedTickBehavior, interval_at};

const BUCKETS: usize = 1001; // 0..=1000 ms
const CADENCE: Duration = Duration::from_millis(5);
const EMIT: Duration = Duration::from_secs(1);

struct Hist {
    buckets: [AtomicU64; BUCKETS],
}

impl Hist {
    const fn new() -> Self {
        const ZERO: AtomicU64 = AtomicU64::new(0);
        Self {
            buckets: [ZERO; BUCKETS],
        }
    }

    fn record(&self, d: Duration) {
        let ms = (d.as_secs_f64() * 1000.0).round() as u64;
        let i = ms.min(1000) as usize;
        self.buckets[i].fetch_add(1, Ordering::Relaxed);
    }

    /// Swap out counts (reset) and return a dense snapshot.
    fn take(&self) -> [u64; BUCKETS] {
        let mut out = [0u64; BUCKETS];
        for (dst, src) in out.iter_mut().zip(self.buckets.iter()) {
            *dst = src.swap(0, Ordering::Relaxed);
        }
        out
    }
}

static LAG: Hist = Hist::new();
static THREAD_LAG: Hist = Hist::new();
static TICK_GAP: Hist = Hist::new();
static WRITE_TIME: Hist = Hist::new();
static STEP_TIME: Hist = Hist::new();
static QUEUE_TIME: Hist = Hist::new();

/// Record match-tick gap (hot path, lock-free).
pub fn tick_gap(d: Duration) {
    TICK_GAP.record(d);
}

/// Record transport write duration (hot path, lock-free).
pub fn write_time(d: Duration) {
    WRITE_TIME.record(d);
}

/// Record total apply_step elapsed (hot path, lock-free).
pub fn step_time(d: Duration) {
    STEP_TIME.record(d);
}

/// Record blocking pool queue delay (hot path, lock-free).
pub fn queue_time(d: Duration) {
    QUEUE_TIME.record(d);
}

/// Spawn the 5 ms lag sampler + 1 Hz stderr emitter. Safe to call once from tokio main.
pub fn start(sample_thread: bool) {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        if sample_thread {
            std::thread::Builder::new()
                .name("pongprobe-thread-lag".into())
                .spawn(|| {
                    loop {
                        let t0 = StdInstant::now();
                        std::thread::sleep(CADENCE);
                        let lag = t0.elapsed().saturating_sub(CADENCE);
                        THREAD_LAG.record(lag);
                    }
                })
                .expect("start OS lag probe");
        }

        tokio::spawn(async {
            let now = Instant::now();
            let mut lag_iv = interval_at(now + CADENCE, CADENCE);
            lag_iv.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut emit_iv = interval_at(now + EMIT, EMIT);
            emit_iv.set_missed_tick_behavior(MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    scheduled = lag_iv.tick() => {
                        let lag = Instant::now().saturating_duration_since(scheduled);
                        LAG.record(lag);
                    }
                    _ = emit_iv.tick() => {
                        emit_line();
                    }
                }
            }
        });
    });
}

fn emit_line() {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let lag = stats(&LAG.take());
    let thread_lag = stats(&THREAD_LAG.take());
    let tick = stats(&TICK_GAP.take());
    let write = stats(&WRITE_TIME.take());
    let step = stats(&STEP_TIME.take());
    let queue = stats(&QUEUE_TIME.take());

    let mut out = io::stderr().lock();
    let _ = writeln!(
        out,
        "PONGPROBE {{\"ms\":{ms},\"lag\":{lag},\"thread_lag\":{thread_lag},\"tick_gap\":{tick},\"write_time\":{write},\"step_time\":{step},\"queue_time\":{queue}}}"
    );
}

struct Stats {
    n: u64,
    p50: u64,
    p95: u64,
    p99: u64,
    max: u64,
}

impl std::fmt::Display for Stats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{\"n\":{},\"p50\":{},\"p95\":{},\"p99\":{},\"max\":{}}}",
            self.n, self.p50, self.p95, self.p99, self.max
        )
    }
}

fn stats(counts: &[u64; BUCKETS]) -> Stats {
    let n: u64 = counts.iter().sum();
    if n == 0 {
        return Stats {
            n: 0,
            p50: 0,
            p95: 0,
            p99: 0,
            max: 0,
        };
    }
    let max = counts.iter().rposition(|&c| c > 0).unwrap_or(0) as u64;
    Stats {
        n,
        p50: percentile(counts, n, 50.0),
        p95: percentile(counts, n, 95.0),
        p99: percentile(counts, n, 99.0),
        max,
    }
}

/// Nearest-rank percentile over histogram buckets (ms).
fn percentile(counts: &[u64; BUCKETS], n: u64, pct: f64) -> u64 {
    let rank = ((n as f64) * pct / 100.0).ceil() as u64;
    let rank = rank.max(1);
    let mut cum = 0u64;
    for (ms, &c) in counts.iter().enumerate() {
        cum += c;
        if cum >= rank {
            return ms as u64;
        }
    }
    1000
}
