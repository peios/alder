//! Timing records for the measurement build made by `tools/probe/build`.
//!
//! This file is not part of Alder. The build tool copies it into a private copy of the tree
//! and adds the calls that use it. Records stay in memory until the benchmark takes them, so
//! a record costs one uncontended lock and no system call.

use std::fmt::{Arguments, Write as _};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

static START: OnceLock<Instant> = OnceLock::new();
static LOG: Mutex<String> = Mutex::new(String::new());
static CAUSE: Mutex<&'static str> = Mutex::new("explicit");
static WRITE_NS: AtomicU64 = AtomicU64::new(0);
static WRITE_CALLS: AtomicU64 = AtomicU64::new(0);

/// Nanoseconds since the first call in this process.
pub fn now() -> u64 {
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// Appends one line.
pub fn record(line: Arguments<'_>) {
    let mut log = LOG.lock().unwrap();
    let _ = log.write_fmt(line);
    log.push('\n');
}

/// Returns every line recorded so far and forgets them.
pub fn take() -> String {
    std::mem::take(&mut LOG.lock().unwrap())
}

/// Names what asked for the next checkpoint.
pub fn cause(name: &'static str) {
    *CAUSE.lock().unwrap() = name;
}

/// The cause of the checkpoint now starting. Later ones default to an explicit request.
pub fn claim() -> &'static str {
    std::mem::replace(&mut *CAUSE.lock().unwrap(), "explicit")
}

/// Counts one finished write call to the data file, on any thread.
pub fn wrote(began: u64) {
    WRITE_NS.fetch_add(now() - began, Relaxed);
    WRITE_CALLS.fetch_add(1, Relaxed);
}

/// Waits for `ALDER_PROBE_FLUSH_US` microseconds, if set, before a barrier. This stands in
/// for storage whose flush is slow. It does not reproduce how such storage queues or
/// combines flushes.
pub fn flush() {
    static DELAY: OnceLock<Option<Duration>> = OnceLock::new();
    let delay = DELAY.get_or_init(|| {
        let micros = std::env::var("ALDER_PROBE_FLUSH_US").ok()?.parse().ok()?;
        Some(Duration::from_micros(micros))
    });
    if let Some(delay) = delay {
        std::thread::sleep(*delay);
    }
}

/// Total time and number of data write calls so far.
pub fn writes() -> (u64, u64) {
    (WRITE_NS.load(Relaxed), WRITE_CALLS.load(Relaxed))
}
