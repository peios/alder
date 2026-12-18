use crate::{engines::Backend, workload::Config};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::Duration;

pub struct Timing {
    pub read: Vec<u64>,
    pub write: Vec<u64>,
    pub regular: Vec<u64>,
    pub bulk: Vec<u64>,
    pub wait: Vec<u64>,
    pub retries: usize,
    pub commits: u64,
}

impl Timing {
    pub fn new(capacity: usize) -> Self {
        Self {
            read: Vec::with_capacity(capacity),
            write: Vec::with_capacity(capacity),
            regular: Vec::new(),
            bulk: Vec::new(),
            wait: Vec::new(),
            retries: 0,
            commits: 0,
        }
    }
}

#[derive(Default)]
pub struct Counters {
    page_reads: u64,
    used_map: bool,
    hits: u64,
    groups: u64,
    dirty: usize,
    cache: usize,
    history: usize,
    live_pages: u64,
    data_size: u64,
    log_size: u64,
    log: u64,
    read_bytes: u64,
    write_bytes: u64,
    submitted: u64,
    cpu_ns: u64,
    durable: u64,
    compactions: usize,
    buffer: u64,
    disk_bytes: u64,
    allocated: u64,
    rss: u64,
    peak: u64,
}

impl Counters {
    pub fn now(db: &Backend, path: &Path) -> Self {
        let mut out = Self::default();
        let cpu = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
        out.cpu_ns = cpu.tv_sec as u64 * 1_000_000_000 + cpu.tv_nsec as u64;
        if let Some(stats) = db.stats() {
            out.durable = stats.durable_sequence.unwrap_or_default();
            out.page_reads = stats.page_reads;
            out.used_map = stats.used_checkpoint_map;
            out.hits = stats.cache_hits;
            out.groups = stats.groups;
            out.dirty = stats.dirty_bytes;
            out.cache = stats.cache_bytes;
            out.history = stats.history_bytes;
            out.live_pages = stats.live_pages;
            out.data_size = stats.data_file_bytes;
            out.log_size = stats.log_file_bytes;
            out.log = stats.log_used;
        }
        if let Backend::Fjall(db, _) = db {
            out.buffer = db.write_buffer_size();
            out.compactions = db.inner().compactions_completed();
        }
        if !matches!(db, Backend::Alder(db, _) if !db.is_persistent()) {
            // Fjall may unlink a file during this approximate sample.
            visit_files(path, &mut |_, meta| {
                out.disk_bytes += meta.len();
                out.allocated += meta.blocks() * 512;
            });
        }
        for path in ["/proc/self/status", "/proc/self/io"] {
            let Ok(data) = std::fs::read_to_string(path) else {
                continue;
            };
            for line in data.lines() {
                let Some((k, v)) = line.split_once(':') else {
                    continue;
                };
                let dst = match k {
                    "read_bytes" => &mut out.read_bytes,
                    "write_bytes" => &mut out.write_bytes,
                    "wchar" => &mut out.submitted,
                    "VmRSS" => &mut out.rss,
                    "VmHWM" => &mut out.peak,
                    _ => continue,
                };
                *dst = v.split_whitespace().next().unwrap().parse().unwrap();
            }
        }
        out
    }
}

pub fn visit_files(path: &Path, f: &mut impl FnMut(&Path, &std::fs::Metadata)) {
    let meta = match path.symlink_metadata() {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => panic!("stat {path:?}: {e}"),
    };
    if meta.is_file() {
        f(path, &meta);
    } else if meta.is_dir() {
        for entry in std::fs::read_dir(path).unwrap() {
            visit_files(&entry.unwrap().path(), f);
        }
    }
}

pub struct Measurements {
    pub timing: Timing,
    duration: Duration,
    drain: Duration,
    before: Counters,
    foreground: Counters,
    finished: Counters,
}

fn tail(v: &[u64]) -> String {
    if v.len() < 2000 {
        String::new()
    } else {
        percentile(v, 999).to_string()
    }
}

fn percentile(v: &[u64], permille: usize) -> u64 {
    if v.is_empty() {
        0
    } else {
        v[(v.len() * permille).div_ceil(1000) - 1]
    }
}

impl Measurements {
    pub fn new(
        all: Vec<Timing>,
        duration: Duration,
        drain: Duration,
        before: Counters,
        foreground: Counters,
        finished: Counters,
    ) -> Self {
        let mut timing = Timing::new(0);
        for mut t in all {
            timing.read.append(&mut t.read);
            timing.write.append(&mut t.write);
            timing.regular.append(&mut t.regular);
            timing.bulk.append(&mut t.bulk);
            timing.wait.append(&mut t.wait);
            timing.retries += t.retries;
            timing.commits += t.commits;
        }
        Self {
            timing,
            duration,
            drain,
            before,
            foreground,
            finished,
        }
    }

    pub fn print(
        &mut self,
        cfg: &Config,
        load: Duration,
        close_seed: Duration,
        open: Duration,
        close: Duration,
        (reopen, reopen_map): (Duration, bool),
    ) {
        let t = &mut self.timing;
        t.read.sort_unstable();
        t.write.sort_unstable();
        t.regular.sort_unstable();
        t.bulk.sort_unstable();
        let regular = if cfg.bulk == 0 { &t.write } else { &t.regular };
        t.wait.sort_unstable();
        let mut fields = Vec::<(&str, String)>::new();
        macro_rules! field {
            ($k:literal,$v:expr) => {
                fields.push(($k, ($v).to_string()))
            };
        }
        field!("engine", cfg.engine);
        field!("rows", cfg.rows);
        field!("size", cfg.size);
        field!("variable", cfg.variable);
        field!("clients", cfg.clients);
        field!("ops", cfg.ops);
        field!("rate", cfg.rate);
        field!("writes_pct", cfg.writes);
        field!("batch", cfg.batch);
        field!("bulk", cfg.bulk);
        field!("read", cfg.read);
        field!("scan", cfg.scan);
        field!("skew", cfg.skew);
        field!("seed", cfg.seed);
        field!("cache_mib", cfg.cache >> 20);
        field!("dirty_mib", cfg.dirty >> 20);
        field!("group", cfg.group);
        field!("warm", cfg.warm);
        field!("warmup", cfg.warmup);
        field!("evict", cfg.evict);
        field!("partitioned", cfg.partitioned);
        field!("aligned", cfg.aligned);
        field!("on_read", cfg.on_read);
        field!("open_map", self.before.used_map);
        field!("reopen_map", reopen_map);
        field!("compact", cfg.compact);
        field!("durable", cfg.durable);
        field!("reads", t.read.len());
        field!("writes", t.write.len());
        field!("bulk_writes", t.bulk.len());
        field!(
            "renames",
            regular.len() * cfg.batch + t.bulk.len() * cfg.bulk
        );
        field!("retries", t.retries);
        field!("load_us", load.as_micros());
        field!("seed_close_us", close_seed.as_micros());
        field!("open_us", open.as_micros());
        field!("close_us", close.as_micros());
        field!("reopen_us", reopen.as_micros());
        field!(
            "foreground_cpu_us",
            (self.foreground.cpu_ns - self.before.cpu_ns) / 1000
        );
        field!(
            "drain_cpu_us",
            (self.finished.cpu_ns - self.foreground.cpu_ns) / 1000
        );
        field!(
            "closed_tx_s",
            (cfg.ops as f64 / (self.duration + self.drain + close).as_secs_f64()).round()
        );
        field!("duration_us", self.duration.as_micros());
        field!("drain_us", self.drain.as_micros());
        field!(
            "tx_s",
            (cfg.ops as f64 / self.duration.as_secs_f64()).round()
        );
        field!(
            "drained_tx_s",
            (cfg.ops as f64 / (self.duration + self.drain).as_secs_f64()).round()
        );
        field!("read_p50_ns", percentile(&t.read, 500));
        field!("read_p95_ns", percentile(&t.read, 950));
        field!("read_p99_ns", percentile(&t.read, 990));
        field!("read_p999_ns", tail(&t.read));
        field!("write_p50_ns", percentile(&t.write, 500));
        field!("write_p95_ns", percentile(&t.write, 950));
        field!("write_p99_ns", percentile(&t.write, 990));
        field!("write_p999_ns", tail(&t.write));
        field!("regular_p99_ns", percentile(regular, 990));
        field!("bulk_p50_ns", percentile(&t.bulk, 500));
        field!("bulk_max_ns", t.bulk.last().copied().unwrap_or_default());
        // Diagnostic deadlines, fixed for every engine and offered rate.
        // Count completions at the deadline as on time.
        let late = |v: &[u64], ns| v.len() - v.partition_point(|&t| t <= ns);
        field!("read_over_1ms", late(&t.read, 1_000_000));
        field!("write_over_10ms", late(&t.write, 10_000_000));
        field!("wait_p99_ns", percentile(&t.wait, 990));
        field!(
            "groups",
            match cfg.engine.as_str() {
                "alder" | "alder-extended" | "memory" =>
                    self.foreground.groups - self.before.groups,
                _ => t.commits,
            }
        );
        field!(
            "page_reads",
            self.foreground.page_reads - self.before.page_reads
        );
        field!("hits", self.foreground.hits - self.before.hits);
        field!("dirty_bytes", self.foreground.dirty);
        field!("cache_bytes", self.foreground.cache);
        field!("history_bytes", self.foreground.history);
        field!("live_pages", self.finished.live_pages);
        field!("data_size", self.finished.data_size);
        field!("log_size", self.finished.log_size);
        field!("log_bytes", self.foreground.log);
        field!(
            "read_bytes",
            self.finished.read_bytes - self.before.read_bytes
        );
        field!(
            "write_bytes",
            self.finished.write_bytes - self.before.write_bytes
        );
        field!(
            "foreground_read_bytes",
            self.foreground.read_bytes - self.before.read_bytes
        );
        field!(
            "foreground_write_bytes",
            self.foreground.write_bytes - self.before.write_bytes
        );
        field!("disk_before", self.before.disk_bytes);
        field!("disk_after", self.finished.disk_bytes);
        field!("allocated_before", self.before.allocated);
        field!("allocated_after", self.finished.allocated);
        field!("buffer", self.foreground.buffer);
        field!(
            "compactions",
            self.finished.compactions - self.before.compactions
        );
        field!(
            "durable_advance",
            self.foreground.durable - self.before.durable
        );
        field!("rss_start_kib", self.before.rss);
        field!("rss_end_kib", self.finished.rss);
        field!("rss_kib", self.foreground.rss);
        field!(
            "submitted_bytes",
            self.finished.submitted - self.before.submitted
        );
        field!("peak_kib", self.finished.peak);
        field!("share", cfg.share);
        println!(
            "{}",
            fields.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(",")
        );
        println!(
            "{}",
            fields
                .into_iter()
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
                .join(",")
        );
    }
}
