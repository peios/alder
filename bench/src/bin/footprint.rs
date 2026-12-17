//! Linux footprint diagnostic for Alder, measured only through its public API.
//!
//! `footprint` runs every case below once per mode, each in a fresh child
//! process, so peak RSS belongs to one case. `footprint SCENARIO
//! [name=value ...]` runs one case in this process. Scenarios are `many`, `growth` and `pressure`. Output is
//! CSV on stdout with one header. A failed check exits non-zero.
//!
//! Process columns come from `/proc`. Columns prefixed `d_` are deltas since
//! the previous row. `d_written` counts bytes submitted by the process
//! (wchar). `d_dirtied` counts newly dirtied bytes (write_bytes). Neither
//! measures physical device traffic. Alder's own estimates are
//! reported separately and are not RSS. Retained RSS after a drop includes
//! memory the allocator keeps; this binary does not call into the allocator.

#![forbid(unsafe_code)]

use alder::{Database, Durability, Error, Options, ReadTransaction, Scan, Store};
use std::ops::Bound::{Excluded, Unbounded};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::Duration;

/// Each case runs as `footprint SCENARIO mode=both CASE_ARGS USER_ARGS`.
const CASES: &[(&str, &[&str])] = &[
    ("many", &[]),
    ("growth", &[]),
    ("pressure", &[]),
    ("pressure", &["history=65536"]),
    ("pressure", &["history=0", "cache=0"]),
];

const HEADER: &str = "case,mode,phase,rss_kib,anon_kib,hwm_kib,threads,fds,\
d_cpu_us,d_ctxsw,d_read,d_written,d_dirtied,dbs,views,dirty,cache,history,versions,\
allocator,live_pages,data_prov,log_prov,log_used,disk_len,disk_alloc,\
accepted,rejected,note";

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Memory,
    Disk,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Memory => "memory",
            Mode::Disk => "disk",
        }
    }
}

struct Config {
    case: String,
    scenario: String,
    modes: Vec<Mode>,
    dbs: usize,
    handles: usize,
    rows: usize,
    grow_rows: usize,
    value: usize,
    hot: usize,
    txs: usize,
    batch: usize,
    rounds: usize,
    idle_ms: u64,
    cache: usize,
    dirty: usize,
    history: usize,
}

impl Config {
    const USAGE: &str = "mode=both dbs=64 handles=4 rows=20000 grow_rows=100000 \
value=64 hot=16 txs=200 batch=16 rounds=2 idle_ms=200 \
cache=<default> dirty=<default> history=<default>";

    fn parse(args: &[String]) -> Self {
        let defaults = Options::default();
        let mut c = Config {
            case: args.join(" "),
            scenario: args[0].clone(),
            modes: vec![Mode::Memory, Mode::Disk],
            dbs: 64,
            handles: 4,
            rows: 20_000,
            grow_rows: 100_000,
            value: 64,
            hot: 16,
            txs: 200,
            batch: 16,
            rounds: 2,
            idle_ms: 200,
            cache: defaults.cache_bytes,
            dirty: defaults.dirty_bytes,
            history: defaults.history_bytes,
        };
        for arg in &args[1..] {
            let (k, v) = arg
                .split_once('=')
                .unwrap_or_else(|| panic!("expected name=value, got {arg}"));
            if k == "mode" {
                c.modes = match v {
                    "memory" => vec![Mode::Memory],
                    "disk" => vec![Mode::Disk],
                    "both" => vec![Mode::Memory, Mode::Disk],
                    _ => panic!("mode is memory, disk or both"),
                };
                continue;
            }
            let n: usize = v.parse().unwrap_or_else(|_| panic!("bad number {arg}"));
            match k {
                "dbs" => c.dbs = n,
                "handles" => c.handles = n,
                "rows" => c.rows = n.max(1),
                "grow_rows" => c.grow_rows = n,
                "value" => c.value = n.max(8),
                "hot" => c.hot = n.max(1),
                "txs" => c.txs = n,
                "batch" => c.batch = n.max(1),
                "rounds" => c.rounds = n,
                "idle_ms" => c.idle_ms = n as u64,
                "cache" => c.cache = n,
                "dirty" => c.dirty = n,
                "history" => c.history = n,
                _ => panic!("unknown setting {k}; settings: {}", Config::USAGE),
            }
        }
        c
    }

    /// Commits are process-durable; scenarios call `sync` where it matters.
    fn options(&self) -> Options {
        let mut o = Options::default();
        o.cache_bytes = self.cache;
        o.dirty_bytes = self.dirty;
        o.history_bytes = self.history;
        o.durability = Some(Durability::Process);
        o
    }

    fn open(&self, mode: Mode, path: &Path) -> Database {
        match mode {
            Mode::Memory => {
                let mut o = self.options();
                o.durability = None;
                o.memory()
            }
            Mode::Disk => self.options().create(path),
        }
        .unwrap()
    }
}

/// Values of `Name: number ...` lines in a `/proc` file.
fn fields(path: &Path) -> impl Iterator<Item = (String, u64)> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let parsed: Vec<_> = text
        .lines()
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            Some((k.to_owned(), v.split_whitespace().next()?.parse().ok()?))
        })
        .collect();
    parsed.into_iter()
}

#[derive(Default, Clone, Copy)]
struct Proc {
    rss: u64,
    anon: u64,
    hwm: u64,
    threads: u64,
    fds: u64,
    run_ns: u64,
    ctxsw: u64,
    read: u64,
    written: u64,
    dirtied: u64,
}

impl Proc {
    fn now() -> Self {
        let mut p = Proc {
            fds: std::fs::read_dir("/proc/self/fd").map_or(0, |d| d.count() as u64),
            ..Proc::default()
        };
        for (k, v) in fields(Path::new("/proc/self/smaps_rollup")) {
            match k.as_str() {
                "Rss" => p.rss = v,
                "Anonymous" => p.anon = v,
                _ => (),
            }
        }
        for (k, v) in fields(Path::new("/proc/self/status")) {
            match k.as_str() {
                "VmHWM" => p.hwm = v,
                "Threads" => p.threads = v,
                _ => (),
            }
        }
        for (k, v) in fields(Path::new("/proc/self/io")) {
            match k.as_str() {
                "read_bytes" => p.read = v,
                "wchar" => p.written = v,
                "write_bytes" => p.dirtied = v,
                _ => (),
            }
        }
        for task in std::fs::read_dir("/proc/self/task").into_iter().flatten() {
            let task = task.unwrap().path();
            let sched = std::fs::read_to_string(task.join("schedstat")).unwrap_or_default();
            p.run_ns += sched
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok())
                .unwrap_or(0);
            p.ctxsw += fields(&task.join("status"))
                .filter(|(k, _)| k.ends_with("ctxt_switches"))
                .map(|(_, v)| v)
                .sum::<u64>();
        }
        p
    }
}

/// Alder's estimates summed over open databases.
#[derive(Default)]
struct Totals {
    dbs: usize,
    views: usize,
    dirty: usize,
    cache: usize,
    history: usize,
    versions: usize,
    allocator: usize,
    live_pages: u64,
    data_prov: u64,
    log_prov: u64,
    log_used: u64,
}

impl Totals {
    fn of<'a>(dbs: impl IntoIterator<Item = &'a Database>) -> Self {
        let mut t = Totals::default();
        for db in dbs {
            let s = db.stats();
            assert!(!s.stopped, "database stopped");
            t.dbs += 1;
            t.views += s.active_views;
            t.dirty += s.dirty_bytes;
            t.cache += s.cache_bytes;
            t.history += s.history_bytes;
            t.versions += s.history_versions;
            t.allocator += s.allocator_bytes;
            t.live_pages += s.live_pages;
            t.data_prov += s.data_file_bytes;
            t.log_prov += s.log_file_bytes;
            t.log_used += s.log_used;
        }
        t
    }
}

/// Apparent and allocated bytes of every file below `path`.
fn disk_usage(path: &Path) -> (u64, u64) {
    let Ok(entries) = std::fs::read_dir(path) else {
        return (0, 0);
    };
    entries.fold((0, 0), |(len, alloc), entry| {
        let entry = entry.unwrap();
        let meta = entry.metadata().unwrap();
        let (l, a) = if meta.is_dir() {
            disk_usage(&entry.path())
        } else {
            (meta.len(), meta.blocks() * 512)
        };
        (len + l, alloc + a)
    })
}

struct Report<'a> {
    cfg: &'a Config,
    mode: Mode,
    dir: PathBuf,
    last: Proc,
    threads: u64,
}

impl<'a> Report<'a> {
    fn new(cfg: &'a Config, mode: Mode, dir: PathBuf) -> Self {
        let last = Proc::now();
        let mut r = Report {
            cfg,
            mode,
            dir,
            last,
            threads: last.threads,
        };
        r.emit("baseline", &Totals::default(), (0, 0), "");
        r.idle("idle_base", &Totals::default());
        r
    }

    fn emit(&mut self, phase: &str, t: &Totals, counts: (usize, usize), note: &str) {
        self.row(Proc::now(), phase, t, counts, note);
    }

    fn row(&mut self, p: Proc, phase: &str, t: &Totals, counts: (usize, usize), note: &str) {
        let (accepted, rejected) = counts;
        let l = self.last;
        let (len, alloc) = disk_usage(&self.dir);
        println!(
            "{},{},{phase},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{len},{alloc},\
{accepted},{rejected},{note}",
            self.cfg.case,
            self.mode.name(),
            p.rss,
            p.anon,
            p.hwm,
            p.threads,
            p.fds,
            (p.run_ns - l.run_ns) / 1000,
            p.ctxsw - l.ctxsw,
            p.read - l.read,
            p.written - l.written,
            p.dirtied - l.dirtied,
            t.dbs,
            t.views,
            t.dirty,
            t.cache,
            t.history,
            t.versions,
            t.allocator,
            t.live_pages,
            t.data_prov,
            t.log_prov,
            t.log_used,
        );
        self.last = Proc::now();
    }

    /// Sleep with everything open. Alder starts no threads, so an idle
    /// opening should cost no CPU beyond this thread's own wakeup. The
    /// deltas also include one `/proc` sample; compare with `idle_base`.
    fn idle(&mut self, phase: &str, t: &Totals) {
        self.last = Proc::now();
        std::thread::sleep(Duration::from_millis(self.cfg.idle_ms));
        let p = Proc::now();
        assert_eq!(p.threads, self.threads, "{phase}: Alder started a thread");
        self.row(p, phase, t, (0, 0), "sleep");
    }
}

fn key(i: u32) -> [u8; 9] {
    let mut k = [b'k'; 9];
    k[1..].copy_from_slice(&format!("{i:08}").into_bytes());
    k
}

/// A value that identifies its key and the transaction that wrote it.
fn value(i: u32, version: u32, size: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(size);
    v.extend_from_slice(&i.to_be_bytes());
    v.extend_from_slice(&version.to_be_bytes());
    v.resize(size, (i ^ version) as u8);
    v
}

/// Check that `read` sees exactly `model` (version per key), by cursor and by get.
fn verify(read: &ReadTransaction, kv: &Store, model: &[u32], size: usize) {
    let mut n = 0;
    for row in read.cursor(kv, Scan::all()).unwrap() {
        let (k, v) = row.unwrap();
        assert_eq!(k, key(n as u32), "unexpected key");
        assert_eq!(v, value(n as u32, model[n], size), "key {n} wrong version");
        n += 1;
    }
    assert_eq!(n, model.len(), "row count");
    for i in [0, model.len() / 2, model.len() - 1] {
        let got = read.get(kv, key(i as u32)).unwrap();
        assert_eq!(got, Some(value(i as u32, model[i], size)), "get {i}");
    }
}

fn seed(db: &Database, kv: &Store, rows: usize, size: usize) {
    for chunk in (0..rows as u32).collect::<Vec<_>>().chunks(4096) {
        let mut tx = db.write().unwrap();
        for &i in chunk {
            tx.put(kv, key(i), value(i, 0, size)).unwrap();
        }
        if let Err(e) = tx.commit() {
            panic!("seeding failed: {e}; a memory database is bounded by dirty=");
        }
    }
}

fn workdir() -> tempfile::TempDir {
    let parent = Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/footprint");
    std::fs::create_dir_all(&parent).unwrap();
    tempfile::tempdir_in(parent).unwrap()
}

fn open_file_limit() -> Option<usize> {
    let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
    let line = limits.lines().find(|l| l.starts_with("Max open files"))?;
    line.split_whitespace().nth(3)?.parse().ok()
}

/// Many small databases, then extra handles and snapshots on each.
fn many(cfg: &Config, mode: Mode, dir: &Path) {
    if mode == Mode::Disk
        && let Some(limit) = open_file_limit()
    {
        assert!(
            cfg.dbs * 3 + 64 < limit,
            "dbs={} needs more than the open file limit {limit}; raise ulimit -n",
            cfg.dbs
        );
    }
    let mut r = Report::new(cfg, mode, dir.to_owned());
    let fds = r.last.fds;
    let path = |i: usize| dir.join(format!("db{i}"));
    let dbs: Vec<_> = (0..cfg.dbs).map(|i| cfg.open(mode, &path(i))).collect();
    r.emit("open_empty", &Totals::of(&dbs), (0, 0), "");
    r.idle("idle_empty", &Totals::of(&dbs));
    for db in &dbs {
        let kv = db.create_store("kv").unwrap();
        seed(db, &kv, 8, cfg.value);
        if mode == Mode::Disk {
            db.sync().unwrap();
        }
    }
    r.emit("tiny_rows", &Totals::of(&dbs), (0, 0), "8 rows each");
    let held: Vec<_> = dbs
        .iter()
        .flat_map(|db| (0..cfg.handles).map(move |_| db.clone()))
        .map(|db| {
            let read = db.read().unwrap();
            let kv = read.store("kv").unwrap();
            (db, read, kv)
        })
        .collect();
    let note = format!("{} handles+snapshots each", cfg.handles);
    r.emit("handles", &Totals::of(&dbs), (0, 0), &note);
    r.idle("idle_handles", &Totals::of(&dbs));
    for (_, read, kv) in &held {
        verify(read, kv, &[0; 8], cfg.value);
    }
    drop(held);
    r.emit("handles_dropped", &Totals::of(&dbs), (0, 0), "");
    for db in &dbs {
        db.trim(0).unwrap();
    }
    r.emit("trimmed", &Totals::of(&dbs), (0, 0), "trim(0)");
    drop(dbs);
    r.emit("dropped", &Totals::default(), (0, 0), "");
    assert_eq!(Proc::now().fds, fds, "file descriptors leaked after drop");
    r.idle("idle_dropped", &Totals::default());
    if mode == Mode::Disk {
        let dbs: Vec<_> = (0..cfg.dbs)
            .map(|i| cfg.options().open(path(i)).unwrap())
            .collect();
        for db in &dbs {
            verify(
                &db.read().unwrap(),
                &db.store("kv").unwrap(),
                &[0; 8],
                cfg.value,
            );
        }
        r.emit("reopened", &Totals::of(&dbs), (0, 0), "verified");
    }
}

/// One database growing, then cache release and reopen.
fn growth(cfg: &Config, mode: Mode, dir: &Path) {
    let mut r = Report::new(cfg, mode, dir.to_owned());
    let path = dir.join("db");
    let db = cfg.open(mode, &path);
    let kv = db.create_store("kv").unwrap();
    seed(&db, &kv, cfg.grow_rows, cfg.value);
    let model = vec![0; cfg.grow_rows];
    let t = || Totals::of([&db]);
    r.emit("grown", &t(), (0, 0), &format!("{} rows", cfg.grow_rows));
    if mode == Mode::Disk {
        db.sync().unwrap();
        db.checkpoint().unwrap();
        r.emit("checkpointed", &t(), (0, 0), "");
    }
    verify(&db.read().unwrap(), &kv, &model, cfg.value);
    r.emit("scanned", &t(), (0, 0), "full scan");
    db.trim(0).unwrap();
    r.emit("trimmed", &t(), (0, 0), "trim(0)");
    r.idle("idle_trimmed", &t());
    db.resize_cache(cfg.cache);
    verify(&db.read().unwrap(), &kv, &model, cfg.value);
    r.emit("rescanned", &t(), (0, 0), "cache restored");
    drop(db);
    r.emit("dropped", &Totals::default(), (0, 0), "");
    if mode == Mode::Disk {
        let db = cfg.options().open(&path).unwrap();
        r.emit("reopened", &Totals::of([&db]), (0, 0), "");
        verify(
            &db.read().unwrap(),
            &db.store("kv").unwrap(),
            &model,
            cfg.value,
        );
        r.emit("reopen_scanned", &Totals::of([&db]), (0, 0), "full scan");
    }
}

/// Writer state for the pressure scenario.
struct Load<'a> {
    cfg: &'a Config,
    db: &'a Database,
    kv: Store,
    journal: Store,
    model: Vec<u32>,
    /// Versions of accepted transactions, in commit order.
    accepted: Vec<u32>,
    rejected: Vec<(Vec<u32>, u32)>,
    next: u32,
    rng: u64,
}

impl Load<'_> {
    /// One transaction: overwrite `keys` and append its version to the
    /// journal. Under a held snapshot it may only fail with pressure.
    fn write(&mut self, keys: Vec<u32>, version: u32) -> bool {
        let result = (|| {
            let mut tx = self.db.write()?;
            for &k in &keys {
                tx.put(&self.kv, key(k), value(k, version, self.cfg.value))?;
            }
            tx.append(&self.journal, version.to_be_bytes())?;
            tx.commit()
        })();
        match result {
            Ok(_) => {
                for &k in &keys {
                    self.model[k as usize] = version;
                }
                self.accepted.push(version);
                true
            }
            Err(Error::Pressure(_)) => {
                self.rejected.push((keys, version));
                false
            }
            Err(e) => panic!("unexpected write error: {e}"),
        }
    }

    /// Returns (accepted, rejected) transactions for this phase.
    fn phase(&mut self, scattered: bool) -> (usize, usize) {
        let mut counts = (0, 0);
        for t in 0..self.cfg.txs {
            let keys = (0..self.cfg.batch)
                .map(|j| {
                    if scattered {
                        self.rng = self
                            .rng
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        ((self.rng >> 33) % self.model.len() as u64) as u32
                    } else {
                        ((t * self.cfg.batch + j) % self.cfg.hot.min(self.model.len())) as u32
                    }
                })
                .collect();
            self.next += 1;
            if self.write(keys, self.next) {
                counts.0 += 1;
            } else {
                counts.1 += 1;
            }
        }
        counts
    }

    fn journal_after(&self, read: &ReadTransaction, after: Option<Vec<u8>>) -> Vec<u32> {
        let scan = match after {
            Some(k) => Scan::range((Excluded(k), Unbounded)),
            None => Scan::all(),
        };
        read.cursor(&self.journal, scan)
            .unwrap()
            .map(|row| u32::from_be_bytes(row.unwrap().1.try_into().unwrap()))
            .collect()
    }
}

/// Hold a snapshot through hot and scattered overwrites and host controls,
/// then release it, retry rejected writes and refollow the journal.
fn pressure(cfg: &Config, mode: Mode, dir: &Path) {
    let mut r = Report::new(cfg, mode, dir.to_owned());
    let path = dir.join("db");
    let db = cfg.open(mode, &path);
    let kv = db.create_store("kv").unwrap();
    let journal = db.create_journal("journal").unwrap();
    seed(&db, &kv, cfg.rows, cfg.value);
    let mut load = Load {
        cfg,
        db: &db,
        kv,
        journal,
        model: vec![0; cfg.rows],
        accepted: Vec::new(),
        rejected: Vec::new(),
        next: 0,
        rng: 0x5eed,
    };
    let t = || Totals::of([&db]);
    r.emit("seeded", &t(), (0, 0), &format!("{} rows", cfg.rows));
    let persistent = mode == Mode::Disk;
    let mut followed_key: Option<Vec<u8>> = None;
    let mut followed = 0;
    for round in 0..cfg.rounds {
        db.resize_cache(cfg.cache);
        let ph = |name: &str| format!("r{round}_{name}");
        // Baseline write cost. Without a snapshot nothing may be rejected.
        let counts = load.phase(true);
        assert_eq!(counts.1, 0, "write rejected without a snapshot");
        r.emit(&ph("scattered_free"), &t(), counts, "no snapshot");
        let start = persistent.then(|| {
            db.sync().unwrap();
            db.read_durable().unwrap().durable_position().unwrap()
        });
        let before = load.accepted.len();
        let snapshot = db.read().unwrap();
        let held = load.model.clone();
        let check = |load: &Load| {
            verify(&snapshot, &load.kv, &held, cfg.value);
            let entries = load.journal_after(&snapshot, None);
            assert_eq!(entries, load.accepted[..before], "snapshot journal changed");
            assert!(
                db.stats().history_bytes <= cfg.history,
                "history over budget"
            );
        };
        let counts = load.phase(false);
        check(&load);
        r.emit(&ph("hot_held"), &t(), counts, "");
        let counts = load.phase(true);
        check(&load);
        r.emit(&ph("scattered_held"), &t(), counts, "");
        db.trim(0).unwrap();
        check(&load);
        r.emit(&ph("trim_held"), &t(), (0, 0), "trim(0)");
        db.resize_cache(0);
        let outcome = match db.checkpoint() {
            Ok(()) => "checkpoint ok",
            Err(Error::MemoryOnly) => "checkpoint memory-only",
            Err(Error::Busy) => "checkpoint busy",
            Err(e) => panic!("checkpoint: {e}"),
        };
        check(&load);
        r.emit(&ph("checkpoint_held"), &t(), (0, 0), outcome);
        drop(snapshot);
        let retry = std::mem::take(&mut load.rejected);
        let retried = retry.len();
        for (keys, version) in retry {
            assert!(load.write(keys, version), "write rejected after release");
        }
        r.emit(&ph("released_retried"), &t(), (retried, 0), "");
        db.trim(cfg.cache).unwrap();
        let outcome = if persistent {
            db.sync().unwrap();
            db.checkpoint().unwrap();
            "trim+sync+checkpoint"
        } else {
            "trim"
        };
        r.emit(&ph("released_trimmed"), &t(), (0, 0), outcome);
        verify(&db.read().unwrap(), &load.kv, &load.model, cfg.value);
        let read = db.read().unwrap();
        let fresh = load.journal_after(&read, followed_key.take());
        assert_eq!(fresh, load.accepted[followed..], "refollowed journal");
        followed = load.accepted.len();
        followed_key = read
            .cursor(&load.journal, Scan::all().reverse().limit(1))
            .unwrap()
            .next()
            .map(|row| row.unwrap().0);
        drop(read);
        if let Some(start) = start {
            let durable = db.read_durable().unwrap();
            let since: Vec<u32> = durable
                .since(&load.journal, start)
                .unwrap()
                .map(|row| u32::from_be_bytes(row.unwrap().1.try_into().unwrap()))
                .collect();
            assert_eq!(since, load.accepted[before..], "durable since() refollow");
        }
        r.idle(&ph("idle"), &t());
    }
    let (model, accepted) = (load.model, load.accepted);
    drop(db);
    r.emit("dropped", &Totals::default(), (0, 0), "");
    if persistent {
        let db = cfg.options().open(&path).unwrap();
        let read = db.read().unwrap();
        verify(&read, &read.store("kv").unwrap(), &model, cfg.value);
        let journal = read.store("journal").unwrap();
        let entries: Vec<u32> = read
            .cursor(&journal, Scan::all())
            .unwrap()
            .map(|row| u32::from_be_bytes(row.unwrap().1.try_into().unwrap()))
            .collect();
        assert_eq!(entries, accepted, "journal after reopen");
        drop(read);
        r.emit("reopened", &Totals::of([&db]), (0, 0), "verified");
    }
}

/// Run every case in a fresh process and concatenate their rows.
fn all(user: &[String]) -> ExitCode {
    let exe = std::env::current_exe().unwrap();
    let mut failed = false;
    let (modes, user): (Vec<_>, Vec<_>) = user.iter().partition(|a| a.starts_with("mode="));
    let modes = match modes.last().map(|m| m.as_str()) {
        None | Some("mode=both") => vec!["mode=memory", "mode=disk"],
        Some(m) => vec![m],
    };
    println!("{HEADER}");
    let runs = CASES.iter().flat_map(|c| modes.iter().map(move |m| (c, m)));
    for ((scenario, case), mode) in runs {
        let output = Command::new(&exe)
            .arg(scenario)
            .arg(mode)
            .args(*case)
            .args(&user)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        print!(
            "{}",
            stdout
                .lines()
                .skip(1)
                .fold(String::new(), |s, l| s + l + "\n")
        );
        if !output.status.success() {
            eprintln!(
                "{scenario} {case:?} failed:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            failed = true;
        }
    }
    if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None => return all(&[]),
        Some("all") => return all(&args[1..]),
        Some("-h" | "--help") => {
            eprintln!("usage: footprint [all|many|growth|pressure] [name=value ...]");
            eprintln!("settings: {}", Config::USAGE);
            return ExitCode::SUCCESS;
        }
        Some(_) => (),
    }
    let cfg = Config::parse(&args);
    let run = match cfg.scenario.as_str() {
        "many" => many,
        "growth" => growth,
        "pressure" => pressure,
        s => panic!("unknown scenario {s}"),
    };
    let work = workdir();
    println!("{HEADER}");
    for &mode in &cfg.modes {
        let dir = work.path().join(mode.name());
        std::fs::create_dir(&dir).unwrap();
        run(&cfg, mode, &dir);
    }
    ExitCode::SUCCESS
}
