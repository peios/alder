//! Replication catch-up while users are active (qualification §3), measured
//! only through Alder's public API on Linux.
//!
//! `catchup [name=value ...]` loads `rows` rows at version 0, then applies a
//! seeded, finite trace in which every row is updated `versions` times. Each
//! bulk patch of `batch` updates is one transaction. It writes the primary row,
//! moves the reverse-index entry from the old name to the new one, sets a
//! `head` row and adds one journal entry. `sorted` visits rows in primary-key
//! order. `shuffled` visits the same updates in a globally shuffled order. Both
//! reach the same final state (`state_hash`). Reverse keys are hashed names, so
//! index edits are scattered in both orders; only primary edits are clustered
//! in `sorted`. The trace sets no retention, trim or grouping policy. Commit
//! durability is a parameter.
//!
//! While catch-up runs, `readers` threads issue an open-loop foreground load
//! at `fg_rate` operations per second. Latency is measured from each
//! operation's scheduled arrival, so queueing delay counts. Service time
//! starts immediately before opening the view. Arrivals before
//! the end of the drain are still served. Every operation opens one view and
//! runs one of three reads. A point lookup follows primary to index. A short
//! bounded forward primary scan is followed into the index. A short bounded
//! reverse index scan is followed into the primary. Every row is checked
//! against the trace position named by both `head` and the journal tail, so a
//! mixed revision fails the run. The `idle` run applies the same foreground
//! load to the loaded database without catch-up, as a control.
//!
//! `catchup_rate` paces catch-up in rows per second. Zero means unpaced.
//! `cache`, `dirty`, `data` and `log` are MiB. Zero for data keeps the
//! default file limit. `share=true` lends unused dirty space to reads.
//! `stall_ms` holds the original view from the start of catch-up. The view is
//! released after `stall_ms`, at the first Pressure refusal, or after the
//! drain, whichever comes first. Each refusal is retried at most `retries`
//! times. Useful rows per second covers the time up to a durable `sync` and an
//! explicit `checkpoint`. After the drain, the database is reopened and
//! verified. All rows and index entries must match the trace exactly. A
//! journal read from the pre-catch-up durable `Position` must return exactly
//! the planned entries in order. A read from the final position must return
//! none. Peaks come from `Database::stats` samples after each commit.
//! Submission time includes retries. A checkpoint sample is the entire
//! patch whose submission advanced the checkpoint, excluding the drain.
//! `peak_file_bytes` is provisioned size. `alloc_bytes` is allocated size after
//! the drain. Output is CSV with one header row. A failed check exits non-zero.
//! Databases live in temporary directories under `alder/target` and are
//! removed afterwards.
//!
//! Examples, from `bench/`:
//!   cargo run --release --offline --locked --bin catchup
//!   cargo run --release --offline --locked --bin catchup -- runs=sorted+shuffled \
//!     catchup_rate=40000 stall_ms=2000 durability=durable
//!   cargo run --release --offline --locked --bin catchup -- runs=shuffled rows=10000 \
//!     stall_ms=60000 history_bytes=65536

#![forbid(unsafe_code)]

use alder::{Database, Durability, Error, Options, Position, ReadTransaction, Scan, Stamp, Store};
use std::collections::{HashMap, HashSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

type R<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
macro_rules! bail {
    ($($t:tt)*) => { return Err(format!($($t)*).into()) };
}
const HEADER: &str = "run,order,rows,versions,batch,seed,readers,fg_rate,catchup_rate,stall_ms,\
durability,history_bytes,fg_ops,fg_p50_us,fg_p95_us,fg_p99_us,fg_max_us,useful_rows_per_s,\
submit_ms,sync_ms,checkpoint_ms,pressure,retries_used,implicit_checkpoints,stall_held_ms,\
stall_end,peak_history_bytes,peak_history_versions,peak_file_bytes,alloc_bytes,state_hash,verify,\
cache_mib,dirty_mib,share,data_mib,log_mib,value,fg_service_p99_us,fg_delay_p99_us,\
tx_p99_us,tx_max_us,tx_over_10ms,cp_tx_p50_us,cp_tx_p99_us,other_tx_p99_us,\
peak_dirty,peak_cache,peak_combined,peak_log_used";
const MIB: usize = 1 << 20;
const LOADED: u32 = u32::MAX;
const ORDERS: [&str; 3] = ["idle", "sorted", "shuffled"];

#[derive(Clone, Debug)]
struct Config {
    cache: usize,
    dirty: usize,
    share: bool,
    data: u64,
    log: u64,
    rows: u64,
    versions: u32,
    batch: usize,
    seed: u64,
    readers: usize,
    fg_rate: f64,
    catchup_rate: f64,
    stall_ms: u64,
    idle_ms: u64,
    scan: usize,
    value: usize,
    retries: u32,
    /// Zero keeps Alder's default snapshot history budget.
    history_bytes: usize,
    durability: Durability,
    runs: Vec<String>,
}

impl Config {
    fn parse(args: &[String]) -> R<Self> {
        let mut m = HashMap::new();
        for arg in args {
            let (k, v) = arg
                .split_once('=')
                .ok_or(format!("expected name=value: {arg}"))?;
            m.insert(k, v);
        }
        fn take<T: FromStr>(m: &mut HashMap<&str, &str>, k: &str, default: T) -> R<T> {
            let parse = |v: &str| v.parse().map_err(|_| format!("bad {k}: {v}").into());
            m.remove(k).map_or(Ok(default), parse)
        }
        let m = &mut m;
        let defaults = Options::default();
        let c = Self {
            cache: take(m, "cache", defaults.cache_bytes / MIB)?,
            dirty: take(m, "dirty", defaults.dirty_bytes / MIB)?,
            share: take(m, "share", false)?,
            data: take(m, "data", 0)?,
            log: take(m, "log", defaults.log_file_bytes / MIB as u64)?,
            rows: take(m, "rows", 20_000)?,
            versions: take(m, "versions", 2)?,
            batch: take(m, "batch", 256)?,
            seed: take(m, "seed", 1)?,
            readers: take(m, "readers", 2)?,
            fg_rate: take(m, "fg_rate", 2_000.0)?,
            catchup_rate: take(m, "catchup_rate", 0.0)?,
            stall_ms: take(m, "stall_ms", 0)?,
            idle_ms: take(m, "idle_ms", 1_000)?,
            scan: take(m, "scan", 8)?,
            value: take(m, "value", 64)?,
            retries: take(m, "retries", 100)?,
            history_bytes: take(m, "history_bytes", 0)?,
            durability: match take(m, "durability", "process".to_string())?.as_str() {
                "process" => Durability::Process,
                "durable" => Durability::Durable,
                v => bail!("durability must be process or durable: {v}"),
            },
            runs: take(m, "runs", ORDERS.join("+"))?
                .split('+')
                .map(String::from)
                .collect(),
        };
        if let Some(k) = m.keys().next() {
            bail!("unknown parameter {k}");
        }
        if c.dirty == 0
            || c.log == 0
            || c.cache
                .checked_add(c.dirty)
                .and_then(|n| n.checked_mul(MIB))
                .is_none()
            || c.data.max(c.log).checked_mul(MIB as u64).is_none()
        {
            bail!("invalid page or file budget in MiB");
        }
        if c.value > alder::MAX_VALUE_SIZE - 8 {
            bail!("value plus revision and patch exceeds the value limit");
        }
        if c.rows == 0 || c.rows >= 1 << 40 || c.versions == 0 || c.versions >= 1 << 23 {
            bail!("need 0 < rows < 2^40 and 0 < versions < 2^23");
        }
        let runs_ok = c.runs.iter().all(|r| ORDERS.contains(&&**r));
        if c.batch == 0
            || c.readers == 0
            || !c.fg_rate.is_finite()
            || c.fg_rate <= 0.0
            || !c.catchup_rate.is_finite()
            || c.catchup_rate < 0.0
            || !runs_ok
        {
            bail!(
                "need positive batch, readers and fg_rate, nonnegative catchup_rate and runs from idle+sorted+shuffled"
            );
        }
        Ok(c)
    }
}

/// SplitMix64: a bijective mixer and a small deterministic generator.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}
struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(1);
        mix(self.0) % n
    }
}
fn fnv(h: u64, bytes: &[u8]) -> u64 {
    let step = |h: u64, b: &u8| (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3);
    bytes.iter().fold(h, step)
}
fn be32(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(b[at..at + 4].try_into().unwrap())
}
fn be64(b: &[u8], at: usize) -> u64 {
    u64::from_be_bytes(b[at..at + 8].try_into().unwrap())
}

/// The trace: patches of (row, version) and, per row, every (patch, version).
struct Plan {
    seed: u64,
    value: usize,
    versions: u32,
    patches: Vec<Vec<(u64, u32)>>,
    touches: Vec<Vec<(u32, u32)>>,
}

impl Plan {
    fn new(c: &Config, order: &str) -> Self {
        let mut visits: Vec<u64> = (0..c.versions).flat_map(|_| 0..c.rows).collect();
        if order == "idle" {
            visits.clear();
        } else if order == "shuffled" {
            let mut rng = Rng(c.seed ^ 0x5eed);
            for i in (1..visits.len()).rev() {
                visits.swap(i, rng.below(i as u64 + 1) as usize);
            }
        }
        let mut touches = vec![Vec::new(); c.rows as usize];
        let mut patches = Vec::new();
        for (p, chunk) in visits.chunks(c.batch).enumerate() {
            let patch = chunk.iter().map(|&row| {
                let t: &mut Vec<_> = &mut touches[row as usize];
                let version = t.len() as u32 + 1;
                t.push((p as u32, version));
                (row, version)
            });
            patches.push(patch.collect());
        }
        let (seed, value, versions) = (c.seed, c.value, c.versions);
        Self {
            seed,
            value,
            versions,
            patches,
            touches,
        }
    }
    fn rows(&self) -> u64 {
        self.touches.len() as u64
    }
    fn name(&self, row: u64, version: u32) -> [u8; 8] {
        mix((row | u64::from(version) << 40) ^ self.seed.rotate_left(17)).to_be_bytes()
    }
    fn primary(&self, row: u64, version: u32, patch: u32) -> Vec<u8> {
        let mut v = [version.to_be_bytes(), patch.to_be_bytes()].concat();
        let fill = mix(row ^ u64::from(version) << 40 ^ self.seed).to_be_bytes();
        v.extend(fill.iter().cycle().take(self.value));
        v
    }
    fn reverse(row: u64, version: u32, patch: u32) -> Vec<u8> {
        let (r, v, p) = (
            row.to_be_bytes(),
            version.to_be_bytes(),
            patch.to_be_bytes(),
        );
        [&r[..], &v, &p].concat()
    }
    fn journal(&self, p: usize) -> Vec<u8> {
        let patch = &self.patches[p];
        let step = |h, &(r, v): &(u64, u32)| fnv(fnv(h, &r.to_be_bytes()), &v.to_be_bytes());
        let h = patch.iter().fold(0xcbf2_9ce4_8422_2325, step);
        let (p, n) = ((p as u32).to_be_bytes(), (patch.len() as u32).to_be_bytes());
        [&p[..], &n, &h.to_be_bytes()].concat()
    }
    /// Version and stamping patch of a row once `applied` patches are visible.
    fn expect(&self, row: u64, applied: u64) -> (u32, u32) {
        let t = &self.touches[row as usize];
        match t.partition_point(|&(p, _)| u64::from(p) < applied) {
            0 => (0, LOADED),
            i => (t[i - 1].1, t[i - 1].0),
        }
    }
}

struct Stores {
    primary: Store,
    reverse: Store,
    meta: Store,
    journal: Store,
}
impl Stores {
    fn open(rt: &ReadTransaction) -> R<Self> {
        Ok(Self {
            primary: rt.store("primary")?,
            reverse: rt.store("reverse")?,
            meta: rt.store("meta")?,
            journal: rt.store("journal")?,
        })
    }
}

/// Check a primary value (if not yet read), its index entry and the absence
/// of neighbouring versions against the trace position `applied`.
fn check_row(rt: &ReadTransaction, s: &Stores, plan: &Plan, applied: u64, row: u64) -> R<()> {
    let (v, p) = plan.expect(row, applied);
    let primary = rt.get(&s.primary, row.to_be_bytes())?.unwrap_or_default();
    if primary.len() < 8 || (be32(&primary, 0), be32(&primary, 4)) != (v, p) {
        bail!("row {row}: primary is not version {v} at patch {applied}");
    }
    let get = |v| rt.get(&s.reverse, plan.name(row, v));
    if get(v)? != Some(Plan::reverse(row, v, p)) {
        bail!("row {row}: reverse entry for version {v} missing or mixed");
    }
    if (v > 0 && get(v - 1)?.is_some()) || (v < plan.versions && get(v + 1)?.is_some()) {
        bail!("row {row}: a neighbouring version is still indexed beside {v}");
    }
    Ok(())
}

/// One foreground operation in one view.
fn operate(rt: &ReadTransaction, s: &Stores, plan: &Plan, rng: &mut Rng, scan: usize) -> R<()> {
    let applied = rt.get(&s.meta, b"head")?.map_or(0, |h| be64(&h, 0));
    let tail = rt.scan(&s.journal, Scan::all().reverse().limit(1))?;
    if tail.first().map_or(0, |(_, v)| u64::from(be32(v, 0)) + 1) != applied {
        bail!("journal tail disagrees with head {applied}");
    }
    let row = rng.below(plan.rows());
    let rows: Vec<u64> = match rng.below(3) {
        0 => vec![row],
        1 => {
            let keys = rt.keys(&s.primary, Scan::range(row.to_be_bytes()..).limit(scan))?;
            keys.iter().map(|k| be64(k, 0)).collect()
        }
        _ => {
            let range = Scan::range(..=plan.name(row, 0)).reverse().limit(scan);
            let mut rows = Vec::new();
            for (key, value) in rt.scan(&s.reverse, range)? {
                let r = be64(&value, 0);
                let (v, p) = plan.expect(r, applied);
                if key != plan.name(r, v) || value != Plan::reverse(r, v, p) {
                    bail!("row {r}: scanned reverse entry mixed at {applied}");
                }
                rows.push(r);
            }
            rows
        }
    };
    rows.into_iter()
        .try_for_each(|r| check_row(rt, s, plan, applied, r))
}

struct ReadTime {
    due: u64,
    latency: u64,
    service: u64,
}

/// Open-loop reader. Serves every arrival scheduled before `end` (ns from start).
fn reader(
    db: &Database,
    plan: &Plan,
    c: &Config,
    id: u64,
    start: Instant,
    end: &AtomicU64,
) -> R<Vec<ReadTime>> {
    let s = Stores::open(&db.read()?)?;
    let mut rng = Rng(mix(c.seed ^ id));
    let mut latencies = Vec::new();
    for k in 0u64.. {
        let at = (k * c.readers as u64 + id) as f64 / c.fg_rate;
        let due = start + Duration::from_secs_f64(at);
        loop {
            if due.duration_since(start).as_nanos() as u64 >= end.load(Relaxed) {
                return Ok(latencies);
            }
            match due.checked_duration_since(Instant::now()) {
                Some(wait) => sleep(wait.min(Duration::from_millis(5))),
                None => break,
            }
        }
        let begin = Instant::now();
        operate(&db.read()?, &s, plan, &mut rng, c.scan)?;
        let finish = Instant::now();
        latencies.push(ReadTime {
            due: (due - start).as_nanos() as u64,
            latency: (finish - due).as_nanos() as u64,
            service: (finish - begin).as_nanos() as u64,
        });
    }
    unreachable!()
}

#[derive(Default)]
struct Peaks {
    cache: usize,
    dirty: usize,
    combined: usize,
    log: u64,
    history_bytes: usize,
    history_versions: usize,
    file_bytes: u64,
    checkpoints: u64,
    last_checkpoint: Option<u64>,
}
impl Peaks {
    fn sample(&mut self, db: &Database) -> bool {
        let st = db.stats();
        let dirty = st.dirty_bytes + st.retirement_bytes;
        assert!(dirty <= st.budget.dirty_bytes);
        assert!(st.cache_bytes <= st.cache_limit);
        assert!(dirty + st.cache_limit <= st.budget.dirty_bytes + st.budget.cache_bytes);
        self.dirty = self.dirty.max(dirty);
        self.cache = self.cache.max(st.cache_bytes);
        self.combined = self.combined.max(dirty + st.cache_bytes);
        self.log = self.log.max(st.log_used);
        self.history_bytes = self.history_bytes.max(st.history_bytes);
        self.history_versions = self.history_versions.max(st.history_versions);
        self.file_bytes = self.file_bytes.max(st.data_file_bytes + st.log_file_bytes);
        let moved = self
            .last_checkpoint
            .is_some_and(|c| Some(c) != st.checkpoint_sequence);
        self.checkpoints += u64::from(moved);
        self.last_checkpoint = st.checkpoint_sequence;
        moved
    }
}

fn allocated(dir: &Path) -> std::io::Result<u64> {
    let mut bytes = 0;
    for entry in std::fs::read_dir(dir)? {
        bytes += entry?.metadata()?.blocks() * 512;
    }
    Ok(bytes)
}

fn options(c: &Config) -> Options {
    let mut o = Options::default();
    o.cache_bytes = c.cache * MIB;
    o.dirty_bytes = c.dirty * MIB;
    o.share_page_budget = c.share;
    o.log_file_bytes = c.log * MIB as u64;
    if c.data > 0 {
        o.data_file_bytes = c.data * MIB as u64;
    }
    o.durability = Some(c.durability);
    if c.history_bytes > 0 {
        o.history_bytes = c.history_bytes;
    }
    o
}

fn load(db: &Database, plan: &Plan) -> R<Position> {
    let mut tx = db.write()?;
    for name in ["primary", "reverse", "meta"] {
        tx.create_store(name)?;
    }
    tx.create_journal("journal")?;
    tx.commit_with(Durability::Durable)?;
    let s = Stores::open(&db.read()?)?;
    // Leave room for scattered reverse keys even with a small dirty budget.
    let step = (db.memory_budget().dirty_bytes / (plan.value + 16384)).clamp(1, 4096);
    for start in (0..plan.rows()).step_by(step) {
        let mut tx = db.write()?;
        for row in start..(start + step as u64).min(plan.rows()) {
            tx.put(&s.primary, row.to_be_bytes(), plan.primary(row, 0, LOADED))?;
            tx.put(&s.reverse, plan.name(row, 0), Plan::reverse(row, 0, LOADED))?;
        }
        tx.commit_with(Durability::Durable)?;
    }
    db.checkpoint()?;
    let position = db.read_durable()?.durable_position();
    Ok(position.ok_or("load has no durable position")?)
}

/// Stage and commit patch `p`. Rebuilt on every retry since commit consumes it.
fn submit(db: &Database, s: &Stores, plan: &Plan, p: usize, d: Durability) -> alder::Result<()> {
    let mut tx = db.write()?;
    let (mut primary, mut reverse) = (Vec::new(), Vec::new());
    for &(row, v) in &plan.patches[p] {
        let stamp = p as u32;
        primary.push((
            row.to_be_bytes().to_vec(),
            Some(plan.primary(row, v, stamp)),
        ));
        reverse.push((plan.name(row, v - 1).to_vec(), None));
        reverse.push((
            plan.name(row, v).to_vec(),
            Some(Plan::reverse(row, v, stamp)),
        ));
    }
    tx.apply(&s.primary, primary)?;
    tx.apply(&s.reverse, reverse)?;
    tx.put(&s.meta, b"head", (p as u64 + 1).to_be_bytes())?;
    tx.append(&s.journal, plan.journal(p))?;
    tx.commit_with(d).map(drop)
}

/// After reopening: exact final contents and journal resume positions.
fn verify(db: &Database, plan: &Plan, p0: Position, end: Position) -> R<u64> {
    db.verify()?;
    let rt = db.read()?;
    let s = Stores::open(&rt)?;
    let applied = plan.patches.len() as u64;
    if rt.durable_position() != Some(end) {
        bail!("reopened at {:?}, expected {end:?}", rt.durable_position());
    }
    let (mut last, mut count) = (None, 0);
    for (i, entry) in rt
        .since(&s.journal, Position::decode(&p0.encode())?)?
        .enumerate()
    {
        let (key, value) = entry?;
        let stamp = Stamp::decode(&key)?;
        if i >= plan.patches.len() || value != plan.journal(i) || last >= Some(stamp) {
            bail!("journal entry {i} at {stamp:?} is not the planned next patch");
        }
        (last, count) = (Some(stamp), i as u64 + 1);
    }
    if count != applied || rt.since(&s.journal, end)?.count() != 0 {
        bail!("journal resume returned {count} of {applied} entries or ran past the end");
    }
    if rt.get(&s.meta, b"head")?.map_or(0, |h| be64(&h, 0)) != applied {
        bail!("final head does not name the last patch");
    }
    let (mut hash, mut row) = (0xcbf2_9ce4_8422_2325, 0);
    for entry in rt.cursor(&s.primary, Scan::all())? {
        let (key, value) = entry?;
        let (v, p) = plan.expect(row, applied);
        if key != row.to_be_bytes() || value != plan.primary(row, v, p) {
            bail!("final primary row {row} differs from the trace");
        }
        hash = fnv(fnv(fnv(hash, &key), &value[..4]), &value[8..]);
        row += 1;
    }
    let mut seen = HashSet::new();
    for entry in rt.cursor(&s.reverse, Scan::all())? {
        let (key, value) = entry?;
        let r = be64(&value, 0);
        let (v, p) = plan.expect(r.min(plan.rows() - 1), applied);
        if r >= plan.rows() || key != plan.name(r, v) || value != Plan::reverse(r, v, p) {
            bail!("final reverse entry for row {r} differs from the trace");
        }
        seen.insert(r);
        hash = fnv(fnv(hash, &key), &value[..12]);
    }
    if row != plan.rows() || seen.len() as u64 != row {
        bail!("final counts: {row} primary, {} reverse", seen.len());
    }
    Ok(hash)
}

fn percentile(sorted: &[u64], q: f64) -> f64 {
    let i = ((sorted.len() as f64 * q).ceil() as usize).clamp(1, sorted.len().max(1)) - 1;
    sorted.get(i).map_or(0.0, |ns| *ns as f64 / 1e3)
}

fn p99(samples: impl Iterator<Item = u64>) -> f64 {
    let mut times: Vec<_> = samples.collect();
    times.sort_unstable();
    percentile(&times, 0.99)
}

fn run(c: &Config, order: &str) -> R<String> {
    let plan = Plan::new(c, order);
    let scratch = PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../target"));
    std::fs::create_dir_all(&scratch)?;
    let dir = tempfile::Builder::new()
        .prefix("catchup-")
        .tempdir_in(&scratch)?;
    let path = dir.path().join("db");
    let db = options(c).create(&path)?;
    let p0 = load(&db, &plan)?;
    let s = Stores::open(&db.read()?)?;
    let limit = db.read()?.batch_limits().edits;
    if c.batch > limit.saturating_sub(2) / 3 {
        bail!("batch {} exceeds the limit of {limit} edits", c.batch);
    }
    let mut patches = Vec::with_capacity(plan.patches.len());
    let (mut peaks, end, start) = (Peaks::default(), AtomicU64::new(u64::MAX), Instant::now());
    peaks.sample(&db);
    let (mut pressure, mut retries_used, mut stall_held, mut stall_end) = (0, 0, 0.0, "none");
    let (mut timings, mut implicit) = ((0.0, 0.0, 0.0), 0);
    let latencies = scope(|sc| -> R<Vec<ReadTime>> {
        let (dbr, planr, endr) = (&db, &plan, &end);
        let threads: Vec<_> = (0..c.readers as u64)
            .map(|id| sc.spawn(move || reader(dbr, planr, c, id, start, endr)))
            .collect();
        let outcome = (|| -> R<()> {
            let mut stall = (c.stall_ms > 0).then(|| db.read()).transpose()?;
            let mut release = |stall: &mut Option<ReadTransaction>, why: &'static str| -> R<()> {
                if let Some(view) = stall.take() {
                    check_row(&view, &s, &plan, 0, 0).map_err(|e| format!("held view: {e}"))?;
                    (stall_held, stall_end) = (start.elapsed().as_secs_f64() * 1e3, why);
                }
                Ok(())
            };
            let mut done_rows = 0;
            for p in 0..plan.patches.len() {
                if c.catchup_rate > 0.0 {
                    let due = start + Duration::from_secs_f64(done_rows as f64 / c.catchup_rate);
                    sleep(due.saturating_duration_since(Instant::now()));
                }
                if start.elapsed() >= Duration::from_millis(c.stall_ms) {
                    release(&mut stall, "timeout")?;
                }
                let mut tries = 0;
                let begin = Instant::now();
                while let Err(e) = submit(&db, &s, &plan, p, c.durability) {
                    if !matches!(e, Error::Pressure(_) | Error::Conflict) || tries >= c.retries {
                        bail!("patch {p} after {tries} retries: {e}");
                    }
                    pressure += u64::from(matches!(e, Error::Pressure(_)));
                    release(&mut stall, "pressure")?;
                    tries += 1;
                    sleep(Duration::from_millis(u64::from(tries.min(10))));
                }
                let elapsed = begin.elapsed().as_nanos() as u64;
                retries_used += tries;
                done_rows += plan.patches[p].len();
                patches.push((elapsed, peaks.sample(&db)));
            }
            if plan.patches.is_empty() {
                sleep(Duration::from_millis(c.idle_ms));
            }
            let submitted = start.elapsed();
            implicit = peaks.checkpoints;
            let synced = db.sync()?;
            let sync_done = start.elapsed();
            let mut checkpoint = db.checkpoint();
            if matches!(checkpoint, Err(Error::Pressure(_))) && stall.is_some() {
                pressure += 1;
                release(&mut stall, "pressure")?;
                checkpoint = db.checkpoint();
            }
            checkpoint?;
            let drained = start.elapsed();
            end.store(drained.as_nanos() as u64, Relaxed);
            release(&mut stall, "drain")?;
            peaks.sample(&db);
            let secs = |a: Duration, b: Duration| (a - b).as_secs_f64();
            timings = (
                submitted.as_secs_f64(),
                secs(sync_done, submitted),
                secs(drained, sync_done),
            );
            if synced.sequence() != db.stats().sequence {
                bail!("sync did not cover the last publication");
            }
            Ok(())
        })();
        end.fetch_min(start.elapsed().as_nanos() as u64, Relaxed);
        let mut all = Vec::new();
        for t in threads {
            all.extend(t.join().map_err(|_| "reader panicked")??);
        }
        // A reader can race the store of the end time. Keep requests due
        // before the drain, including any that finished later.
        let cutoff = end.load(Relaxed);
        all.retain(|sample| sample.due < cutoff);
        outcome.map(|_| all)
    })?;
    let alloc = allocated(&path)?;
    let final_position = db
        .read_durable()?
        .durable_position()
        .ok_or("no end position")?;
    drop((s, db));
    let hash = verify(&options(c).open(&path)?, &plan, p0, final_position)?;
    dir.close()?;

    let service = p99(latencies.iter().map(|r| r.service));
    let delay = p99(latencies.iter().map(|r| r.latency - r.service));
    let mut lat: Vec<_> = latencies.into_iter().map(|r| r.latency).collect();
    lat.sort_unstable();
    let mut all: Vec<_> = patches.iter().map(|&(ns, _)| ns).collect();
    all.sort_unstable();
    let other = p99(patches
        .iter()
        .filter_map(|&(ns, moved)| (!moved).then_some(ns)));
    let mut checkpointed: Vec<_> = patches
        .into_iter()
        .filter_map(|(ns, moved)| moved.then_some(ns))
        .collect();
    checkpointed.sort_unstable();
    assert_eq!(checkpointed.len() as u64, implicit);
    let (submit_s, sync_s, checkpoint_s) = timings;
    let updates = plan.patches.iter().map(Vec::len).sum::<usize>() as f64;
    let useful = updates / (submit_s + sync_s + checkpoint_s);
    let durability = format!("{:?}", c.durability).to_lowercase();
    let run = if order == "idle" {
        "control"
    } else {
        "catchup"
    };
    let fg = [0.5, 0.95, 0.99, 1.0].map(|q| format!("{:.1}", percentile(&lat, q)));
    let cols = [
        format!(
            "{run},{order},{},{},{},{},{}",
            c.rows, c.versions, c.batch, c.seed, c.readers
        ),
        format!(
            "{},{},{},{durability},{}",
            c.fg_rate, c.catchup_rate, c.stall_ms, c.history_bytes
        ),
        format!("{},{},{useful:.0}", lat.len(), fg.join(",")),
        format!(
            "{:.3},{:.3},{:.3}",
            submit_s * 1e3,
            sync_s * 1e3,
            checkpoint_s * 1e3
        ),
        format!("{pressure},{retries_used},{implicit},{stall_held:.3},{stall_end}"),
        format!(
            "{},{},{}",
            peaks.history_bytes, peaks.history_versions, peaks.file_bytes
        ),
        format!("{alloc},{hash:016x},ok"),
        format!(
            "{},{},{},{},{},{},{service:.1},{delay:.1}",
            c.cache, c.dirty, c.share, c.data, c.log, c.value
        ),
        format!(
            "{:.1},{:.1},{},{:.1},{:.1},{:.1}",
            percentile(&all, 0.99),
            percentile(&all, 1.0),
            all.iter().filter(|&&ns| ns > 10_000_000).count(),
            percentile(&checkpointed, 0.5),
            percentile(&checkpointed, 0.99),
            other
        ),
        format!(
            "{},{},{},{}",
            peaks.dirty, peaks.cache, peaks.combined, peaks.log
        ),
    ];
    Ok(cols.join(","))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let c = match Config::parse(&args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    println!("{HEADER}");
    let mut ok = true;
    for order in &c.runs {
        match run(&c, order) {
            Ok(line) => println!("{line}"),
            Err(e) => {
                eprintln!("{order}: {e}");
                ok = false;
            }
        }
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(args: &[&str]) -> Config {
        Config::parse(&args.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap()
    }
    fn field(line: &str, name: &str) -> String {
        let i = HEADER.split(',').position(|h| h == name).unwrap();
        line.split(',').nth(i).unwrap().to_string()
    }

    #[test]
    fn sorted_and_shuffled_reach_the_same_verified_state() {
        let args = [
            "rows=600",
            "batch=50",
            "catchup_rate=20000",
            "idle_ms=100",
            "stall_ms=20",
        ];
        let c = config(&args);
        let lines: Vec<String> = c.runs.iter().map(|o| run(&c, o).unwrap()).collect();
        let hash = |i: usize| field(&lines[i], "state_hash");
        assert_eq!(hash(1), hash(2));
        assert_ne!(hash(0), hash(1));
        for line in &lines {
            assert_eq!(line.split(',').count(), HEADER.split(',').count());
            assert!(field(line, "fg_ops").parse::<u64>().unwrap() > 0);
        }
        assert_eq!(field(&lines[0], "stall_end"), "drain");
        assert_eq!(field(&lines[0], "tx_max_us"), "0.0");
        assert_eq!(field(&lines[0], "cp_tx_p99_us"), "0.0");
        assert_eq!(field(&lines[1], "stall_end"), "timeout");
        assert_eq!(field(&lines[2], "stall_end"), "timeout");
    }

    #[test]
    fn checkpoint_samples_and_page_limits_follow_the_workload() {
        let mut c = config(&[
            "rows=4096",
            "value=512",
            "batch=16",
            "cache=1",
            "dirty=1",
            "log=12",
            "data=32",
            "durability=durable",
            "share=true",
        ]);
        let shared = run(&c, "shuffled").unwrap();
        c.share = false;
        let fixed = run(&c, "shuffled").unwrap();
        assert_eq!(field(&shared, "state_hash"), field(&fixed, "state_hash"));
        assert_eq!(field(&fixed, "share"), "false");
        assert_eq!(field(&shared, "share"), "true");
        for line in [&shared, &fixed] {
            let bytes = |name| field(line, name).parse::<usize>().unwrap();
            let us = |name| field(line, name).parse::<f64>().unwrap();
            assert_eq!(line.split(',').count(), HEADER.split(',').count());
            assert!(bytes("implicit_checkpoints") > 0);
            assert!(bytes("peak_dirty") <= MIB);
            assert!(bytes("peak_cache") <= bytes("peak_combined"));
            assert!(bytes("peak_combined") <= 2 * MIB);
            assert!(bytes("peak_log_used") <= 12 * MIB);
            assert!(us("cp_tx_p50_us") <= us("cp_tx_p99_us"));
            assert!(us("cp_tx_p99_us") <= us("tx_max_us"));
            assert!(us("other_tx_p99_us") <= us("tx_max_us"));
            assert!(us("fg_service_p99_us") <= us("fg_p99_us"));
            assert!(us("fg_delay_p99_us") <= us("fg_p99_us"));
        }
        assert!(field(&fixed, "peak_cache").parse::<usize>().unwrap() <= MIB);
    }

    #[test]
    fn invalid_budget_and_rate_are_rejected_before_loading_rows() {
        for setting in [
            "dirty=0",
            "log=0",
            "fg_rate=NaN",
            "catchup_rate=inf",
            "cache=18446744073709551615",
            "data=18446744073709551615",
        ] {
            assert!(Config::parse(&[setting.to_owned()]).is_err(), "{setting}");
        }
    }

    #[test]
    fn a_held_view_is_released_under_history_pressure() {
        let args = [
            "rows=2000",
            "batch=100",
            "stall_ms=60000",
            "history_bytes=4096",
        ];
        let line = run(&config(&args), "shuffled").unwrap();
        assert_eq!(field(&line, "stall_end"), "pressure");
        assert!(field(&line, "pressure").parse::<u64>().unwrap() > 0);
    }

    #[test]
    fn shuffled_visitation_differs_from_sorted_but_covers_every_update() {
        let c = config(&["rows=300", "versions=3", "batch=64"]);
        let (sorted, shuffled) = (Plan::new(&c, "sorted"), Plan::new(&c, "shuffled"));
        assert_ne!(sorted.patches, shuffled.patches);
        let count = |p: &Plan| p.touches.iter().map(Vec::len).collect::<Vec<_>>();
        assert_eq!(count(&sorted), count(&shuffled));
        assert!(sorted.patches[0].windows(2).all(|w| w[0].0 < w[1].0));
    }
}
