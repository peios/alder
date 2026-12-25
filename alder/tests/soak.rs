//! Opt-in soak of mixed multithreaded work with lifecycle barriers.
//!
//! Workers run seeded transfers, holds, audits and retried application IDs
//! across several stores and a journal. Readers take current and durable
//! views and hold some of them. Another thread resizes the memory budget.
//! At each barrier, the transactions are replayed serially in receipt order.
//! Each transaction's observed reads must match the model, so this detects
//! write skew as well as lost writes. Then the barrier trims the journal and
//! application IDs, reopens the database and periodically copies it to a fresh one.
//!
//! `ALDER_SOAK_*` variables control the run: `SEED`, `ROUNDS` (default 3),
//! `SECONDS` (rounds continue until it elapses), `WORKERS` (4), `OPS` per
//! worker per round (150), `PACE_US` sleep between transactions (0),
//! `DURABLE_PCT` (25), `FRESH_EVERY` rounds (3), `ROUND_LIMIT_SECS` before
//! aborting the process (600) and `KEEP=1`. A failed run keeps its directory.

#![cfg(target_os = "linux")]

use alder::{Database, Durability, Error, Options, ReadTransaction, Scan, Store, WriteTransaction};
use std::collections::{BTreeMap, VecDeque};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{env, thread};

const ACCOUNTS: u64 = 24;
const OPENING: i64 = 1_000;
const MAX_HOLDS: usize = 3;
const NAMES: [&str; 6] = ["a", "b", "holds", "requests", "meta", "journal"];
const A: usize = 0;
const B: usize = 1;
const HOLDS: usize = 2;
const REQUESTS: usize = 3;
const META: usize = 4;
const JOURNAL: usize = 5;

type Map = BTreeMap<Vec<u8>, Vec<u8>>;
type Write = (usize, Vec<u8>, Option<Vec<u8>>);

struct Config {
    seed: u64,
    rounds: Option<u64>,
    seconds: Option<u64>,
    workers: u64,
    ops: u64,
    pace: Duration,
    durable_pct: u64,
    fresh_every: u64,
    round_limit: Duration,
    keep: bool,
}

fn var<T: FromStr>(name: &str) -> Option<T> {
    let raw = env::var(name).ok()?;
    Some(
        raw.parse()
            .unwrap_or_else(|_| panic!("cannot parse {name}={raw}")),
    )
}

impl Config {
    fn load() -> Self {
        let clock = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let seconds = var("ALDER_SOAK_SECONDS");
        Self {
            seed: var("ALDER_SOAK_SEED").unwrap_or(clock.as_nanos() as u64),
            // A time limit without a round count runs until the time expires.
            rounds: var("ALDER_SOAK_ROUNDS").or(seconds.is_none().then_some(3)),
            seconds,
            workers: var("ALDER_SOAK_WORKERS").unwrap_or(4),
            ops: var("ALDER_SOAK_OPS").unwrap_or(150),
            pace: Duration::from_micros(var("ALDER_SOAK_PACE_US").unwrap_or(0)),
            durable_pct: var("ALDER_SOAK_DURABLE_PCT").unwrap_or(25),
            fresh_every: var("ALDER_SOAK_FRESH_EVERY").unwrap_or(3).max(1),
            round_limit: Duration::from_secs(var("ALDER_SOAK_ROUND_LIMIT_SECS").unwrap_or(600)),
            keep: var::<u8>("ALDER_SOAK_KEEP").unwrap_or(0) != 0,
        }
    }
}

/// SplitMix64, seeded from the run seed and a stream identity.
struct Rng(u64);

impl Rng {
    fn new(parts: &[u64]) -> Self {
        Self(
            parts
                .iter()
                .fold(0, |h, p| (h ^ p).wrapping_mul(0x9e37_79b9_7f4a_7c15)),
        )
    }
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
}

/// Logical time shared by all threads, for real-time order checks.
static TICK: AtomicU64 = AtomicU64::new(0);
fn tick() -> u64 {
    TICK.fetch_add(1, SeqCst)
}

#[derive(Debug, Default)]
struct Counts {
    conflict: AtomicU64,
    pressure: AtomicU64,
    busy: AtomicU64,
    expired: AtomicU64,
    abandoned: AtomicU64,
    resized: AtomicU64,
}

impl Counts {
    /// Count an outcome that the soak tolerates. Anything else fails the run.
    fn tolerate(&self, e: &Error) -> bool {
        let n = match e {
            Error::Conflict => &self.conflict,
            Error::Pressure(_) => &self.pressure,
            Error::Busy => &self.busy,
            Error::Expired => &self.expired,
            _ => return false,
        };
        n.fetch_add(1, SeqCst);
        true
    }
}

/// Sets `stop` if its thread unwinds, so peers finish early instead of waiting.
struct Abort<'a>(&'a AtomicBool);
impl Drop for Abort<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.store(true, SeqCst);
        }
    }
}

enum Obs {
    Get(usize, Vec<u8>, Option<Vec<u8>>),
    Range(usize, Vec<u8>, Vec<u8>, Vec<(Vec<u8>, Vec<u8>)>),
}

/// A committed transaction: every read it based decisions on, and its effects.
#[derive(Default)]
struct Rec {
    seq: u64,
    snap: u64,
    start: u64,
    end: u64,
    durable: bool,
    obs: Vec<Obs>,
    writes: Vec<Write>,
    appends: Vec<Vec<u8>>,
}

/// A reader's snapshot, checked against the model at the same sequence.
struct Seen {
    seq: u64,
    start: u64,
    durable: bool,
    digest: u64,
}

/// A write transaction that records its reads and effects for replay.
struct Tx<'a> {
    w: WriteTransaction,
    stores: &'a [Store],
    rec: Rec,
}

impl Tx<'_> {
    fn get(&mut self, i: usize, key: &[u8]) -> alder::Result<Option<Vec<u8>>> {
        assert!(self.rec.writes.is_empty(), "the oracle needs reads first");
        let v = self.w.get(&self.stores[i], key)?;
        self.rec.obs.push(Obs::Get(i, key.to_vec(), v.clone()));
        Ok(v)
    }
    fn range(
        &mut self,
        i: usize,
        lo: Vec<u8>,
        hi: Vec<u8>,
    ) -> alder::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        assert!(self.rec.writes.is_empty(), "the oracle needs reads first");
        let rows = self
            .w
            .scan(&self.stores[i], Scan::range(lo.clone()..hi.clone()))?;
        self.rec.obs.push(Obs::Range(i, lo, hi, rows.clone()));
        Ok(rows)
    }
    fn set(&mut self, i: usize, key: &[u8], value: Option<&[u8]>) -> alder::Result<()> {
        match value {
            Some(v) => self.w.put(&self.stores[i], key, v)?,
            None => self.w.remove(&self.stores[i], key)?,
        }
        self.rec
            .writes
            .push((i, key.to_vec(), value.map(<[u8]>::to_vec)));
        Ok(())
    }
    fn append(&mut self, value: &[u8]) -> alder::Result<()> {
        let n = self.w.append(&self.stores[JOURNAL], value)?;
        assert_eq!(n as usize, self.rec.appends.len());
        self.rec.appends.push(value.to_vec());
        Ok(())
    }
    fn commit(mut self, level: Durability) -> alder::Result<Rec> {
        self.rec.snap = self.w.sequence();
        let receipt = self.w.commit_with(level)?;
        self.rec.end = tick();
        self.rec.seq = receipt.sequence();
        self.rec.durable = level == Durability::Durable;
        for n in 0..self.rec.appends.len() as u32 {
            assert_eq!(receipt.stamp(n).unwrap().sequence(), receipt.sequence());
        }
        assert!(receipt.stamp(self.rec.appends.len() as u32).is_none());
        Ok(self.rec)
    }
}

fn int(v: Option<&[u8]>) -> i64 {
    v.map_or(0, |v| i64::from_be_bytes(v.try_into().unwrap()))
}

/// One seeded operation. Retries after a conflict reuse the same plan and ID.
struct Plan {
    kind: u64,
    id: u64,
    from: u64,
    to: u64,
    amount: i64,
    level: Durability,
}

/// Run one plan. All reads precede all writes, so replay can check them.
fn run(tx: &mut Tx, p: &Plan, worker: u8) -> alder::Result<()> {
    let counter = [b'w', worker];
    let done = int(tx.get(META, &counter)?.as_deref());
    match p.kind {
        // Transfer between accounts in either store, keeping each pair's sum
        // non-negative. Disjoint writes from one pair expose write skew.
        0..=5 => {
            let req = p.id.to_be_bytes();
            if tx.get(REQUESTS, &req)?.is_none() {
                let split = |x: u64| ((x / ACCOUNTS) as usize, (x % ACCOUNTS).to_be_bytes());
                let ((fs, fk), (ts, tk)) = (split(p.from), split(p.to));
                let from = int(tx.get(fs, &fk)?.as_deref());
                let pair = int(tx.get(1 - fs, &fk)?.as_deref());
                let to = int(tx.get(ts, &tk)?.as_deref());
                let ok = p.from != p.to && from + pair >= p.amount;
                if ok {
                    tx.set(fs, &fk, Some(&(from - p.amount).to_be_bytes()))?;
                    tx.set(ts, &tk, Some(&(to + p.amount).to_be_bytes()))?;
                }
                let mut record = vec![u8::from(ok)];
                record.extend_from_slice(&p.amount.to_be_bytes());
                tx.set(REQUESTS, &req, Some(&record))?;
                record.extend_from_slice(&req);
                tx.append(&record)?;
            }
        }
        // Place a hold if fewer than the limit exist, otherwise release one.
        // Concurrent placements must not exceed the limit through a phantom.
        6..=7 => {
            let account = p.from % ACCOUNTS;
            let lo = [account.to_be_bytes(), [0; 8]].concat();
            let hi = [(account + 1).to_be_bytes(), [0; 8]].concat();
            let holds = tx.range(HOLDS, lo, hi)?;
            if holds.len() < MAX_HOLDS {
                let key = [account.to_be_bytes(), p.id.to_be_bytes()].concat();
                tx.set(HOLDS, &key, Some(b""))?;
            } else {
                let victim = holds[(p.to as usize) % holds.len()].0.clone();
                tx.set(HOLDS, &victim, None)?;
            }
        }
        // Audit a range of account pairs into a per-worker summary row.
        _ => {
            let lo = p.from % ACCOUNTS;
            let hi = (lo + 1 + p.to % 8).to_be_bytes().to_vec();
            let lo = lo.to_be_bytes().to_vec();
            let mut sum = 0;
            for s in [A, B] {
                sum += tx
                    .range(s, lo.clone(), hi.clone())?
                    .iter()
                    .map(|r| int(Some(&r.1)))
                    .sum::<i64>();
            }
            tx.set(META, &[b'a', worker], Some(&sum.to_be_bytes()))?;
        }
    }
    tx.set(META, &counter, Some(&(done + 1).to_be_bytes()))
}

fn load(view: &ReadTransaction, stores: &[Store]) -> alder::Result<Vec<Map>> {
    stores
        .iter()
        .map(|s| Ok(view.scan(s, Scan::all())?.into_iter().collect()))
        .collect()
}

/// Check invariants that every committed state must satisfy, then hash it.
fn digest(state: &[Map]) -> u64 {
    let bal = |s: usize, a: u64| int(state[s].get(&a.to_be_bytes()[..]).map(|v| &v[..]));
    let total: i64 = (0..ACCOUNTS).map(|a| bal(A, a) + bal(B, a)).sum();
    assert_eq!(
        total,
        2 * ACCOUNTS as i64 * OPENING,
        "balances not conserved"
    );
    for a in 0..ACCOUNTS {
        assert!(bal(A, a) + bal(B, a) >= 0, "account pair {a} overdrawn");
        let n = state[HOLDS]
            .range(a.to_be_bytes().to_vec()..(a + 1).to_be_bytes().to_vec())
            .count();
        assert!(n <= MAX_HOLDS, "account {a} has {n} holds (phantom)");
    }
    assert_eq!(
        state[JOURNAL].len(),
        state[REQUESTS].len(),
        "journal and IDs differ"
    );
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for (i, map) in state.iter().enumerate() {
        for (k, v) in map {
            let row = [
                &[i as u8][..],
                &k.len().to_be_bytes(),
                k,
                &v.len().to_be_bytes(),
                v,
            ];
            for &x in row.concat().iter() {
                h = (h ^ u64::from(x)).wrapping_mul(0x100_0000_01b3);
            }
        }
    }
    h
}

fn same(what: &str, got: &[Map], want: &[Map]) {
    for (i, (g, w)) in got.iter().zip(want).enumerate() {
        if g != w {
            let first = g.iter().zip(w).find(|(a, b)| a != b);
            let (name, rows) = (NAMES[i], (g.len(), w.len()));
            panic!("{what}: {name} differs, rows {rows:?}, first {first:?}");
        }
    }
}

/// Real-time order: any commit that returned before an operation started is
/// visible to it. Durable views need only cover completed durable commits.
fn check_real_time(recs: &[Rec], seen: &[Seen]) {
    let mut ends: Vec<_> = recs.iter().map(|r| (r.end, r.seq, r.durable)).collect();
    ends.sort_unstable();
    let (mut any, mut durable) = (0, 0);
    let prefix: Vec<(u64, u64)> = ends
        .iter()
        .map(|&(_, seq, d)| {
            any = any.max(seq);
            durable = if d { durable.max(seq) } else { durable };
            (any, durable)
        })
        .collect();
    let floor = |start: u64, d: bool| match ends.partition_point(|e| e.0 < start) {
        0 => 0,
        n if d => prefix[n - 1].1,
        n => prefix[n - 1].0,
    };
    for r in recs {
        assert!(
            floor(r.start, false) <= r.snap,
            "writer {} missed a commit",
            r.seq
        );
    }
    for s in seen {
        assert!(
            floor(s.start, s.durable) <= s.seq,
            "stale view at {}",
            s.seq
        );
    }
}

/// Serial replay in receipt order. Checks every recorded read and reader digest.
fn replay(model: &mut [Map], base: u64, mut recs: Vec<Rec>, mut seen: Vec<Seen>) -> u64 {
    recs.sort_by_key(|r| r.seq);
    seen.sort_by_key(|s| s.seq);
    let mut views = seen.iter().peekable();
    let mut cached = (u64::MAX, 0);
    let mut flush = |model: &[Map], before: u64| {
        while let Some(s) = views.next_if(|s| s.seq < before) {
            if cached.0 != s.seq {
                cached = (s.seq, digest(model));
            }
            assert_eq!(
                cached.1, s.digest,
                "reader saw a non-serial state at {}",
                s.seq
            );
        }
    };
    for (n, r) in recs.iter().enumerate() {
        assert_eq!(r.seq, base + 1 + n as u64, "receipts are not contiguous");
        assert!(r.snap < r.seq);
        flush(model, r.seq);
        for o in &r.obs {
            match o {
                Obs::Get(i, k, v) => assert_eq!(model[*i].get(k), v.as_ref(), "get at {}", r.seq),
                Obs::Range(i, lo, hi, rows) => {
                    let want = model[*i].range(lo.clone()..hi.clone());
                    let want: Vec<_> = want.map(|(k, v)| (k.clone(), v.clone())).collect();
                    assert_eq!(&want, rows, "range at {}", r.seq);
                }
            }
        }
        for (i, k, v) in &r.writes {
            match v {
                Some(v) => model[*i].insert(k.clone(), v.clone()),
                None => model[*i].remove(k),
            };
        }
        for (ordinal, v) in r.appends.iter().enumerate() {
            let key = [&r.seq.to_be_bytes()[..], &(ordinal as u32).to_be_bytes()].concat();
            model[JOURNAL].insert(key, v.clone());
        }
    }
    let end = base + recs.len() as u64;
    flush(model, u64::MAX);
    assert!(
        seen.last().is_none_or(|s| s.seq <= end),
        "view beyond the last commit"
    );
    digest(model);
    end
}

fn worker(
    db: &Database,
    stores: &[Store],
    cfg: &Config,
    round: u64,
    w: u64,
    stop: &AtomicBool,
    counts: &Counts,
) -> Vec<Rec> {
    let _abort = Abort(stop);
    let mut rng = Rng::new(&[cfg.seed, round, w]);
    let (mut out, mut committed) = (Vec::new(), Vec::new());
    for n in 0..cfg.ops {
        if stop.load(SeqCst) {
            break;
        }
        thread::sleep(cfg.pace);
        let mut p = Plan {
            kind: rng.below(10),
            id: round << 40 | w << 24 | n,
            from: rng.below(2 * ACCOUNTS),
            to: rng.below(2 * ACCOUNTS),
            amount: 1 + rng.below(3 * OPENING as u64 / 2) as i64,
            level: match rng.below(100) {
                x if x < cfg.durable_pct => Durability::Durable,
                x if x % 2 == 0 => Durability::Process,
                _ => Durability::Volatile,
            },
        };
        // Resubmit an earlier committed ID: it must already be present.
        if p.kind <= 5 && !committed.is_empty() && rng.chance(10) {
            p.id = committed[rng.below(committed.len() as u64) as usize];
        }
        let mut attempt = 0;
        let rec = loop {
            let start = tick();
            let result = db.write().and_then(|tx| {
                let rec = Rec {
                    start,
                    ..Rec::default()
                };
                let mut tx = Tx { w: tx, stores, rec };
                run(&mut tx, &p, w as u8).and_then(|()| tx.commit(p.level))
            });
            match result {
                Ok(rec) => break Some(rec),
                Err(e) if attempt < 8 && counts.tolerate(&e) => attempt += 1,
                Err(e) if counts.tolerate(&e) => break None,
                Err(e) => panic!("worker {w} op {n} attempt {attempt}: {e:?}"),
            }
            thread::sleep(cfg.pace + Duration::from_micros(50 << attempt));
        };
        let Some(rec) = rec else {
            counts.abandoned.fetch_add(1, SeqCst);
            continue;
        };
        if rec.durable {
            match db.read_durable() {
                Ok(v) => assert!(v.sequence() >= rec.seq, "durable view misses {}", rec.seq),
                Err(e) => assert!(counts.tolerate(&e), "{e:?}"),
            }
        }
        if p.kind <= 5 {
            committed.push(p.id);
        }
        out.push(rec);
    }
    out
}

fn reader(
    db: &Database,
    stores: &[Store],
    cfg: &Config,
    round: u64,
    flags: [&AtomicBool; 2],
    counts: &Counts,
) -> Vec<Seen> {
    let [stop, done] = flags;
    let _abort = Abort(stop);
    let mut rng = Rng::new(&[cfg.seed, round, 1 << 20]);
    let mut held = VecDeque::new();
    let (mut seen, mut last) = (Vec::new(), [0u64; 2]);
    while !done.load(SeqCst) && !stop.load(SeqCst) {
        thread::sleep(cfg.pace * 2 + Duration::from_micros(200));
        let durable = rng.chance(40);
        let start = tick();
        let view = if durable {
            db.read_durable()
        } else {
            db.read()
        };
        let view = match view {
            Ok(view) => view,
            Err(e) => {
                assert!(counts.tolerate(&e), "reader: {e:?}");
                continue;
            }
        };
        let seq = view.sequence();
        let floor = last[1].max(if durable { 0 } else { last[0] });
        assert!(seq >= floor, "views went backwards: {seq} after {floor}");
        last[usize::from(durable)] = seq;
        if durable {
            assert_eq!(view.durable_position().map(|p| p.sequence()), Some(seq));
        }
        match load(&view, stores) {
            Ok(state) => {
                let d = digest(&state);
                seen.push(Seen {
                    seq,
                    start,
                    durable,
                    digest: d,
                });
                if rng.chance(50) {
                    held.push_back((view, d));
                }
            }
            Err(e) => assert!(matches!(e, Error::Expired) && counts.tolerate(&e), "{e:?}"),
        }
        // Held views pressure history. They must still read their snapshot.
        while held.len() > 8 || (!held.is_empty() && rng.chance(15)) {
            let (view, d) = held.pop_front().unwrap();
            match load(&view, stores) {
                Ok(state) => assert_eq!(digest(&state), d, "held view {} changed", view.sequence()),
                Err(e) => assert!(matches!(e, Error::Expired) && counts.tolerate(&e), "{e:?}"),
            }
        }
    }
    seen
}

/// Resize memory budgets live, and interleave trim, checkpoint and sync.
fn resizer(db: &Database, cfg: &Config, round: u64, flags: [&AtomicBool; 2], counts: &Counts) {
    let [stop, done] = flags;
    let _abort = Abort(stop);
    let mut rng = Rng::new(&[cfg.seed, round, 2 << 20]);
    let base = db.memory_budget();
    while !done.load(SeqCst) && !stop.load(SeqCst) {
        thread::sleep(cfg.pace * 16 + Duration::from_millis(2));
        let result = match rng.below(8) {
            0..=3 => {
                let mut t = base;
                t.cache_bytes = (rng.below(5) as usize) << 16;
                t.dirty_bytes = base.dirty_bytes + rng.below(base.dirty_bytes as u64) as usize;
                t.history_bytes = (8 << 10) << rng.below(7);
                t.staging_bytes = (32 << 10) << rng.below(7);
                db.set_memory_budget(t).map(|()| {
                    assert_eq!(db.memory_budget(), t);
                    counts.resized.fetch_add(1, SeqCst);
                })
            }
            4 => db.trim((rng.below(4) as usize) << 16).map(drop),
            5 => db.checkpoint(),
            6 => db.sync().map(drop),
            _ => {
                let s = db.stats();
                assert!(
                    !s.stopped && s.staging_bytes <= s.budget.staging_bytes,
                    "{s:?}"
                );
                Ok(())
            }
        };
        if let Err(e) = result {
            assert!(counts.tolerate(&e), "resizer: {e:?}");
        }
    }
}

fn options(cfg: &Config, round: u64) -> Options {
    let mut rng = Rng::new(&[cfg.seed, round, 3 << 20]);
    let mut o = Options::default();
    o.cache_bytes = 256 << 10;
    o.dirty_bytes = 512 << 10;
    o.history_bytes = 256 << 10;
    o.staging_bytes = 2 << 20;
    o.transaction_bytes = 256 << 10;
    o.max_views = 2 * cfg.workers as usize + 8;
    o.view_lifetime = rng
        .chance(50)
        .then(|| Duration::from_millis(100 + rng.below(900)));
    o.group_size = 1 + rng.below(32) as usize;
    o.data_file_bytes = alder::FILE_HEADER_BYTES + (64 << 20);
    // Operations touch few pages. When a round has few of them too, only a
    // small log starts checkpoints for commits to overlap.
    o.log_file_bytes = alder::FILE_HEADER_BYTES + if cfg.ops < 256 { 192 << 10 } else { 2 << 20 };
    if round % 4 >= 2 {
        o.page_checks = alder::PageChecks::OnRead;
    }
    o
}

/// Commits overlap checkpoints in every other round, the odd ones when the
/// seed is odd, so a store is always reopened in the other mode.
fn overlaps(cfg: &Config, round: u64) -> bool {
    round % 2 == cfg.seed % 2
}

/// Between rounds nothing may fail, except that the round's lifetime for
/// views bounds these reads and backups too, and stalled storage can make one
/// outlive it. Then start again, as a caller would.
fn patient<T>(mut attempt: impl FnMut() -> alder::Result<T>) -> T {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        match attempt() {
            Err(Error::Expired) if Instant::now() < end => (),
            result => return result.unwrap(),
        }
    }
}

fn handles(db: &Database) -> Vec<Store> {
    patient(|| {
        let view = db.read()?;
        NAMES.iter().map(|n| view.store(n)).collect()
    })
}

/// Delete all application IDs and journal entries in bounded batches.
/// With `rotate`, also replace the journal store with a new generation.
fn clear(db: &Database, stores: &mut [Store], model: &mut [Map], rotate: bool) {
    for i in [REQUESTS, JOURNAL] {
        while patient(|| {
            let keys = db.read()?.keys(&stores[i], Scan::all().limit(256))?;
            if keys.is_empty() {
                return Ok(false);
            }
            let mut w = db.write()?;
            w.apply(&stores[i], keys.iter().map(|k| (k, None::<&[u8]>)))?;
            w.commit_with(Durability::Process).map(|_| true)
        }) {}
        model[i].clear();
    }
    if rotate {
        let old = stores[JOURNAL].clone();
        stores[JOURNAL] = patient(|| {
            let mut w = db.write()?;
            w.drop_store(&old)?;
            let fresh = w.create_journal(NAMES[JOURNAL])?;
            w.commit().map(|_| fresh)
        });
        let mut w = db.write().unwrap();
        assert!(
            w.append(&old, b"x").is_err(),
            "a dropped journal accepted an append"
        );
    }
}

/// Keeps the scratch directory after a failure, or on request.
struct Scratch(Option<tempfile::TempDir>, u64, bool);
impl Drop for Scratch {
    fn drop(&mut self) {
        let failed = thread::panicking();
        if failed || self.2 {
            let path = self.0.take().unwrap().keep();
            eprintln!("alder soak kept {path:?}, seed {}, failed {failed}", self.1);
        }
    }
}

#[test]
#[ignore = "opt-in soak: see ALDER_SOAK_* in tests/soak.rs"]
fn mixed_lifecycle_soak() {
    let cfg = Config::load();
    assert!((1..=256).contains(&cfg.workers));
    assert!((1..=1 << 24).contains(&cfg.ops));
    assert!(cfg.durable_pct <= 100);
    eprintln!(
        "alder soak: ALDER_SOAK_SEED={} rounds {:?} seconds {:?} workers {} ops {} pace {:?} durable {}%",
        cfg.seed, cfg.rounds, cfg.seconds, cfg.workers, cfg.ops, cfg.pace, cfg.durable_pct
    );
    let dir = tempfile::Builder::new()
        .prefix("alder-soak-")
        .tempdir_in(
            env::var_os("ALDER_TEST_DIR").unwrap_or_else(|| env!("CARGO_TARGET_TMPDIR").into()),
        )
        .unwrap();
    let root = dir.path().to_owned();
    let _scratch = Scratch(Some(dir), cfg.seed, cfg.keep);
    let mut path = root.join("db0");
    let mut db = options(&cfg, 1).create(&path).unwrap();
    db.overlapped_checkpoints(overlaps(&cfg, 1)).unwrap();
    let mut w = db.write().unwrap();
    for (i, name) in NAMES.iter().enumerate() {
        let store = if i == JOURNAL {
            w.create_journal(name)
        } else {
            w.create_store(name)
        }
        .unwrap();
        for a in (i <= B).then_some(0..ACCOUNTS).into_iter().flatten() {
            w.put(&store, a.to_be_bytes(), OPENING.to_be_bytes())
                .unwrap();
        }
    }
    w.commit().unwrap();
    let mut stores = handles(&db);
    let mut model = patient(|| load(&db.read()?, &stores));
    digest(&model);
    let began = Instant::now();
    for round in 1.. {
        if cfg.rounds.is_some_and(|r| round > r)
            || cfg.seconds.is_some_and(|s| began.elapsed().as_secs() >= s)
        {
            break;
        }
        // Abort the process rather than wait indefinitely on a hung round.
        let (alive, watch) = mpsc::channel::<()>();
        let (limit, seed) = (cfg.round_limit, cfg.seed);
        thread::spawn(move || {
            if let Err(mpsc::RecvTimeoutError::Timeout) = watch.recv_timeout(limit) {
                eprintln!("alder soak round {round} exceeded {limit:?}; seed {seed}");
                std::process::abort();
            }
        });
        let base = db.read().unwrap().sequence();
        let budget = db.memory_budget();
        let counts = Counts::default();
        let (stop, done) = (AtomicBool::new(false), AtomicBool::new(false));
        let (recs, seen) = thread::scope(|s| {
            let (db, stores, cfg, counts, flags) =
                (&db, &stores[..], &cfg, &counts, [&stop, &done]);
            let workers: Vec<_> = (0..cfg.workers)
                .map(|w| s.spawn(move || worker(db, stores, cfg, round, w, flags[0], counts)))
                .collect();
            let reader = s.spawn(move || reader(db, stores, cfg, round, flags, counts));
            let resizer = s.spawn(move || resizer(db, cfg, round, flags, counts));
            let recs: Vec<_> = workers.into_iter().map(|h| h.join()).collect();
            done.store(true, SeqCst);
            let (seen, resized) = (reader.join(), resizer.join());
            resized.unwrap_or_else(|e| std::panic::resume_unwind(e));
            let seen = seen.unwrap_or_else(|e| std::panic::resume_unwind(e));
            let recs = recs
                .into_iter()
                .flat_map(|r| r.unwrap_or_else(|e| std::panic::resume_unwind(e)));
            (recs.collect::<Vec<_>>(), seen)
        });

        // Barrier: everything is quiet, so nothing may remain charged.
        let s = db.stats();
        let quiet = (s.active_views, s.staging_bytes, s.stopped);
        assert_eq!(quiet, (0, 0, false), "leak after round {round}");
        db.set_memory_budget(budget).unwrap();
        let position = db.sync().unwrap();
        let history = db.trim(budget.cache_bytes).unwrap().history_versions;
        assert_eq!(history, 0, "history retained without views");
        let (commits, views) = (recs.len(), seen.len());
        assert!(
            2 * commits as u64 >= cfg.workers * cfg.ops,
            "round {round}: little progress"
        );
        check_real_time(&recs, &seen);
        let end = replay(&mut model, base, recs, seen);
        assert_eq!(position.sequence(), end);
        let durable = patient(|| {
            let view = db.read_durable()?;
            assert_eq!(view.sequence(), end);
            load(&view, &stores)
        });
        same("durable view", &durable, &model);
        let files = (s.data_file_bytes >> 10, s.log_file_bytes >> 10);
        eprintln!(
            "round {round}: {commits} commits to {end}, {views} views, {counts:?}, files {files:?} KiB"
        );

        // Bound growth, then reopen. Periodically continue from a fresh copy.
        clear(&db, &mut stores, &mut model, round % 2 == 0);
        db.checkpoint().unwrap();
        let seq = db.sync().unwrap().sequence();
        if round % cfg.fresh_every == 0 {
            let fresh = root.join(format!("db{round}"));
            let copy = patient(|| {
                let copy = db.backup(&fresh);
                assert!(
                    copy.is_ok() || !fresh.exists(),
                    "a refused backup left files"
                );
                copy
            });
            assert_ne!(copy.id(), db.id());
            assert_eq!(copy.read().unwrap().sequence(), seq);
            drop((copy, db));
            std::fs::remove_dir_all(&path).unwrap();
            path = fresh;
        } else {
            drop(db);
        }
        db = options(&cfg, round + 1).open(&path).unwrap();
        db.verify().unwrap();
        db.overlapped_checkpoints(overlaps(&cfg, round + 1))
            .unwrap();
        stores = handles(&db);
        let s = db.stats();
        assert_eq!((s.sequence, s.durable_sequence), (seq, Some(seq)));
        let reopened = patient(|| load(&db.read()?, &stores));
        same("reopened", &reopened, &model);
        drop(alive);
    }
}
