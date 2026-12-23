//! A deterministic transaction trace. Each rename changes the object, its
//! unique name and an application journal. Readers verify both directions
//! of the mapping without consulting a different snapshot.
use crate::engines::{Backend, Engine, Read, Write};
use crate::group::GroupWriter;
use crate::measure::{Counters, Measurements, Timing};
use std::hint::black_box;
use std::path::Path;
use std::sync::mpsc::{Sender, channel};
use std::time::{Duration, Instant};

pub struct Config {
    pub engine: String,
    pub rows: usize,
    pub size: usize,
    pub variable: bool,
    pub clients: usize,
    pub ops: usize,
    pub rate: u64,
    pub writes: usize,
    pub batch: usize,
    pub bulk: usize,
    pub scan: usize,
    pub read: String,
    pub skew: String,
    pub seed: u64,
    pub cache: usize,
    pub dirty: usize,
    /// Alder's checkpoint pause target. `pause=0` sets none.
    pub pause: Option<Duration>,
    /// Leave the second header copy of Alder's automatic checkpoints to a later flush.
    pub defer: bool,
    /// Take Alder's checkpoints through a cut, in the shape the tree has in memory.
    pub exact: bool,
    /// Let commits continue while Alder writes a checkpoint. Implies `exact`.
    pub overlap: bool,
    pub share: bool,
    pub group: usize,
    pub warm: bool,
    pub warmup: usize,
    pub aligned: bool,
    pub on_read: bool,
    pub compact: bool,
    pub evict: bool,
    pub partitioned: bool,
    pub durable: bool,
}

impl Config {
    pub const USAGE: &str = "rows=16384 size=512 variable=false clients=4 ops=10000 rate=0 writes=5 batch=1 bulk=0 read=mixed scan=16 skew=uniform seed=1 cache=64 dirty=64 pause=0 defer=false exact=false overlap=false group=128 warm=true warmup=0 aligned=true compact=false evict=false partitioned=true durable=true on_read=false share=false";

    pub fn parse() -> Self {
        let args: Vec<_> = std::env::args().collect();
        let mut options = std::collections::BTreeMap::new();
        for arg in Self::USAGE.split_whitespace() {
            let (k, v) = arg.split_once('=').unwrap();
            options.insert(k, v);
        }
        for arg in &args[2..] {
            let (key, value) = arg.split_once('=').expect("expected name=value");
            *options.get_mut(key).expect("unknown option") = value;
        }
        let number = |k: &str| options[k].parse::<usize>().unwrap();
        let cfg = Self {
            engine: args[1].clone(),
            rows: number("rows"),
            size: number("size"),
            variable: options["variable"].parse().unwrap(),
            clients: number("clients"),
            ops: number("ops"),
            rate: number("rate") as u64,
            writes: number("writes"),
            batch: number("batch"),
            bulk: number("bulk"),
            read: options["read"].into(),
            scan: number("scan"),
            skew: options["skew"].into(),
            seed: number("seed") as u64,
            cache: number("cache") << 20,
            dirty: number("dirty") << 20,
            pause: Some(Duration::from_millis(number("pause") as u64)).filter(|p| !p.is_zero()),
            defer: options["defer"].parse().unwrap(),
            exact: options["exact"].parse().unwrap(),
            overlap: options["overlap"].parse().unwrap(),
            share: options["share"].parse().unwrap(),
            group: number("group"),
            warm: options["warm"].parse().unwrap(),
            warmup: number("warmup"),
            aligned: options["aligned"].parse().unwrap(),
            on_read: options["on_read"].parse().unwrap(),
            compact: options["compact"].parse().unwrap(),
            evict: options["evict"].parse().unwrap(),
            partitioned: options["skew"] != "contended" && options["partitioned"].parse().unwrap(),
            durable: args[1] != "memory" && options["durable"].parse().unwrap(),
        };
        assert!((1..=256).contains(&cfg.clients) && cfg.clients <= cfg.ops);
        assert!(cfg.warmup <= 100_000_000);
        assert!(!cfg.on_read || matches!(cfg.engine.as_str(), "alder" | "alder-extended"));
        assert!(!cfg.evict || (!cfg.warm && cfg.warmup == 0 && cfg.engine != "memory"));
        assert!(cfg.rows >= cfg.clients && cfg.ops <= 100_000_000 && cfg.rows <= 100_000_000);
        assert!((1..=4096).contains(&cfg.batch) && cfg.batch <= cfg.rows / cfg.clients);
        assert!(
            cfg.bulk == 0
                || (cfg.writes > 0
                    && cfg.bulk > cfg.batch
                    && cfg.bulk <= 4096.min(cfg.rows / cfg.clients))
        );
        assert!((8..=65536).contains(&cfg.size) && (1..=4096).contains(&cfg.scan));
        assert!(cfg.writes <= 100 && cfg.group > 0 && cfg.dirty > 0);
        assert!(!cfg.share || matches!(cfg.engine.as_str(), "alder" | "alder-extended"));
        assert!(cfg.pause.is_none() || matches!(cfg.engine.as_str(), "alder" | "alder-extended"));
        assert!(!cfg.defer || matches!(cfg.engine.as_str(), "alder" | "alder-extended"));
        assert!(!cfg.exact || matches!(cfg.engine.as_str(), "alder" | "alder-extended"));
        assert!(!cfg.overlap || matches!(cfg.engine.as_str(), "alder" | "alder-extended"));
        assert!(matches!(
            cfg.read.as_str(),
            "get" | "miss" | "pair" | "scan" | "keys" | "mixed"
        ));
        assert!(matches!(cfg.skew.as_str(), "uniform" | "hot" | "contended"));
        cfg
    }
}

// SplitMix64 is a permutation. Distinct input identities never collide.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn key(prefix: u8, i: usize) -> [u8; 17] {
    let mut k = [prefix; 17];
    k[1..9].copy_from_slice(&mix(i as u64).to_be_bytes());
    k[9..].copy_from_slice(&mix(i as u64 ^ 0xa5a5a5a5a5a5a5a5).to_be_bytes());
    k
}

fn event(index: usize) -> [u8; 9] {
    let mut k = [3; 9];
    k[1..].copy_from_slice(&(index as u64).to_be_bytes());
    k
}

// Lengths are deterministic for a key across engines and remain stable
// after a rename. Mix the suffix again to avoid length clusters in scans.
fn row_len(key: &[u8], cfg: &Config) -> usize {
    if !cfg.variable {
        return cfg.size;
    }
    let id = u64::from_be_bytes(key[9..].try_into().unwrap());
    8 + mix(id) as usize % (cfg.size - 7)
}

fn payload(i: usize, size: usize) -> Vec<u8> {
    let mut data = vec![0; size];
    for (j, b) in data[8..].chunks_mut(8).enumerate() {
        b.copy_from_slice(&mix(((i as u64) << 32) | j as u64).to_ne_bytes()[..b.len()]);
    }
    data
}

fn revision(data: &[u8]) -> u64 {
    u64::from_le_bytes(data[..8].try_into().unwrap())
}

fn read(tx: &dyn Read, i: usize, kind: &str, cfg: &Config) {
    let k = key(0, i);
    match kind {
        "get" => {
            let v = tx.get(&k).unwrap();
            assert_eq!(black_box(&v).len(), row_len(&k, cfg));
        }
        "miss" => assert!(tx.get(&key(0, i + cfg.rows)).is_none()),
        "pair" => {
            let v = tx.get(&k).unwrap();
            let name = key(1 + (revision(&v) & 1) as u8, i);
            assert_eq!(tx.get(&name).unwrap(), k);
            black_box(v);
        }
        "scan" | "keys" => {
            let keys = kind == "keys";
            let rows = tx.scan(&k, &[1], cfg.scan, keys);
            assert_eq!(rows[0].0, k);
            assert!(rows.windows(2).all(|w| w[0].0 < w[1].0));
            assert!(
                rows.iter()
                    .all(|(k, v)| k[0] == 0 && v.len() == if keys { 0 } else { row_len(k, cfg) })
            );
            black_box(rows);
        }
        _ => unreachable!(),
    }
}

fn rename(tx: &mut dyn Write, i: usize, number: usize) {
    let k = key(0, i);
    let mut v = tx.get(&k).unwrap();
    let n = revision(&v);
    let old = key(1 + (n & 1) as u8, i);
    let new = key(2 - (n & 1) as u8, i);
    assert_eq!(tx.get(&old).unwrap(), k);
    assert!(tx.get(&new).is_none());
    v[..8].copy_from_slice(&(n + 1).to_le_bytes());
    tx.remove(&old);
    tx.put(&new, &k);
    tx.put(&k, &v);
    tx.put(&event(number), &k);
}

pub fn seed(db: &impl Engine, cfg: &Config) {
    let batch = (cfg.dirty / (cfg.size + 16384)).clamp(1, 1024);
    for from in (0..cfg.rows).step_by(batch) {
        assert!(db.write(false, |tx| {
            for i in from..(from + batch).min(cfg.rows) {
                let pk = key(0, i);
                tx.put(&pk, &payload(i, row_len(&pk, cfg)));
                tx.put(&key(1, i), &pk);
            }
        }));
    }
}

pub fn warm(db: &impl Engine, cfg: &Config) {
    db.read(|tx| {
        for i in 0..cfg.rows {
            read(tx, i, "pair", cfg);
        }
    });
}

#[derive(Clone, Copy)]
pub struct Op {
    i: usize,
    value: usize,
    owner: usize,
    stride: usize,
    pool: usize,
    width: usize,
    write: bool,
}

impl Op {
    fn new(i: usize, cfg: &Config) -> Self {
        let token = mix((i as u64).wrapping_add(cfg.seed.rotate_left(33)));
        // Exactly the requested ratio for each full 100-operation block.
        // Spread the residue across clients instead of pinning the same
        // worker to every write in each block.
        let slot = (37 * (i % 100) + mix(cfg.seed ^ (i / 100) as u64) as usize % 100) % 100;
        let write = slot < cfg.writes;
        // A large write replaces a regular write once per full block.
        // Keep the operation count, write ratio and the other rows fixed.
        let width = if slot == 0 && cfg.bulk > 0 {
            cfg.bulk
        } else {
            cfg.batch
        };
        let shared = !write || !cfg.partitioned;
        let (owner, stride) = if shared {
            (0, 1)
        } else {
            (i % cfg.clients, cfg.clients)
        };
        let slots = (cfg.rows - 1 - owner) / stride + 1;
        let pool = match cfg.skew.as_str() {
            "hot" if !mix(token).is_multiple_of(10) => (slots / 100).max(width),
            "contended" if write || !mix(token).is_multiple_of(10) => 4usize.max(width).min(slots),
            _ => slots,
        };
        Self {
            i,
            value: token as usize % pool,
            owner,
            stride,
            pool,
            width,
            write,
        }
    }
    pub fn apply(self, tx: &mut dyn Write, cfg: &Config) {
        for j in 0..self.width {
            rename(tx, self.row(j), self.i * cfg.batch.max(cfg.bulk) + j);
        }
    }

    fn row(self, j: usize) -> usize {
        self.owner + (self.value + j) % self.pool * self.stride
    }
    fn kind(self, cfg: &Config) -> &str {
        if cfg.read != "mixed" {
            return &cfg.read;
        }
        match mix(self.i as u64 ^ cfg.seed) % 20 {
            0..=8 => "get",
            9..=15 => "pair",
            16..=17 => "miss",
            18 => "keys",
            _ => "scan",
        }
    }
}

struct Run<'a> {
    cfg: &'a Config,
    db: &'a Backend,
    group: Option<GroupWriter>,
}

fn client(run: &Run<'_>, worker: usize, ready: Sender<Sender<Instant>>) -> Timing {
    let (db, cfg) = (run.db, run.cfg);
    let mut out = Timing::new(cfg.ops.div_ceil(cfg.clients));
    for i in (worker..cfg.warmup).step_by(cfg.clients) {
        let op = Op::new(i, cfg);
        if op.write {
            issue_write(run, op, &mut out);
        } else {
            db.read(|tx| read(tx, op.row(0), op.kind(cfg), cfg));
        }
    }
    out.commits = 0;
    out.retries = 0;
    let (go, wait) = channel();
    ready.send(go).unwrap();
    drop(ready);
    let start = wait.recv().unwrap();
    for i in (worker..cfg.ops).step_by(cfg.clients) {
        let op = Op::new(i + cfg.warmup, cfg);
        let kind = op.kind(cfg);
        let tick = if let Some(offset) = (i as u64 * 1_000_000_000).checked_div(cfg.rate) {
            // Account for work waiting behind an earlier request, including
            // overruns and retries. Never throw away a late arrival.
            let due = start + Duration::from_nanos(offset);
            while let Some(delay) = due.checked_duration_since(Instant::now()) {
                std::thread::sleep(delay);
            }
            out.wait.push(due.elapsed().as_nanos() as u64);
            due
        } else {
            Instant::now()
        };
        if op.write {
            issue_write(run, op, &mut out);
            let ns = tick.elapsed().as_nanos() as u64;
            out.write.push(ns);
            if op.width > cfg.batch {
                out.bulk.push(ns);
            } else if cfg.bulk > 0 {
                out.regular.push(ns);
            }
        } else {
            db.read(|tx| read(tx, op.row(0), kind, cfg));
            out.read.push(tick.elapsed().as_nanos() as u64);
        }
    }
    out
}

fn issue_write(run: &Run<'_>, op: Op, out: &mut Timing) {
    let (db, cfg) = (run.db, run.cfg);
    if let Some(queue) = &run.group {
        out.commits += queue.submit(db, cfg, op);
    } else {
        let mut retries = 0;
        while !db.write(cfg.durable, |tx| op.apply(tx, cfg)) {
            retries += 1;
            assert!(retries < 10000, "no progress under contention");
            // Some engines reject overlapping writes immediately, even
            // while a winner waits for storage. Charge the same backoff
            // to the caller's end-to-end latency for all engines.
            if retries > 2 {
                let delay = 1u64 << (retries - 3).min(10);
                std::thread::sleep(Duration::from_micros(delay));
            }
        }
        out.retries += retries;
        out.commits += 1;
    }
}

pub fn run(db: &Backend, cfg: &Config, path: &Path) -> Measurements {
    let run = Run {
        cfg,
        db,
        group: cfg.engine.ends_with("-group").then(GroupWriter::default),
    };
    let (timing, duration, before) = std::thread::scope(|scope| {
        // Dropping the last sender releases the coordinator even if a
        // worker failed its warmup. A barrier would hang on that path.
        let (ready, clients) = channel();
        let handles: Vec<_> = (0..cfg.clients)
            .map(|worker| {
                let run = &run;
                let ready = ready.clone();
                scope.spawn(move || client(run, worker, ready))
            })
            .collect();
        drop(ready);
        let clients: Vec<_> = clients.into_iter().collect();
        assert_eq!(clients.len(), cfg.clients, "a worker failed before the run");
        let before = Counters::now(db, path);
        let start = Instant::now();
        for client in clients {
            client.send(start).unwrap();
        }
        let all: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        (all, start.elapsed(), before)
    });
    let foreground = Counters::now(db, path);
    let drain = Instant::now();
    if cfg.writes > 0 {
        db.drain(cfg.durable, cfg.compact);
    }
    let draining = drain.elapsed();
    let finished = Counters::now(db, path);
    Measurements::new(timing, duration, draining, before, foreground, finished)
}

pub fn verify(db: &impl Engine, cfg: &Config, m: &Measurements) {
    // Reconstruct revisions from the trace independently of the workers.
    let mut revisions = vec![0u64; cfg.rows];
    let mut expected = 0;
    db.read(|tx| {
        let mut timed = 0;
        let mut large = 0;
        for i in 0..cfg.ops + cfg.warmup {
            let op = Op::new(i, cfg);
            if !op.write {
                continue;
            }
            expected += op.width;
            if i >= cfg.warmup {
                timed += 1;
                large += usize::from(op.width > cfg.batch);
            }
            for j in 0..op.width {
                let id = op.row(j);
                revisions[id] += 1;
                assert_eq!(
                    tx.get(&event(i * cfg.batch.max(cfg.bulk) + j)).unwrap(),
                    key(0, id)
                );
            }
        }
        assert_eq!(m.timing.write.len(), timed);
        assert_eq!(m.timing.bulk.len(), large);
        if cfg.bulk > 0 {
            assert_eq!(m.timing.regular.len(), timed - large);
            if cfg.warmup.is_multiple_of(100) && cfg.ops.is_multiple_of(100) {
                assert_eq!(large, cfg.ops / 100);
                assert_eq!(timed, cfg.ops / 100 * cfg.writes);
            }
        }
        // Also detect unexpected keys, including events from failed attempts.
        let mut counts = [0usize; 4];
        let mut lower = Vec::new();
        loop {
            let keys = tx.scan(&lower, &[0xff], 2048, true);
            let Some(last) = keys.last() else { break };
            for (k, _) in &keys {
                counts[k[0] as usize] += 1;
            }
            lower.clone_from(&last.0);
            lower.push(0);
        }
        assert_eq!(counts[0], cfg.rows);
        assert_eq!(counts[1] + counts[2], cfg.rows);
        assert_eq!(counts[3], expected);
        for (i, &n) in revisions.iter().enumerate() {
            let k = key(0, i);
            let v = tx.get(&k).unwrap();
            assert_eq!(revision(&v), n);
            assert_eq!(v[8..], payload(i, row_len(&k, cfg))[8..]);
            assert_eq!(tx.get(&key(1 + (n & 1) as u8, i)).unwrap(), k);
            assert!(tx.get(&key(2 - (n & 1) as u8, i)).is_none());
        }
    });
    assert_eq!(m.timing.read.len() + m.timing.write.len(), cfg.ops);
}
