//! Alternate read-heavy phases with a sustained stream of directory updates.
//! Use one fresh process per budget and seed. In particular, compare the same
//! total across 4+4, 7+1, 1+7 and sharing with 4+4 and 1+7. The initial image
//! is always built with 4+4. Recovery uses the exact writer settings.
//!
//! balance cache=4 dirty=4 share=true rows=16384 reads=120000 groups=512 \
//!         batch=16 clients=8 seed=47 durable=true
#![forbid(unsafe_code)]

use alder::{Database, Durability, Options, Position, ReadTransaction, Scan, Stats, Store};
use std::time::{Duration, Instant};

const MIB: usize = 1 << 20;
struct Config {
    options: Options,
    rows: usize,
    reads: usize,
    groups: usize,
    batch: usize,
    clients: usize,
    seed: u64,
    durable: bool,
}

impl Config {
    fn parse(args: impl Iterator<Item = String>) -> Self {
        let mut options = Options::default();
        options.cache_bytes = 4 * MIB;
        options.dirty_bytes = 4 * MIB;
        let mut c = Self {
            options,
            rows: 16384,
            reads: 120000,
            groups: 512,
            batch: 16,
            clients: 8,
            seed: 47,
            durable: true,
        };
        for arg in args {
            let (name, v) = arg.split_once('=').unwrap();
            let number = || v.parse::<usize>().unwrap();
            match name {
                "cache" => c.options.cache_bytes = number().checked_mul(MIB).unwrap(),
                "dirty" => c.options.dirty_bytes = number().checked_mul(MIB).unwrap(),
                "share" => c.options.share_page_budget = v.parse().unwrap(),
                "rows" => c.rows = number(),
                "reads" => c.reads = number(),
                "groups" => c.groups = number(),
                "batch" => c.batch = number(),
                "clients" => c.clients = number(),
                "seed" => c.seed = v.parse().unwrap(),
                "durable" => c.durable = v.parse().unwrap(),
                _ => panic!("unknown option {name}"),
            }
        }
        assert!(c.options.dirty_bytes > 0);
        assert!(c.rows.is_power_of_two() && c.rows <= 1 << 22);
        assert!((1..=128).contains(&c.clients) && c.clients <= c.reads);
        assert!((1..=c.rows).contains(&c.batch) && c.groups > 0);
        c
    }
}

// Bijective on 64-bit words. Scatter primary and index keys independently.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
fn key(row: usize) -> [u8; 8] {
    mix(row as u64).to_be_bytes()
}
fn name(row: usize, revision: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&mix(!(row as u64)).to_be_bytes());
    bytes[8..].copy_from_slice(&revision.to_be_bytes());
    bytes
}
fn payload(row: usize, revision: u64) -> [u8; 512] {
    let mut bytes = [0; 512];
    bytes[..8].copy_from_slice(&revision.to_be_bytes());
    for (i, b) in bytes[8..].chunks_exact_mut(8).enumerate() {
        b.copy_from_slice(&mix((row as u64) << 32 | i as u64).to_be_bytes());
    }
    bytes
}
struct Data {
    primary: Store,
    index: Store,
    journal: Store,
}
impl Data {
    fn open(db: &Database) -> Self {
        let v = db.read().unwrap();
        Self {
            primary: v.store("object").unwrap(),
            index: v.store("name").unwrap(),
            journal: v.store("patches").unwrap(),
        }
    }
    fn seed(db: &Database, n: usize) -> Position {
        let mut w = db.write().unwrap();
        let primary = w.create_store("object").unwrap();
        let index = w.create_store("name").unwrap();
        w.create_journal("patches").unwrap();
        w.commit().unwrap();
        for first in (0..n).step_by(192) {
            let mut w = db.write().unwrap();
            for i in first..n.min(first + 192) {
                w.put(&primary, key(i), payload(i, 0)).unwrap();
                w.put(&index, name(i, 0), key(i)).unwrap();
            }
            w.commit_with(Durability::Process).unwrap();
        }
        db.checkpoint().unwrap();
        db.read_durable().unwrap().durable_position().unwrap()
    }
    fn pair(&self, v: &ReadTransaction, i: usize) -> u64 {
        let k = key(i);
        let data = v.get(&self.primary, k).unwrap().unwrap();
        let revision = u64::from_be_bytes(data[..8].try_into().unwrap());
        assert_eq!(v.get(&self.index, name(i, revision)).unwrap().unwrap(), k);
        revision
    }
}

fn sample(db: &Database) -> Stats {
    let st = db.stats();
    let budget = st.budget;
    let used = st.dirty_bytes + st.retirement_bytes;
    assert!(used <= budget.dirty_bytes);
    assert!(st.cache_bytes <= st.cache_limit);
    assert!(st.cache_limit + used <= budget.cache_bytes + budget.dirty_bytes);
    st
}

#[derive(Default)]
struct Writes {
    times: Vec<Duration>,
    checkpoints: usize,
    peak: usize,
    minimum: Option<usize>,
}

fn report(
    c: &Config,
    phase: &str,
    count: usize,
    t: Duration,
    old: &Stats,
    s: &Stats,
    mut w: Writes,
) {
    let first = w.times.first().copied().unwrap_or_default().as_nanos();
    w.times.sort_unstable();
    let pct = |q: usize| {
        if w.times.is_empty() {
            0
        } else {
            w.times[(q * w.times.len()).div_ceil(100) - 1].as_nanos()
        }
    };
    let b = &c.options;
    let rss = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines().find_map(|line| {
                line.strip_prefix("VmHWM:")?
                    .split_whitespace()
                    .next()?
                    .parse::<usize>()
                    .ok()
            })
        })
        .unwrap_or(0);
    println!(
        "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
        c.seed,
        c.rows,
        c.clients,
        c.batch,
        c.durable,
        b.cache_bytes / MIB,
        b.dirty_bytes / MIB,
        b.share_page_budget,
        phase,
        count,
        t.as_nanos(),
        (count as f64 / t.as_secs_f64()).round() as u64,
        s.page_reads - old.page_reads,
        s.cache_hits - old.cache_hits,
        s.cache_bytes,
        s.cache_limit,
        s.dirty_bytes + s.retirement_bytes,
        s.log_used,
        s.sequence,
        s.data_file_bytes + s.log_file_bytes,
        rss,
        w.checkpoints,
        w.peak,
        w.minimum.unwrap_or(s.cache_limit),
        first,
        pct(50),
        pct(99),
        pct(100),
        w.times.iter().filter(|d| d.as_millis() >= 10).count()
    );
}

fn reads(c: &Config, db: &Database, d: &Data, phase: &str, scan: bool, model: &[u64]) {
    let before = sample(db);
    let begin = Instant::now();
    std::thread::scope(|scope| {
        for worker in 0..c.clients {
            scope.spawn(move || {
                for i in (worker..c.reads).step_by(c.clients) {
                    let v = db.read().unwrap();
                    let row = mix(mix(c.seed).wrapping_add(i as u64)) as usize % c.rows;
                    if scan {
                        let k = key(row);
                        let rows = v.scan(&d.primary, Scan::range(k..).limit(16)).unwrap();
                        assert_eq!(rows[0].0, k);
                        assert!(rows.windows(2).all(|pair| pair[0].0 < pair[1].0));
                        std::hint::black_box(rows);
                    } else {
                        assert_eq!(d.pair(&v, row), model[row]);
                    }
                }
            });
        }
    });
    report(
        c,
        phase,
        c.reads,
        begin.elapsed(),
        &before,
        &sample(db),
        Writes::default(),
    );
}

fn exercise(c: &Config) {
    std::fs::create_dir_all("target").unwrap();
    let tmp = tempfile::tempdir_in("target").unwrap();
    let path = tmp.path().join("data");
    let mut load = Options::default();
    load.cache_bytes = 4 * MIB;
    load.dirty_bytes = 4 * MIB;
    let position = Data::seed(&load.create(&path).unwrap(), c.rows);
    let mut model = vec![0; c.rows];
    let db = c.options.open(&path).unwrap();
    let d = Data::open(&db);
    reads(c, &db, &d, "pairs", false, &model);
    reads(c, &db, &d, "before", true, &model);

    let before = sample(&db);
    let mut prior = before.checkpoint_sequence;
    let mut writes = Writes::default();
    let durability = if c.durable {
        Durability::Durable
    } else {
        Durability::Process
    };
    let start = Instant::now();
    for group in 1..=c.groups as u64 {
        let t = Instant::now();
        let mut tx = db.write().unwrap();
        let begin = mix(mix(c.seed) ^ group) as usize;
        for j in 0..c.batch {
            let i = begin.wrapping_add(j) % c.rows;
            let old = model[i];
            let k = key(i);
            assert_eq!(tx.get(&d.index, name(i, old)).unwrap().unwrap(), k);
            tx.remove(&d.index, name(i, old)).unwrap();
            tx.put(&d.primary, k, payload(i, group)).unwrap();
            tx.put(&d.index, name(i, group), k).unwrap();
            model[i] = group;
        }
        tx.append(&d.journal, group.to_be_bytes()).unwrap();
        tx.commit_with(durability).unwrap();
        writes.times.push(t.elapsed());
        let now = sample(&db);
        writes.checkpoints += usize::from(prior != now.checkpoint_sequence);
        prior = now.checkpoint_sequence;
        writes.peak = writes
            .peak
            .max(now.cache_bytes + now.dirty_bytes + now.retirement_bytes);
        writes.minimum = Some(writes.minimum.unwrap_or(usize::MAX).min(now.cache_limit));
    }
    report(
        c,
        "updates",
        c.groups,
        start.elapsed(),
        &before,
        &sample(&db),
        writes,
    );
    reads(c, &db, &d, "pending", true, &model);

    // Leave outstanding redo and require recovery to cover it under the same split.
    let through = db.sync().unwrap();
    let pending = sample(&db);
    assert!(pending.log_used > 0);
    drop(db);
    let start = Instant::now();
    let db = c.options.open(&path).unwrap();
    let elapsed = start.elapsed();
    let ready = sample(&db);
    assert_eq!(ready.sequence, through.sequence());
    assert_eq!(ready.log_used, 0);
    let mut origin = ready;
    origin.page_reads = 0;
    origin.cache_hits = 0;
    report(
        c,
        "recover",
        1,
        elapsed,
        &origin,
        &ready,
        Default::default(),
    );
    let d = Data::open(&db);
    reads(c, &db, &d, "after", true, &model);
    db.verify().unwrap();
    let view = db.read_durable().unwrap();
    for (i, &v) in model.iter().enumerate() {
        assert_eq!(d.pair(&view, i), v);
        assert_eq!(
            view.get(&d.primary, key(i)).unwrap().unwrap(),
            payload(i, v)
        );
    }
    for store in [&d.primary, &d.index] {
        let count = view
            .key_cursor(store, Scan::all())
            .unwrap()
            .try_fold(0, |n, item| item.map(|_| n + 1))
            .unwrap();
        assert_eq!(count, c.rows);
    }
    let mut log = view.since(&d.journal, position).unwrap();
    for n in 1..=c.groups as u64 {
        assert_eq!(log.next().unwrap().unwrap().1, n.to_be_bytes());
    }
    assert!(log.next().is_none());
}
fn main() {
    let c = Config::parse(std::env::args().skip(1));
    println!(
        "seed,rows,clients,batch,durable,cache_mib,dirty_mib,share,phase,count,ns,ops_s,reads,hits,clean,limit,dirty,log,sequence,file_bytes,rss_kib,checkpoints,peak_combined,minimum_limit,first_ns,p50_ns,p99_ns,max_ns,over_10ms"
    );
    exercise(&c);
}

#[test]
fn fixed_and_shared_splits_replay_the_same_edits() {
    for share in [false, true] {
        exercise(&Config::parse(
            [
                "cache=1".to_owned(),
                "dirty=1".to_owned(),
                "clients=2".to_owned(),
                "reads=200".to_owned(),
                "groups=41".to_owned(),
                "rows=1024".to_owned(),
                format!("share={share}"),
            ]
            .into_iter(),
        ));
    }
}
