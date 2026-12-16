//! Model-based tests of Alder's public API.
//!
//! Every test is deterministic apart from the small threaded group-commit
//! tests, which assert only properties that hold for any interleaving. The
//! random workload interleaves several open writers and held readers on one
//! thread and predicts each commit's outcome exactly from the documented
//! conflict rules:
//!
//! - every write target conflicts with any later commit to the same key;
//! - under serializable isolation, point reads and cursor spans also
//!   conflict. A cursor observes from its start through the last row it
//!   returned, and its whole range only when it reports exhaustion. Reaching
//!   a limit is not exhaustion;
//! - values are never compared, so A to B to A still conflicts.
#![forbid(unsafe_code)]

use alder::{
    Database, Durability, Error, Isolation, MAX_KEY_SIZE, MAX_VALUE_SIZE, Options, Position,
    ReadTransaction, Scan, Stamp, Store, StoreKind, WriteTransaction,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::{Arc, Barrier};
use std::time::Duration;

/// Assert that an expression fails with an error matching a pattern.
macro_rules! fails {
    ($e:expr, $p:pat) => {
        match $e {
            Err($p) => {}
            Err(e) => panic!("{}: unexpected error {e:?}", stringify!($e)),
            Ok(_) => panic!("{}: unexpectedly succeeded", stringify!($e)),
        }
    };
}

type Map = BTreeMap<Vec<u8>, Vec<u8>>;
type Row = (Vec<u8>, Vec<u8>);

// ---------------------------------------------------------------------------
// Deterministic randomness and the reference model
// ---------------------------------------------------------------------------

/// SplitMix64. Seeds are printed in every failure context.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        let seed = self.next();
        (0..len)
            .map(|i| (seed.rotate_left((i % 64) as u32) as u8) ^ (i as u8))
            .collect()
    }
}

fn within(low: &Bound<Vec<u8>>, high: &Bound<Vec<u8>>, key: &[u8]) -> bool {
    let above = match low {
        Included(l) => key >= l.as_slice(),
        Excluded(l) => key > l.as_slice(),
        Unbounded => true,
    };
    let below = match high {
        Included(h) => key <= h.as_slice(),
        Excluded(h) => key < h.as_slice(),
        Unbounded => true,
    };
    above && below
}

/// The half-open interval of keys that begin with `prefix`.
fn prefix_bounds(prefix: &[u8]) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let high = match prefix.iter().rposition(|&b| b != 0xff) {
        Some(i) => {
            let mut end = prefix[..=i].to_vec();
            end[i] += 1;
            Excluded(end)
        }
        None => Unbounded,
    };
    (Included(prefix.to_vec()), high)
}

/// A scan request together with its expected answer from a model map.
#[derive(Clone, Debug)]
struct Query {
    low: Bound<Vec<u8>>,
    high: Bound<Vec<u8>>,
    prefix: Option<Vec<u8>>,
    reverse: bool,
    limit: Option<usize>,
}

impl Query {
    fn all() -> Self {
        Self::range(Unbounded, Unbounded)
    }

    fn range(low: Bound<Vec<u8>>, high: Bound<Vec<u8>>) -> Self {
        Self {
            low,
            high,
            prefix: None,
            reverse: false,
            limit: None,
        }
    }

    fn prefix(prefix: &[u8]) -> Self {
        Self {
            prefix: Some(prefix.to_vec()),
            ..Self::all()
        }
    }

    fn rev(mut self) -> Self {
        self.reverse = !self.reverse;
        self
    }

    fn lim(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    fn scan(&self) -> Scan {
        let mut scan = match &self.prefix {
            Some(p) => Scan::prefix(p),
            None => Scan::range((self.low.clone(), self.high.clone())),
        };
        if self.reverse {
            scan = scan.reverse();
        }
        if let Some(n) = self.limit {
            scan = scan.limit(n);
        }
        scan
    }

    fn bounds(&self) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        match &self.prefix {
            Some(p) => prefix_bounds(p),
            None => (self.low.clone(), self.high.clone()),
        }
    }

    /// Rows a complete iteration returns. Inverted ranges are simply empty.
    fn rows(&self, map: &Map) -> Vec<Row> {
        let (low, high) = self.bounds();
        let mut rows: Vec<Row> = map
            .iter()
            .filter(|(k, _)| within(&low, &high, k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if self.reverse {
            rows.reverse();
        }
        if let Some(n) = self.limit {
            rows.truncate(n);
        }
        rows
    }

    /// The query [ReadTransaction::seek] effectively runs.
    fn seek(&self) -> Self {
        let mut q = self.clone();
        q.limit = Some(self.limit.unwrap_or(1).min(1));
        q
    }
}

/// An interval of one store that a serializable writer has observed.
#[derive(Clone, Debug)]
struct Span {
    store: usize,
    low: Bound<Vec<u8>>,
    high: Bound<Vec<u8>>,
}

/// The span a cursor has observed after returning `taken` of `rows` (the
/// complete limited answer). `ended` means `next` returned `None`, which is
/// exhaustion unless the limit was reached.
fn observed(q: &Query, store: usize, rows: &[Row], taken: usize, ended: bool) -> Option<Span> {
    let (low, high) = q.bounds();
    let limited = q.limit.is_some_and(|n| rows.len() == n);
    if ended && !limited {
        return Some(Span { store, low, high });
    }
    if taken == 0 {
        return None;
    }
    let last = Included(rows[taken - 1].0.clone());
    Some(if q.reverse {
        Span {
            store,
            low: last,
            high,
        }
    } else {
        Span {
            store,
            low,
            high: last,
        }
    })
}

/// Byte stores followed by one journal.
const NAMES: [&str; 4] = ["alpha", "beta", "gamma", "journal"];
const STORES: usize = 3;
const JOURNAL: usize = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
struct State {
    maps: Vec<Map>,
}

impl State {
    fn new() -> Self {
        Self {
            maps: vec![Map::new(); NAMES.len()],
        }
    }
}

/// Keys chosen to meet at awkward places: empty, 0x00 and 0xff edges, and
/// application keys whose internal form (16-byte store identity first) ends
/// at or next to the 768-byte key segment and the maximum key size.
fn key_pool() -> Vec<Vec<u8>> {
    let mut pool: Vec<Vec<u8>> = vec![
        vec![],
        vec![0],
        vec![0, 0],
        vec![1],
        b"a".to_vec(),
        b"a\0".to_vec(),
        b"a\xff".to_vec(),
        b"ab".to_vec(),
        b"b".to_vec(),
        vec![0xff],
        vec![0xff, 0xff],
        vec![0xff, 0xff, 0xff],
    ];
    for i in 0..20 {
        pool.push(format!("k{i:02}").into_bytes());
    }
    for len in [
        751,
        752,
        753,
        1519,
        1520,
        1521,
        MAX_KEY_SIZE - 1,
        MAX_KEY_SIZE,
    ] {
        let mut key = vec![b'L'; len];
        pool.push(key.clone());
        *key.last_mut().unwrap() = b'M';
        pool.push(key);
    }
    for tail in [&[0u8][..], &[0xffu8][..], &b"tail"[..]] {
        let mut key = vec![b'L'; 752];
        key.extend_from_slice(tail);
        pool.push(key);
    }
    pool.sort();
    pool.dedup();
    pool
}

/// Hot keys concentrate contention between the open writers.
const HOT: [&[u8]; 4] = [b"a", b"k03", b"k04", b"k10"];

fn pick_key(rng: &mut Rng, pool: &[Vec<u8>], map: &Map) -> Vec<u8> {
    if rng.chance(20) {
        return HOT[rng.below(HOT.len())].to_vec();
    }
    if !map.is_empty() && rng.chance(35) {
        return map.keys().nth(rng.below(map.len())).unwrap().clone();
    }
    pool[rng.below(pool.len())].clone()
}

fn tweak(rng: &mut Rng, mut key: Vec<u8>) -> Vec<u8> {
    match rng.below(3) {
        0 if key.len() < MAX_KEY_SIZE => key.push(0),
        0 => key.truncate(key.len() - 1),
        1 => {
            let n = rng.below(key.len() + 1);
            key.truncate(n)
        }
        _ => {
            if let Some(b) = key.last_mut() {
                *b = b.wrapping_add(1)
            }
        }
    }
    key
}

fn random_bound(rng: &mut Rng, pool: &[Vec<u8>], map: &Map) -> Bound<Vec<u8>> {
    let key = pick_key(rng, pool, map);
    match rng.below(5) {
        0 => Unbounded,
        1 => Included(key),
        2 => Excluded(key),
        3 => Included(tweak(rng, key)),
        _ => Excluded(tweak(rng, key)),
    }
}

fn random_query(rng: &mut Rng, pool: &[Vec<u8>], map: &Map) -> Query {
    let mut q = if rng.chance(15) {
        let key = pick_key(rng, pool, map);
        let n = rng.below(key.len() + 1);
        Query::prefix(&key[..n])
    } else {
        Query::range(random_bound(rng, pool, map), random_bound(rng, pool, map))
    };
    q.reverse = rng.chance(50);
    q.limit = match rng.below(10) {
        0 => Some(0),
        1 | 2 => Some(1 + rng.below(4)),
        3 => Some(127 + rng.below(3)),
        _ => None,
    };
    q
}

fn random_value(rng: &mut Rng) -> Vec<u8> {
    let len = match rng.below(40) {
        0 => 0,
        1 | 2 => 980 + rng.below(10),
        3 => 4090 + rng.below(12),
        4 => 70_000 + rng.below(100),
        _ => rng.below(24),
    };
    rng.bytes(len)
}

// ---------------------------------------------------------------------------
// Checks against the model
// ---------------------------------------------------------------------------

fn keys_of(rows: &[Row]) -> Vec<Vec<u8>> {
    rows.iter().map(|(k, _)| k.clone()).collect()
}

/// Short text for a key in failure messages, since keys can be 16 KiB.
fn show(key: &[u8]) -> String {
    if key.len() <= 24 {
        format!("{key:?}")
    } else {
        format!("{:?}..({} bytes)", &key[..8], key.len())
    }
}

/// Compare every store with the model. Use only on views without
/// observation tracking, since a writer would observe every store.
fn assert_all(tx: &ReadTransaction, handles: &[Store], state: &State, ctx: &str) {
    for (s, store) in handles.iter().enumerate() {
        let got = tx.scan(store, Scan::all()).unwrap();
        let want = Query::all().rows(&state.maps[s]);
        assert!(
            got == want,
            "{ctx}: store {} has {:?}, model {:?}",
            NAMES[s],
            got.iter().map(|(k, _)| show(k)).collect::<Vec<_>>(),
            want.iter().map(|(k, _)| show(k)).collect::<Vec<_>>()
        );
        let back = tx.keys(store, Scan::all().reverse()).unwrap();
        let mut want = keys_of(&want);
        want.reverse();
        assert!(back == want, "{ctx}: reverse keys of {} differ", NAMES[s]);
    }
}

/// Run a fixed set of queries, including chunk-sized limits.
fn check_queries(tx: &ReadTransaction, store: &Store, map: &Map, extra: &[Query], ctx: &str) {
    let mut queries = vec![Query::all()];
    for n in [0, 1, 2, 127, 128, 129, 300] {
        queries.push(Query::all().lim(n));
    }
    queries.extend(extra.iter().cloned());
    for q in queries {
        for q in [q.clone(), q.rev()] {
            let want = q.rows(map);
            let got = tx.scan(store, q.scan()).unwrap();
            assert!(
                got == want,
                "{ctx}: {q:?} returned {} rows, expected {}",
                got.len(),
                want.len()
            );
            let keys = tx.keys(store, q.scan()).unwrap();
            assert_eq!(keys, keys_of(&want), "{ctx}: keys of {q:?}");
            let first = q.seek().rows(map).into_iter().next();
            assert_eq!(
                tx.seek(store, q.scan()).unwrap(),
                first,
                "{ctx}: seek {q:?}"
            );
        }
    }
}

type Observations<'a> = (&'a mut BTreeSet<(usize, Vec<u8>)>, &'a mut Vec<Span>);

/// One random read against a view and the model of that view. When `obs` is
/// present the view is a serializable writer and the read is recorded.
fn read_op(
    rng: &mut Rng,
    pool: &[Vec<u8>],
    tx: &ReadTransaction,
    handles: &[Store],
    view: &State,
    obs: Option<Observations<'_>>,
    ctx: &str,
) {
    let s = rng.below(NAMES.len());
    let map = &view.maps[s];
    let store = &handles[s];
    let mut points = Vec::new();
    let mut span = None;
    match rng.below(9) {
        0 => {
            let key = pick_key(rng, pool, map);
            let got = tx.get(store, &key).unwrap();
            assert_eq!(got.as_ref(), map.get(&key), "{ctx}: get {}", show(&key));
            points.push(key);
        }
        1 => {
            let key = pick_key(rng, pool, map);
            let mut out = b"stale contents".to_vec();
            let found = tx.get_into(store, &key, &mut out).unwrap();
            assert_eq!(
                found,
                map.contains_key(&key),
                "{ctx}: get_into {}",
                show(&key)
            );
            let want = map.get(&key).cloned().unwrap_or_default();
            assert_eq!(out, want, "{ctx}: get_into buffer {}", show(&key));
            points.push(key);
        }
        2 => {
            let key = pick_key(rng, pool, map);
            let found = tx.contains_key(store, &key).unwrap();
            assert_eq!(
                found,
                map.contains_key(&key),
                "{ctx}: contains {}",
                show(&key)
            );
            points.push(key);
        }
        3 => {
            let mut keys: Vec<Vec<u8>> = (0..1 + rng.below(4))
                .map(|_| pick_key(rng, pool, map))
                .collect();
            if rng.chance(50) {
                keys.push(keys[0].clone());
            }
            let got = tx.get_many(store, &keys).unwrap();
            let want: Vec<Option<Vec<u8>>> = keys.iter().map(|k| map.get(k).cloned()).collect();
            assert_eq!(got, want, "{ctx}: get_many");
            points.extend(keys);
        }
        4 | 5 => {
            let q = random_query(rng, pool, map);
            let want = q.rows(map);
            if rng.chance(50) {
                let got = tx.scan(store, q.scan()).unwrap();
                assert!(got == want, "{ctx}: scan {q:?}");
            } else {
                let got = tx.keys(store, q.scan()).unwrap();
                assert_eq!(got, keys_of(&want), "{ctx}: keys {q:?}");
            }
            span = observed(&q, s, &want, want.len(), true);
        }
        6 | 7 => {
            // Stop part way through a cursor, possibly before a chunk ends.
            let q = random_query(rng, pool, map);
            let want = q.rows(map);
            let m = rng.below(want.len() + 3);
            let mut taken = 0;
            let mut ended = false;
            if rng.chance(50) {
                let mut cursor = tx.cursor(store, q.scan()).unwrap();
                for _ in 0..m {
                    match cursor.next() {
                        Some(row) => {
                            assert!(
                                row.unwrap() == want[taken],
                                "{ctx}: cursor row {taken} of {q:?}"
                            );
                            taken += 1;
                        }
                        None => {
                            ended = true;
                            break;
                        }
                    }
                }
            } else {
                let mut cursor = tx.key_cursor(store, q.scan()).unwrap();
                for _ in 0..m {
                    match cursor.next() {
                        Some(key) => {
                            assert_eq!(key.unwrap(), want[taken].0, "{ctx}: key cursor {q:?}");
                            taken += 1;
                        }
                        None => {
                            ended = true;
                            break;
                        }
                    }
                }
            }
            assert_eq!(taken, m.min(want.len()), "{ctx}: cursor length {q:?}");
            assert_eq!(ended, m > want.len(), "{ctx}: cursor end {q:?}");
            span = observed(&q, s, &want, taken, ended);
        }
        _ => {
            let q = random_query(rng, pool, map);
            let sq = q.seek();
            let want = sq.rows(map);
            let got = tx.seek(store, q.scan()).unwrap();
            assert_eq!(got.as_ref(), want.first(), "{ctx}: seek {q:?}");
            span = observed(&sq, s, &want, want.len(), want.is_empty());
        }
    }
    if let Some((reads, spans)) = obs {
        reads.extend(points.into_iter().map(|k| (s, k)));
        spans.extend(span);
    }
}

// ---------------------------------------------------------------------------
// The random workload
// ---------------------------------------------------------------------------

struct Writer {
    tx: WriteTransaction,
    /// Index into the commit log at which this writer's snapshot was taken.
    base: usize,
    /// The snapshot with this writer's own edits applied.
    view: State,
    writes: BTreeSet<(usize, Vec<u8>)>,
    points: BTreeSet<(usize, Vec<u8>)>,
    spans: Vec<Span>,
    appends: Vec<Vec<u8>>,
}

struct Reader {
    tx: ReadTransaction,
    state: State,
    sequence: u64,
}

struct Harness {
    db: Option<Database>,
    handles: Vec<Store>,
    serializable: bool,
    state: State,
    /// Keys written by each successful commit since the last restart.
    log: Vec<BTreeSet<(usize, Vec<u8>)>>,
    last_sequence: u64,
    readers: Vec<Reader>,
    writers: Vec<Writer>,
    rng: Rng,
    pool: Vec<Vec<u8>>,
    label: String,
    seed: u64,
    step: usize,
    commits: usize,
    conflicts: usize,
}

impl Harness {
    fn new(db: Database, isolation: Isolation, seed: u64, label: &str) -> Self {
        let mut tx = db.write().unwrap();
        let mut handles = Vec::new();
        for (i, name) in NAMES.iter().enumerate() {
            let store = if i == JOURNAL {
                tx.create_journal(name).unwrap()
            } else {
                tx.create_store(name).unwrap()
            };
            assert_eq!(store.name(), *name);
            handles.push(store);
        }
        let receipt = tx.commit().unwrap();
        assert_eq!(handles[JOURNAL].kind(), StoreKind::Journal);
        assert_eq!(handles[0].kind(), StoreKind::Bytes);
        Self {
            db: Some(db),
            handles,
            serializable: isolation == Isolation::Serializable,
            state: State::new(),
            log: Vec::new(),
            last_sequence: receipt.sequence(),
            readers: Vec::new(),
            writers: Vec::new(),
            rng: Rng(seed),
            pool: key_pool(),
            label: label.to_string(),
            seed,
            step: 0,
            commits: 0,
            conflicts: 0,
        }
    }

    fn db(&self) -> &Database {
        self.db.as_ref().unwrap()
    }

    fn ctx(&self) -> String {
        format!("{} seed {:#x} step {}", self.label, self.seed, self.step)
    }

    fn run(&mut self, steps: usize) {
        for _ in 0..steps {
            self.step += 1;
            match self.rng.below(100) {
                0..=6 if self.writers.len() < 4 => self.open_writer(),
                0..=6 => self.commit(),
                7..=10 if self.readers.len() < 5 => self.open_reader(),
                7..=13 => self.drop_reader(),
                14..=54 => self.writer_op(),
                55..=69 => self.commit(),
                70..=73 => self.abort(),
                74..=89 => self.reader_op(),
                _ => self.fresh_op(),
            }
            if self.step.is_multiple_of(97) {
                self.full_check();
            }
        }
    }

    fn open_writer(&mut self) {
        let tx = self.db().write().unwrap();
        assert!(
            tx.sequence() >= self.last_sequence,
            "{}: writer snapshot is behind",
            self.ctx()
        );
        assert_eq!(tx.staged_bytes(), 0);
        self.writers.push(Writer {
            tx,
            base: self.log.len(),
            view: self.state.clone(),
            writes: BTreeSet::new(),
            points: BTreeSet::new(),
            spans: Vec::new(),
            appends: Vec::new(),
        });
    }

    fn open_reader(&mut self) {
        let tx = self.db().read().unwrap();
        let sequence = tx.sequence();
        assert!(
            sequence >= self.last_sequence,
            "{}: reader snapshot is behind",
            self.ctx()
        );
        self.readers.push(Reader {
            tx,
            state: self.state.clone(),
            sequence,
        });
    }

    fn drop_reader(&mut self) {
        if !self.readers.is_empty() {
            let i = self.rng.below(self.readers.len());
            self.readers.swap_remove(i);
        }
    }

    fn abort(&mut self) {
        if !self.writers.is_empty() {
            let i = self.rng.below(self.writers.len());
            self.writers.swap_remove(i);
        }
    }

    fn reader_op(&mut self) {
        if self.readers.is_empty() {
            return self.open_reader();
        }
        let ctx = self.ctx();
        let i = self.rng.below(self.readers.len());
        let Self {
            rng,
            pool,
            handles,
            readers,
            ..
        } = self;
        let r = &readers[i];
        assert_eq!(r.tx.sequence(), r.sequence, "{ctx}: held snapshot moved");
        read_op(rng, pool, &r.tx, handles, &r.state, None, &ctx);
    }

    fn fresh_op(&mut self) {
        let ctx = self.ctx();
        let tx = self.db().read().unwrap();
        assert!(tx.sequence() >= self.last_sequence);
        let Self {
            rng,
            pool,
            handles,
            state,
            ..
        } = self;
        read_op(rng, pool, &tx, handles, state, None, &ctx);
    }

    fn full_check(&mut self) {
        let ctx = self.ctx();
        let tx = self.db().read().unwrap();
        assert_all(&tx, &self.handles, &self.state, &format!("{ctx} (latest)"));
        if !self.readers.is_empty() {
            let r = &self.readers[self.rng.below(self.readers.len())];
            assert_all(&r.tx, &self.handles, &r.state, &format!("{ctx} (held)"));
        }
    }

    fn writer_op(&mut self) {
        if self.writers.is_empty() {
            return self.open_writer();
        }
        let ctx = self.ctx();
        let i = self.rng.below(self.writers.len());
        let serializable = self.serializable;
        let Self {
            rng,
            pool,
            handles,
            writers,
            ..
        } = self;
        let w = &mut writers[i];
        let s = rng.below(STORES);
        match rng.below(14) {
            0..=2 => {
                let key = pick_key(rng, pool, &w.view.maps[s]);
                let value = random_value(rng);
                w.tx.put(&handles[s], &key, &value).unwrap();
                w.view.maps[s].insert(key.clone(), value);
                w.writes.insert((s, key));
            }
            3 => {
                // Includes erasing journal entries and removing absent keys.
                let s = rng.below(NAMES.len());
                let key = pick_key(rng, pool, &w.view.maps[s]);
                w.tx.remove(&handles[s], &key).unwrap();
                w.view.maps[s].remove(&key);
                w.writes.insert((s, key));
            }
            4 => {
                let key = pick_key(rng, pool, &w.view.maps[s]);
                let value = random_value(rng);
                let fresh = !w.view.maps[s].contains_key(&key);
                assert_eq!(
                    w.tx.insert(&handles[s], &key, &value).unwrap(),
                    fresh,
                    "{ctx}: insert"
                );
                if fresh {
                    w.view.maps[s].insert(key.clone(), value);
                    w.writes.insert((s, key.clone()));
                }
                w.points.insert((s, key));
            }
            5 => {
                let key = pick_key(rng, pool, &w.view.maps[s]);
                let current = w.view.maps[s].get(&key).cloned();
                let expected = match rng.below(3) {
                    0 => current.clone(),
                    1 => None,
                    _ => Some(random_value(rng)),
                };
                let replacement = rng.chance(70).then(|| random_value(rng));
                let ok =
                    w.tx.compare_exchange(
                        &handles[s],
                        &key,
                        expected.as_deref(),
                        replacement.as_deref(),
                    )
                    .unwrap();
                assert_eq!(ok, current == expected, "{ctx}: compare_exchange");
                if ok {
                    match replacement {
                        Some(v) => w.view.maps[s].insert(key.clone(), v),
                        None => w.view.maps[s].remove(&key),
                    };
                    w.writes.insert((s, key.clone()));
                }
                w.points.insert((s, key));
            }
            6 => {
                let mut edits = Vec::new();
                for _ in 0..1 + rng.below(5) {
                    let key = pick_key(rng, pool, &w.view.maps[s]);
                    let value = rng.chance(70).then(|| random_value(rng));
                    edits.push((key, value));
                }
                w.tx.apply(&handles[s], edits.clone()).unwrap();
                for (key, value) in edits {
                    match value {
                        Some(v) => w.view.maps[s].insert(key.clone(), v),
                        None => w.view.maps[s].remove(&key),
                    };
                    w.writes.insert((s, key));
                }
            }
            7 => {
                let value = random_value(rng);
                let ordinal = w.tx.append(&handles[JOURNAL], &value).unwrap();
                assert_eq!(ordinal as usize, w.appends.len(), "{ctx}: append ordinal");
                w.appends.push(value);
            }
            8 => {
                // Refused operations leave the patch unchanged.
                fails!(w.tx.put(&handles[JOURNAL], b"k", b"v"), Error::Invalid(_));
                fails!(w.tx.append(&handles[s], b"v"), Error::Invalid(_));
                let long = vec![b'L'; MAX_KEY_SIZE + 1];
                fails!(w.tx.put(&handles[s], &long, b"v"), Error::Limit(_));
                fails!(w.tx.get(&handles[s], &long), Error::Limit(_));
            }
            _ => {
                let obs = serializable.then_some((&mut w.points, &mut w.spans));
                read_op(rng, pool, &w.tx, handles, &w.view, obs, &ctx);
            }
        }
    }

    fn predict_conflict(&self, w: &Writer) -> bool {
        self.log[w.base..].iter().flatten().any(|(s, key)| {
            let target = (*s, key.clone());
            w.writes.contains(&target)
                || (self.serializable
                    && (w.points.contains(&target)
                        || w.spans
                            .iter()
                            .any(|span| span.store == *s && within(&span.low, &span.high, key))))
        })
    }

    fn commit(&mut self) {
        if self.writers.is_empty() {
            return;
        }
        let ctx = self.ctx();
        let i = self.rng.below(self.writers.len());
        let w = self.writers.swap_remove(i);
        if w.writes.is_empty() && w.appends.is_empty() {
            return; // Dropped instead: an empty commit's sequence is unspecified here.
        }
        let predicted = self.predict_conflict(&w);
        let base_sequence = w.tx.sequence();
        let Writer {
            tx,
            view,
            writes,
            appends,
            ..
        } = w;
        match tx.commit() {
            Ok(receipt) => {
                assert!(
                    !predicted,
                    "{ctx}: commit succeeded but a conflict was expected"
                );
                assert!(
                    receipt.sequence() > self.last_sequence,
                    "{ctx}: receipt sequence regressed"
                );
                assert!(
                    receipt.sequence() > base_sequence,
                    "{ctx}: receipt not after snapshot"
                );
                let mut written = writes.clone();
                for (s, key) in &writes {
                    match view.maps[*s].get(key) {
                        Some(v) => self.state.maps[*s].insert(key.clone(), v.clone()),
                        None => self.state.maps[*s].remove(key),
                    };
                }
                for (ordinal, value) in appends.iter().enumerate() {
                    let stamp = receipt.stamp(ordinal as u32).expect("stamp for append");
                    assert_eq!(
                        stamp.sequence(),
                        receipt.sequence(),
                        "{ctx}: stamp sequence"
                    );
                    assert_eq!(stamp.ordinal(), ordinal as u32, "{ctx}: stamp ordinal");
                    assert_eq!(Stamp::decode(&stamp.encode()).unwrap(), stamp);
                    let key = stamp.encode().to_vec();
                    let old = self.state.maps[JOURNAL].insert(key.clone(), value.clone());
                    assert!(old.is_none(), "{ctx}: journal key {key:?} reused");
                    written.insert((JOURNAL, key));
                }
                assert!(receipt.stamp(appends.len() as u32).is_none());
                self.log.push(written);
                self.last_sequence = receipt.sequence();
                self.commits += 1;
                let fresh = self.db().read().unwrap();
                assert!(
                    fresh.sequence() >= receipt.sequence(),
                    "{ctx}: commit not visible"
                );
                for (s, key) in writes.iter().take(4) {
                    let got = fresh.get(&self.handles[*s], key).unwrap();
                    assert_eq!(
                        got.as_ref(),
                        self.state.maps[*s].get(key),
                        "{ctx}: published value"
                    );
                }
            }
            Err(Error::Conflict) => {
                assert!(predicted, "{ctx}: unexpected conflict");
                self.conflicts += 1;
            }
            Err(e) => panic!("{ctx}: commit failed: {e:?}"),
        }
    }

    /// Abort all writers and release all readers.
    fn quiesce(&mut self) {
        self.writers.clear();
        self.readers.clear();
        self.full_check();
    }

    fn close(&mut self) {
        self.quiesce();
        self.db = None;
    }

    fn reopen(&mut self, db: Database) {
        let ctx = format!("{} after reopen", self.ctx());
        let tx = db.read().unwrap();
        assert!(
            tx.sequence() >= self.last_sequence,
            "{ctx}: sequence went back"
        );
        let old = std::mem::take(&mut self.handles);
        let listed: Vec<(String, StoreKind)> = tx
            .stores()
            .unwrap()
            .map(|(name, kind)| (name.to_string(), kind))
            .collect();
        let mut expected: Vec<(String, StoreKind)> = old
            .iter()
            .map(|s| (s.name().to_string(), s.kind()))
            .collect();
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(listed, expected, "{ctx}: catalog");
        for (i, name) in NAMES.iter().enumerate() {
            let store = tx.store(name).unwrap();
            assert_eq!(store.id(), old[i].id(), "{ctx}: generation of {name}");
            assert_eq!(store.kind(), old[i].kind());
            fails!(tx.get(&old[i], b"k00"), Error::StaleHandle);
            self.handles.push(store);
        }
        assert_all(&tx, &self.handles, &self.state, &ctx);
        drop(tx);
        self.log.clear();
        self.db = Some(db);
    }
}

fn options(isolation: Isolation) -> Options {
    let mut o = Options::default();
    o.isolation = isolation;
    o
}

fn random_workload(isolation: Isolation, seeds: &[u64], steps: usize) {
    for &seed in seeds {
        let db = options(isolation).memory().unwrap();
        let mut h = Harness::new(db, isolation, seed, &format!("{isolation:?}"));
        h.run(steps);
        h.quiesce();
        assert!(
            h.commits > steps / 20,
            "{}: only {} commits",
            h.ctx(),
            h.commits
        );
        assert!(
            h.conflicts > 0,
            "{}: workload produced no conflicts",
            h.ctx()
        );
    }
}

#[test]
fn random_workload_serializable() {
    random_workload(Isolation::Serializable, &[1, 0xA1DE, 0x5EED_0003], 10_000);
}

#[test]
fn random_workload_snapshot() {
    random_workload(Isolation::Snapshot, &[2, 0xB1DE, 0x5EED_0004], 10_000);
}

/// Unlike the fixed coverage samples above, a valid random trace can finish
/// without a conflict. The oracle checks each result, including non-conflicts.
#[test]
#[ignore = "vary ALDER_SEED to compare the public transaction API with the model"]
fn seeded_transactions() {
    let seed = std::env::var("ALDER_SEED")
        .map(|s| s.parse::<u64>().expect("numeric ALDER_SEED"))
        .unwrap_or(1);
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = options(isolation).memory().unwrap();
        let mut h = Harness::new(db, isolation, seed, &format!("{isolation:?}"));
        h.run(10_000);
        h.quiesce();
        eprintln!(
            "{isolation:?} seed {seed} commits {} conflicts {}",
            h.commits, h.conflicts
        );
    }
}

/// A scratch directory under Cargo's target tree rather than RAM-backed /tmp.
fn scratch() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

#[test]
fn random_workload_survives_restarts() {
    let dir = scratch();
    let path = dir.path().join("db");
    let mut o = options(Isolation::Serializable);
    o.durability = Some(Durability::Volatile);
    let mut h = Harness::new(
        o.create(&path).unwrap(),
        Isolation::Serializable,
        0x4E57,
        "restart",
    );
    fails!(o.open(&path), Error::Busy);
    let clone = h.db().clone();

    // Explicit sync, then a clean close.
    h.run(600);
    h.quiesce();
    h.db().sync().unwrap();
    drop(clone);
    h.close();
    fails!(o.create(&path), Error::AlreadyExists);
    h.reopen(o.open(&path).unwrap());

    // Checkpoint, then a clean close.
    h.run(600);
    h.quiesce();
    h.db().checkpoint().unwrap();
    h.close();
    h.reopen(o.open(&path).unwrap());

    // A durable commit also covers an earlier weak one. No sync.
    h.run(200);
    h.quiesce();
    let db = h.db().clone();
    let mut tx = db.write().unwrap();
    tx.put(&h.handles[0], b"weak", b"1").unwrap();
    let weak = tx.commit().unwrap();
    let mut tx = db.write().unwrap();
    tx.put(&h.handles[1], b"durable", b"2").unwrap();
    tx.append(&h.handles[JOURNAL], b"last").unwrap();
    let durable = tx.commit_with(Durability::Durable).unwrap();
    assert_eq!(durable.durability(), Durability::Durable);
    assert!(durable.sequence() > weak.sequence());
    let stamp = durable.stamp(0).unwrap();
    h.state.maps[0].insert(b"weak".to_vec(), b"1".to_vec());
    h.state.maps[1].insert(b"durable".to_vec(), b"2".to_vec());
    h.state.maps[JOURNAL].insert(stamp.encode().to_vec(), b"last".to_vec());
    h.last_sequence = durable.sequence();
    drop(db);
    h.close();
    h.reopen(o.open(&path).unwrap());

    // After recovery, receipts keep increasing and no journal key is reused.
    // The harness asserts both on every commit.
    h.run(300);
    h.quiesce();
    assert!(h.commits > 50);
}

// ---------------------------------------------------------------------------
// Conflict matrices
// ---------------------------------------------------------------------------

/// Edits committed by one transaction: a value, or None to delete.
type Edits<'a> = &'a [(&'a str, Option<&'a str>)];

/// Run `observe` in a writer over a `data` store holding `rows`, commit each
/// of `others` in its own transaction, then commit the observer with a write
/// to an unrelated store. Returns whether the observer conflicted.
fn race(
    isolation: Isolation,
    rows: &[&str],
    observe: impl FnOnce(&ReadTransaction, &Store),
    others: &[Edits<'_>],
) -> bool {
    let db = options(isolation).memory().unwrap();
    let mut setup = db.write().unwrap();
    let data = setup.create_store("data").unwrap();
    let side = setup.create_store("side").unwrap();
    for k in rows {
        setup.put(&data, k, b"v").unwrap();
    }
    setup.commit().unwrap();
    let mut observer = db.write().unwrap();
    observe(&observer, &data);
    for edits in others {
        let mut tx = db.write().unwrap();
        for (k, v) in *edits {
            match v {
                Some(v) => tx.put(&data, k, v).unwrap(),
                None => tx.remove(&data, k).unwrap(),
            }
        }
        tx.commit().unwrap();
    }
    observer.put(&side, b"w", b"1").unwrap();
    match observer.commit() {
        Ok(_) => false,
        Err(Error::Conflict) => true,
        Err(e) => panic!("unexpected commit error {e:?}"),
    }
}

/// Serializable conflicts exactly for `hits` and not for `misses`. Snapshot
/// isolation never conflicts on reads alone.
fn exact<F: Fn(&ReadTransaction, &Store)>(
    rows: &[&str],
    observe: F,
    hits: &[&str],
    misses: &[&str],
) {
    for k in hits {
        assert!(
            race(
                Isolation::Serializable,
                rows,
                &observe,
                &[&[(*k, Some("x"))]]
            ),
            "write to {k:?} should conflict"
        );
        assert!(!race(
            Isolation::Snapshot,
            rows,
            &observe,
            &[&[(*k, Some("x"))]]
        ));
    }
    for k in misses {
        assert!(
            !race(
                Isolation::Serializable,
                rows,
                &observe,
                &[&[(*k, Some("x"))]]
            ),
            "write to {k:?} should not conflict"
        );
    }
}

#[test]
fn write_skew_is_refused_only_by_serializable() {
    for (isolation, skew_allowed) in [
        (Isolation::Serializable, false),
        (Isolation::Snapshot, true),
    ] {
        let db = options(isolation).memory().unwrap();
        let mut setup = db.write().unwrap();
        let on_call = setup.create_store("on_call").unwrap();
        setup.put(&on_call, "ann", "1").unwrap();
        setup.put(&on_call, "bob", "1").unwrap();
        setup.commit().unwrap();
        let mut a = db.write().unwrap();
        let mut b = db.write().unwrap();
        assert_eq!(a.scan(&on_call, Scan::all()).unwrap().len(), 2);
        assert_eq!(b.scan(&on_call, Scan::all()).unwrap().len(), 2);
        a.remove(&on_call, "ann").unwrap();
        b.remove(&on_call, "bob").unwrap();
        a.commit().unwrap();
        match b.commit() {
            Ok(_) => assert!(skew_allowed),
            Err(Error::Conflict) => assert!(!skew_allowed),
            Err(e) => panic!("{e:?}"),
        }
    }
}

#[test]
fn write_targets_conflict_in_both_modes() {
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = options(isolation).memory().unwrap();
        let mut setup = db.write().unwrap();
        let s = setup.create_store("s").unwrap();
        setup.put(&s, "x", "0").unwrap();
        setup.commit().unwrap();

        // Blind puts.
        let mut a = db.write().unwrap();
        let mut b = db.write().unwrap();
        a.put(&s, "x", "a").unwrap();
        b.put(&s, "x", "b").unwrap();
        a.commit().unwrap();
        fails!(b.commit(), Error::Conflict);

        // Removing an absent key is still a write.
        let mut a = db.write().unwrap();
        let mut b = db.write().unwrap();
        a.remove(&s, "absent").unwrap();
        b.remove(&s, "absent").unwrap();
        b.commit().unwrap();
        fails!(a.commit(), Error::Conflict);

        // A to B to A: values are never compared.
        let mut late = db.write().unwrap();
        late.put(&s, "x", "late").unwrap();
        for v in ["b", "a"] {
            let mut tx = db.write().unwrap();
            tx.put(&s, "x", v).unwrap();
            tx.commit().unwrap();
        }
        fails!(late.commit(), Error::Conflict);

        // Lost update through read-modify-write.
        let mut a = db.write().unwrap();
        let mut b = db.write().unwrap();
        let va = a.get(&s, "x").unwrap().unwrap();
        let vb = b.get(&s, "x").unwrap().unwrap();
        a.put(&s, "x", [va, b"+".to_vec()].concat()).unwrap();
        b.put(&s, "x", [vb, b"+".to_vec()].concat()).unwrap();
        a.commit().unwrap();
        fails!(b.commit(), Error::Conflict);

        // A conflicted transaction published nothing.
        let r = db.read().unwrap();
        assert_eq!(r.get(&s, "x").unwrap().unwrap(), b"a+");
        assert_eq!(r.get(&s, "absent").unwrap(), None);
    }
}

#[test]
fn point_reads_conflict_including_aba_and_identical_values() {
    let get = |t: &ReadTransaction, d: &Store| {
        assert_eq!(t.get(d, "x").unwrap().unwrap(), b"v");
    };
    let rows = ["x"];
    // A to B to A.
    assert!(race(
        Isolation::Serializable,
        &rows,
        get,
        &[&[("x", Some("b"))], &[("x", Some("v"))]]
    ));
    // Rewriting the same value.
    assert!(race(
        Isolation::Serializable,
        &rows,
        get,
        &[&[("x", Some("v"))]]
    ));
    // Deleting and recreating.
    assert!(race(
        Isolation::Serializable,
        &rows,
        get,
        &[&[("x", None)], &[("x", Some("v"))]]
    ));
    assert!(!race(
        Isolation::Snapshot,
        &rows,
        get,
        &[&[("x", Some("b"))], &[("x", Some("v"))]]
    ));
    // Absence is observed too, by every point-read form.
    let probes: [fn(&ReadTransaction, &Store); 4] = [
        |t, d| assert!(!t.contains_key(d, "y").unwrap()),
        |t, d| assert!(!t.get_into(d, "y", &mut Vec::new()).unwrap()),
        |t, d| assert_eq!(t.get_many(d, ["x", "y"]).unwrap()[1], None),
        |t, d| assert_eq!(t.get(d, "y").unwrap(), None),
    ];
    for probe in probes {
        exact(&rows, probe, &["y"], &["y\0", "w"]);
    }
    // An unrelated key never conflicts.
    assert!(!race(
        Isolation::Serializable,
        &rows,
        get,
        &[&[("y", Some("b"))]]
    ));
}

#[test]
fn exhausted_ranges_conflict_on_phantoms_and_respect_bounds() {
    let rows = ["b", "d", "f"];
    let full = |q: Scan| {
        move |t: &ReadTransaction, d: &Store| {
            t.scan(d, q.clone()).unwrap();
        }
    };
    exact(
        &rows,
        full(Scan::range("b".."d")),
        &["b", "c", "c\u{ff}"],
        &["a", "d", "e"],
    );
    exact(
        &rows,
        full(Scan::range("b"..="d")),
        &["b", "d"],
        &["a", "d\0"],
    );
    exact(
        &rows,
        full(Scan::range::<&str, _>((Excluded("b"), Unbounded))),
        &["b\0", "z"],
        &["b", "a"],
    );
    exact(
        &rows,
        full(Scan::range(.."c")),
        &["", "a", "b\u{ff}"],
        &["c", "e"],
    );
    exact(
        &rows,
        full(Scan::range("b".."d").reverse()),
        &["c"],
        &["d", "a"],
    );
    // A prefix contains itself and its extensions.
    exact(
        &rows,
        full(Scan::prefix("ab")),
        &["ab", "ab\u{ff}\u{ff}", "ab\0"],
        &["aa\u{ff}", "ac", "a"],
    );
    // Empty and inverted ranges observe nothing.
    exact(&rows, full(Scan::range("d".."b")), &[], &["c", "b", "d"]);
    exact(&rows, full(Scan::range("c".."c")), &[], &["c"]);
    // A limited scan or seek that finds nothing observes its whole range.
    exact(&rows, full(Scan::range("m".."n").limit(1)), &["m"], &["n"]);
    let seek_empty = |t: &ReadTransaction, d: &Store| {
        assert_eq!(t.seek(d, Scan::range("m".."n")).unwrap(), None);
    };
    exact(&rows, seek_empty, &["m", "m5"], &["n", "l"]);
    // Range ABA: insert then remove a phantom.
    let gap = |t: &ReadTransaction, d: &Store| {
        assert!(t.scan(d, Scan::range("c".."d")).unwrap().is_empty());
    };
    assert!(race(
        Isolation::Serializable,
        &rows,
        gap,
        &[&[("c1", Some("x"))], &[("c1", None)]]
    ));
    // Deleting an absent key inside the range is a write to it.
    assert!(race(
        Isolation::Serializable,
        &rows,
        gap,
        &[&[("c2", None)]]
    ));
}

#[test]
fn partial_iteration_observes_exactly_the_returned_prefix() {
    let rows = ["b", "d", "f"];
    // Forward, limit 1: observes the start of the store through "b".
    let first = |t: &ReadTransaction, d: &Store| {
        assert_eq!(t.scan(d, Scan::all().limit(1)).unwrap()[0].0, b"b");
    };
    exact(&rows, first, &["", "a", "b"], &["b\0", "c", "g"]);
    let seek = |t: &ReadTransaction, d: &Store| {
        assert_eq!(t.seek(d, Scan::all()).unwrap().unwrap().0, b"b");
    };
    exact(&rows, seek, &["a", "b"], &["c"]);
    // Reverse, limit 1: observes "f" through the end.
    let last = |t: &ReadTransaction, d: &Store| {
        assert_eq!(
            t.scan(d, Scan::all().reverse().limit(1)).unwrap()[0].0,
            b"f"
        );
    };
    exact(&rows, last, &["f", "f\0", "z"], &["e", "e\u{ff}", "a"]);
    // Reaching a limit at the last row is not exhaustion.
    let exactly = |t: &ReadTransaction, d: &Store| {
        assert_eq!(t.scan(d, Scan::all().limit(3)).unwrap().len(), 3);
    };
    exact(&rows, exactly, &["e", "f"], &["g", "f\0"]);
    let more = |t: &ReadTransaction, d: &Store| {
        assert_eq!(t.scan(d, Scan::all().limit(4)).unwrap().len(), 3);
    };
    exact(&rows, more, &["g"], &[]);
    // A zero limit and an unadvanced cursor observe nothing.
    let zero = |t: &ReadTransaction, d: &Store| {
        assert!(t.scan(d, Scan::all().limit(0)).unwrap().is_empty());
        assert_eq!(t.seek(d, Scan::all().limit(0)).unwrap(), None);
        let _unused = t.cursor(d, Scan::all()).unwrap();
    };
    exact(&rows, zero, &[], &["a", "b", "z"]);
    // Stopping a cursor by hand within the store.
    let two = |t: &ReadTransaction, d: &Store| {
        let mut c = t.key_cursor(d, Scan::range("a"..)).unwrap();
        assert_eq!(c.next().unwrap().unwrap(), b"b");
        assert_eq!(c.next().unwrap().unwrap(), b"d");
    };
    exact(&rows, two, &["a", "c", "d"], &["d\0", "e", "", "f"]);
}

#[test]
fn partial_iteration_across_chunks_ignores_prefetched_rows() {
    let names: Vec<String> = (0..300).map(|i| format!("k{i:03}")).collect();
    let rows: Vec<&str> = names.iter().map(String::as_str).collect();
    let take = |n: usize| {
        move |t: &ReadTransaction, d: &Store| {
            let mut c = t.cursor(d, Scan::all()).unwrap();
            for i in 0..n {
                assert_eq!(
                    c.next().unwrap().unwrap().0,
                    format!("k{i:03}").into_bytes()
                );
            }
        }
    };
    exact(
        &rows,
        take(130),
        &["k129", "k000", "k12"],
        &["k129\0", "k130", "k200", "k299"],
    );
    exact(&rows, take(128), &["k127"], &["k128"]);
    // A leaked cursor still protects everything it returned.
    let leaked = |t: &ReadTransaction, d: &Store| {
        let mut c = t.cursor(d, Scan::all().reverse()).unwrap();
        for _ in 0..5 {
            c.next().unwrap().unwrap();
        }
        std::mem::forget(c);
    };
    exact(&rows, leaked, &["k295", "k299", "k3"], &["k294", "k000"]);
}

#[test]
fn own_pending_rows_bound_observations_and_shadow_snapshot_rows() {
    let db = memory();
    let mut setup = db.write().unwrap();
    let d = setup.create_store("d").unwrap();
    let side = setup.create_store("side").unwrap();
    for k in ["b", "d", "f"] {
        setup.put(&d, k, "v").unwrap();
    }
    setup.commit().unwrap();

    // Own edits shadow snapshot rows in both directions. This writer is
    // dropped, since its complete scans observe the whole store.
    let mut shadow = db.write().unwrap();
    shadow.put(&d, "a", "mine").unwrap();
    shadow.remove(&d, "b").unwrap();
    shadow.put(&d, "d", "changed").unwrap();
    let want = vec![
        (b"a".to_vec(), b"mine".to_vec()),
        (b"d".to_vec(), b"changed".to_vec()),
        (b"f".to_vec(), b"v".to_vec()),
    ];
    assert_eq!(shadow.scan(&d, Scan::all()).unwrap(), want);
    let mut back = want.clone();
    back.reverse();
    assert_eq!(shadow.scan(&d, Scan::all().reverse()).unwrap(), back);
    assert_eq!(
        shadow.seek(&d, Scan::range("b"..)).unwrap(),
        Some(want[1].clone())
    );
    drop(shadow);

    // Limit 1 returns the writer's own "a": the observed span ends there.
    let mut w = db.write().unwrap();
    w.put(&d, "a", "mine").unwrap();
    assert_eq!(w.scan(&d, Scan::all().limit(1)).unwrap()[0].0, b"a");
    // Limit 1 skips the writer's own deletion of "b": the span reaches "d".
    let mut hidden = db.write().unwrap();
    hidden.remove(&d, "b").unwrap();
    assert_eq!(hidden.scan(&d, Scan::all().limit(1)).unwrap()[0].0, b"d");
    let mut other = db.write().unwrap();
    other.put(&d, "c", "x").unwrap();
    other.commit().unwrap();
    w.put(&side, "w", "1").unwrap();
    w.commit().unwrap();
    hidden.put(&side, "h", "1").unwrap();
    fails!(hidden.commit(), Error::Conflict);
    let r = db.read().unwrap();
    assert_eq!(r.get(&d, "a").unwrap().unwrap(), b"mine");
    assert_eq!(r.get(&d, "b").unwrap().unwrap(), b"v");
    assert_eq!(r.get(&d, "c").unwrap().unwrap(), b"x");
}

// ---------------------------------------------------------------------------
// Concurrent writers and journals
// ---------------------------------------------------------------------------

fn memory() -> Database {
    Database::memory().unwrap()
}

#[test]
fn many_active_writers_keep_their_snapshots() {
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = options(isolation).memory().unwrap();
        let mut setup = db.write().unwrap();
        let s = setup.create_store("s").unwrap();
        setup.put(&s, "shared", "0").unwrap();
        setup.commit().unwrap();
        let before = db.read().unwrap();
        let mut writers: Vec<WriteTransaction> = (0..8).map(|_| db.write().unwrap()).collect();
        for (i, w) in writers.iter_mut().enumerate() {
            let own = format!("w{i}");
            assert_eq!(w.get(&s, &own).unwrap(), None);
            assert_eq!(w.get(&s, "shared").unwrap().unwrap(), b"0");
            w.put(&s, &own, [i as u8]).unwrap();
            assert_eq!(w.get(&s, &own).unwrap().unwrap(), [i as u8]);
        }
        let mut last = 0;
        while let Some(w) = writers.pop() {
            let base = w.sequence();
            let receipt = w.commit().unwrap();
            assert!(receipt.sequence() > base && receipt.sequence() > last);
            last = receipt.sequence();
        }
        assert_eq!(before.scan(&s, Scan::all()).unwrap().len(), 1);
        let after = db.read().unwrap();
        assert_eq!(after.keys(&s, Scan::prefix("w")).unwrap().len(), 8);
        assert!(after.sequence() >= last);
    }
}

#[test]
fn journal_appends_are_ordered_by_commit_and_invisible_until_then() {
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = options(isolation).memory().unwrap();
        let mut setup = db.write().unwrap();
        let j = setup.create_journal("j").unwrap();
        let other = setup.create_journal("k").unwrap();
        setup.commit().unwrap();

        let mut a = db.write().unwrap();
        let mut b = db.write().unwrap();
        assert_eq!(a.append(&j, "a0").unwrap(), 0);
        assert_eq!(
            a.append(&other, "a1").unwrap(),
            1,
            "ordinals are transaction-wide"
        );
        assert_eq!(a.append(&j, "a2").unwrap(), 2);
        assert_eq!(b.append(&j, "b0").unwrap(), 0);
        // Only b scans: it commits first, so its observation cannot conflict.
        assert!(b.scan(&j, Scan::all()).unwrap().is_empty());
        fails!(a.drop_store(&j), Error::Invalid(_));
        let rb = b.commit().unwrap();
        let ra = a.commit().unwrap();
        assert!(ra.sequence() > rb.sequence());
        assert!(ra.stamp(3).is_none() && rb.stamp(1).is_none());
        let r = db.read().unwrap();
        let want = vec![
            (rb.stamp(0).unwrap().encode().to_vec(), b"b0".to_vec()),
            (ra.stamp(0).unwrap().encode().to_vec(), b"a0".to_vec()),
            (ra.stamp(2).unwrap().encode().to_vec(), b"a2".to_vec()),
        ];
        assert_eq!(r.scan(&j, Scan::all()).unwrap(), want);
        assert_eq!(
            r.scan(&other, Scan::all()).unwrap(),
            vec![(ra.stamp(1).unwrap().encode().to_vec(), b"a1".to_vec())]
        );
        assert!(rb.stamp(0).unwrap() < ra.stamp(0).unwrap());
        assert!(ra.stamp(0).unwrap() < ra.stamp(1).unwrap());

        // Erase an entry, and refuse ordinary writes to a journal.
        let mut e = db.write().unwrap();
        e.remove(&j, rb.stamp(0).unwrap().encode()).unwrap();
        fails!(e.put(&j, "x", "y"), Error::Invalid(_));
        fails!(e.insert(&j, "x", "y"), Error::Invalid(_));
        fails!(e.apply(&j, [("x", Some("y"))]), Error::Invalid(_));
        fails!(
            e.compare_exchange(&j, "x", None, Some(&b"y"[..])),
            Error::Invalid(_)
        );
        e.commit().unwrap();
        assert_eq!(db.read().unwrap().scan(&j, Scan::all()).unwrap(), want[1..]);
    }
}

#[test]
fn serializable_journal_scan_conflicts_with_a_concurrent_append() {
    // Assumption: appended entries enter the conflict history like any write.
    let db = memory();
    let mut setup = db.write().unwrap();
    let j = setup.create_journal("j").unwrap();
    let side = setup.create_store("side").unwrap();
    setup.commit().unwrap();
    let mut reader = db.write().unwrap();
    assert!(reader.scan(&j, Scan::all()).unwrap().is_empty());
    let mut appender = db.write().unwrap();
    appender.append(&j, "e").unwrap();
    appender.commit().unwrap();
    reader.put(&side, "w", "1").unwrap();
    fails!(reader.commit(), Error::Conflict);
}

#[test]
fn concurrent_commits_produce_consistent_receipts_and_stamps() {
    const THREADS: u8 = 4;
    const COMMITS: u32 = 40;
    let db = memory();
    let mut setup = db.write().unwrap();
    let data = setup.create_store("data").unwrap();
    let journal = setup.create_journal("journal").unwrap();
    setup.commit().unwrap();
    let barrier = Arc::new(Barrier::new(THREADS as usize));
    let threads: Vec<_> = (0..THREADS)
        .map(|t| {
            let (db, data, journal, barrier) =
                (db.clone(), data.clone(), journal.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let mut receipts = Vec::new();
                for i in 0..COMMITS {
                    let mut tx = db.write().unwrap();
                    let base = tx.sequence();
                    tx.put(&data, [t], i.to_be_bytes()).unwrap();
                    tx.append(&journal, [&[t][..], &i.to_be_bytes()].concat())
                        .unwrap();
                    let receipt = tx.commit().unwrap();
                    assert!(receipt.sequence() > base);
                    receipts.push(receipt);
                }
                receipts
            })
        })
        .collect();
    let receipts: Vec<Vec<_>> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    let r = db.read().unwrap();
    let mut sequences = BTreeSet::new();
    for (t, list) in receipts.iter().enumerate() {
        assert!(list.windows(2).all(|w| w[0].sequence() < w[1].sequence()));
        for (i, receipt) in list.iter().enumerate() {
            assert!(
                sequences.insert(receipt.sequence()),
                "duplicate receipt sequence"
            );
            let key = receipt.stamp(0).unwrap().encode();
            let want = [&[t as u8][..], &(i as u32).to_be_bytes()].concat();
            assert_eq!(r.get(&journal, key).unwrap().unwrap(), want);
        }
        assert_eq!(
            r.get(&data, [t as u8]).unwrap().unwrap(),
            (COMMITS - 1).to_be_bytes()
        );
    }
    let entries = r.scan(&journal, Scan::all()).unwrap();
    assert_eq!(entries.len(), THREADS as usize * COMMITS as usize);
    let mut next = [0u32; THREADS as usize];
    for (key, value) in entries {
        let stamp = Stamp::decode(&key).unwrap();
        assert!(sequences.contains(&stamp.sequence()));
        let t = value[0] as usize;
        assert_eq!(
            value[1..],
            next[t].to_be_bytes(),
            "per-thread journal order"
        );
        next[t] += 1;
    }
    assert!(r.sequence() >= *sequences.last().unwrap());
}

#[test]
fn concurrent_increments_lose_no_update() {
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = options(isolation).memory().unwrap();
        let mut setup = db.write().unwrap();
        let s = setup.create_store("s").unwrap();
        setup.put(&s, "n", 0u64.to_be_bytes()).unwrap();
        setup.commit().unwrap();
        let barrier = Arc::new(Barrier::new(4));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let (db, s, barrier) = (db.clone(), s.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    let mut done = 0;
                    for _ in 0..100_000 {
                        if done == 25 {
                            break;
                        }
                        let mut tx = db.write().unwrap();
                        let raw = tx.get(&s, "n").unwrap().unwrap();
                        let n = u64::from_be_bytes(raw.try_into().unwrap());
                        tx.put(&s, "n", (n + 1).to_be_bytes()).unwrap();
                        match tx.commit() {
                            Ok(_) => done += 1,
                            Err(e) if e.is_conflict() => {}
                            Err(e) => panic!("{e:?}"),
                        }
                    }
                    assert_eq!(done, 25);
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let raw = db.read().unwrap().get(&s, "n").unwrap().unwrap();
        assert_eq!(u64::from_be_bytes(raw.try_into().unwrap()), 100);
    }
}

// ---------------------------------------------------------------------------
// Concurrent serializable transactions whose only overlap is in reads
// ---------------------------------------------------------------------------

// These can reach the checks against proposals published in the same group.

#[test]
fn concurrent_range_predicates_keep_a_cap() {
    const CAP: usize = 6;
    let db = memory();
    let mut setup = db.write().unwrap();
    let s = setup.create_store("s").unwrap();
    setup.put(&s, "other", "1").unwrap();
    setup.commit().unwrap();
    let barrier = Arc::new(Barrier::new(4));
    let threads: Vec<_> = (0..4)
        .map(|t| {
            let (db, s, barrier) = (db.clone(), s.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                for attempt in 0..100_000 {
                    let mut tx = db.write().unwrap();
                    if tx.keys(&s, Scan::prefix("slot/")).unwrap().len() >= CAP {
                        return;
                    }
                    tx.put(&s, format!("slot/{t}/{attempt}"), "").unwrap();
                    match tx.commit() {
                        Ok(_) => {}
                        Err(e) if e.is_conflict() => {}
                        Err(e) => panic!("{e:?}"),
                    }
                }
                panic!("no progress");
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let r = db.read().unwrap();
    assert_eq!(r.keys(&s, Scan::prefix("slot/")).unwrap().len(), CAP);
}

#[test]
fn concurrent_point_reads_prevent_write_skew() {
    const ROUNDS: usize = 200;
    let db = memory();
    let mut setup = db.write().unwrap();
    let s = setup.create_store("s").unwrap();
    for r in 0..ROUNDS {
        setup.put(&s, format!("a{r}"), "on").unwrap();
        setup.put(&s, format!("b{r}"), "on").unwrap();
    }
    setup.commit().unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let threads: Vec<_> = [("a", "b"), ("b", "a")]
        .into_iter()
        .map(|(mine, other)| {
            let (db, s, barrier) = (db.clone(), s.clone(), barrier.clone());
            std::thread::spawn(move || {
                for r in 0..ROUNDS {
                    barrier.wait();
                    loop {
                        let mut tx = db.write().unwrap();
                        let theirs = tx.get(&s, format!("{other}{r}")).unwrap();
                        if theirs.as_deref() != Some(&b"on"[..]) {
                            break;
                        }
                        tx.put(&s, format!("{mine}{r}"), "off").unwrap();
                        match tx.commit() {
                            Ok(_) => break,
                            Err(e) if e.is_conflict() => {}
                            Err(e) => panic!("{e:?}"),
                        }
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let r = db.read().unwrap();
    for round in 0..ROUNDS {
        let a = r.get(&s, format!("a{round}")).unwrap().unwrap();
        let b = r.get(&s, format!("b{round}")).unwrap().unwrap();
        assert!(a == b"on" || b == b"on", "round {round}: both went off");
    }
}

// ---------------------------------------------------------------------------
// Catalog, generations and handles
// ---------------------------------------------------------------------------

#[test]
fn store_generations_and_stale_handles() {
    let db = memory();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("s").unwrap();
    tx.put(&s, "a", "1").unwrap();
    tx.commit().unwrap();
    let old = db.read().unwrap();

    // Drop and recreate in one transaction.
    let mut tx = db.write().unwrap();
    tx.drop_store(&s).unwrap();
    fails!(tx.get(&s, "a"), Error::StaleHandle);
    fails!(tx.store("s"), Error::NotFound);
    let s2 = tx.create_store("s").unwrap();
    assert_ne!(s2.id(), s.id());
    assert_eq!(tx.get(&s2, "a").unwrap(), None);
    tx.put(&s2, "b", "2").unwrap();
    tx.commit().unwrap();

    let now = db.read().unwrap();
    fails!(now.get(&s, "a"), Error::StaleHandle);
    fails!(now.scan(&s, Scan::all()), Error::StaleHandle);
    assert_eq!(now.store("s").unwrap().id(), s2.id());
    assert_eq!(
        now.scan(&s2, Scan::all()).unwrap(),
        vec![(b"b".to_vec(), b"2".to_vec())]
    );
    // The old view still reads the old generation, and only through it.
    assert_eq!(old.get(&s, "a").unwrap().unwrap(), b"1");
    assert_eq!(old.store("s").unwrap().id(), s.id());
    fails!(old.get(&s2, "b"), Error::StaleHandle);
    drop(old);

    // Drop in one transaction, recreate in another: the new store is empty.
    let mut tx = db.write().unwrap();
    tx.drop_store(&s2).unwrap();
    tx.commit().unwrap();
    fails!(db.read().unwrap().store("s"), Error::NotFound);
    let mut tx = db.write().unwrap();
    let s3 = tx.create_store("s").unwrap();
    tx.commit().unwrap();
    assert!(
        db.read()
            .unwrap()
            .scan(&s3, Scan::all())
            .unwrap()
            .is_empty()
    );

    // An aborted creation leaves nothing behind.
    let mut tx = db.write().unwrap();
    let tmp = tx.create_store("tmp").unwrap();
    tx.put(&tmp, "x", "y").unwrap();
    drop(tx);
    let r = db.read().unwrap();
    fails!(r.store("tmp"), Error::NotFound);
    fails!(r.get(&tmp, "x"), Error::StaleHandle);

    // A handle from another database never resolves here.
    let other = memory();
    let mut tx = other.write().unwrap();
    let foreign = tx.create_store("s").unwrap();
    tx.commit().unwrap();
    fails!(r.get(&foreign, "b"), Error::StaleHandle);
}

#[test]
fn catalog_changes_are_isolated_and_conflict() {
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = options(isolation).memory().unwrap();
        let mut a = db.write().unwrap();
        let mut b = db.write().unwrap();
        let sa = a.create_store("same").unwrap();
        b.create_store("same").unwrap();
        fails!(a.create_store("same"), Error::AlreadyExists);
        fails!(db.read().unwrap().store("same"), Error::NotFound);
        a.put(&sa, "k", "v").unwrap();
        a.commit().unwrap();
        fails!(b.commit(), Error::Conflict);
        let r = db.read().unwrap();
        assert_eq!(r.store("same").unwrap().id(), sa.id());
        assert_eq!(r.get(&sa, "k").unwrap().unwrap(), b"v");
    }
}

#[test]
fn dropping_a_store_conflicts_with_a_concurrent_write_to_it() {
    // Assumption: a write into a store dropped by a concurrent commit fails
    // rather than publishing unreachable rows.
    let db = memory();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("s").unwrap();
    tx.put(&s, "a", "1").unwrap();
    tx.commit().unwrap();
    let mut writer = db.write().unwrap();
    writer.put(&s, "new", "1").unwrap();
    let mut dropper = db.write().unwrap();
    dropper.drop_store(&s).unwrap();
    dropper.commit().unwrap();
    match writer.commit() {
        Err(Error::Conflict | Error::StaleHandle) => {}
        Err(e) => panic!("{e:?}"),
        Ok(_) => panic!("a write into a dropped store was published"),
    }
    // A serializable drop also conflicts with a row added after its scan.
    let mut tx = db.write().unwrap();
    let s = tx.create_store("t").unwrap();
    tx.commit().unwrap();
    let mut dropper = db.write().unwrap();
    dropper.drop_store(&s).unwrap();
    let mut writer = db.write().unwrap();
    writer.put(&s, "late", "1").unwrap();
    writer.commit().unwrap();
    fails!(dropper.commit(), Error::Conflict);
}

#[test]
fn store_names_kinds_and_managed_stores() {
    let db = memory();
    let mut tx = db.write().unwrap();
    let c = tx.create_store("c").unwrap();
    tx.create_journal("a").unwrap();
    let m = tx.create_managed("b", "format/1").unwrap();
    assert_eq!(m.kind(), StoreKind::Managed);
    fails!(tx.create_store(""), Error::Invalid(_));
    fails!(tx.create_store(&"n".repeat(1025)), Error::Invalid(_));
    tx.create_store(&"n".repeat(1024)).unwrap();
    fails!(tx.create_managed("x", ""), Error::Invalid(_));
    fails!(tx.create_journal("c"), Error::AlreadyExists);
    tx.commit().unwrap();

    let r = db.read().unwrap();
    let listed: Vec<(String, StoreKind)> = r
        .stores()
        .unwrap()
        .map(|(n, k)| (n.to_string(), k))
        .collect();
    assert_eq!(
        listed,
        vec![
            ("a".to_string(), StoreKind::Journal),
            ("b".to_string(), StoreKind::Managed),
            ("c".to_string(), StoreKind::Bytes),
            ("n".repeat(1024), StoreKind::Bytes),
        ]
    );
    fails!(r.store("b"), Error::Managed);
    fails!(r.store("missing"), Error::NotFound);
    assert_eq!(r.managed_store("b", "format/1").unwrap().id(), m.id());
    fails!(r.managed_store("b", "format/2"), Error::Managed);
    fails!(r.managed_store("c", "format/1"), Error::Managed);
    assert_eq!(r.store("c").unwrap().id(), c.id());
}

// ---------------------------------------------------------------------------
// Chunked merging of history, pending edits and long keys
// ---------------------------------------------------------------------------

fn put_all(tx: &mut WriteTransaction, store: &Store, model: &mut Map, rows: Vec<Row>) {
    for (k, v) in rows {
        tx.put(store, &k, &v).unwrap();
        model.insert(k, v);
    }
}

fn remove_all(tx: &mut WriteTransaction, store: &Store, model: &mut Map, keys: Vec<Vec<u8>>) {
    for k in keys {
        tx.remove(store, &k).unwrap();
        model.remove(&k);
    }
}

#[test]
fn chunked_views_merge_history_and_pending_edits() {
    let db = memory();
    let key = |i: usize, tail: &str| format!("k{i:03}{tail}").into_bytes();
    let mut model = Map::new();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("c").unwrap();
    let rows = (0..300)
        .map(|i| {
            let v = if i % 37 == 0 {
                vec![i as u8; 40_000]
            } else {
                format!("v{i}").into_bytes()
            };
            (key(i, ""), v)
        })
        .collect();
    put_all(&mut tx, &s, &mut model, rows);
    tx.commit().unwrap();
    let old = db.read().unwrap();
    let old_model = model.clone();

    // Hide more than a whole chunk, rewrite some rows and interleave new ones.
    let mut tx = db.write().unwrap();
    remove_all(
        &mut tx,
        &s,
        &mut model,
        (0..140).map(|i| key(i, "")).collect(),
    );
    let rows = (140..300)
        .step_by(3)
        .map(|i| (key(i, ""), format!("w{i}").into_bytes()))
        .collect();
    put_all(&mut tx, &s, &mut model, rows);
    put_all(
        &mut tx,
        &s,
        &mut model,
        (0..50).map(|i| (key(i * 6, "a"), vec![7; 30])).collect(),
    );
    tx.commit().unwrap();
    let mid = db.read().unwrap();
    let mid_model = model.clone();

    let mut w = db.write().unwrap();
    let mut pending = model.clone();
    remove_all(
        &mut w,
        &s,
        &mut pending,
        (141..300)
            .filter(|i| i % 5 != 0)
            .map(|i| key(i, ""))
            .collect(),
    );
    put_all(
        &mut w,
        &s,
        &mut pending,
        (0..200).map(|i| (key(i, "b"), vec![1; 300])).collect(),
    );

    let extra = [
        Query::range(Included(key(100, "")), Excluded(key(200, ""))),
        Query::range(Excluded(key(140, "")), Included(key(260, "b"))).lim(129),
        Query::prefix(b"k1"),
        Query::prefix(b"k15"),
        Query::prefix(b"k"),
        Query::range(Included(key(299, "z")), Unbounded),
    ];
    check_queries(&old, &s, &old_model, &extra, "history");
    check_queries(&mid, &s, &mid_model, &extra, "middle");
    check_queries(&w, &s, &pending, &extra, "pending");

    // Cursors keep their snapshot while another transaction commits.
    let mut c = old.cursor(&s, Scan::all()).unwrap();
    let mut pc = w.key_cursor(&s, Scan::all().reverse()).unwrap();
    let want: Vec<Row> = old_model
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let want_pending: Vec<Vec<u8>> = pending.keys().rev().cloned().collect();
    for i in 0..10 {
        assert!(c.next().unwrap().unwrap() == want[i]);
        assert_eq!(pc.next().unwrap().unwrap(), want_pending[i]);
    }
    let mut t2 = db.write().unwrap();
    let mut latest = model.clone();
    remove_all(
        &mut t2,
        &s,
        &mut latest,
        (150..300).map(|i| key(i, "")).collect(),
    );
    put_all(
        &mut t2,
        &s,
        &mut latest,
        vec![(key(0, ""), b"back".to_vec()), (key(299, "c"), vec![])],
    );
    t2.commit().unwrap();
    let rest: Vec<Row> = c.map(Result::unwrap).collect();
    assert!(rest == want[10..], "history cursor changed after a commit");
    let rest: Vec<Vec<u8>> = pc.map(Result::unwrap).collect();
    assert_eq!(
        rest,
        want_pending[10..],
        "pending cursor changed after a commit"
    );
    check_queries(&db.read().unwrap(), &s, &latest, &extra, "latest");
    check_queries(&old, &s, &old_model, &extra, "history after commit");
    drop(w);
}

#[test]
fn long_keys_at_segment_boundaries() {
    let db = memory();
    let mut keys = Vec::new();
    for len in [
        1,
        751,
        752,
        753,
        1519,
        1520,
        1521,
        2288,
        MAX_KEY_SIZE - 1,
        MAX_KEY_SIZE,
    ] {
        for last in [0u8, b'K', b'L', 0xff] {
            let mut k = vec![b'L'; len - 1];
            k.push(last);
            keys.push(k);
        }
    }
    for tail in [&[0u8][..], &b"L"[..], &[0xffu8][..], &[b'L'; 800][..]] {
        keys.push([&[b'L'; 752][..], tail].concat());
    }
    let mut model = Map::new();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("long").unwrap();
    let rows = keys
        .iter()
        .enumerate()
        .map(|(i, k)| {
            (
                k.clone(),
                vec![i as u8; [0, 983, 984, 985, 4096, 9000][i % 6]],
            )
        })
        .collect();
    put_all(&mut tx, &s, &mut model, rows);
    tx.commit().unwrap();
    let old = db.read().unwrap();
    let old_model = model.clone();

    let mut tx = db.write().unwrap();
    remove_all(
        &mut tx,
        &s,
        &mut model,
        keys.iter().step_by(3).cloned().collect(),
    );
    let rows = keys
        .iter()
        .skip(1)
        .step_by(4)
        .map(|k| (k.clone(), b"new".to_vec()))
        .collect();
    put_all(&mut tx, &s, &mut model, rows);
    tx.commit().unwrap();

    let mut w = db.write().unwrap();
    let mut pending = model.clone();
    remove_all(
        &mut w,
        &s,
        &mut pending,
        keys.iter().skip(2).step_by(5).cloned().collect(),
    );
    let rows = keys
        .iter()
        .filter(|k| k.len() < MAX_KEY_SIZE)
        .map(|k| ([&k[..], &b"+"[..]].concat(), vec![3; 990]))
        .step_by(2)
        .collect();
    put_all(&mut w, &s, &mut pending, rows);

    let mut extra = Vec::new();
    for n in [751, 752, 753, 1520, MAX_KEY_SIZE - 1, MAX_KEY_SIZE] {
        let p = vec![b'L'; n];
        extra.push(Query::prefix(&p));
        extra.push(Query::range(Included(p.clone()), Unbounded).lim(3));
        if n < MAX_KEY_SIZE {
            let end = [&p[..], &b"\xff"[..]].concat();
            extra.push(Query::range(Excluded(p.clone()), Excluded(end)));
        }
        extra.push(Query::range(Unbounded, Included(p)));
    }
    check_queries(&old, &s, &old_model, &extra, "long history");
    check_queries(&db.read().unwrap(), &s, &model, &extra, "long latest");
    check_queries(&w, &s, &pending, &extra, "long pending");
    for k in keys.iter().chain([vec![b'L'; 752 + 3]].iter()) {
        assert_eq!(w.get(&s, k).unwrap().as_ref(), pending.get(k));
        assert_eq!(old.contains_key(&s, k).unwrap(), old_model.contains_key(k));
    }

    let big = vec![b'L'; MAX_KEY_SIZE + 1];
    fails!(w.put(&s, &big, b"v"), Error::Limit(_));
    fails!(w.remove(&s, &big), Error::Limit(_));
    fails!(old.get(&s, &big), Error::Limit(_));
    fails!(old.contains_key(&s, &big), Error::Limit(_));
    fails!(old.cursor(&s, Scan::range(big.clone()..)), Error::Limit(_));
    fails!(old.scan(&s, Scan::range(..=big.clone())), Error::Limit(_));
    fails!(old.keys(&s, Scan::prefix(&big)), Error::Limit(_));
    fails!(w.apply(&s, [(big.clone(), None::<&[u8]>)]), Error::Limit(_));
}

#[test]
fn values_at_size_limits() {
    let db = memory();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("v").unwrap();
    tx.put(&s, "empty", b"").unwrap();
    let large: Vec<u8> = (0..(1 << 20) + 7).map(|i| (i * 7) as u8).collect();
    tx.put(&s, "large", &large).unwrap();
    for n in [983, 984, 985, 4095, 4096, 4097] {
        tx.put(&s, format!("n{n}"), vec![n as u8; n]).unwrap();
    }
    fails!(
        tx.put(&s, "huge", vec![0u8; MAX_VALUE_SIZE + 1]),
        Error::Limit(_)
    );
    tx.commit().unwrap();
    let r = db.read().unwrap();
    assert_eq!(r.get(&s, "empty").unwrap(), Some(Vec::new()));
    assert!(r.contains_key(&s, "empty").unwrap());
    assert_eq!(r.get(&s, "missing").unwrap(), None);
    assert_eq!(r.get(&s, "large").unwrap().unwrap(), large);
    assert_eq!(r.get(&s, "huge").unwrap(), None);
    for n in [983, 984, 985, 4095, 4096, 4097] {
        assert_eq!(
            r.get(&s, format!("n{n}")).unwrap().unwrap(),
            vec![n as u8; n]
        );
    }
    let keys = r.keys(&s, Scan::all()).unwrap();
    assert_eq!(keys.len(), 8);

    // Rows larger than a cursor's chunk budget, through the latest view, an
    // old view and a writer's pending edits.
    let mut model: Map = keys
        .iter()
        .map(|k| (k.clone(), r.get(&s, k).unwrap().unwrap()))
        .collect();
    let old_model = model.clone();
    let mut tx = db.write().unwrap();
    let replaced: Vec<u8> = large.iter().rev().copied().collect();
    put_all(
        &mut tx,
        &s,
        &mut model,
        vec![
            (b"large".to_vec(), replaced),
            (b"m".to_vec(), vec![9; 300_000]),
        ],
    );
    tx.commit().unwrap();
    let mut w = db.write().unwrap();
    let mut pending = model.clone();
    put_all(
        &mut w,
        &s,
        &mut pending,
        vec![(b"o".to_vec(), vec![8; 200_000])],
    );
    remove_all(&mut w, &s, &mut pending, vec![b"m".to_vec()]);
    check_queries(&r, &s, &old_model, &[], "large history");
    check_queries(&db.read().unwrap(), &s, &model, &[], "large latest");
    check_queries(&w, &s, &pending, &[], "large pending");
}

// ---------------------------------------------------------------------------
// Persistence, positions and memory-only behaviour
// ---------------------------------------------------------------------------

#[test]
fn memory_databases_refuse_durable_operations() {
    let db = memory();
    let mut tx = db.write().unwrap();
    let j = tx.create_journal("j").unwrap();
    tx.append(&j, "x").unwrap();
    let receipt = tx.commit().unwrap();
    assert_eq!(receipt.durability(), Durability::Volatile);
    fails!(db.read_durable(), Error::MemoryOnly);
    fails!(db.sync(), Error::MemoryOnly);
    fails!(db.checkpoint(), Error::MemoryOnly);
    for durability in [Durability::Process, Durability::Durable] {
        let mut tx = db.write().unwrap();
        tx.append(&j, "y").unwrap();
        fails!(tx.commit_with(durability), Error::MemoryOnly);
    }
    let mut tx = db.write().unwrap();
    tx.append(&j, "z").unwrap();
    tx.commit_with(Durability::Volatile).unwrap();
    let r = db.read().unwrap();
    assert_eq!(r.keys(&j, Scan::all()).unwrap().len(), 2);
    assert!(r.durable_position().is_none());
    let position = Position::decode(&[[1u8; 16].as_slice(), &0u64.to_be_bytes()].concat()).unwrap();
    fails!(r.since(&j, position), Error::Invalid(_));
}

#[test]
fn journal_resumes_after_a_durable_position() {
    let dir = scratch();
    let path = dir.path().join("db");
    assert!(Database::open(&path).is_err(), "opened a missing database");
    let db = Database::create(&path).unwrap();
    let mut tx = db.write().unwrap();
    let j = tx.create_journal("j").unwrap();
    let b = tx.create_store("b").unwrap();
    tx.append(&j, "e0").unwrap();
    let first = tx.commit().unwrap();
    assert_eq!(first.durability(), Durability::Durable);

    let snap = db.read_durable().unwrap();
    let p = snap
        .durable_position()
        .expect("durable read has a position");
    assert_eq!(p.database(), snap.database_id());
    assert_eq!(p.sequence(), snap.sequence());
    assert!(p.sequence() >= first.sequence());
    assert_eq!(Position::decode(&p.encode()).unwrap(), p);
    assert_eq!(p.after(), (p.sequence() + 1).to_be_bytes());

    let mut tx = db.write().unwrap();
    tx.append(&j, "e1").unwrap();
    tx.append(&j, "e2").unwrap();
    tx.put(&b, "k", "v").unwrap();
    let second = tx.commit().unwrap();
    let later = db.read_durable().unwrap();
    assert!(later.sequence() >= second.sequence());
    let rows: Vec<Row> = later.since(&j, p).unwrap().map(Result::unwrap).collect();
    assert_eq!(
        rows,
        vec![
            (second.stamp(0).unwrap().encode().to_vec(), b"e1".to_vec()),
            (second.stamp(1).unwrap().encode().to_vec(), b"e2".to_vec()),
        ]
    );
    assert_eq!(snap.since(&j, p).unwrap().count(), 0);
    assert_eq!(snap.scan(&j, Scan::all()).unwrap().len(), 1);
    fails!(later.since(&b, p), Error::Invalid(_));
    let mut foreign = p.encode();
    foreign[0] ^= 1;
    fails!(
        later.since(&j, Position::decode(&foreign).unwrap()),
        Error::Invalid(_)
    );
    let mut future = p.encode();
    future[16..].copy_from_slice(&(later.sequence() + 1).to_be_bytes());
    fails!(
        later.since(&j, Position::decode(&future).unwrap()),
        Error::Invalid(_)
    );
    drop((snap, later));

    // Replace one populated store and drop another before restarting.
    let mut tx = db.write().unwrap();
    let gone = tx.create_store("gone").unwrap();
    tx.put(&gone, "x", "1").unwrap();
    tx.commit().unwrap();
    let mut tx = db.write().unwrap();
    tx.drop_store(&b).unwrap();
    let b2 = tx.create_store("b").unwrap();
    tx.put(&b2, "fresh", "1").unwrap();
    tx.drop_store(&gone).unwrap();
    tx.commit().unwrap();

    // The identity, positions and current generations survive a restart.
    let id = db.read().unwrap().database_id();
    drop(db);
    let db = Database::open(&path).unwrap();
    let r = db.read_durable().unwrap();
    assert_eq!(r.database_id(), id);
    let j = r.store("j").unwrap();
    assert_eq!(r.since(&j, p).unwrap().count(), 2);
    let b = r.store("b").unwrap();
    assert_eq!(b.id(), b2.id());
    assert_eq!(
        r.scan(&b, Scan::all()).unwrap(),
        vec![(b"fresh".to_vec(), b"1".to_vec())]
    );
    fails!(r.store("gone"), Error::NotFound);
    let names: Vec<String> = r.stores().unwrap().map(|(n, _)| n.to_string()).collect();
    assert_eq!(names, ["b", "j"]);
}

#[test]
fn positions_and_stamps_encode_in_order() {
    let mut raw = [7u8; 24];
    raw[16..].copy_from_slice(&41u64.to_be_bytes());
    let p = Position::decode(&raw).unwrap();
    assert_eq!((p.database(), p.sequence()), ([7; 16], 41));
    assert_eq!(p.encode(), raw);
    assert_eq!(p.after(), 42u64.to_be_bytes());
    fails!(Position::decode(&raw[..23]), Error::Invalid(_));
    fails!(
        Position::decode(&[[0u8; 16], [0u8; 16]].concat()[..24]),
        Error::Invalid(_)
    );
    let mut last = [1u8; 24];
    last[16..].fill(0xff);
    fails!(Position::decode(&last), Error::Invalid(_));

    fails!(Stamp::decode(&[1; 11]), Error::Invalid(_));
    fails!(Stamp::decode(&[0; 12]), Error::Invalid(_));
    fails!(Stamp::decode(&[0xff; 12]), Error::Invalid(_));
    let mut rng = Rng(9);
    let mut stamps = Vec::new();
    for _ in 0..200 {
        let mut raw = [0u8; 12];
        raw[..8].copy_from_slice(&(1 + rng.below(4) as u64).to_be_bytes());
        raw[8..].copy_from_slice(&(rng.next() as u32 % 3).to_be_bytes());
        let stamp = Stamp::decode(&raw).unwrap();
        assert_eq!(stamp.encode(), raw);
        stamps.push(stamp);
    }
    for a in &stamps {
        for b in &stamps {
            assert_eq!(a.cmp(b), a.encode().cmp(&b.encode()));
        }
    }
}

// ---------------------------------------------------------------------------
// Budgets and release of transaction resources
// ---------------------------------------------------------------------------

#[test]
fn views_are_released_by_drop_commit_and_conflict() {
    let mut o = Options::default();
    o.max_views = 4;
    let db = o.memory().unwrap();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("s").unwrap();
    tx.commit().unwrap();
    for i in 0..50u32 {
        let r = db.read().unwrap();
        let mut a = db.write().unwrap();
        let mut b = db.write().unwrap();
        a.put(&s, "k", i.to_be_bytes()).unwrap();
        b.put(&s, "k", i.to_be_bytes()).unwrap();
        a.commit().unwrap();
        fails!(b.commit(), Error::Conflict);
        drop(r);
        let w = db.write().unwrap();
        drop(w);
    }
    let held: Vec<ReadTransaction> = (0..4).map(|_| db.read().unwrap()).collect();
    fails!(db.read(), Error::Pressure(_));
    fails!(db.write(), Error::Pressure(_));
    drop(held);
    let _ok = db.write().unwrap();

    fails!(
        options_with(|o| o.max_views = 0).memory(),
        Error::Invalid(_)
    );
    fails!(
        options_with(|o| o.dirty_bytes = 0).memory(),
        Error::Invalid(_)
    );
}

fn options_with(f: impl FnOnce(&mut Options)) -> Options {
    let mut o = Options::default();
    f(&mut o);
    o
}

#[test]
fn staging_budgets_are_charged_and_released() {
    let db = options_with(|o| {
        o.staging_bytes = 250_000;
        o.transaction_bytes = 200_000;
    })
    .memory()
    .unwrap();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("s").unwrap();
    tx.commit().unwrap();
    let value = |i: usize| vec![i as u8; 150_000];
    for i in 0..60 {
        let mut w = db.write().unwrap();
        assert_eq!(w.staged_bytes(), 0);
        w.put(&s, "k", value(i)).unwrap();
        assert!(w.staged_bytes() >= 150_000);
        match i % 3 {
            0 => drop(w),
            1 => {
                w.commit().unwrap();
            }
            _ => {
                let mut other = db.write().unwrap();
                other.put(&s, "k", "x").unwrap();
                other.commit().unwrap();
                fails!(w.commit(), Error::Conflict);
            }
        }
    }
    // Per-transaction limit: a refused edit leaves the patch intact.
    let mut w = db.write().unwrap();
    w.put(&s, "a", vec![1; 100_000]).unwrap();
    fails!(w.put(&s, "b", vec![2; 150_000]), Error::Limit(_));
    fails!(
        w.apply(
            &s,
            [("c", Some(vec![3; 60_000])), ("d", Some(vec![4; 60_000]))]
        ),
        Error::Limit(_)
    );
    assert_eq!(w.get(&s, "a").unwrap().unwrap().len(), 100_000);
    assert_eq!(w.get(&s, "b").unwrap(), None);
    assert_eq!(w.get(&s, "c").unwrap(), None);
    // Shared budget: two large writers cannot both stage.
    let mut v = db.write().unwrap();
    fails!(v.put(&s, "e", vec![5; 199_000]), Error::Pressure(_));
    drop(w);
    v.put(&s, "e", vec![5; 199_000]).unwrap();
    v.commit().unwrap();
}

#[test]
fn edit_count_limit() {
    let db = options_with(|o| o.max_edits = 4).memory().unwrap();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("s").unwrap();
    let j = tx.create_journal("j").unwrap();
    tx.commit().unwrap();
    let mut w = db.write().unwrap();
    for k in ["a", "b", "c"] {
        w.put(&s, k, "1").unwrap();
    }
    w.append(&j, "x").unwrap();
    fails!(w.put(&s, "d", "1"), Error::Limit(_));
    fails!(w.append(&j, "y"), Error::Limit(_));
    w.put(&s, "a", "2").unwrap();
    w.remove(&s, "b").unwrap();
    w.commit().unwrap();

    let mut w = db.write().unwrap();
    w.apply(&s, (0..4).map(|i| (format!("k{i}"), Some("v"))))
        .unwrap();
    w.commit().unwrap();
    let mut w = db.write().unwrap();
    fails!(w.drop_store(&s), Error::Limit(_));
    assert_eq!(w.keys(&s, Scan::all()).unwrap().len(), 6);
}

#[test]
fn expired_views_refuse_reads() {
    let db = options_with(|o| o.view_lifetime = Some(Duration::ZERO))
        .memory()
        .unwrap();
    match db.read() {
        Err(Error::Expired) => {}
        Err(e) => panic!("{e:?}"),
        Ok(r) => fails!(r.store("s"), Error::Expired),
    }
}
