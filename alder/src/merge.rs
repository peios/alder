//! Bounded, restartable reads of the rows a transaction sees.
//!
//! A view merges three layers, highest first: the transaction's own staged
//! writes, the old values that [`History`] retains for its snapshot, and the
//! current tree. A `None` in either upper layer hides the key.
//!
//! Each call is stateless and takes nothing from the previous one but the
//! resume key, so writers may replace the current tree between calls. Without
//! upper-layer keys ("shadows") in range, one tree scan answers. Otherwise the
//! tree's keys are read first, bounded like the output, and a capped read
//! fixes the call's horizon at its last key. Shadows are gathered only up to
//! that horizon, and a capped gather moves it back to its last shadow. Every
//! key up to the horizon is then resolved from all three layers together, so a
//! key is never half covered and nothing past the horizon is consumed.
use crate::format::{Bytes, Changes};
use crate::history::History;
use crate::pager::Pager;
use crate::range::Interval;
use crate::tree::{Chunk, Row, Tree};
use crate::{Error, Result};
use std::cmp::Ordering;
use std::iter::Peekable;

/// One chunk of visible rows.
///
/// `resume` is `None` when the range is exhausted. Otherwise it is the last
/// key this call resolved, which may follow the last returned row, or stand
/// alone when every resolved key was hidden. Continue with
/// [`Interval::advance`] in the same direction.
pub(crate) struct Batch {
    pub(crate) rows: Vec<Row>,
    pub(crate) resume: Option<Bytes>,
}

/// A key the upper layers decide, with its visible value or `None` if hidden.
type Shadow = (Bytes, Option<Bytes>);

/// Read the next chunk of `range` as seen at `history`'s snapshot, if any, with
/// `own` writes applied on top. Keys and range bounds are full internal keys.
///
/// The result holds at most `chunk.rows` rows and stops after the first row
/// whose cumulative key and value bytes reach `chunk.bytes`. Values are empty
/// for `keys_only`. One call resolves at most `chunk.rows` shadowed keys and
/// reads at most `chunk.rows` tree keys, whether or not they are visible, and
/// loads values only for rows it returns.
///
/// The history horizon also bounds work on entries that are still needed
/// by older views but irrelevant to this one.
pub(crate) fn batch(
    tree: &Tree,
    pager: &Pager,
    history: Option<(&History, u64)>,
    own: Option<&Changes>,
    range: &Interval,
    chunk: Chunk,
) -> Result<Batch> {
    // `BTreeMap::range` panics on inverted bounds, so this check comes first.
    if chunk.rows == 0 || range.empty() {
        return Ok(Batch {
            rows: Vec::new(),
            resume: None,
        });
    }
    let cut = history.and_then(|(h, s)| h.horizon(s, range, chunk.reverse));
    let clipped;
    let range = if let Some(edge) = &cut {
        clipped = range.through(edge.clone(), chunk.reverse);
        &clipped
    } else {
        range
    };
    let mut batch = window(tree, pager, history, own, range, chunk)?;
    if batch.resume.is_none() {
        batch.resume = cut;
    }
    Ok(batch)
}

fn window(
    tree: &Tree,
    pager: &Pager,
    history: Option<(&History, u64)>,
    own: Option<&Changes>,
    range: &Interval,
    chunk: Chunk,
) -> Result<Batch> {
    let mine = own.is_some_and(|c| c.range::<[u8], _>(range.bounds()).next().is_some());
    let old = history.is_some_and(|(h, s)| h.touched(s, range));
    if !mine && !old {
        // Latest data, or no change in range: the tree answers alone.
        return values(tree, pager, range, chunk);
    }
    // Only keys: a value is loaded once a tree row is known to be visible
    // and returned, never for one that a shadow replaces.
    let keys = Chunk {
        keys_only: true,
        ..chunk
    };
    let mut tree_rows = tree.scan(pager, range, keys)?;
    let (mut window, mut truncated) = (range.clone(), false);
    if full(&tree_rows, keys) {
        // Keys past the last tree row are unknown to this call, so neither
        // gather nor resolve them.
        let edge = Bytes::from(tree_rows.last().unwrap().0.as_slice());
        window = range.through(edge, chunk.reverse);
        truncated = true;
    }
    let (shadows, more) = gather(history, own, &window, chunk);
    if more {
        let edge = &shadows.last().unwrap().0;
        let keep = tree_rows.partition_point(|(k, _)| order(k, edge, chunk.reverse).is_le());
        tree_rows.truncate(keep);
        truncated = true;
    }
    if shadows.is_empty() {
        // Nothing loses within the window: read its values in one pass. If
        // the window ends at a capped key read, the same rows with values
        // reach the same row count or more bytes, so this read is full too.
        debug_assert!(!more);
        return values(tree, pager, &window, chunk);
    }
    resolve(tree, pager, &mut tree_rows, &shadows, truncated, chunk)
}

/// The tree's rows alone. A read that may have stopped at a cap resumes.
fn values(tree: &Tree, pager: &Pager, range: &Interval, chunk: Chunk) -> Result<Batch> {
    let rows = tree.scan(pager, range, chunk)?;
    let resume = match rows.last() {
        Some((k, _)) if full(&rows, chunk) => Some(Bytes::from(k.as_slice())),
        _ => None,
    };
    Ok(Batch { rows, resume })
}

/// Whether a scan that returned `rows` may have stopped at a cap.
fn full(rows: &[Row], chunk: Chunk) -> bool {
    if rows.is_empty() {
        return false;
    }
    let bytes = rows
        .iter()
        .fold(0usize, |n, (k, v)| n.saturating_add(k.len() + v.len()));
    rows.len() >= chunk.rows || bytes >= chunk.bytes
}

/// Compare keys in iteration order.
fn order(a: &[u8], b: &[u8], reverse: bool) -> Ordering {
    if reverse { b.cmp(a) } else { a.cmp(b) }
}

fn directed<'a, T>(
    items: impl DoubleEndedIterator<Item = T> + 'a,
    reverse: bool,
) -> Peekable<Box<dyn Iterator<Item = T> + 'a>> {
    let items: Box<dyn Iterator<Item = T> + 'a> = match reverse {
        true => Box::new(items.rev()),
        false => Box::new(items),
    };
    items.peekable()
}

/// The next shadowed keys in iteration order, own writes winning, and whether
/// any remain past them. Stops like the output: after `chunk.rows` keys, or
/// after the first to bring key bytes plus visible value bytes to `chunk.bytes`.
fn gather(
    history: Option<(&History, u64)>,
    own: Option<&Changes>,
    range: &Interval,
    chunk: Chunk,
) -> (Vec<Shadow>, bool) {
    let reverse = chunk.reverse;
    let mut old = directed(
        history.into_iter().flat_map(|(h, s)| h.overlay(s, range)),
        reverse,
    );
    let mut new = directed(
        own.into_iter()
            .flat_map(|c| c.range::<[u8], _>(range.bounds()))
            .map(|(k, v)| (k, v.as_ref())),
        reverse,
    );
    let mut out = Vec::new();
    let mut bytes = 0usize;
    loop {
        let step = match (old.peek(), new.peek()) {
            (None, None) => return (out, false),
            (Some(a), Some(b)) => order(a.0, b.0, reverse),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
        };
        if out.len() >= chunk.rows || (!out.is_empty() && bytes >= chunk.bytes) {
            return (out, true);
        }
        let (key, value) = match step {
            Ordering::Less => old.next().unwrap(),
            Ordering::Greater => new.next().unwrap(),
            Ordering::Equal => {
                old.next();
                new.next().unwrap()
            }
        };
        let shown = value.filter(|_| !chunk.keys_only).map_or(0, |v| v.len());
        bytes = bytes.saturating_add(key.len() + shown);
        out.push((key.clone(), value.cloned()));
    }
}

/// The last key resolved, kept where it already lives.
#[derive(Clone, Copy)]
enum Last {
    Shadow(usize),
    Row(usize),
}

/// Merge tree keys and shadows, both in iteration order and within the horizon.
fn resolve(
    tree: &Tree,
    pager: &Pager,
    tree_rows: &mut [Row],
    shadows: &[Shadow],
    mut truncated: bool,
    chunk: Chunk,
) -> Result<Batch> {
    let reverse = chunk.reverse;
    let (mut i, mut j) = (0, 0);
    let mut rows: Vec<Row> = Vec::new();
    let mut bytes = 0usize;
    let mut last = None;
    while i < tree_rows.len() || j < shadows.len() {
        if rows.len() >= chunk.rows || (!rows.is_empty() && bytes >= chunk.bytes) {
            truncated = true;
            break;
        }
        let step = match (tree_rows.get(i), shadows.get(j)) {
            (Some(t), Some(s)) => order(&t.0, &s.0, reverse),
            (Some(_), None) => Ordering::Less,
            _ => Ordering::Greater,
        };
        let row = if step.is_lt() {
            let key = std::mem::take(&mut tree_rows[i].0);
            i += 1;
            let mut value = Vec::new();
            if !chunk.keys_only && !tree.get_into(pager, &key, &mut value)? {
                return Err(Error::Corrupt("tree row vanished during a read"));
            }
            last = Some(Last::Row(rows.len()));
            Some((key, value))
        } else {
            // The shadow wins, and an equal tree key is consumed with it.
            i += usize::from(step.is_eq());
            let (key, value) = &shadows[j];
            last = Some(Last::Shadow(j));
            j += 1;
            value.as_ref().map(|v| {
                let value = match chunk.keys_only {
                    true => Vec::new(),
                    false => v.to_vec(),
                };
                (key.to_vec(), value)
            })
        };
        if let Some(row) = row {
            bytes = bytes.saturating_add(row.0.len() + row.1.len());
            rows.push(row);
        }
    }
    let resume = match last.filter(|_| truncated) {
        None => None,
        Some(Last::Shadow(n)) => Some(shadows[n].0.clone()),
        Some(Last::Row(n)) => Some(Bytes::from(rows[n].0.as_slice())),
    };
    Ok(Batch { rows, resume })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};
    use std::ops::Bound;
    use std::sync::Arc;

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn chance(&mut self, percent: usize) -> bool {
            self.below(100) < percent
        }
    }

    type Map = BTreeMap<Vec<u8>, Vec<u8>>;

    fn bytes(b: &[u8]) -> Bytes {
        Arc::from(b)
    }

    /// Short keys, a sparse numbered run, and long keys around the 768-byte
    /// suffix segment, nested twice, sharing their prefixes.
    fn pool() -> Vec<Vec<u8>> {
        let mut keys: Vec<Vec<u8>> = [
            &b""[..],
            b"\0",
            b"a",
            b"ab",
            b"b",
            b"b\0",
            b"c",
            b"cc",
            b"d",
            b"\xff",
            b"\xff\xff",
        ]
        .iter()
        .map(|k| k.to_vec())
        .collect();
        keys.extend((0..40).map(|n| format!("k{:03}", n * 7).into_bytes()));
        let p = vec![b'p'; 768];
        for tail in [&b""[..], b"\0", b"a", b"b"] {
            keys.push([&p, tail].concat());
            keys.push([&p, &p, tail].concat());
        }
        keys.push(vec![b'p'; 767]);
        keys.push(vec![b'p'; 769]);
        keys.push([&p, &b"a"[..], &vec![b'q'; 900]].concat());
        keys.push(vec![b'z'; 2000]);
        keys
    }

    fn probes(pool: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let mut extra: Vec<Vec<u8>> = [&b"aa"[..], b"bb", b"k1", b"k100", b"o", b"z"]
            .iter()
            .map(|k| k.to_vec())
            .collect();
        extra.push([&vec![b'p'; 768][..], b"\0\0"].concat());
        extra.extend_from_slice(pool);
        extra
    }

    fn value(rng: &mut Rng) -> Option<Vec<u8>> {
        match rng.below(6) {
            0 | 1 => None,
            2 => Some(Vec::new()),
            3 => Some(vec![b'v'; 2000]),
            _ => Some(format!("v{}", rng.below(1000)).into_bytes()),
        }
    }

    fn interval(rng: &mut Rng, probes: &[Vec<u8>]) -> Interval {
        let bound = |rng: &mut Rng| {
            let key = bytes(&probes[rng.below(probes.len())]);
            match rng.below(4) {
                0 => Bound::Unbounded,
                1 => Bound::Included(key),
                _ => Bound::Excluded(key),
            }
        };
        if rng.chance(10) {
            return Interval::prefix(&probes[rng.below(probes.len())]);
        }
        Interval {
            low: bound(rng),
            high: bound(rng),
        }
    }

    fn inside(range: &Interval, key: &[u8]) -> bool {
        !range.before(key) && !range.after(key)
    }

    /// The current tree and its history, with a model of every state.
    struct Db {
        pager: Pager,
        tree: Tree,
        history: History,
        current: Map,
        end: u64,
    }

    impl Db {
        fn new() -> Self {
            Self {
                pager: Pager::new(None, 0),
                tree: Tree::default(),
                history: History::default(),
                current: Map::new(),
                end: 0,
            }
        }

        /// Publish one group; `views` are the protected snapshots.
        fn commit(&mut self, edits: &BTreeMap<Vec<u8>, Option<Vec<u8>>>, views: &BTreeSet<u64>) {
            let mut before = Changes::new();
            let mut after = Changes::new();
            for (k, v) in edits {
                before.insert(bytes(k), self.current.get(k).map(|v| bytes(v)));
                after.insert(bytes(k), v.as_deref().map(bytes));
                match v {
                    Some(v) => self.current.insert(k.clone(), v.clone()),
                    None => self.current.remove(k),
                };
            }
            self.tree = self.tree.edit(&self.pager, &after).unwrap().tree;
            self.end += 1;
            let newest = views.range(..self.end).next_back().copied();
            self.history.publish(newest, self.end, before);
        }

        fn random_commit(&mut self, rng: &mut Rng, pool: &[Vec<u8>], views: &BTreeSet<u64>) {
            let mut edits = BTreeMap::new();
            for _ in 0..1 + rng.below(8) {
                edits.insert(pool[rng.below(pool.len())].clone(), value(rng));
            }
            self.commit(&edits, views);
        }
    }

    fn expected(view: &Map, own: &Changes, range: &Interval, chunk: Chunk) -> Vec<Row> {
        let mut seen = view.clone();
        for (k, v) in own {
            match v {
                Some(v) => seen.insert(k.to_vec(), v.to_vec()),
                None => seen.remove(k.as_ref()),
            };
        }
        let mut rows: Vec<Row> = seen
            .into_iter()
            .filter(|(k, _)| inside(range, k))
            .map(|(k, v)| (k, if chunk.keys_only { Vec::new() } else { v }))
            .collect();
        if chunk.reverse {
            rows.reverse();
        }
        rows
    }

    fn random_chunk(rng: &mut Rng) -> Chunk {
        Chunk {
            reverse: rng.chance(50),
            keys_only: rng.chance(25),
            rows: match rng.below(5) {
                0 => 1,
                1 => usize::MAX,
                _ => 1 + rng.below(6),
            },
            bytes: match rng.below(5) {
                0 => 0,
                1 => usize::MAX,
                2 => 1 + rng.below(40),
                _ => 1 + rng.below(5000),
            },
        }
    }

    /// Check one call's bounds and continuation, returning the next range.
    fn step(range: &Interval, chunk: Chunk, got: &Batch) -> Option<Interval> {
        assert!(got.rows.len() <= chunk.rows);
        if let Some((_, init)) = got.rows.split_last() {
            let before: usize = init.iter().map(|(k, v)| k.len() + v.len()).sum();
            assert!(
                init.is_empty() || before < chunk.bytes,
                "byte cap passed early"
            );
        }
        for w in got.rows.windows(2) {
            assert!(
                order(&w[0].0, &w[1].0, chunk.reverse).is_lt(),
                "order or duplicate"
            );
        }
        for (k, v) in &got.rows {
            assert!(inside(range, k));
            assert!(!chunk.keys_only || v.is_empty());
        }
        let resume = got.resume.clone()?;
        assert!(inside(range, &resume), "resume outside the range");
        if let Some((k, _)) = got.rows.last() {
            assert!(
                order(k, &resume, chunk.reverse).is_le(),
                "resume before a row"
            );
        }
        let mut next = range.clone();
        next.advance(resume, chunk.reverse);
        Some(next)
    }

    /// Read `range` to the end, letting `between` change the database after
    /// each call, and compare with `want`.
    fn read_all(
        db: &mut Db,
        snapshot: Option<u64>,
        own: Option<&Changes>,
        range: &Interval,
        chunk: Chunk,
        want: &[Row],
        mut between: impl FnMut(&mut Db),
    ) -> usize {
        let mut rest = range.clone();
        let mut rows = Vec::new();
        let mut calls = 0;
        loop {
            calls += 1;
            assert!(calls <= 4 * (want.len() + 200), "no progress");
            let history = snapshot.map(|s| (&db.history, s));
            let got = batch(&db.tree, &db.pager, history, own, &rest, chunk).unwrap();
            let next = step(&rest, chunk, &got);
            rows.extend(got.rows);
            let Some(next) = next else { break };
            rest = next;
            between(db);
        }
        assert!(
            rows == want,
            "chunk {:?}",
            (chunk.reverse, chunk.keys_only, chunk.rows, chunk.bytes)
        );
        calls
    }

    fn random_own(rng: &mut Rng, pool: &[Vec<u8>]) -> Changes {
        let mut own = Changes::new();
        for _ in 0..rng.below(12) {
            own.insert(
                bytes(&pool[rng.below(pool.len())]),
                value(rng).map(|v| bytes(&v)),
            );
        }
        own
    }

    fn differential(seed: u64) {
        let mut rng = Rng(seed);
        let pool = pool();
        let probes = probes(&pool);
        let mut db = Db::new();
        let none = BTreeSet::new();
        for _ in 0..rng.below(30) {
            db.random_commit(&mut rng, &pool, &none);
        }
        // Hold the view, with sometimes an older and a newer one beside it.
        let s = db.end;
        let view = db.current.clone();
        let mut views = BTreeSet::from([s]);
        for _ in 0..rng.below(20) {
            if rng.chance(10) {
                views.insert(db.end);
            }
            db.random_commit(&mut rng, &pool, &views);
        }
        let own = rng.chance(70).then(|| random_own(&mut rng, &pool));
        let empty = Changes::new();
        for _ in 0..8 {
            let range = interval(&mut rng, &probes);
            let chunk = random_chunk(&mut rng);
            let want = expected(&view, own.as_ref().unwrap_or(&empty), &range, chunk);
            let seed = rng.next();
            let mut race = Rng(seed);
            let pool = &pool;
            read_all(&mut db, Some(s), own.as_ref(), &range, chunk, &want, |db| {
                if race.chance(40) {
                    if race.chance(20) {
                        views.insert(db.end);
                    }
                    db.random_commit(&mut race, pool, &views);
                }
                if race.chance(15) {
                    // Drop the other views and prune all they alone needed.
                    if race.chance(50) {
                        views.retain(|&v| v == s);
                    }
                    db.history.prune(&views);
                }
            });
        }
        // Reading the latest data: history absent, or at the newest group.
        for at_end in [false, true] {
            let range = interval(&mut rng, &probes);
            let chunk = random_chunk(&mut rng);
            let latest = db.current.clone();
            let want = expected(&latest, own.as_ref().unwrap_or(&empty), &range, chunk);
            let snapshot = at_end.then_some(db.end);
            read_all(
                &mut db,
                snapshot,
                own.as_ref(),
                &range,
                chunk,
                &want,
                |_| {},
            );
        }
    }

    #[test]
    fn matches_ordered_maps() {
        for seed in 0..300 {
            differential(seed);
        }
    }

    fn chunk(rows: usize, bytes: usize) -> Chunk {
        Chunk {
            reverse: false,
            keys_only: false,
            rows,
            bytes,
        }
    }

    fn numbered(n: usize) -> Vec<u8> {
        format!("k{n:05}").into_bytes()
    }

    #[test]
    fn empty_inverted_and_zero_limits() {
        let mut db = Db::new();
        let edits = (0..10)
            .map(|n| (numbered(n), Some(b"v".to_vec())))
            .collect();
        db.commit(&edits, &BTreeSet::new());
        let k = |n| bytes(&numbered(n));
        let own = Changes::from([(k(3), Some(bytes(b"w")))]);
        for range in [
            Interval {
                low: Bound::Included(k(5)),
                high: Bound::Included(k(2)),
            },
            Interval {
                low: Bound::Excluded(k(3)),
                high: Bound::Excluded(k(3)),
            },
            Interval {
                low: Bound::Included(k(3)),
                high: Bound::Excluded(k(3)),
            },
        ] {
            for reverse in [false, true] {
                let c = Chunk {
                    reverse,
                    ..chunk(5, 100)
                };
                let got = batch(
                    &db.tree,
                    &db.pager,
                    Some((&db.history, 0)),
                    Some(&own),
                    &range,
                    c,
                )
                .unwrap();
                assert!(got.rows.is_empty() && got.resume.is_none());
            }
        }
        let got = batch(
            &db.tree,
            &db.pager,
            None,
            Some(&own),
            &Interval::default(),
            chunk(0, 100),
        )
        .unwrap();
        assert!(got.rows.is_empty() && got.resume.is_none());
        // A cap exactly at the end may ask for one more, empty, call.
        let got = batch(
            &db.tree,
            &db.pager,
            None,
            None,
            &Interval::default(),
            chunk(10, 1000),
        )
        .unwrap();
        assert_eq!(got.rows.len(), 10);
        let mut rest = Interval::default();
        rest.advance(got.resume.unwrap(), false);
        let got = batch(&db.tree, &db.pager, None, None, &rest, chunk(10, 1000)).unwrap();
        assert!(got.rows.is_empty() && got.resume.is_none());
        // A zero byte cap still returns one row.
        let got = batch(
            &db.tree,
            &db.pager,
            None,
            Some(&own),
            &Interval::default(),
            chunk(10, 0),
        )
        .unwrap();
        assert_eq!(got.rows.len(), 1);
    }

    #[test]
    fn restored_and_hidden_rows() {
        let mut db = Db::new();
        let k = |s: &str| s.as_bytes().to_vec();
        let edits = [("a", Some("1")), ("b", Some("2")), ("c", Some("3"))]
            .iter()
            .map(|(key, v)| (k(key), v.map(k)))
            .collect();
        db.commit(&edits, &BTreeSet::new());
        let s = db.end;
        let views = BTreeSet::from([s]);
        // After the view: b deleted, d inserted, a changed.
        let edits = [("a", Some("9")), ("b", None), ("d", Some("4"))]
            .iter()
            .map(|(key, v)| (k(key), v.map(k)))
            .collect();
        db.commit(&edits, &views);
        let own = Changes::from([(bytes(b"c"), None), (bytes(b"e"), Some(bytes(b"5")))]);
        let got = batch(
            &db.tree,
            &db.pager,
            Some((&db.history, s)),
            Some(&own),
            &Interval::default(),
            chunk(9, 99),
        )
        .unwrap();
        let want: Vec<Row> = [("a", "1"), ("b", "2"), ("e", "5")]
            .iter()
            .map(|(key, v)| (k(key), k(v)))
            .collect();
        assert!(got.rows == want && got.resume.is_none());
    }

    /// A long run of hidden rows is crossed a bounded step at a time.
    #[test]
    fn private_deletes_are_bounded() {
        let mut db = Db::new();
        let n = 2000;
        let edits = (0..n)
            .map(|i| (numbered(i), Some(vec![b'v'; 100])))
            .collect();
        db.commit(&edits, &BTreeSet::new());
        let mut own: Changes = (0..n).map(|i| (bytes(&numbered(i)), None)).collect();
        own.insert(bytes(&numbered(n + 1)), Some(bytes(b"last")));
        for reverse in [false, true] {
            for (rows, cap) in [(5, usize::MAX), (usize::MAX, 64)] {
                let c = Chunk {
                    reverse,
                    ..chunk(rows, cap)
                };
                let want = vec![(numbered(n + 1), b"last".to_vec())];
                let calls = read_all(
                    &mut db,
                    None,
                    Some(&own),
                    &Interval::default(),
                    c,
                    &want,
                    |_| {},
                );
                // Each call resolves at most a handful of keys.
                assert!(calls >= n / 20, "{calls} calls");
            }
        }
    }

    #[test]
    fn obsolete_history_between_visible_keys_yields_to_publishers() {
        let mut db = Db::new();
        let rows: BTreeMap<_, _> = (0..=4097).map(|i| (numbered(i), Some(vec![1]))).collect();
        db.commit(&rows, &BTreeSet::new());
        let mut views = BTreeSet::from([db.end]);
        let removed = (1..=4096).map(|i| (numbered(i), None)).collect();
        db.commit(&removed, &views);
        let s = db.end;
        let view = db.current.clone();
        views.insert(s);
        db.commit(
            &BTreeMap::from([(numbered(0), None), (numbered(4097), None)]),
            &views,
        );
        let own = Changes::from([(bytes(&numbered(2048)), Some(bytes(b"own")))]);
        for reverse in [false, true] {
            let c = Chunk {
                reverse,
                ..chunk(128, 128 << 10)
            };
            let range = Interval::default();
            let want = expected(&view, &own, &range, c);
            let calls = read_all(&mut db, Some(s), Some(&own), &range, c, &want, |_| {});
            assert!(calls >= 16, "{calls} calls");
        }
    }

    /// Old values hidden by a later mass delete are read in bounded steps too.
    #[test]
    fn history_only_spans() {
        let mut db = Db::new();
        let n = 1000;
        let all: BTreeMap<_, _> = (0..n)
            .map(|i| (numbered(i), Some(b"old".to_vec())))
            .collect();
        db.commit(&all, &BTreeSet::new());
        let s = db.end;
        let view = db.current.clone();
        let views = BTreeSet::from([s]);
        let gone = all.keys().map(|k| (k.clone(), None)).collect();
        db.commit(&gone, &views);
        assert!(db.current.is_empty());
        for reverse in [false, true] {
            let c = Chunk {
                reverse,
                ..chunk(7, usize::MAX)
            };
            let want = expected(&view, &Changes::new(), &Interval::default(), c);
            let calls = read_all(
                &mut db,
                Some(s),
                None,
                &Interval::default(),
                c,
                &want,
                |_| {},
            );
            assert!(calls >= n / 7);
        }
    }
}
