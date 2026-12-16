//! Black-box checks of ordered relations, verification and rebuilds, used
//! as an application would. Every join and membership result is compared
//! with a nested loop over an in-memory model of the same rows.
use alder::{Database, MaintenanceOptions, ReadTransaction, Scan};
use alderec::{
    Collection, Entries, Error, Index, IndexEntry, Key, KeyReader, Query, Record, Result,
    Verification,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[derive(Clone, Debug, PartialEq)]
struct Row {
    id: Vec<u8>,
    key: Vec<u8>,
    tags: Vec<Vec<u8>>,
    claim: Option<Vec<u8>>,
}

fn pairs(row: &Row, out: &mut Entries<'_>) -> Result<()> {
    for tag in row.tags.iter().filter(|t| t.len() >= 2) {
        out.cover(&tag[..2], &row.id)?;
    }
    Ok(())
}

fn tags(row: &Row, out: &mut Entries<'_>) -> Result<()> {
    row.tags.iter().try_for_each(|t| out.add(t))
}

fn claim(row: &Row, out: &mut Entries<'_>) -> Result<()> {
    row.claim.as_ref().map_or(Ok(()), |c| out.add(c))
}

fn encode(row: &Row) -> Vec<u8> {
    let mut v = Key::new().bytes(&row.key).u32(row.tags.len() as u32);
    for tag in &row.tags {
        v = v.bytes(tag);
    }
    match &row.claim {
        Some(c) => v.boolean(true).bytes(c),
        None => v.boolean(false),
    }
    .into_bytes()
}

fn decode(id: &[u8], value: &[u8]) -> Result<Row> {
    let mut r = KeyReader::new(value);
    let key = r.bytes()?;
    let tags = (0..r.u32()?)
        .map(|_| r.bytes())
        .collect::<std::result::Result<_, _>>()?;
    let claim = if r.boolean()? { Some(r.bytes()?) } else { None };
    r.finish()?;
    Ok(Row {
        id: id.to_vec(),
        key,
        tags,
        claim,
    })
}

impl Record for Row {
    const FORMAT: &'static str = "test.relations/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::new("key", |r| r.key.clone()),
        Index::<Self>::many("pair", pairs).fixed(2),
        Index::<Self>::many("tag", tags),
        Index::<Self>::many("claim", claim).unique(),
    ];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        &self.id
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(encode(self))
    }
    fn decode(id: &[u8], value: &[u8]) -> Result<Self> {
        decode(id, value)
    }
}

/// The same declaration with a changed "key" extractor, as if a release
/// forgot to change [Record::FORMAT].
#[derive(Debug)]
struct Twin(Row);

impl Record for Twin {
    const FORMAT: &'static str = Row::FORMAT;
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::new("key", |t| t.0.key.iter().rev().copied().collect()),
        Index::<Self>::many("pair", |t, out| pairs(&t.0, out)).fixed(2),
        Index::<Self>::many("tag", |t, out| tags(&t.0, out)),
        Index::<Self>::many("claim", |t, out| claim(&t.0, out)).unique(),
    ];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        &self.0.id
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(encode(&self.0))
    }
    fn decode(id: &[u8], value: &[u8]) -> Result<Self> {
        decode(id, value).map(Twin)
    }
}

const PATHS: [&str; 5] = ["primary", "key", "pair", "tag", "claim"];

#[test]
fn oversized_probes_are_ordered_gaps_in_both_join_algorithms() -> Result<()> {
    let db = Database::memory()?;
    let mut tx = db.write()?;
    let records = Collection::<Row>::create(&mut tx, "unusual")?;
    let max = alder::MAX_KEY_SIZE;
    // The first two fit as unique keys. They cannot be stored as escaped
    // non-unique keys, even with an empty primary key.
    for (id, claim, key) in [
        (0, vec![0; 9000], vec![0; 8000]),
        (1, vec![1; max - 2], vec![1; max - 5]),
        (2, vec![2], vec![2]),
    ] {
        records.put(
            &mut tx,
            &Row {
                id: vec![id],
                key,
                tags: vec![],
                claim: Some(claim),
            },
        )?;
    }
    tx.commit()?;
    let view = db.read()?;
    let left = records.index("claim")?;
    let right = records.index("key")?;
    assert_eq!(
        left.lookup_join(&view, &right, |a, b| {
            assert_eq!(ids(a, b), (vec![2], vec![2]));
            Ok(())
        })?,
        1
    );
    assert_eq!(
        left.merge_join(&view, &right, 4096, |a, b| {
            assert_eq!(ids(a, b), (vec![2], vec![2]));
            Ok(())
        })?,
        1
    );
    for (bound, n) in [
        (vec![0; 9000], 1),
        (vec![1; max - 2], 2),
        (vec![255; max + 1], 3),
    ] {
        let count = |sel: Scan| -> Result<usize> {
            Ok(right
                .clone()
                .select(sel)
                .keys(&view)?
                .collect::<Result<Vec<_>>>()?
                .len())
        };
        assert_eq!(count(Scan::exact(&bound))?, 0);
        assert_eq!(count(Scan::range(..bound.clone()))?, n);
        assert_eq!(count(Scan::range(..=bound.clone()).reverse())?, n);
        assert_eq!(count(Scan::range(bound.clone()..))?, 3 - n);
        assert_eq!(count(Scan::range((Excluded(bound), Unbounded)))?, 3 - n);
    }
    // An oversized upper bound must still include a maximum-size stored
    // key that is its exact prefix. Conversely the lower bound excludes it.
    let limit = vec![1; max - 2];
    let over = [limit.as_slice(), &[0]].concat();
    let keys = |sel: Scan| -> Result<Vec<Vec<u8>>> {
        left.clone()
            .select(sel)
            .keys(&view)?
            .map(|r| r.map(|e| e.key))
            .collect()
    };
    assert_eq!(keys(Scan::range(over.clone()..))?, [vec![2]]);
    assert_eq!(keys(Scan::range(..over))?, [vec![0; 9000], limit]);
    Ok(())
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    /// Short keys over bytes that stress escaping, prefixes and successors.
    fn bytes(&mut self, max: u64) -> Vec<u8> {
        let n = self.below(max + 1);
        (0..n)
            .map(|_| [0, 1, 0x80, 0xff][self.below(4) as usize])
            .collect()
    }
    fn row(&mut self, id: Vec<u8>) -> Row {
        Row {
            id,
            key: self.bytes(3),
            tags: (0..self.below(4)).map(|_| self.bytes(3)).collect(),
            claim: (self.below(2) == 0).then(|| self.bytes(2)),
        }
    }
    fn bound(&mut self) -> Bound<Vec<u8>> {
        match self.below(3) {
            0 => Unbounded,
            1 => Included(self.bytes(3)),
            _ => Excluded(self.bytes(3)),
        }
    }
}

#[derive(Clone, Default)]
struct Model(BTreeMap<Vec<u8>, Row>);

impl Model {
    /// Release any claim already held by another row, as an application
    /// would before choosing a fresh one.
    fn admit(&self, mut row: Row) -> Row {
        if self
            .0
            .values()
            .any(|o| o.id != row.id && o.claim.is_some() && o.claim == row.claim)
        {
            row.claim = None;
        }
        row
    }

    fn verification(&self) -> Verification {
        Verification {
            records: self.0.len() as u64,
            entries: PATHS[1..]
                .iter()
                .map(|p| self.entries(p).len() as u64)
                .sum(),
        }
    }

    /// Entries of one ordering, ascending by index key then primary key.
    fn entries(&self, path: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = BTreeSet::new();
        for r in self.0.values() {
            let id = r.id.clone();
            match path {
                "primary" => drop(out.insert((id.clone(), id))),
                "key" => drop(out.insert((r.key.clone(), id))),
                "pair" => r.tags.iter().filter(|t| t.len() >= 2).for_each(|t| {
                    out.insert((t[..2].to_vec(), id.clone()));
                }),
                "tag" => r.tags.iter().for_each(|t| {
                    out.insert((t.clone(), id.clone()));
                }),
                _ => r.claim.iter().for_each(|c| {
                    out.insert((c.clone(), id.clone()));
                }),
            }
        }
        out.into_iter().collect()
    }
}

#[derive(Clone, Debug)]
struct Selection {
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    reverse: bool,
    limit: Option<usize>,
}

impl Selection {
    fn random(rng: &mut Rng, reverse: bool) -> Self {
        let (mut lower, mut upper) = (rng.bound(), rng.bound());
        let key = |b: &Bound<Vec<u8>>| match b {
            Included(k) | Excluded(k) => Some(k.clone()),
            Unbounded => None,
        };
        if let (Some(a), Some(b)) = (key(&lower), key(&upper))
            && a > b
        {
            std::mem::swap(&mut lower, &mut upper);
        }
        Self {
            lower,
            upper,
            reverse,
            limit: (rng.below(3) == 0).then(|| rng.below(6) as usize),
        }
    }

    fn scan(&self) -> Scan {
        let mut scan = Scan::range((self.lower.clone(), self.upper.clone()));
        if self.reverse {
            scan = scan.reverse();
        }
        match self.limit {
            Some(n) => scan.limit(n),
            None => scan,
        }
    }

    fn contains(&self, key: &[u8]) -> bool {
        (match &self.lower {
            Included(b) => key >= b.as_slice(),
            Excluded(b) => key > b.as_slice(),
            Unbounded => true,
        }) && match &self.upper {
            Included(b) => key <= b.as_slice(),
            Excluded(b) => key < b.as_slice(),
            Unbounded => true,
        }
    }

    fn apply(&self, mut rows: Vec<(Vec<u8>, Vec<u8>)>, limit: bool) -> Vec<(Vec<u8>, Vec<u8>)> {
        rows.retain(|(k, _)| self.contains(k));
        if self.reverse {
            rows.reverse();
        }
        if let Some(n) = self.limit.filter(|_| limit) {
            rows.truncate(n);
        }
        rows
    }
}

fn query<'a>(c: &'a Collection<Row>, path: &str, s: &Selection) -> Query<'a, Row> {
    let q = if path == "primary" {
        c.primary()
    } else {
        c.index(path).unwrap()
    };
    q.select(s.scan())
}

type Pair = (Vec<u8>, Vec<u8>);

fn ids(l: &IndexEntry, r: &IndexEntry) -> Pair {
    (l.primary_key().to_vec(), r.primary_key().to_vec())
}

/// Check every relation between two orderings against nested loops.
#[allow(clippy::too_many_arguments)]
fn compare(
    tx: &ReadTransaction,
    (a, ma, pa, sa): (&Collection<Row>, &Model, &str, &Selection),
    (b, mb, pb, sb): (&Collection<Row>, &Model, &str, &Selection),
) {
    let what = format!("{pa} {sa:?} with {pb} {sb:?}");
    let (left, right) = (query(a, pa, sa), query(b, pb, sb));
    let l = sa.apply(ma.entries(pa), true);
    let r_all = sb.apply(mb.entries(pb), false);
    let r = sb.apply(mb.entries(pb), true);
    let join = |rows: &[(Vec<u8>, Vec<u8>)]| {
        let mut out = Vec::new();
        for (lk, lp) in &l {
            out.extend(
                rows.iter()
                    .filter(|(rk, _)| rk == lk)
                    .map(|(_, rp)| (lp.clone(), rp.clone())),
            );
        }
        out
    };
    let check_projection = |e: &IndexEntry, path: &str| {
        let expected: &[u8] = if path == "pair" { e.primary_key() } else { &[] };
        assert_eq!(e.projection, expected, "{what}");
    };

    let mut seen = Vec::new();
    let n = left
        .merge_join(tx, &right, 1 << 20, |x, y| {
            check_projection(x, pa);
            check_projection(y, pb);
            assert_eq!(x.key, y.key, "{what}");
            seen.push(ids(x, y));
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, join(&r), "merge {what}");
    assert_eq!(n, seen.len() as u64, "{what}");

    let zero = left.merge_join(tx, &right, 0, |_, _| Ok(()));
    if seen.is_empty() {
        assert_eq!(zero.unwrap(), 0, "{what}");
    } else {
        assert!(matches!(zero, Err(Error::Limit(_))), "{what}");
    }

    let mut probed = Vec::new();
    let n = left.lookup_join(tx, &right, |x, y| {
        probed.push(ids(x, y));
        Ok(())
    });
    if sb.limit.is_some() {
        assert!(matches!(n, Err(Error::Query(_))), "{what}");
    } else {
        assert_eq!(probed, join(&r_all), "lookup {what}");
        assert_eq!(n.unwrap(), probed.len() as u64);
    }

    let keys: BTreeSet<_> = r.iter().map(|(k, _)| k).collect();
    for present in [true, false] {
        let cursor = if present {
            left.matching(tx, &right)
        } else {
            left.without(tx, &right)
        };
        let got = cursor
            .unwrap()
            .map(|e| e.map(|e| e.primary_key().to_vec()))
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let want: Vec<_> = l
            .iter()
            .filter(|(k, _)| keys.contains(k) == present)
            .map(|(_, p)| p.clone())
            .collect();
        assert_eq!(got, want, "membership {present} {what}");
    }
}

fn fill(
    c: &Collection<Row>,
    tx: &mut alder::WriteTransaction,
    m: &mut Model,
    rng: &mut Rng,
    n: usize,
) {
    for _ in 0..n {
        let id = rng.bytes(3);
        if rng.below(5) == 0 {
            assert_eq!(c.remove(tx, &id).unwrap(), m.0.remove(&id).is_some());
            continue;
        }
        let row = m.admit(rng.row(id));
        c.put(tx, &row).unwrap();
        m.0.insert(row.id.clone(), row);
    }
}

fn relate_everything(
    tx: &ReadTransaction,
    cs: [(&Collection<Row>, &Model); 2],
    rng: &mut Rng,
    rounds: usize,
) {
    for pa in PATHS {
        for pb in PATHS {
            for round in 0..rounds {
                let reverse = round % 2 == 1;
                let (sa, sb) = (
                    Selection::random(rng, reverse),
                    Selection::random(rng, reverse),
                );
                // Include self-joins of one collection.
                let (b, mb) = cs[(round / 2) % 2];
                compare(tx, (cs[0].0, cs[0].1, pa, &sa), (b, mb, pb, &sb));
            }
        }
    }
}

#[test]
fn joins_and_membership_match_nested_loops_on_every_pair_of_orderings() {
    let db = Database::memory().unwrap();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut ma, mut mb) = (Model::default(), Model::default());
    let mut tx = db.write().unwrap();
    let a = Collection::<Row>::create(&mut tx, "a").unwrap();
    let b = Collection::<Row>::create(&mut tx, "b").unwrap();
    fill(&a, &mut tx, &mut ma, &mut rng, 60);
    fill(&b, &mut tx, &mut mb, &mut rng, 60);
    tx.commit().unwrap();
    let view = db.read().unwrap();
    relate_everything(&view, [(&a, &ma), (&b, &mb)], &mut rng, 24);

    // The same relations over uncommitted edits in a writer.
    let mut tx = db.write().unwrap();
    fill(&a, &mut tx, &mut ma, &mut rng, 40);
    fill(&b, &mut tx, &mut mb, &mut rng, 40);
    relate_everything(&tx, [(&a, &ma), (&b, &mb)], &mut rng, 8);
    assert_eq!(a.verify(&tx).unwrap(), ma.verification());
    assert_eq!(b.verify(&tx).unwrap(), mb.verification());
    tx.commit().unwrap();

    let mixed = a.index("key").unwrap().select(Scan::all().reverse());
    assert!(matches!(
        a.primary().merge_join(&view, &mixed, 64, |_, _| Ok(())),
        Err(Error::Query(_))
    ));
    assert!(matches!(
        a.primary().without(&view, &mixed),
        Err(Error::Query(_))
    ));
}

#[test]
fn many_to_many_groups_respect_the_group_budget_and_stop_on_visitor_errors() {
    let db = Database::memory().unwrap();
    let mut tx = db.write().unwrap();
    let a = Collection::<Row>::create(&mut tx, "a").unwrap();
    let row = |id: u8, key: &[u8]| Row {
        id: vec![id],
        key: key.to_vec(),
        tags: vec![],
        claim: None,
    };
    for id in 0..40 {
        a.put(&mut tx, &row(id, if id % 2 == 0 { b"x" } else { b"y" }))
            .unwrap();
    }
    let keyed = a.index("key").unwrap();
    // Twenty by twenty for each key, visited left-major.
    let mut seen = Vec::new();
    let n = keyed
        .merge_join(&tx, &keyed, 1 << 20, |l, r| {
            seen.push((l.primary_key()[0], r.primary_key()[0]));
            Ok(())
        })
        .unwrap();
    assert_eq!(n, 800);
    let even: Vec<u8> = (0..40).step_by(2).collect();
    let odd: Vec<u8> = (1..40).step_by(2).collect();
    let mut want = Vec::new();
    for group in [&even, &odd] {
        for &l in group {
            want.extend(group.iter().map(|&r| (l, r)));
        }
    }
    assert_eq!(seen, want);
    assert_eq!(keyed.lookup_join(&tx, &keyed, |_, _| Ok(())).unwrap(), 800);

    // A budget large enough for one group but not twenty entries.
    let mut visits = 0;
    let small = keyed.merge_join(&tx, &keyed, 256, |_, _| {
        visits += 1;
        Ok(())
    });
    assert!(matches!(small, Err(Error::Limit(_))));
    assert_eq!(visits, 0);

    // A visitor error ends the join and leaves the writer usable.
    let mut visits = 0;
    let stopped = keyed.merge_join(&tx, &keyed, 1 << 20, |_, _| {
        visits += 1;
        if visits == 25 {
            Err(Error::Query("stop"))
        } else {
            Ok(())
        }
    });
    assert!(matches!(stopped, Err(Error::Query("stop"))));
    assert_eq!(visits, 25);

    // So does a panic in a visitor.
    let caught = catch_unwind(AssertUnwindSafe(|| {
        keyed
            .lookup_join(&tx, &keyed, |_, _| panic!("visitor"))
            .ok()
    }));
    assert!(caught.is_err());
    a.put(&mut tx, &row(200, b"z")).unwrap();
    tx.commit().unwrap();
    let view = db.read().unwrap();
    assert_eq!(a.verify(&view).unwrap().records, 41);
}

fn rows(n: u32) -> impl Iterator<Item = Row> {
    (0..n).map(|i| Row {
        id: i.to_be_bytes().to_vec(),
        key: vec![(i % 7) as u8, 0],
        tags: vec![vec![(i % 5) as u8, 1, 2], vec![]],
        claim: Some(i.to_le_bytes().to_vec()),
    })
}

#[test]
fn a_forgotten_format_change_is_detected_and_rebuilt_without_exposing_partial_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::create(&path).unwrap();
    let mut tx = db.write().unwrap();
    let old = Collection::<Row>::create(&mut tx, "rows").unwrap();
    for row in rows(300) {
        old.put(&mut tx, &row).unwrap();
    }
    tx.commit().unwrap();
    let healthy = old.verify(&db.read().unwrap()).unwrap();
    assert_eq!(healthy.records, 300);

    // The changed extractor opens: the declaration still matches.
    let view = db.read().unwrap();
    let twin = Collection::<Twin>::open(&view, "rows").unwrap();
    assert!(matches!(
        twin.verify(&view),
        Err(Error::Inconsistent("key"))
    ));
    drop(view);

    // Rebuilds are exclusive, abandonable and fail as a whole.
    let held = db.write().unwrap();
    assert!(matches!(
        twin.rebuild_indexes(&db, MaintenanceOptions::default(), 64),
        Err(Error::Storage(alder::Error::Busy))
    ));
    held.commit().unwrap();
    let mut first = twin
        .rebuild_indexes(&db, MaintenanceOptions::default(), 64)
        .unwrap();
    assert!(matches!(db.write(), Err(alder::Error::Busy)));
    assert!(matches!(
        twin.rebuild_indexes(&db, MaintenanceOptions::default(), 64),
        Err(Error::Storage(alder::Error::Busy))
    ));
    drop(first);
    let mut tight = MaintenanceOptions::default();
    tight.max_edits = 100;
    assert!(matches!(
        twin.rebuild_indexes(&db, tight, 64),
        Err(Error::Storage(alder::Error::Limit(_)))
    ));
    assert!(matches!(
        twin.rebuild_indexes(&db, tight, 0),
        Err(Error::Limit(_))
    ));
    let view = db.read().unwrap();
    assert!(matches!(
        twin.verify(&view),
        Err(Error::Inconsistent("key"))
    ));
    assert_eq!(old.verify(&view).unwrap(), healthy);

    // A reader holding the old snapshot keeps publication waiting.
    first = twin
        .rebuild_indexes(&db, MaintenanceOptions::default(), 7)
        .unwrap();
    assert_eq!(twin.verify(&first).unwrap(), healthy);
    let extra = Twin(Row {
        id: b"extra".to_vec(),
        key: vec![1, 2, 3],
        tags: vec![],
        claim: None,
    });
    twin.put(&mut first, &extra).unwrap();
    first.stage().unwrap();
    // A copy of the files taken now, as after a process exit, holds the
    // original collection.
    let copy = dir.path().join("copy");
    std::fs::create_dir(&copy).unwrap();
    for file in std::fs::read_dir(&path).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), copy.join(file.file_name())).unwrap();
    }
    assert!(matches!(first.try_publish(), Err(alder::Error::Busy)));
    first.resume_reads().unwrap();
    assert_eq!(old.verify(&db.read().unwrap()).unwrap(), healthy);
    assert_eq!(old.verify(&view).unwrap(), healthy);
    drop(view);
    first.try_publish().unwrap();
    drop(first);

    let view = db.read().unwrap();
    assert_eq!(twin.verify(&view).unwrap().records, 301);
    assert!(matches!(old.verify(&view), Err(Error::Inconsistent("key"))));
    let reversed = twin.index("key").unwrap().equal([3, 2, 1]);
    assert_eq!(reversed.records(&view).unwrap().count(), 1);
    drop(view);
    drop(db);
    let db = Database::open(&path).unwrap();
    let view = db.read().unwrap();
    let twin = Collection::<Twin>::open(&view, "rows").unwrap();
    assert_eq!(twin.verify(&view).unwrap().records, 301);
    let db = Database::open(&copy).unwrap();
    let view = db.read().unwrap();
    let old = Collection::<Row>::open(&view, "rows").unwrap();
    assert_eq!(old.verify(&view).unwrap(), healthy);
}

/// The original key extractor with a different projection.
#[derive(Debug)]
struct Projected(Row);

impl Record for Projected {
    const FORMAT: &'static str = Row::FORMAT;
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::new("key", |p| p.0.key.clone()),
        Index::<Self>::many("pair", |p, out| {
            for tag in p.0.tags.iter().filter(|t| t.len() >= 2) {
                out.cover(&tag[..2], b"other")?;
            }
            Ok(())
        })
        .fixed(2),
        Index::<Self>::many("tag", |p, out| tags(&p.0, out)),
        Index::<Self>::many("claim", |p, out| claim(&p.0, out)).unique(),
    ];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        &self.0.id
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(encode(&self.0))
    }
    fn decode(id: &[u8], value: &[u8]) -> Result<Self> {
        decode(id, value).map(Projected)
    }
}

#[test]
fn verification_reports_changed_keys_and_projections() {
    let db = Database::memory().unwrap();
    let mut tx = db.write().unwrap();
    let old = Collection::<Row>::create(&mut tx, "rows").unwrap();
    for row in rows(20) {
        old.put(&mut tx, &row).unwrap();
    }
    tx.commit().unwrap();
    let view = db.read().unwrap();
    let projected = Collection::<Projected>::open(&view, "rows").unwrap();
    assert!(matches!(
        projected.verify(&view),
        Err(Error::Inconsistent("pair"))
    ));
    let twin = Collection::<Twin>::open(&view, "rows").unwrap();
    let mut tx = db.write().unwrap();
    // A write through the changed extractor cannot remove the key it never
    // wrote. Both declarations then disagree with the stored index.
    let mut row = rows(20).nth(3).unwrap();
    row.key = vec![9, 9];
    twin.put(&mut tx, &Twin(row)).unwrap();
    assert!(matches!(twin.verify(&tx), Err(Error::Inconsistent("key"))));
    assert!(matches!(old.verify(&tx), Err(Error::Inconsistent("key"))));
}

fn keyed(id: &[u8], key: &[u8]) -> Row {
    Row {
        id: id.to_vec(),
        key: key.to_vec(),
        tags: vec![],
        claim: None,
    }
}

#[test]
fn membership_observes_absent_right_keys() {
    let db = Database::memory().unwrap();
    let mut tx = db.write().unwrap();
    let l = Collection::<Row>::create(&mut tx, "l").unwrap();
    let r = Collection::<Row>::create(&mut tx, "r").unwrap();
    let log = tx.create_store("log").unwrap();
    l.put(&mut tx, &keyed(b"1", b"k")).unwrap();
    for i in 0..10u8 {
        r.put(&mut tx, &keyed(&[i], &[b'a' + i])).unwrap();
    }
    tx.commit().unwrap();
    let (left, right) = (l.index("key").unwrap(), r.index("key").unwrap());
    // A key inserted where an absence or the bounded prefix was read conflicts.
    for (limit, key) in [(None, &b"k"[..]), (Some(3), b"b0")] {
        let mut t = db.write().unwrap();
        let q = right
            .clone()
            .select(limit.map_or(Scan::all(), |n| Scan::all().limit(n)));
        assert_eq!(left.without(&t, &q).unwrap().count(), 1);
        t.put(&log, b"seen", b"").unwrap();
        let mut other = db.write().unwrap();
        r.put(&mut other, &keyed(b"new", key)).unwrap();
        other.commit().unwrap();
        assert!(matches!(t.commit(), Err(alder::Error::Conflict)), "{key:?}");
        let mut undo = db.write().unwrap();
        r.remove(&mut undo, b"new").unwrap();
        undo.commit().unwrap();
    }
}

#[test]
fn expired_views_fail_joins_instead_of_ending_them_early() {
    let mut options = alder::Options::default();
    options.view_lifetime = Some(std::time::Duration::from_millis(250));
    let db = options.memory().unwrap();
    let mut tx = db.write().unwrap();
    let c = Collection::<Row>::create(&mut tx, "c").unwrap();
    for i in 0..12u32 {
        c.put(&mut tx, &keyed(&i.to_be_bytes(), &[(i % 3) as u8]))
            .unwrap();
    }
    tx.commit().unwrap();
    let q = c.index("key").unwrap();
    for lookup in [false, true] {
        let view = db.read().unwrap();
        let mut visits = 0;
        let visit = |_: &IndexEntry, _: &IndexEntry| {
            visits += 1;
            if visits == 1 {
                std::thread::sleep(std::time::Duration::from_millis(600));
            }
            Ok(())
        };
        let n = if lookup {
            q.lookup_join(&view, &q, visit)
        } else {
            q.merge_join(&view, &q, 1 << 20, visit)
        };
        assert!(
            matches!(n, Err(Error::Storage(alder::Error::Expired))),
            "{n:?}"
        );
    }
}
