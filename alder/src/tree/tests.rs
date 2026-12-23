use super::*;
use crate::device::{Device, FileId, Files};
use crate::format::{Changes, INTERNAL_KEY, hash};
use crate::page::SIZE;
use crate::pager::Sink;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};

struct Trial {
    device: Arc<Files>,
    pager: Pager,
    tree: Tree,
    at: u64,
    live: BTreeSet<u64>,
    oracle: BTreeMap<Vec<u8>, Vec<u8>>,
    _tmp: tempfile::TempDir,
}

struct Writer<'a>(&'a mut u64, &'a Files);
impl Sink for Writer<'_> {
    fn put(&mut self, bytes: &[u8; SIZE]) -> Result<Block> {
        let slot = *self.0;
        self.1.grow(FileId::Data, (slot + 1) * SIZE as u64)?;
        self.1.write(FileId::Data, slot * SIZE as u64, bytes)?;
        *self.0 += 1;
        Ok(Block {
            slot,
            height: 0,
            digest: hash(bytes),
        })
    }
}

impl Trial {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let device = Arc::new(Files::create(&dir.path().join("db")).unwrap());
        Self {
            pager: Pager::new(Some(device.clone()), 96 * 1024),
            device,
            tree: Tree::default(),
            at: 2,
            live: BTreeSet::new(),
            oracle: BTreeMap::new(),
            _tmp: dir,
        }
    }

    fn change(&mut self, batch: Changes) {
        let plan = self.tree.edit(&self.pager, &batch).unwrap();
        for slot in plan.retired {
            assert!(self.live.remove(&slot), "unknown or retired block {slot}");
        }
        self.tree = plan.tree;
        for (k, v) in batch {
            if let Some(bytes) = v {
                self.oracle.insert(k.to_vec(), bytes.to_vec());
            } else {
                self.oracle.remove(k.as_ref());
            }
        }
    }

    fn seal(&mut self) {
        self.emit(false);
    }

    fn emit(&mut self, pack: bool) -> u64 {
        let before = self.at;
        let sink = &mut Writer(&mut self.at, &self.device);
        let (root, saved) = if pack {
            self.tree.seal_packed(sink).unwrap()
        } else {
            (self.tree.seal(sink).unwrap(), 0)
        };
        assert_eq!(self.tree.dirty_count(), self.at - before + saved);
        self.live.extend(before..self.at);
        self.tree = Tree::from_disk(root);
        self.pager.resize(0);
        self.pager.resize(96 * 1024);
        let mut all = BTreeSet::new();
        self.tree
            .inventory(&self.pager, |b| {
                assert!(all.insert(b.slot), "overlapping slot {}", b.slot);
                Ok(())
            })
            .unwrap();
        assert_eq!(all, self.live);
        assert_eq!(self.tree.memory(), 0);
        saved
    }

    fn compare(&self, r: &Interval) {
        for reverse in [false, true] {
            let mut wanted: Vec<_> = self
                .oracle
                .range::<[u8], _>(r.bounds())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            if reverse {
                wanted.reverse()
            }
            let mut rows = Vec::new();
            let mut rest = r.clone();
            loop {
                let chunk = self
                    .tree
                    .scan(
                        &self.pager,
                        &rest,
                        Chunk {
                            reverse,
                            rows: 27,
                            bytes: 4096,
                            keys_only: false,
                        },
                    )
                    .unwrap();
                let Some((last, _)) = chunk.last() else { break };
                assert!(chunk.len() <= 27);
                rest.advance(last.clone().into(), reverse);
                rows.extend(chunk);
                assert!(rows.len() <= wanted.len());
            }
            assert_eq!(rows.len(), wanted.len());
            for (n, (got, want)) in rows.iter().zip(&wanted).enumerate() {
                assert!(got == want, "row {n} differs, reverse={reverse}");
            }
            let keys = self
                .tree
                .scan(
                    &self.pager,
                    r,
                    Chunk {
                        reverse,
                        rows: usize::MAX,
                        bytes: usize::MAX,
                        keys_only: true,
                    },
                )
                .unwrap();
            assert!(
                keys.into_iter()
                    .eq(wanted.into_iter().map(|(k, _)| (k, Vec::new())))
            );
        }
    }
}

#[test]
fn longer_separators_cannot_overflow_a_packed_parent() {
    // The old separators all start an even row. Taking three rows
    // per leaf would promote odd keys, which can be much longer.
    for long in [true, false] {
        let mut db = Trial::new();
        db.change(
            (0..72u8)
                .map(|i| {
                    let mut k = vec![i; 16];
                    if i % 2 == 1 && long {
                        k.resize(690, i);
                    }
                    let value = vec![i; if long { 870 } else { 1040 }];
                    (k.into(), Some(value.into()))
                })
                .collect(),
        );
        assert_eq!(db.tree.height(), 2);
        let saved = db.emit(true);
        assert_eq!(saved == 0, long);
        db.compare(&Interval::default());
    }
}

#[test]
fn packed_leaf_ranges_survive_overwrites_reloads_and_blob_retirement() {
    let mut db = Trial::new();
    let mut seed = 17;
    let mut saved = 0;
    for round in 0..14 {
        let mut edits = Changes::new();
        for i in 0..2000u32 {
            let k: Bytes = i.to_be_bytes().into();
            let dice = roll(&mut seed);
            if round > 0 && dice % 7 == 2 {
                continue;
            }
            let len = match (round, dice % 500) {
                (0, _) => 522,
                (_, 0) => 7000,
                (_, 1..=41) => {
                    edits.insert(k, None);
                    continue;
                }
                _ => (dice % 950) as usize,
            };
            edits.insert(k, Some(vec![round; len].into()));
        }
        db.change(edits);
        saved += db.emit(true);
        db.compare(&Interval::default());
    }
    assert!(saved > 60);
    db.change(
        db.oracle
            .keys()
            .map(|k| (k.as_slice().into(), None))
            .collect(),
    );
    db.emit(true);
    assert!(db.live.is_empty());
}

fn key(i: u32) -> Bytes {
    i.to_be_bytes().into()
}

/// 400 rows of 500 bytes, packed six to a leaf under one root branch.
fn fanned() -> Trial {
    let mut db = Trial::new();
    db.change(
        (0..400)
            .map(|i| (key(i), Some(vec![0; 500].into())))
            .collect(),
    );
    db.emit(true);
    assert_eq!(db.tree.height(), 2);
    db
}

/// Delete two rows of every three in each range, keeping every minimum.
fn thin(ranges: &[std::ops::Range<u32>]) -> Changes {
    let thinned = ranges.iter().flat_map(|r| r.clone());
    thinned
        .filter(|i| i % 3 != 0)
        .map(|i| (key(i), None))
        .collect()
}

/// The root's children in order, with the slot of each clean one.
fn root_edges(db: &Trial) -> Vec<(Vec<u8>, Option<u64>)> {
    let frame = db.tree.root.as_ref().unwrap().frame(&db.pager).unwrap();
    let edges = frame.edges().unwrap().into_iter();
    edges
        .map(|c| match c.target {
            Link::Disk(b) => (c.minimum.to_vec(), Some(b.slot)),
            Link::Dirty(_) => (c.minimum.to_vec(), None),
        })
        .collect()
}

#[test]
fn partly_dirty_parents_pack_runs_and_keep_clean_neighbours() {
    let mut db = fanned();
    // Runs at the start, in the middle and at the end, and one lone dirty
    // leaf between clean neighbours, which has nothing to pack with.
    let mut edits = thin(&[0..48, 180..228, 352..400]);
    edits.insert(key(300), Some(vec![9; 500].into()));
    db.change(edits);
    let dirty = root_edges(&db);
    let clean: Vec<_> = dirty.iter().filter(|e| e.1.is_some()).cloned().collect();
    assert!(clean.len() > dirty.len() / 2);
    let saved = db.emit(true);
    assert!(saved >= 10, "saved {saved}");
    let after = root_edges(&db);
    assert_eq!(after.len() + saved as usize, dirty.len());
    assert_eq!(after[0].0, dirty[0].0);
    let kept = after.iter().filter(|e| clean.contains(e)).cloned();
    assert_eq!(kept.collect::<Vec<_>>(), clean);
    db.compare(&Interval::default());
}

#[test]
fn full_sparse_and_blob_leaves_break_runs_without_extra_writes() {
    let mut db = fanned();
    // Full dirty neighbours cannot share fewer pages.
    db.change(
        (100..200)
            .map(|i| (key(i), Some(vec![1; 500].into())))
            .collect(),
    );
    assert_eq!(db.emit(true), 0);
    // Dirty leaves separated by clean ones form no run.
    db.change((0..400).step_by(20).map(|i| (key(i), None)).collect());
    assert_eq!(db.emit(true), 0);
    // A pending blob ends one run and starts another. Both still pack.
    let mut edits = thin(&[101..161, 161..221]);
    edits.insert(key(162), Some(vec![2; 7000].into()));
    db.change(edits);
    let saved = db.emit(true);
    assert!(saved >= 4, "saved {saved}");
    db.compare(&Interval::default());
}

#[test]
fn longer_separators_refuse_a_partial_run_before_any_write() {
    // As for a whole branch: repacking promotes odd keys, which can be
    // much longer. Clean leaves at the start keep their separators.
    for long in [true, false] {
        let mut db = Trial::new();
        let k = |i: u8| {
            let mut k = vec![i; 16];
            if i % 2 == 1 && long {
                k.resize(690, i);
            }
            Bytes::from(k)
        };
        db.change(
            (0..72u8)
                .map(|i| (k(i), Some(vec![i; 870].into())))
                .collect(),
        );
        db.seal();
        assert_eq!(db.tree.height(), 2);
        // Shorter values leave room for five or more rows per leaf.
        db.change(
            (8..72u8)
                .map(|i| (k(i), Some(vec![!i; 200].into())))
                .collect(),
        );
        assert!(root_edges(&db).iter().filter(|e| e.1.is_some()).count() >= 2);
        let saved = db.emit(true);
        assert_eq!(saved == 0, long);
        db.compare(&Interval::default());
    }
}

#[test]
fn row_caps_bound_planning_and_leave_later_runs_to_later_checkpoints() {
    // Tiny rows: one branch over dozens of leaves of hundreds of rows,
    // more than a run or a branch may plan at once.
    let mut db = Trial::new();
    let rows = 24_000;
    db.change((0..rows).map(|i| (key(i), Some(vec![1].into()))).collect());
    db.emit(true);
    assert_eq!(db.tree.height(), 2);
    db.change(thin(&[0..10_000, 14_000..rows]));
    let saved = db.emit(true);
    db.compare(&Interval::default());
    // Thinned leaves past the branch's planning budget stay as they were
    // until a later checkpoint rewrites them.
    let all = (0..rows).step_by(3).map(|i| (key(i), Some(vec![2].into())));
    db.change(all.collect());
    let again = db.emit(true);
    assert!(saved > 0 && again > 0, "saved {saved}, then {again}");
    db.compare(&Interval::default());
}

/// Counts pages and fails the put numbered `fail`, without storing anything.
struct Count(u64, Option<u64>);
impl Sink for Count {
    fn put(&mut self, bytes: &[u8; SIZE]) -> Result<Block> {
        if Some(self.0) == self.1 {
            return Err(Error::Corrupt("injected write failure"));
        }
        self.0 += 1;
        Ok(Block {
            slot: self.0 + 1,
            height: 0,
            digest: hash(bytes),
        })
    }
}

#[test]
fn only_packed_seals_repartition_and_failed_writes_change_nothing() {
    let mut db = fanned();
    db.change(thin(&[120..200, 200..280]));
    let tree = db.tree.clone();
    let dirty = tree.dirty_count();
    let mut exact = Count(0, None);
    tree.seal(&mut exact).unwrap();
    assert_eq!(exact.0, dirty);
    let mut packed = Count(0, None);
    let (_, saved) = tree.seal_packed(&mut packed).unwrap();
    assert!(saved > 0);
    assert_eq!(packed.0 + saved, dirty);
    // An interrupted checkpoint leaves the tree to be sealed again.
    for fail in 0..packed.0 {
        let mut sink = Count(0, Some(fail));
        assert!(tree.seal_packed(&mut sink).is_err());
        assert_eq!(sink.0, fail);
    }
    assert_eq!(tree.dirty_count(), dirty);
    assert_eq!(db.emit(true), saved);
    db.compare(&Interval::default());
}

#[test]
fn inline_boundary_and_single_block_reads() {
    let mut db = Trial::new();
    let left: Bytes = [0; 16].into();
    let right: Bytes = [255; 16].into();
    let max = INLINE_LIMIT - left.len();
    db.change(Changes::from([
        (left.clone(), Some(vec![1; max].into())),
        (right.clone(), Some(vec![2; max].into())),
    ]));
    db.seal();
    assert_eq!(db.live.len(), 1);
    db.compare(&Interval::default());
    let bytes = vec![3; max + 1];
    db.change(Changes::from([(left.clone(), Some(bytes.clone().into()))]));
    db.seal();
    assert_eq!(db.live.len(), 2);
    // Inventory verified the chain but admitted only the leaf.
    let reads = db.pager.stats().1;
    let keys = db
        .tree
        .scan(
            &db.pager,
            &Interval::default(),
            Chunk {
                reverse: false,
                rows: 3,
                bytes: 100,
                keys_only: true,
            },
        )
        .unwrap();
    assert_eq!(keys, [(left.to_vec(), vec![]), (right.to_vec(), vec![])]);
    assert_eq!(db.pager.stats().1, reads);
    for _ in 0..3 {
        assert_eq!(db.tree.get(&db.pager, &left).unwrap().unwrap(), bytes);
    }
    assert_eq!(db.pager.stats().1, reads + 1);
    db.tree.inventory(&db.pager, |_| Ok(())).unwrap();
    assert_eq!(db.pager.stats().1, reads + 2);
    db.change(Changes::from([(left, Some(vec![4; max].into()))]));
    db.seal();
    assert_eq!(db.live.len(), 1);
    db.compare(&Interval::default());
}

#[test]
fn keys_spanning_multiple_pages() {
    let mut db = Trial::new();
    let mut changes = Changes::new();
    let mut keys = Vec::new();
    for size in [
        16,
        767,
        768,
        769,
        1052,
        1536,
        2837,
        4095,
        4096,
        4112,
        INTERNAL_KEY,
    ] {
        for tail in [0u8, 1, 255] {
            let mut raw = vec![1; size];
            raw[size - 1] = tail;
            keys.push(Bytes::from(raw));
        }
    }
    keys.sort();
    for (i, k) in keys.iter().enumerate() {
        changes.insert(
            k.clone(),
            Some(vec![i as u8; [0, 11, 128, 8193][i % 4]].into()),
        );
    }
    db.change(changes);
    db.compare(&Interval::default());
    db.seal();
    for key in &keys {
        assert_eq!(
            db.tree.get(&db.pager, key).unwrap().as_ref(),
            db.oracle.get(&**key)
        );
        for range in [
            Interval {
                low: Excluded(key.clone()),
                high: Unbounded,
            },
            Interval {
                low: Unbounded,
                high: Excluded(key.clone()),
            },
            Interval {
                low: Included(key.clone()),
                high: Included(key.clone()),
            },
            Interval::prefix(key),
        ] {
            db.compare(&range);
        }
    }
    db.change(
        keys.iter()
            .step_by(2)
            .map(|k| (k.clone(), Some(Bytes::from(b"hello".as_slice()))))
            .collect(),
    );
    db.compare(&Interval::default());
    db.seal();
    db.change(keys.into_iter().map(|k| (k, None)).collect());
    db.seal();
    assert!(db.live.is_empty());
    assert!(db.tree.root.is_none());
}

fn roll(x: &mut u64) -> u64 {
    *x = x
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *x
}

#[test]
fn branch_routes_match_full_separators_after_run_replacement() {
    fn target(slot: u64) -> Link {
        Link::Disk(Block {
            slot,
            height: 1,
            digest: [0; 16],
        })
    }
    let mut seed = 47;
    for prefix in [0, 1, 3, 4, 16, 24, 500] {
        for count in [1, 2, 7, 8, 9, 15, 16, 17, 33, 100, 143] {
            let base = vec![0x80; prefix];
            // Include equal padded heads, a long cross-run tie and a
            // mixture of minima shorter than, at and beyond four bytes.
            let key = |seed: &mut u64| {
                let mut key = base.clone();
                let r = roll(seed);
                match (r >> 32) % 5 {
                    0 => key.extend([0; 6]),
                    1 => key.extend([0xff; 4]),
                    _ => (),
                }
                let len = (r >> 43) as usize % 12;
                for _ in 0..len {
                    key.push(match (roll(seed) >> 32) as u8 {
                        0..=95 => 0,
                        96..=191 => 0xff,
                        b => b,
                    });
                }
                key
            };
            let mut values = BTreeSet::from([base.clone()]);
            while values.len() < count {
                values.insert(key(&mut seed));
            }
            let keys: Vec<_> = values.into_iter().collect();
            let branch = Branch::new(
                keys.iter()
                    .enumerate()
                    .map(|(i, k)| Child {
                        minimum: k.as_slice().into(),
                        target: target(i as u64 + 2),
                    })
                    .collect(),
                0,
            );
            let mut next = branch.clone();
            for i in (0..count).step_by(3) {
                next.replace(i, target(i as u64 + 999), 0);
            }
            for (i, k) in keys.iter().enumerate() {
                assert_eq!(branch.route(k), i);
                assert_eq!(next.route(k), i);
                let Link::Disk(old) = branch[i].target else {
                    unreachable!()
                };
                let Link::Disk(new) = next[i].target else {
                    unreachable!()
                };
                assert_eq!(old.slot, i as u64 + 2);
                assert_eq!(new.slot, i as u64 + if i % 3 == 0 { 999 } else { 2 });
            }
            for _ in 0..500 {
                let mut probe = key(&mut seed);
                match roll(&mut seed) >> 61 {
                    0 => probe.truncate(roll(&mut seed) as usize % (probe.len() + 1)),
                    1 if !probe.is_empty() => probe[0] ^= 1,
                    _ => (),
                }
                let expected = keys.partition_point(|k| k <= &probe).saturating_sub(1);
                assert_eq!(branch.route(&probe), expected);
                assert_eq!(next.route(&probe), expected);
            }
        }
    }
}

#[test]
fn ordered_oracle_across_splits_reloads_and_deletes() {
    let mut db = Trial::new();
    let mut seed = 42;
    let key = |i: u64| -> Bytes {
        let mut bytes =
            vec![(i % 5) as u8; [16, 18, 19, 20, 36, 552, 767, 769, 1968][(i % 9) as usize]];
        bytes.extend_from_slice(&i.to_be_bytes());
        bytes.into()
    };
    let lengths = [
        0, 1, 63, 127, 192, 256, 557, 984, 1024, 2023, 2024, 4100, 9500,
    ];
    for group in 0..56 {
        let mut batch = Changes::new();
        for _ in 0..(if group == 0 { 2000 } else { 64 }) {
            let id = roll(&mut seed) >> 8;
            let len = lengths[(roll(&mut seed) % lengths.len() as u64) as usize];
            let put = !roll(&mut seed).is_multiple_of(3);
            batch.insert(key(id % 1500), put.then(|| vec![group as u8; len].into()));
        }
        db.change(batch);
        if group % 3 == 0 {
            db.seal();
        }
        if group % 10 == 0 {
            db.compare(&Interval::default());
        }
        for _ in 0..6 {
            let k = key(roll(&mut seed) % 1500);
            assert_eq!(
                db.tree.get(&db.pager, &k).unwrap().as_ref(),
                db.oracle.get(&*k)
            );
        }
        let mut lo = key(roll(&mut seed) % 1500);
        let mut hi = key(roll(&mut seed) % 1500);
        if lo > hi {
            std::mem::swap(&mut lo, &mut hi);
        }
        db.compare(&Interval {
            low: Included(lo),
            high: Excluded(hi),
        });
    }
    db.compare(&Interval::default());
    db.seal();
    db.change(
        db.oracle
            .keys()
            .map(|k| (k.as_slice().into(), None))
            .collect(),
    );
    db.seal();
    assert!(db.live.is_empty());
}

#[test]
fn corrupted_payload_is_skipped_by_key_scan_and_detected_by_inventory() {
    let mut db = Trial::new();
    let key: Bytes = vec![1; 16].into();
    db.change([(key.clone(), Some(vec![8; 10000].into()))].into());
    db.seal();
    db.device
        .write(FileId::Data, 2 * SIZE as u64 + 100, &[44])
        .unwrap();
    let keys = db
        .tree
        .scan(
            &db.pager,
            &Interval::default(),
            Chunk {
                reverse: false,
                rows: 2,
                bytes: 1024,
                keys_only: true,
            },
        )
        .unwrap();
    assert_eq!(keys, vec![(key.to_vec(), vec![])]);
    assert!(matches!(
        db.tree.get(&db.pager, &key),
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(
        db.tree.inventory(&db.pager, |_| Ok(())),
        Err(Error::Corrupt(_))
    ));
}
