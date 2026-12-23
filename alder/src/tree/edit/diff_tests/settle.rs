//! A checkpoint that is cut while edits carry on. After it settles, the live
//! tree must be the one that replay from the sealed root would build from the
//! same edits, and the slots given up on the way must be the ones that replay
//! retires. The only licensed difference is a large value that a frozen leaf
//! held in memory: the live tree keeps it there and writes its chain again.
use super::*;
use crate::commit::teams::with_helpers;
use crate::range::Interval;
use crate::tree::{Chunk, Row};

fn rows(tree: &Tree, pager: &Pager) -> Vec<Row> {
    let all = Chunk {
        reverse: false,
        keys_only: false,
        rows: usize::MAX,
        bytes: usize::MAX,
    };
    tree.scan(pager, &Interval::default(), all).unwrap()
}

fn inventory(tree: &Tree, pager: &Pager) -> BTreeSet<u64> {
    let mut seen = BTreeSet::new();
    tree.inventory(pager, |b| {
        assert!(seen.insert(b.slot), "duplicate block {}", b.slot);
        Ok(())
    })
    .unwrap();
    seen
}

/// Blocks of resident values under this link, wherever they came from.
fn resident_blocks(link: &Link) -> u64 {
    let Link::Dirty(node) = link else { return 0 };
    match &node.kind {
        NodeKind::Branch(edges) => edges.iter().map(|e| resident_blocks(&e.target)).sum(),
        NodeKind::Leaf(leaf) => {
            leaf.blocks() - 1 + leaf.suffixes.iter().map(resident_blocks).sum::<u64>()
        }
    }
}

/// Bytes charged to each distinct node under this link, itself excluded
/// from its parent's share.
fn own_bytes(link: &Link, seen: &mut BTreeSet<usize>) -> usize {
    let Link::Dirty(node) = link else { return 0 };
    if !seen.insert(Arc::as_ptr(node) as usize) {
        return 0;
    }
    let below: Vec<&Link> = match &node.kind {
        NodeKind::Branch(edges) => edges.iter().map(|e| &e.target).collect(),
        NodeKind::Leaf(leaf) => leaf.suffixes.iter().collect(),
    };
    let shared: usize = below.iter().map(|l| l.cost().1).sum();
    node.memory - shared + below.into_iter().map(|l| own_bytes(l, seen)).sum::<usize>()
}

#[derive(Default)]
struct Totals {
    /// Frozen nodes that an edit replaced before their checkpoint settled.
    replaced: usize,
    /// Chain blocks retired because a new leaf kept the value in memory.
    rewritten: u64,
    /// Checkpoints whose settled tree matched replay node for node.
    identical: usize,
    helpers: usize,
    /// Sealed leaves of a frozen tree that were handed on for reuse.
    reused: usize,
}

struct Overlap {
    disk: DiskFixture,
    tree: Tree,
    buffers: Buffers,
    workers: usize,
    totals: Totals,
}

impl Overlap {
    fn new(workers: usize) -> Self {
        Self {
            disk: DiskFixture::new(),
            tree: Tree::default(),
            buffers: Buffers::default(),
            workers,
            totals: Totals::default(),
        }
    }

    /// One edit of `tree` by the real editor, with helpers and recycled
    /// buffers, checked against the reference editor.
    fn plan(&mut self, tree: &Tree, batch: &Arc<Changes>) -> Plan {
        let want = ref_edit_bounded(tree, &self.disk.pager, batch, usize::MAX).unwrap();
        let (got, started) = with_helpers(&self.disk.pager, batch, self.workers, None, |input| {
            tree.edit_from(input, batch, usize::MAX, usize::MAX, &mut self.buffers)
        });
        let (got, _) = got.unwrap();
        self.totals.helpers += started;
        assert_plans_identical(&got, &want);
        got
    }

    /// Edits with no checkpoint in flight.
    fn edit(&mut self, batch: Changes) {
        let plan = self.plan(&self.tree.clone(), &Arc::new(batch));
        assert!(plan.replaced.is_empty(), "nothing is frozen");
        for slot in &plan.retired {
            assert!(self.disk.live.remove(slot), "retired unknown slot {slot}");
        }
        let old = std::mem::replace(&mut self.tree, plan.tree);
        self.buffers.collect(old, 32 << 20);
    }

    /// Cut, apply `batches` to the live tree, and seal the frozen tree
    /// before batch `seal_at`. Then settle and compare with replay.
    fn checkpoint(&mut self, batches: Vec<Changes>, seal_at: usize) {
        // Take the tree so that the frozen one is ours alone at the end.
        let frozen = std::mem::take(&mut self.tree);
        let mut live = frozen.cut().unwrap();
        assert_eq!(live.fresh_count(), 0);
        assert!(live.cut().is_err() || live.dirty_count() == 0);
        let batches: Vec<_> = batches.into_iter().map(Arc::new).collect();
        let mut retired = Vec::new();
        let mut replaced = Vec::new();
        let mut root = None;
        for step in 0..=batches.len() {
            if step == seal_at {
                root = Some(self.seal_frozen(&frozen));
            }
            let Some(batch) = batches.get(step) else {
                break;
            };
            let plan = self.plan(&live, batch);
            retired.extend(plan.retired);
            replaced.extend(plan.replaced);
            let old = std::mem::replace(&mut live, plan.tree);
            self.buffers.collect(old, 32 << 20);
        }
        let root = root.expect("sealed");

        // While the checkpoint is in flight both trees are in memory. The
        // live tree's charge and that of the replaced nodes cover exactly
        // the nodes the two hold between them.
        let mut seen = BTreeSet::new();
        let held = [&frozen, &live]
            .into_iter()
            .filter_map(|t| t.root.as_ref())
            .map(|link| own_bytes(link, &mut seen))
            .sum::<usize>();
        let charged = live.memory() + replaced.iter().map(Frozen::bytes).sum::<usize>();
        assert_eq!(charged, held, "charge during the overlap");

        let settled = live.settle().unwrap();
        assert_eq!(settled.dirty_count(), settled.fresh_count());
        assert_eq!(
            rows(&settled, &self.disk.pager),
            rows(&live, &self.disk.pager)
        );
        self.totals.replaced += replaced.len();
        for node in &replaced {
            let before = retired.len();
            node.slots(&mut retired).unwrap();
            assert_eq!((retired.len() - before) as u64, node.blocks());
        }
        drop(replaced);

        // The same edits against what the checkpoint left on disk.
        let mut replay = Tree {
            root: root.map(Link::Disk),
            epoch: settled.epoch,
        };
        let mut replay_retired = Vec::new();
        for batch in &batches {
            let plan = replay.edit(&self.disk.pager, batch).unwrap();
            assert!(plan.replaced.is_empty());
            replay_retired.extend(plan.retired);
            replay = plan.tree;
        }
        let ours: BTreeSet<u64> = retired.iter().copied().collect();
        let theirs: BTreeSet<u64> = replay_retired.iter().copied().collect();
        assert_eq!(ours.len(), retired.len(), "slot retired twice");
        assert_eq!(theirs.len(), replay_retired.len());
        assert!(theirs.is_subset(&ours), "replay retired a slot we kept");
        // Each extra slot is a chain block that the live tree holds in
        // memory again. Nothing else may differ.
        let extra = (ours.len() - theirs.len()) as u64;
        assert_eq!(settled.dirty_count() - replay.dirty_count(), extra);
        let carried = settled.root.as_ref().map_or(0, resident_blocks)
            - replay.root.as_ref().map_or(0, resident_blocks);
        assert_eq!(carried, extra);
        assert!(settled.memory() >= replay.memory());
        assert_eq!(settled.height(), replay.height());
        assert_eq!(
            collect_shape(&settled, &self.disk.pager),
            collect_shape(&replay, &self.disk.pager),
            "page boundaries differ from replay"
        );
        assert_eq!(
            rows(&settled, &self.disk.pager),
            rows(&replay, &self.disk.pager)
        );
        if extra == 0 {
            assert_eq!(settled.memory(), replay.memory());
            match (&settled.root, &replay.root) {
                (Some(a), Some(b)) => assert_links_identical(a, b),
                (None, None) => {}
                _ => panic!("root presence differs from replay"),
            }
            self.totals.identical += 1;
        }
        self.totals.rewritten += extra;

        for slot in &retired {
            assert!(self.disk.live.remove(slot), "retired unknown slot {slot}");
        }
        // Only now is the frozen tree ours alone, and its nodes may be reused.
        drop(live);
        let sealed =
            |spares: &[Arc<Node>]| spares.iter().filter(|n| n.sealed.get().is_some()).count();
        let before = sealed(self.buffers.spares());
        self.buffers.collect(frozen, 32 << 20);
        self.totals.reused += sealed(self.buffers.spares()) - before;
        self.tree = settled;
    }

    /// The seal is also the check on every slot given up before the cut:
    /// the sealed tree must reach exactly the slots still counted as live.
    fn seal_frozen(&mut self, frozen: &Tree) -> Option<Block> {
        let before = self.disk.at;
        let root = frozen
            .seal_frozen(&mut Writer(&mut self.disk.at, &self.disk.device))
            .unwrap();
        assert_eq!(frozen.dirty_count(), self.disk.at - before);
        self.disk.live.extend(before..self.disk.at);
        self.disk.pager.resize(0);
        self.disk.pager.resize(128 * 1024);
        let sealed = Tree::from_disk(root);
        assert_eq!(inventory(&sealed, &self.disk.pager), self.disk.live);
        assert_eq!(
            rows(&sealed, &self.disk.pager),
            rows(frozen, &self.disk.pager)
        );
        // A node keeps one address.
        assert!(
            root.is_none() || frozen.dirty_count() == 0 || frozen.seal_frozen(&mut Refuse).is_err()
        );
        root
    }
}

struct Refuse;

impl Sink for Refuse {
    fn put(&mut self, _: &[u8; SIZE]) -> Result<Block> {
        Ok(Block {
            slot: u64::MAX,
            height: 0,
            digest: [0; 16],
        })
    }
}

fn random_batch(rng: &mut Rng, keys: &[Bytes], lens: &[usize], count: usize, tag: u8) -> Changes {
    let mut batch = Changes::new();
    for _ in 0..count {
        let k = keys[rng.below(keys.len())].clone();
        let v = if rng.below(4) == 0 {
            None
        } else {
            let len = lens[rng.below(lens.len())];
            Some(Bytes::from(vec![tag.wrapping_add(len as u8); len]))
        };
        batch.insert(k, v);
    }
    batch
}

/// Mixed keys, including suffix trees several segments deep, through many
/// checkpoints. The seal falls before the edits, between them and after.
fn random_overlaps(lens: &[usize], seed: u64) -> Totals {
    let mut run = Overlap::new(0);
    let mut rng = Rng(seed);
    let keys: Vec<Bytes> = (0..700).map(|id| make_mixed_key(&mut rng, id)).collect();
    for round in 0..48u8 {
        for _ in 0..rng.below(4) {
            let count = [1, 3, 30, 90][rng.below(4)];
            let batch = random_batch(&mut rng, &keys, lens, count, round);
            run.edit(batch);
        }
        let steps = rng.below(6);
        let batches: Vec<_> = (0..steps)
            .map(|_| {
                let count = [1, 1, 2, 12, 40, 120][rng.below(6)];
                random_batch(&mut rng, &keys, lens, count, round.wrapping_mul(3))
            })
            .collect();
        let seal_at = rng.below(steps + 1);
        run.checkpoint(batches, seal_at);
    }
    // Empty the tree across one more checkpoint, down through every
    // collapse of the root.
    let all: Vec<Bytes> = rows(&run.tree, &run.disk.pager)
        .into_iter()
        .map(|(k, _)| Bytes::from(k))
        .collect();
    let batches: Vec<Changes> = all
        .chunks(all.len().div_ceil(5).max(1))
        .map(|part| part.iter().map(|k| (k.clone(), None)).collect())
        .collect();
    let seal_at = batches.len().min(2);
    run.checkpoint(batches, seal_at);
    assert!(run.tree.root.is_none());
    run.checkpoint(Vec::new(), 0);
    assert!(
        run.disk.live.is_empty(),
        "slots leaked: {:?}",
        run.disk.live
    );
    run.totals
}

#[test]
fn settled_tree_is_the_replayed_tree_without_large_values() {
    // The longest key piece and the longest value still fit inline.
    let totals = random_overlaps(
        &[0, 1, 16, 48, 217, 218, 500, 984, 1200],
        0x2026_1223_0041_0001,
    );
    assert_eq!(totals.rewritten, 0);
    assert_eq!(totals.identical, 50);
    assert!(
        totals.replaced > 300,
        "few frozen nodes replaced: {}",
        totals.replaced
    );
}

#[test]
fn settled_tree_matches_replay_with_large_values_carried_over() {
    let lens = [
        0, 16, 217, 984, 985, 1272, 1273, 2023, 2024, 4200, 8193, 13000,
    ];
    let totals = random_overlaps(&lens, 0x2026_1223_0041_0002);
    assert!(
        totals.rewritten > 50,
        "few chains carried: {}",
        totals.rewritten
    );
    assert!(totals.identical >= 2);
    assert!(
        totals.replaced > 300,
        "few frozen nodes replaced: {}",
        totals.replaced
    );
}

fn wide_key(i: u32) -> Bytes {
    let mut k = vec![3; 16];
    k.extend(i.to_be_bytes());
    Bytes::from(k)
}

/// A tree three levels deep, edited by 2,000 rows at a time so that helpers
/// rebuild sections of a frozen root, with recycled buffers throughout.
#[test]
fn helpers_and_recycled_buffers_across_overlapped_checkpoints() {
    let mut run = Overlap::new(4);
    let mut rng = Rng(0x2026_1223_0041_0003);
    let n = 8800u32;
    let base: Changes = (0..n)
        .map(|i| (wide_key(i * 2), Some(Bytes::from(vec![i as u8; 225]))))
        .collect();
    run.edit(base);
    assert!(run.tree.height() >= 3);
    for round in 0..6u8 {
        let mut batches = Vec::new();
        for step in 0..3u8 {
            let mut batch = Changes::new();
            while batch.len() < 2000 {
                let i = rng.below(n as usize * 2) as u32;
                let len = match rng.below(90) {
                    0 if round % 2 == 1 => 5700,
                    1 => 0,
                    _ => rng.below(450),
                };
                let keep = i % 5 != u32::from(round + step) % 5;
                batch.insert(wide_key(i), keep.then(|| Bytes::from(vec![round; len])));
            }
            batches.push(batch);
        }
        run.checkpoint(batches, usize::from(round % 4));
        if round == 2 {
            // Most of the tree is on disk now. Touch its two ends so that
            // the next cut freezes a thin resident top over disk links.
            let ends = [
                (wide_key(0), Some(Bytes::from(&b"x"[..]))),
                (wide_key(2 * n), None),
            ];
            run.edit(Changes::from(ends));
        }
    }
    assert!(
        run.totals.helpers >= 24,
        "no division of labour: {}",
        run.totals.helpers
    );
    assert!(
        run.totals.replaced > 1000,
        "few frozen nodes replaced: {}",
        run.totals.replaced
    );
    assert!(run.totals.rewritten > 0);
    assert!(
        run.totals.reused > 1000,
        "few sealed leaves reused: {}",
        run.totals.reused
    );

    // Collapse three levels to one leaf across a checkpoint.
    let keep = 20;
    let batches: Vec<Changes> = (0..4)
        .map(|part| {
            (keep..=2 * n)
                .filter(|i| i % 4 == part)
                .map(|i| (wide_key(i), None))
                .collect()
        })
        .collect();
    run.checkpoint(batches, 1);
    assert_eq!(run.tree.height(), 1);
    run.checkpoint(Vec::new(), 0);
    assert_eq!(inventory(&run.tree, &run.disk.pager), run.disk.live);
}

/// With no edit between the cut and the settling, as when a checkpoint still
/// holds every writer back, the settled tree is the sealed root.
#[test]
fn a_cut_with_no_edits_settles_to_the_sealed_root() {
    let mut run = Overlap::new(0);
    let mut rng = Rng(0x2026_1223_0041_0004);
    let keys: Vec<Bytes> = (0..300).map(|id| make_mixed_key(&mut rng, id)).collect();
    let lens = [0, 48, 500, 1200, 5000];
    for round in 0..8u8 {
        let batch = random_batch(&mut rng, &keys, &lens, 80, round);
        run.edit(batch);
        let dirty = run.tree.dirty_count();
        assert!(dirty > 0);
        let before = run.disk.at;
        run.checkpoint(Vec::new(), 0);
        assert_eq!(run.disk.at - before, dirty);
        assert_eq!(run.tree.dirty_count(), 0);
        assert!(run.tree.clean_root().is_some());
    }
    assert_eq!(run.totals.replaced, 0);
    assert_eq!(run.totals.identical, 8);
}

/// A second cut before the first has settled would leave two frozen
/// generations in one tree. Settling before the seal has nothing to link to.
#[test]
fn an_unsettled_cut_refuses_another_and_settling_needs_the_seal() {
    let pager = Pager::new(None, 0);
    let row = |i: u32| (wide_key(i), Some(Bytes::from(vec![7; 100])));
    let frozen = Tree::default()
        .edit(&pager, &(0..400).map(row).collect())
        .unwrap()
        .tree;
    let live = frozen.cut().unwrap();
    assert!(matches!(live.cut(), Err(Error::Invalid(_))));
    assert!(matches!(live.settle(), Err(Error::Corrupt(_))));
    let plan = live.edit(&pager, &Changes::from([row(1000)])).unwrap();
    assert!(!plan.replaced.is_empty());
    assert!(plan.tree.fresh_count() < plan.tree.dirty_count());
    assert!(matches!(plan.tree.cut(), Err(Error::Invalid(_))));
    assert!(matches!(plan.tree.settle(), Err(Error::Corrupt(_))));
    let mut slots = Vec::new();
    assert!(matches!(
        plan.replaced[0].slots(&mut slots),
        Err(Error::Corrupt(_))
    ));
    assert!(slots.is_empty());
}

/// The keys that bound the second leaf of the first branch below the root,
/// and whether that branch has a single child.
fn first_branch(tree: &Tree) -> (Bytes, Bytes, bool) {
    let Some(Link::Dirty(root)) = &tree.root else {
        panic!("resident root");
    };
    let NodeKind::Branch(top) = &root.kind else {
        panic!("branch root");
    };
    let Link::Dirty(first) = &top[0].target else {
        panic!("resident branch");
    };
    let NodeKind::Branch(low) = &first.kind else {
        panic!("three levels");
    };
    let inner = low.iter().nth(1).map(|e| e.minimum.clone());
    (
        inner.unwrap_or_else(|| top[1].minimum.clone()),
        top[1].minimum.clone(),
        low.len() == 1,
    )
}

/// A branch left with one child stays until a later edit removes its
/// siblings. When a cut falls between the two, the collapse of the root
/// steps through a frozen branch, and its page must go like any other.
#[test]
fn a_collapse_through_a_frozen_branch_retires_it() {
    for seal_at in [0, 1] {
        let mut run = Overlap::new(0);
        let n = 8800u32;
        let keys: Vec<Bytes> = (0..n).map(wide_key).collect();
        let value = Some(Bytes::from(vec![9; 225]));
        run.edit(keys.iter().map(|k| (k.clone(), value.clone())).collect());
        assert_eq!(run.tree.height(), 3);
        let (inner, outer, lone) = first_branch(&run.tree);
        assert!(!lone);
        let within = |k: &&Bytes| ***k >= *inner && ***k < *outer;
        run.edit(
            keys.iter()
                .filter(within)
                .map(|k| (k.clone(), None))
                .collect(),
        );
        assert!(first_branch(&run.tree).2, "the branch kept several leaves");

        let rest = keys.iter().filter(|k| ***k >= *outer);
        let rest: Changes = rest.map(|k| (k.clone(), None)).collect();
        run.checkpoint(vec![rest], seal_at);
        // Replay retires the slot of the branch that the collapse stepped
        // through, so the comparison fails if this side keeps it.
        assert!(run.totals.replaced > 2);
        assert_eq!(run.tree.height(), 1);
        assert!(run.tree.dirty_count() == 0 && run.tree.clean_root().is_some());
        assert_eq!(inventory(&run.tree, &run.disk.pager), run.disk.live);
        assert_eq!(run.disk.live.len(), 1);
    }
}

/// How long the settling takes at the shape of the recorded benchmark: about
/// 60,000 leaves on disk, 7,400 of them dirty at the cut, and a number of
/// small commits between the cut and the settling. Also how long it takes to
/// free what the settling leaves behind, which must not happen while writers
/// wait. Set `TMPDIR` to a directory on disk: the tree takes about 300 MiB.
///
/// `cargo test --release -p alder --lib settle::settling_costs -- --ignored --nocapture`
#[test]
#[ignore = "timing; run in release with --nocapture"]
fn settling_costs() {
    use std::time::Instant;
    let mut disk = DiskFixture::new();
    let mut rng = Rng(0x2026_1223_0041_0009);
    let n = 420_000u32;
    let row = |i: u32, tag: u8| (wide_key(i), Some(Bytes::from(vec![tag; 512])));
    let mut tree = Tree::default();
    for start in (0..n).step_by(8192) {
        let batch: Changes = (start..(start + 8192).min(n)).map(|i| row(i, 1)).collect();
        tree = tree.edit(&disk.pager, &batch).unwrap().tree;
    }
    let flush = |tree: Tree, disk: &mut DiskFixture| {
        let live = tree.cut().unwrap();
        tree.seal_frozen(&mut Writer(&mut disk.at, &disk.device))
            .unwrap();
        live.settle().unwrap()
    };
    tree = flush(tree, &mut disk);
    eprintln!("{} pages on disk", disk.at);
    let commit = |tree: &Tree, disk: &DiskFixture, rng: &mut Rng, tag: u8| {
        let batch: Changes = (0..4)
            .map(|_| row(rng.below(n as usize) as u32, tag))
            .collect();
        tree.edit(&disk.pager, &batch).unwrap()
    };
    for after in [0usize, 50, 1000, 10_000, 40_000] {
        for _ in 0..3700 {
            tree = commit(&tree, &disk, &mut rng, 2).tree;
        }
        let frozen = tree;
        let mut live = frozen.cut().unwrap();
        let mut replaced = Vec::new();
        for _ in 0..after {
            let plan = commit(&live, &disk, &mut rng, 3);
            replaced.extend(plan.replaced);
            live = plan.tree;
        }
        let (dirty, fresh) = (live.dirty_count(), live.fresh_count());
        frozen
            .seal_frozen(&mut Writer(&mut disk.at, &disk.device))
            .unwrap();
        let began = Instant::now();
        let settled = live.settle().unwrap();
        let settling = began.elapsed();
        let began = Instant::now();
        let mut slots = Vec::new();
        for node in &replaced {
            node.slots(&mut slots).unwrap();
        }
        let resolving = began.elapsed();
        let began = Instant::now();
        drop((frozen, live, replaced));
        let freeing = began.elapsed();
        eprintln!(
            "{after:>6} commits after the cut: {} frozen pages, {dirty} dirty of which {fresh} \
             fresh, settling {settling:?}, {} slots resolved in {resolving:?}, freeing {freeing:?}",
            dirty - fresh + slots.len() as u64,
            slots.len(),
        );
        assert_eq!(settled.dirty_count(), settled.fresh_count());
        tree = flush(settled, &mut disk);
    }
}
