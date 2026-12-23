mod capture;
mod settle;
mod team;
use super::*;
use crate::device::{Device, FileId, Files};
use crate::format::{Block, Bytes, Changes, INTERNAL_KEY, MAX_VALUE, hash};
use crate::page::{Entry, Kind, Page, SIZE};
use crate::pager::{Pager, Sink};
use std::collections::BTreeSet;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Reference implementation (simple, textbook copy-on-write, no fast paths)
// ---------------------------------------------------------------------------

fn group_len(entries: &[Entry<'_>]) -> usize {
    if Page::fits(entries) {
        return entries.len();
    }
    let mut lo = 1;
    let mut hi = entries.len().min(1025);
    while hi - lo > 1 {
        let mid = (lo + hi) / 2;
        if Page::fits(&entries[..mid]) {
            lo = mid
        } else {
            hi = mid
        }
    }
    (lo * 4 / 5).max(2).min(lo)
}

struct RefPatch<'a> {
    src: &'a Pager,
    epoch: u32,
    retired: Vec<u64>,
    replaced: Vec<Frozen>,
    remaining: usize,
}

struct RefItem<'a> {
    key: Bytes,
    value: Cell<'a>,
}

fn ref_edit_bounded(tree: &Tree, src: &Pager, edits: &Changes, bytes: usize) -> Result<Plan> {
    if edits.is_empty() {
        return Ok(Plan {
            tree: tree.clone(),
            retired: Vec::new(),
            replaced: Vec::new(),
            built: 0,
        });
    }
    let mut patch = RefPatch {
        src,
        epoch: tree.epoch,
        retired: Vec::new(),
        replaced: Vec::new(),
        remaining: bytes,
    };
    let mut rows = Vec::with_capacity(edits.len());
    for (k, v) in edits {
        if k.len() > INTERNAL_KEY || v.as_ref().is_some_and(|v| v.len() > MAX_VALUE) {
            return Err(Error::Limit("entry size"));
        }
        rows.push((k.as_ref(), v.as_ref()));
    }
    let root = patch.root(tree.root.as_ref(), &rows, 0)?;
    if root
        .as_ref()
        .is_some_and(|r| r.height() as usize > MAX_DEPTH)
    {
        return Err(Error::Limit("tree depth"));
    }
    Ok(Plan {
        tree: Tree {
            root,
            epoch: tree.epoch,
        },
        retired: patch.retired,
        replaced: patch.replaced,
        built: bytes - patch.remaining,
    })
}

impl RefPatch<'_> {
    fn root(
        &mut self,
        old: Option<&Link>,
        edits: &[Edit<'_>],
        depth: usize,
    ) -> Result<Option<Link>> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit("tree depth"));
        }
        let mut children = match old {
            None => self.merge(None, edits, depth)?,
            Some(link) => self.rewrite(link, edits, depth)?,
        };
        while children.len() > 1 {
            children = ref_parents(children, &mut self.remaining, self.epoch)?;
        }
        let Some(child) = children.pop() else {
            return Ok(None);
        };
        let mut root = child.target;
        while root.height() > 1 {
            let frame = root.frame(self.src)?;
            if frame.leaf().is_some() || frame.count() != 1 {
                break;
            }
            let child = frame.child(0)?;
            self.unlink(&root)?;
            root = child;
        }
        Ok(Some(root))
    }

    fn retire(&mut self, slot: u64) -> Result<()> {
        charge(&mut self.remaining, 8)?;
        self.retired.push(slot);
        Ok(())
    }

    // A node of an earlier epoch has slots coming from the checkpoint that
    // froze it. Charge one retirement for each and remember the node.
    fn unlink(&mut self, old: &Link) -> Result<()> {
        match old {
            Link::Disk(block) => self.retire(block.slot),
            Link::Dirty(node) if node.epoch != self.epoch => {
                let blocks = match &node.kind {
                    NodeKind::Branch(_) => 1,
                    NodeKind::Leaf(leaf) => {
                        let chains = leaf.pending.iter().map(|v| blob::blocks(v.len()));
                        1 + chains.sum::<u64>()
                    }
                };
                charge(&mut self.remaining, blocks as usize * 8)?;
                self.replaced.push(Frozen::new(node));
                Ok(())
            }
            Link::Dirty(_) => Ok(()),
        }
    }

    fn rewrite(&mut self, old: &Link, mut edits: &[Edit<'_>], depth: usize) -> Result<Vec<Child>> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit("tree depth"));
        }
        self.unlink(old)?;
        let frame = old.frame(self.src)?;
        if let Some(leaf) = frame.leaf() {
            return self.merge(Some(leaf), edits, depth);
        }
        let edges = frame.edges()?;
        if edges.is_empty() {
            return Err(Error::Corrupt("empty branch"));
        }
        let mut out = Vec::with_capacity(edges.len());
        for (i, edge) in edges.iter().enumerate() {
            let n = match edges.get(i + 1) {
                None => edits.len(),
                Some(next) => edits.partition_point(|(k, _)| *k < next.minimum.as_ref()),
            };
            if n == 0 {
                out.push(edge.clone());
            } else {
                out.extend(self.rewrite(&edge.target, &edits[..n], depth + 1)?);
                edits = &edits[n..];
            }
        }
        ref_parents(out, &mut self.remaining, self.epoch)
    }

    fn merge<'a>(
        &mut self,
        leaf: Option<LeafView<'a>>,
        mut edits: &[Edit<'a>],
        depth: usize,
    ) -> Result<Vec<Child>> {
        let mut out = Vec::new();
        let mut i = 0;
        let len = leaf.map_or(0, |l| l.page.len());
        while i < len || !edits.is_empty() {
            let old = leaf.filter(|_| i < len);
            let (first, value) = match edits.first() {
                Some(&(k, v)) => (k, v),
                None => {
                    out.push(ref_existing(old.unwrap(), i)?);
                    i += 1;
                    continue;
                }
            };
            let key = &first[..first.len().min(SEGMENT)];
            let equal = match old.map(|l| l.page.compare(i, key)) {
                Some(Ordering::Less) => {
                    out.push(ref_existing(old.unwrap(), i)?);
                    i += 1;
                    continue;
                }
                Some(Ordering::Equal) => {
                    i += 1;
                    old
                }
                _ => None,
            };
            if key.len() == SEGMENT {
                let end = edits.partition_point(|(k, _)| k.starts_with(key));
                let nested: Vec<_> = edits[..end]
                    .iter()
                    .map(|&(k, v)| (&k[SEGMENT..], v))
                    .collect();
                let previous = equal.map(|l| l.subtree(i - 1)).transpose()?;
                if let Some(child) = self.root(previous.as_ref(), &nested, depth + 1)? {
                    out.push(RefItem {
                        key: Arc::from(key),
                        value: Cell::Suffix(child),
                    });
                }
                edits = &edits[end..];
            } else {
                if let Some(l) = equal
                    && l.page.overflow(i - 1)
                {
                    let raw = l.page.value(i - 1);
                    if blob::resident(raw, l.pending)?.is_none() {
                        Blob::decode(raw)?.visit(self.src, |at| self.retire(at.slot))?;
                    }
                }
                if let Some(bytes) = value {
                    let value = if key.len() + bytes.len() <= INLINE_LIMIT {
                        Cell::Inline(bytes)
                    } else {
                        Cell::Large(bytes.clone())
                    };
                    out.push(RefItem {
                        key: Arc::from(key),
                        value,
                    });
                }
                edits = &edits[1..];
            }
        }
        ref_leaves(out, &mut self.remaining, self.epoch)
    }
}

fn ref_existing<'a>(leaf: LeafView<'a>, i: usize) -> Result<RefItem<'a>> {
    let key: Bytes = leaf.page.key(i).into();
    let val = leaf.page.value(i);
    let value = if key.len() == SEGMENT {
        Cell::Suffix(leaf.subtree(i)?)
    } else if !leaf.page.overflow(i) {
        Cell::Inline(val)
    } else if let Some(v) = blob::resident(val, leaf.pending)? {
        Cell::Large(v.clone())
    } else {
        Cell::Existing(Blob::decode(val)?)
    };
    Ok(RefItem { key, value })
}

fn ref_parents(edges: Vec<Child>, remaining: &mut usize, epoch: u32) -> Result<Vec<Child>> {
    let mut result = Vec::new();
    let dummy = [0; Block::WIDTH];
    let entries: Vec<_> = edges
        .iter()
        .map(|c| Entry {
            key: &c.minimum,
            value: &dummy,
            overflow: false,
        })
        .collect();
    let mut i = 0;
    while i < edges.len() {
        let n = group_len(&entries[i..]);
        let group = &edges[i..i + n];
        let mut memory = size_of::<Node>() + 16 + Branch::overhead(n);
        let mut shared = 0;
        let mut dirty = 1;
        let mut fresh = 1;
        for c in group {
            let (count, heap) = c.target.cost();
            dirty += count;
            fresh += c.target.fresh(epoch);
            shared += heap;
            memory += size_of::<Child>() + 16 + c.minimum.len() + heap;
        }
        charge(remaining, memory - shared)?;
        let height = group
            .iter()
            .map(|c| c.target.height())
            .max()
            .unwrap_or_default()
            .saturating_add(1);
        let counts = Counts {
            dirty,
            fresh,
            memory,
        };
        let branch = NodeKind::Branch(Branch::new(group.to_vec(), epoch));
        let node = Node::new(branch, height, epoch, counts);
        result.push(Child {
            minimum: group[0].minimum.clone(),
            target: Link::Dirty(Arc::new(node)),
        });
        i += n;
    }
    Ok(result)
}

fn ref_leaves(items: Vec<RefItem<'_>>, remaining: &mut usize, epoch: u32) -> Result<Vec<Child>> {
    let dummy = [0; DESCRIPTOR];
    let entries: Vec<_> = items
        .iter()
        .map(|item| {
            let (value, overflow) = match item.value {
                Cell::Inline(bytes) => (bytes, false),
                Cell::Suffix(_) => (&dummy[..Block::WIDTH], false),
                _ => (dummy.as_slice(), true),
            };
            Entry {
                key: &item.key,
                value,
                overflow,
            }
        })
        .collect();
    let mut descriptors = vec![[0u8; DESCRIPTOR]; items.len()];
    let mut start = 0;
    let mut result = Vec::new();
    while start < entries.len() {
        let n = group_len(&entries[start..]);
        let mut memory = size_of::<Leaf<[u8; crate::page::SIZE]>>() + size_of::<Node>() + 16;
        let mut shared = 0;
        let mut dirty = 1;
        let mut fresh = 1;
        let mut pending = Vec::new();
        let mut suffixes = Vec::new();
        for (dst, item) in descriptors[start..start + n]
            .iter_mut()
            .zip(&items[start..start + n])
        {
            match &item.value {
                Cell::Inline(_) => (),
                Cell::Existing(b) => *dst = b.encode(),
                Cell::Large(bytes) => {
                    *dst = blob::pending(bytes.len(), pending.len());
                    pending.push(bytes.clone());
                    memory += bytes.len() + size_of::<Bytes>() + 16;
                    dirty += blob::blocks(bytes.len());
                    fresh += blob::blocks(bytes.len());
                }
                Cell::Suffix(target) => {
                    let (count, heap) = target.cost();
                    shared += heap;
                    memory += size_of::<Link>() + heap;
                    dirty += count;
                    fresh += target.fresh(epoch);
                    dst[8..16].copy_from_slice(&(suffixes.len() as u64).to_le_bytes());
                    suffixes.push(target.clone());
                }
            }
        }
        charge(remaining, memory - shared)?;
        let mut group = entries[start..start + n].to_vec();
        for ((entry, slot), item) in group
            .iter_mut()
            .zip(&descriptors[start..start + n])
            .zip(&items[start..start + n])
        {
            if !matches!(item.value, Cell::Inline(_)) {
                entry.value = &slot[..entry.value.len()];
            }
        }
        let page = Page::pack(Kind::Leaf, &group).ok_or(Error::Corrupt("invalid prepared leaf"))?;
        let height = suffixes
            .iter()
            .map(Link::height)
            .max()
            .unwrap_or_default()
            .saturating_add(1);
        let counts = Counts {
            dirty,
            fresh,
            memory,
        };
        let leaf = NodeKind::Leaf(Leaf::new(&page, pending.into(), suffixes.into()));
        let node = Node::new(leaf, height, epoch, counts);
        result.push(Child {
            minimum: items[start].key.clone(),
            target: Link::Dirty(Arc::new(node)),
        });
        start += n;
    }
    Ok(result)
}

/// Computes the exact planning memory budget required by `ref_edit_bounded`.
fn ref_exact_budget(tree: &Tree, src: &Pager, edits: &Changes) -> usize {
    let mut patch = RefPatch {
        src,
        epoch: tree.epoch,
        retired: Vec::new(),
        replaced: Vec::new(),
        remaining: usize::MAX,
    };
    let rows: Vec<_> = edits
        .iter()
        .map(|(k, v)| (k.as_ref(), v.as_ref()))
        .collect();
    patch.root(tree.root.as_ref(), &rows, 0).unwrap();
    usize::MAX - patch.remaining
}

// ---------------------------------------------------------------------------
// Structural & byte-level tree equivalence helpers
// ---------------------------------------------------------------------------

fn assert_links_identical(got: &Link, want: &Link) {
    match (got, want) {
        (Link::Disk(a), Link::Disk(b)) => assert_eq!(a, b, "disk block mismatch"),
        (Link::Dirty(a), Link::Dirty(b)) => {
            assert_eq!(a.height, b.height, "node height mismatch");
            assert_eq!(a.epoch, b.epoch, "node epoch mismatch");
            assert_eq!(a.dirty, b.dirty, "node dirty count mismatch");
            assert_eq!(a.fresh, b.fresh, "node fresh count mismatch");
            assert_eq!(a.memory, b.memory, "node memory mismatch");
            match (&a.kind, &b.kind) {
                (NodeKind::Branch(ea), NodeKind::Branch(eb)) => {
                    assert_eq!(ea.len(), eb.len(), "branch fanout mismatch");
                    for (ca, cb) in ea.iter().zip(eb.iter()) {
                        assert_eq!(ca.minimum, cb.minimum, "branch child minimum mismatch");
                        assert_links_identical(&ca.target, &cb.target);
                    }
                }
                (NodeKind::Leaf(la), NodeKind::Leaf(lb)) => {
                    assert_eq!(
                        la.page.expand().bytes(),
                        lb.page.expand().bytes(),
                        "leaf page bytes mismatch"
                    );
                    assert_eq!(
                        size_of_val(&**la),
                        size_of_val(&**lb),
                        "leaf allocation mismatch"
                    );
                    assert_eq!(la.pending, lb.pending, "leaf pending blobs mismatch");
                    assert_eq!(
                        la.suffixes.len(),
                        lb.suffixes.len(),
                        "suffix count mismatch"
                    );
                    for (sa, sb) in la.suffixes.iter().zip(lb.suffixes.iter()) {
                        assert_links_identical(sa, sb);
                    }
                }
                _ => panic!("node kind mismatch (leaf vs branch)"),
            }
        }
        _ => panic!("link state mismatch (disk vs dirty)"),
    }
}

fn assert_plans_identical(got: &Plan, want: &Plan) {
    assert_eq!(got.built, want.built, "planning charge mismatch");
    assert_eq!(got.retired, want.retired, "retired slots mismatch");
    // Helpers may report replaced nodes in another order.
    let nodes = |plan: &Plan| -> BTreeSet<usize> {
        let set: BTreeSet<_> = plan.replaced.iter().map(Frozen::address).collect();
        assert_eq!(set.len(), plan.replaced.len(), "node replaced twice");
        set
    };
    assert_eq!(nodes(got), nodes(want), "replaced frozen nodes mismatch");
    assert_eq!(
        got.tree.fresh_count(),
        want.tree.fresh_count(),
        "tree fresh count mismatch"
    );
    assert_eq!(
        got.tree.memory(),
        want.tree.memory(),
        "tree memory mismatch"
    );
    assert_eq!(
        got.tree.dirty_count(),
        want.tree.dirty_count(),
        "tree dirty count mismatch"
    );
    assert_eq!(
        got.tree.height(),
        want.tree.height(),
        "tree height mismatch"
    );
    match (&got.tree.root, &want.tree.root) {
        (None, None) => {}
        (Some(a), Some(b)) => assert_links_identical(a, b),
        _ => panic!("tree root presence mismatch"),
    }
}

struct DiskFixture {
    device: Arc<Files>,
    pager: Pager,
    at: u64,
    live: BTreeSet<u64>,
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

impl DiskFixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let device = Arc::new(Files::create(&dir.path().join("db")).unwrap());
        Self {
            pager: Pager::new(Some(device.clone()), 128 * 1024),
            device,
            at: 2,
            live: BTreeSet::new(),
            _tmp: dir,
        }
    }

    fn write_raw_page(&mut self, bytes: &[u8; SIZE], height: u8) -> Block {
        let mut block = Writer(&mut self.at, &self.device).put(bytes).unwrap();
        block.height = height;
        self.live.insert(block.slot);
        block
    }

    fn seal(&mut self, tree: &Tree) -> Tree {
        let before = self.at;
        let root = tree.seal(&mut Writer(&mut self.at, &self.device)).unwrap();
        assert_eq!(tree.dirty_count(), self.at - before);
        self.live.extend(before..self.at);
        let sealed = Tree::from_disk(root);
        self.pager.resize(0);
        self.pager.resize(128 * 1024);
        sealed
    }

    fn seal_and_check(&mut self, tree: &Tree) -> Tree {
        let sealed = self.seal(tree);
        let mut seen = BTreeSet::new();
        sealed
            .inventory(&self.pager, |b| {
                assert!(seen.insert(b.slot), "duplicate block {}", b.slot);
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, self.live);
        sealed
    }
}

/// Captures logical page boundaries (key sequences per leaf and branch) so we
/// can compare a dirty tree against an independently checkpointed disk tree.
fn collect_shape(tree: &Tree, src: &Pager) -> Vec<(Kind, Vec<Vec<u8>>)> {
    fn walk(link: &Link, src: &Pager, out: &mut Vec<(Kind, Vec<Vec<u8>>)>) {
        let frame = link.frame(src).unwrap();
        if let Some(leaf) = frame.leaf() {
            let mut keys = Vec::with_capacity(leaf.page.len());
            for i in 0..leaf.page.len() {
                let k = leaf.page.key(i);
                let is_suffix = k.len() == SEGMENT;
                keys.push(k);
                if is_suffix {
                    walk(&leaf.subtree(i).unwrap(), src, out);
                }
            }
            out.push((Kind::Leaf, keys));
        } else {
            let edges = frame.edges().unwrap();
            let mins: Vec<Vec<u8>> = edges.iter().map(|e| e.minimum.to_vec()).collect();
            out.push((Kind::Branch, mins));
            for e in &edges {
                walk(&e.target, src, out);
            }
        }
    }
    let mut out = Vec::new();
    if let Some(root) = &tree.root {
        walk(root, src, &mut out);
    }
    out
}

#[derive(Clone, Copy)]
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
}

fn make_mixed_key(rng: &mut Rng, id: u64) -> Bytes {
    match id % 10 {
        0 => Bytes::from(&b""[..]),
        1..=4 => {
            let mut k = vec![b'a' + ((id / 10) % 4) as u8; 24];
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        5 => {
            let mut k = vec![b'p'; 300];
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        6 => {
            // Exact SEGMENT - 1 boundary.
            let mut k = vec![b's'; SEGMENT - 9];
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        7 => {
            // Exact SEGMENT boundary (empty suffix in suffix subtree).
            let mut k = vec![b't' + (id % 3) as u8; SEGMENT];
            k[SEGMENT - 1] = (id % 5) as u8;
            Bytes::from(k)
        }
        8 => {
            // SEGMENT + short suffix (multiple keys under shared 768B prefix).
            let mut k = vec![b'u'; SEGMENT];
            k[SEGMENT - 1] = ((id / 10) % 3) as u8;
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        _ => {
            // Multi-segment key (> 2 * SEGMENT).
            let len = SEGMENT * 2 + 1 + rng.below(40);
            let mut k = vec![b'w'; len];
            k[SEGMENT - 1] = ((id / 10) % 2) as u8;
            k[len - 8..].copy_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn differential_random_workloads_dirty_and_disk_replay() {
    let mut disk = DiskFixture::new();
    let mut tree = Tree::default();
    let mut rng = Rng(0x2026_1216_0041_cafe);

    let key_pool: Vec<Bytes> = (0..600).map(|id| make_mixed_key(&mut rng, id)).collect();
    let val_lens = [
        0, 1, 16, 48, 217, 218, 500, 984, 985, 1272, 1273, 2023, 2024, 4200,
    ];

    for step in 0..140 {
        let batch_len = match step % 7 {
            0 => 1,   // single edit (hits inline & suffix fast paths)
            1 => 1,   // single edit again
            2 => 1,   // single edit again
            3 => 2,   // tiny batch
            4 => 12,  // scattered multi-edit
            5 => 40,  // medium batch
            _ => 120, // larger batch causing splits
        };
        let mut batch = Changes::new();
        for _ in 0..batch_len {
            let k = key_pool[rng.below(key_pool.len())].clone();
            let v = if rng.below(3) == 0 {
                None
            } else {
                let len = val_lens[rng.below(val_lens.len())];
                Some(Bytes::from(vec![(step as u8).wrapping_add(len as u8); len]))
            };
            batch.insert(k, v);
        }

        let got = tree.edit(&disk.pager, &batch).unwrap();
        let want = ref_edit_bounded(&tree, &disk.pager, &batch, usize::MAX).unwrap();
        assert_plans_identical(&got, &want);

        for slot in &got.retired {
            assert!(disk.live.remove(slot), "retired unknown slot {slot}");
        }
        tree = got.tree;

        // Periodically seal to mix Disk and Dirty pages at every tree level.
        if step % 9 == 4 {
            tree = disk.seal_and_check(&tree);
        }
    }

    // Exercise deleting every remaining key one by one at the end to cover
    // boundary deletes, prefix growth, 2->1->0 collapse, and root collapse.
    let all_rows = tree
        .scan(
            &disk.pager,
            &crate::range::Interval::default(),
            crate::tree::Chunk {
                reverse: false,
                keys_only: true,
                rows: usize::MAX,
                bytes: usize::MAX,
            },
        )
        .unwrap();
    for (idx, (k, _)) in all_rows.into_iter().enumerate() {
        let mut batch = Changes::new();
        batch.insert(Bytes::from(k), None);
        let got = tree.edit(&disk.pager, &batch).unwrap();
        let want = ref_edit_bounded(&tree, &disk.pager, &batch, usize::MAX).unwrap();
        assert_plans_identical(&got, &want);
        for slot in &got.retired {
            assert!(disk.live.remove(slot));
        }
        tree = got.tree;
        if idx % 25 == 0 && tree.root.is_some() {
            tree = disk.seal_and_check(&tree);
        }
    }
    assert!(tree.root.is_none());
    assert!(disk.live.is_empty());
}

#[test]
fn differential_exact_bounded_memory_thresholds() {
    let mut disk = DiskFixture::new();
    let mut tree = Tree::default();
    let mut rng = Rng(0x7777_4141_dead_beef);

    // Seed a multi-level tree with inline, overflow, and suffix entries.
    let mut seed = Changes::new();
    for i in 0..300u64 {
        let mut k = b"base/".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        let v = if i % 37 == 0 {
            vec![i as u8; 4500]
        } else {
            vec![i as u8; 24]
        };
        seed.insert(Bytes::from(k), Some(Bytes::from(v)));
    }
    for j in 0..6u8 {
        let mut k = vec![b'z'; SEGMENT];
        k[SEGMENT - 1] = j % 2;
        k.push(j);
        seed.insert(Bytes::from(k), Some(Bytes::from(vec![j; 32])));
    }

    let exact_seed = ref_exact_budget(&tree, &disk.pager, &seed);
    assert!(matches!(
        tree.edit_bounded(&disk.pager, &seed, exact_seed - 1),
        Err(Error::Pressure(_))
    ));
    let got_seed = tree.edit_bounded(&disk.pager, &seed, exact_seed).unwrap();
    let want_seed = ref_edit_bounded(&tree, &disk.pager, &seed, exact_seed).unwrap();
    assert_plans_identical(&got_seed, &want_seed);
    tree = got_seed.tree;

    // Empty edit always succeeds even with 0 budget.
    let empty_plan = tree.edit_bounded(&disk.pager, &Changes::new(), 0).unwrap();
    assert!(empty_plan.retired.is_empty());

    // Build targeted single and multi-key batches exercising every code path.
    let mut suffix_k = vec![b'z'; SEGMENT];
    suffix_k[SEGMENT - 1] = 0;
    suffix_k.push(0);
    let mut suffix_new = vec![b'z'; SEGMENT];
    suffix_new[SEGMENT - 1] = 0;
    suffix_new.push(99);

    let mut cases: Vec<Changes> = vec![
        // 1. Same-length inline replace
        [(
            Bytes::from(&b"base/\0\0\0\0\0\0\0\x05"[..]),
            Some(Bytes::from(vec![9u8; 24])),
        )]
        .into(),
        // 2. Variable-length inline replace (grow)
        [(
            Bytes::from(&b"base/\0\0\0\0\0\0\0\x06"[..]),
            Some(Bytes::from(vec![8u8; 180])),
        )]
        .into(),
        // 3. Variable-length inline replace (shrink)
        [(
            Bytes::from(&b"base/\0\0\0\0\0\0\0\x06"[..]),
            Some(Bytes::from(vec![7u8; 3])),
        )]
        .into(),
        // 4. Inline insert with same prefix
        [(
            Bytes::from(&b"base/\0\0\0\0\0\0\x00\x05x"[..]),
            Some(Bytes::from(vec![4u8; 16])),
        )]
        .into(),
        // 5. Inline insert changing page prefix
        [(Bytes::from(&b"aaaa"[..]), Some(Bytes::from(vec![1u8; 16])))].into(),
        // 6. Inline delete with same prefix
        [(Bytes::from(&b"base/\0\0\0\0\0\0\0\x07"[..]), None)].into(),
        // 7. Missing-key delete
        [(Bytes::from(&b"base/missing"[..]), None)].into(),
        // 8. Suffix subtree update
        [(
            Bytes::from(suffix_k.clone()),
            Some(Bytes::from(vec![0xaa; 40])),
        )]
        .into(),
        // 9. Suffix subtree multi-edit under same prefix
        [
            (
                Bytes::from(suffix_k.clone()),
                Some(Bytes::from(vec![0xbb; 12])),
            ),
            (Bytes::from(suffix_new), Some(Bytes::from(vec![0xcc; 12]))),
        ]
        .into(),
        // 10. Overflow blob replace
        [(
            Bytes::from(&b"base/\0\0\0\0\0\0\0\x00"[..]),
            Some(Bytes::from(vec![0xdd; 16])),
        )]
        .into(),
    ];

    // Add scattered multi-key batch.
    let mut scattered = Changes::new();
    for _ in 0..25 {
        let i = rng.below(300) as u64;
        let mut k = b"base/".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        scattered.insert(Bytes::from(k), Some(Bytes::from(vec![0xee; 32])));
    }
    cases.push(scattered);

    // Run all cases first on a dirty tree, then seal to disk and run again.
    for round in 0..2 {
        if round == 1 {
            tree = disk.seal_and_check(&tree);
        }
        for batch in &cases {
            let exact = ref_exact_budget(&tree, &disk.pager, batch);
            assert!(exact > 0);
            assert!(
                matches!(
                    tree.edit_bounded(&disk.pager, batch, exact - 1),
                    Err(Error::Pressure(_))
                ),
                "round={round}: budget exact-1 ({}) should fail",
                exact - 1
            );
            let got = tree.edit_bounded(&disk.pager, batch, exact).unwrap();
            let want = ref_edit_bounded(&tree, &disk.pager, batch, exact).unwrap();
            assert_plans_identical(&got, &want);
            for slot in &got.retired {
                assert!(disk.live.remove(slot));
            }
            tree = got.tree;
        }
    }
}

#[test]
fn differential_suffix_subtrees_and_empty_suffix_repack() {
    let mut disk = DiskFixture::new();
    let mut tree = Tree::default();

    // Mix short inline, pending overflow, disk overflow, and two suffix subtrees
    // in the same leaf.
    let mut pfx_a = vec![b'k'; SEGMENT];
    pfx_a[SEGMENT - 1] = b'A';
    let mut pfx_b = vec![b'k'; SEGMENT];
    pfx_b[SEGMENT - 1] = b'B';

    let mut init = Changes::new();
    init.insert(Bytes::from(&b"a-inline"[..]), Some(Bytes::from(&b"v1"[..])));
    init.insert(
        Bytes::from(&b"b-disk-blob"[..]),
        Some(Bytes::from(vec![0x11; 5000])),
    );
    let mut ka1 = pfx_a.clone();
    ka1.extend_from_slice(b"01");
    let mut kb1 = pfx_b.clone();
    kb1.extend_from_slice(b"01");
    init.insert(Bytes::from(ka1.clone()), Some(Bytes::from(&b"sa1"[..])));
    init.insert(Bytes::from(kb1.clone()), Some(Bytes::from(&b"sb1"[..])));
    init.insert(Bytes::from(&b"z-inline"[..]), Some(Bytes::from(&b"vz"[..])));

    let got = tree.edit(&disk.pager, &init).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &init, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    tree = disk.seal_and_check(&got.tree);

    // Add a resident pending blob so the leaf holds disk blob + pending blob +
    // two suffixes + inline entries simultaneously.
    let mut add_pending = Changes::new();
    add_pending.insert(
        Bytes::from(&b"c-pending-blob"[..]),
        Some(Bytes::from(vec![0x22; 4500])),
    );
    let got = tree.edit(&disk.pager, &add_pending).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &add_pending, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(disk.live.remove(slot));
    }
    tree = got.tree;

    // 1. Single inline update on resident leaf with pending + suffixes + disk blob.
    let step1: Changes = [(
        Bytes::from(&b"a-inline"[..]),
        Some(Bytes::from(&b"longer-v1"[..])),
    )]
    .into();
    let got = tree.edit(&disk.pager, &step1).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &step1, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(disk.live.remove(slot));
    }
    tree = got.tree;

    // 2. Single inline insert on that same mixed leaf.
    let step2: Changes = [(Bytes::from(&b"d-inline"[..]), Some(Bytes::from(&b"vd"[..])))].into();
    let got = tree.edit(&disk.pager, &step2).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &step2, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(disk.live.remove(slot));
    }
    tree = got.tree;

    // 3. Single inline delete on that same mixed leaf.
    let step3: Changes = [(Bytes::from(&b"d-inline"[..]), None)].into();
    let got = tree.edit(&disk.pager, &step3).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &step3, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(disk.live.remove(slot));
    }
    tree = got.tree;

    // 4. Grow suffix subtree A until its height increases, then delete all of A
    // so `try_fast_resident_suffix` hits the `None` (empty suffix) repack path.
    let mut grow_a = Changes::new();
    for i in 0..80u32 {
        let mut k = pfx_a.clone();
        k.extend_from_slice(&i.to_be_bytes());
        grow_a.insert(Bytes::from(k), Some(Bytes::from(vec![i as u8; 100])));
    }
    let got = tree.edit(&disk.pager, &grow_a).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &grow_a, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(disk.live.remove(slot));
    }
    tree = got.tree;

    let mut del_a: Changes = grow_a.keys().map(|k| (k.clone(), None)).collect();
    del_a.insert(Bytes::from(ka1), None);
    let got = tree.edit(&disk.pager, &del_a).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &del_a, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(disk.live.remove(slot));
    }
    tree = got.tree;

    // 5. Delete the only key in suffix B with a single-key edit (`edits.len() == 1`).
    let del_b: Changes = [(Bytes::from(kb1), None)].into();
    let got = tree.edit(&disk.pager, &del_b).unwrap();
    let want = ref_edit_bounded(&tree, &disk.pager, &del_b, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(disk.live.remove(slot));
    }
    tree = disk.seal_and_check(&got.tree);
    assert!(tree.root.is_some());

    // 6. Resident parent branch above a leaf whose suffix subtree grows and then
    // shrinks in height via single-key edits (covers height ==, >, < paths in
    // `replace_resident_branch_child`).
    let mut wide = Changes::new();
    for i in 0..200u32 {
        let mut k = b"wide/".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        wide.insert(Bytes::from(k), Some(Bytes::from(vec![i as u8; 48])));
    }
    let mut branch_tree = Tree::default().edit(&disk.pager, &wide).unwrap().tree;
    assert!(branch_tree.height() >= 2);
    // Insert enough suffix keys under one 768B prefix so the suffix subtree
    // splits to height 2, raising the resident branch's height.
    let mut pfx_c = vec![b'z'; SEGMENT];
    pfx_c[SEGMENT - 1] = b'C';
    let mut suffix_keys = Vec::new();
    for i in 0..50u32 {
        let mut k = pfx_c.clone();
        k.extend_from_slice(&i.to_be_bytes());
        suffix_keys.push(Bytes::from(k));
        let single: Changes = [(
            suffix_keys.last().unwrap().clone(),
            Some(Bytes::from(vec![i as u8; 160])),
        )]
        .into();
        let got = branch_tree.edit(&disk.pager, &single).unwrap();
        let want = ref_edit_bounded(&branch_tree, &disk.pager, &single, usize::MAX).unwrap();
        assert_plans_identical(&got, &want);
        branch_tree = got.tree;
    }
    assert!(branch_tree.height() >= 3);
    // Now delete suffix keys one by one so the suffix subtree collapses from
    // height 2 -> 1 -> empty, exercising `new_height < old_height` in the parent branch.
    for k in suffix_keys {
        let single: Changes = [(k, None)].into();
        let got = branch_tree.edit(&disk.pager, &single).unwrap();
        let want = ref_edit_bounded(&branch_tree, &disk.pager, &single, usize::MAX).unwrap();
        assert_plans_identical(&got, &want);
        branch_tree = got.tree;
    }
    assert_eq!(branch_tree.height(), 2);
}

#[test]
fn key_bytes_and_empty_disk_leaf_edge_cases() {
    assert_eq!(key_bytes(b"head", b"").as_ref(), b"head");
    assert_eq!(key_bytes(b"", b"tail").as_ref(), b"tail");
    assert_eq!(key_bytes(b"head", b"tail").as_ref(), b"headtail");
    let big_head = vec![b'a'; SEGMENT];
    let big_tail = b"extra";
    let joined = key_bytes(&big_head, big_tail);
    assert_eq!(joined.len(), SEGMENT + big_tail.len());
    assert_eq!(&joined[..SEGMENT], big_head.as_slice());
    assert_eq!(&joined[SEGMENT..], big_tail);

    // Corrupt empty leaf page on disk: miss-delete and insert both match reference.
    let mut disk = DiskFixture::new();
    let empty_leaf = Page::pack(Kind::Leaf, &[]).unwrap();
    let empty_block = disk.write_raw_page(empty_leaf.bytes(), 1);
    let empty_leaf_tree = Tree::from_disk(Some(empty_block));
    let miss: Changes = [(Bytes::from(&b"absent"[..]), None)].into();
    let got_miss = empty_leaf_tree.edit(&disk.pager, &miss).unwrap();
    let want_miss = ref_edit_bounded(&empty_leaf_tree, &disk.pager, &miss, usize::MAX).unwrap();
    assert_plans_identical(&got_miss, &want_miss);
    assert!(got_miss.tree.root.is_none());

    let ins: Changes = [(Bytes::from(&b"fresh"[..]), Some(Bytes::from(&b"v"[..])))].into();
    let got_ins = empty_leaf_tree.edit(&disk.pager, &ins).unwrap();
    let want_ins = ref_edit_bounded(&empty_leaf_tree, &disk.pager, &ins, usize::MAX).unwrap();
    assert_plans_identical(&got_ins, &want_ins);
}

#[test]
fn differential_disk_vs_dirty_replay_determinism() {
    let mem_pager = Pager::new(None, 0);
    let mut disk = DiskFixture::new();
    let mut mem_tree = Tree::default();
    let mut disk_tree = Tree::default();
    let mut rng = Rng(0xabcd_ef01_2345_6789);

    let keys: Vec<Bytes> = (0..400).map(|i| make_mixed_key(&mut rng, i)).collect();
    let lens = [0, 8, 64, 300, 984, 985, 2023, 2024, 5000];

    for step in 0..60 {
        let mut batch = Changes::new();
        let count = if step % 3 == 0 { 1 } else { 15 };
        for _ in 0..count {
            let k = keys[rng.below(keys.len())].clone();
            let v = if rng.below(4) == 0 {
                None
            } else {
                let len = lens[rng.below(lens.len())];
                Some(Bytes::from(vec![(step as u8).wrapping_mul(7); len]))
            };
            batch.insert(k, v);
        }

        mem_tree = mem_tree.edit(&mem_pager, &batch).unwrap().tree;
        let disk_plan = disk_tree.edit(&disk.pager, &batch).unwrap();
        for slot in &disk_plan.retired {
            assert!(disk.live.remove(slot));
        }
        disk_tree = disk_plan.tree;

        if step % 4 == 1 {
            disk_tree = disk.seal_and_check(&disk_tree);
        }

        // Exact same page boundaries and key distribution regardless of dirty vs disk state.
        assert_eq!(
            collect_shape(&mem_tree, &mem_pager),
            collect_shape(&disk_tree, &disk.pager),
            "shape diverged between dirty and checkpointed replay at step {step}"
        );
    }

    // Seal both and verify exact page boundaries and contents match.
    let mut out_mem = DiskFixture::new();
    let mem_sealed = out_mem.seal_and_check(&mem_tree);
    let disk_sealed = disk.seal_and_check(&disk_tree);
    assert_eq!(
        collect_shape(&mem_sealed, &out_mem.pager),
        collect_shape(&disk_sealed, &disk.pager)
    );
    let mem_rows = mem_sealed
        .scan(
            &out_mem.pager,
            &crate::range::Interval::default(),
            crate::tree::Chunk {
                reverse: false,
                keys_only: false,
                rows: usize::MAX,
                bytes: usize::MAX,
            },
        )
        .unwrap();
    let disk_rows = disk_sealed
        .scan(
            &disk.pager,
            &crate::range::Interval::default(),
            crate::tree::Chunk {
                reverse: false,
                keys_only: false,
                rows: usize::MAX,
                bytes: usize::MAX,
            },
        )
        .unwrap();
    assert_eq!(mem_rows, disk_rows);
}

#[test]
fn malformed_and_adverse_disk_pages_are_rejected() {
    let mut disk = DiskFixture::new();

    // 1. Oversized key / value limits enforced on single-edit and multi-edit.
    let empty = Tree::default();
    let big_key: Changes = [(
        Bytes::from(vec![1u8; INTERNAL_KEY + 1]),
        Some(Bytes::from(&b"v"[..])),
    )]
    .into();
    assert!(matches!(
        empty.edit(&disk.pager, &big_key),
        Err(Error::Limit(_))
    ));
    let big_val: Changes = [(
        Bytes::from(&b"k"[..]),
        Some(Bytes::from(vec![1u8; MAX_VALUE + 1])),
    )]
    .into();
    assert!(matches!(
        empty.edit(&disk.pager, &big_val),
        Err(Error::Limit(_))
    ));
    let mut big_multi = Changes::new();
    big_multi.insert(Bytes::from(&b"a"[..]), Some(Bytes::from(&b"1"[..])));
    big_multi.insert(
        Bytes::from(vec![2u8; INTERNAL_KEY + 1]),
        Some(Bytes::from(&b"2"[..])),
    );
    assert!(matches!(
        empty.edit(&disk.pager, &big_multi),
        Err(Error::Limit(_))
    ));

    // 2. Empty branch page on disk must return Error::Corrupt("empty branch").
    let empty_branch = Page::pack(Kind::Branch, &[]).unwrap();
    let empty_block = disk.write_raw_page(empty_branch.bytes(), 2);
    let corrupt_branch_tree = Tree::from_disk(Some(empty_block));
    let one_edit: Changes = [(Bytes::from(&b"a"[..]), Some(Bytes::from(&b"1"[..])))].into();
    assert!(matches!(
        corrupt_branch_tree.edit(&disk.pager, &one_edit),
        Err(Error::Corrupt(_))
    ));
    let two_edits: Changes = [
        (Bytes::from(&b"a"[..]), Some(Bytes::from(&b"1"[..]))),
        (Bytes::from(&b"b"[..]), Some(Bytes::from(&b"2"[..]))),
    ]
    .into();
    assert!(matches!(
        corrupt_branch_tree.edit(&disk.pager, &two_edits),
        Err(Error::Corrupt(_))
    ));

    // 3. Disk leaf with a corrupt untouched overflow descriptor must STILL be
    // rejected when editing a different valid inline key on the same page.
    let bad_overflow_leaf = Page::pack(
        Kind::Leaf,
        &[
            Entry {
                key: b"k1",
                value: b"ok",
                overflow: false,
            },
            Entry {
                key: b"k2",
                value: b"short-bad-desc",
                overflow: true,
            },
        ],
    )
    .unwrap();
    let bad_ovf_block = disk.write_raw_page(bad_overflow_leaf.bytes(), 1);
    let bad_ovf_tree = Tree::from_disk(Some(bad_ovf_block));
    let touch_k1: Changes = [(Bytes::from(&b"k1"[..]), Some(Bytes::from(&b"v2"[..])))].into();
    assert!(matches!(
        bad_ovf_tree.edit(&disk.pager, &touch_k1),
        Err(Error::Corrupt(_))
    ));
    let miss_del: Changes = [(Bytes::from(&b"k0"[..]), None)].into();
    assert!(matches!(
        bad_ovf_tree.edit(&disk.pager, &miss_del),
        Err(Error::Corrupt(_))
    ));

    // 4. Disk leaf with a corrupt untouched SEGMENT-length suffix entry must
    // STILL be rejected when editing a different valid inline key on that page.
    let seg_key = vec![b's'; SEGMENT];
    let bad_suffix_leaf = Page::pack(
        Kind::Leaf,
        &[
            Entry {
                key: b"k1",
                value: b"ok",
                overflow: false,
            },
            Entry {
                key: &seg_key,
                value: b"bad-suffix-ptr",
                overflow: false,
            },
        ],
    )
    .unwrap();
    let bad_suf_block = disk.write_raw_page(bad_suffix_leaf.bytes(), 1);
    let bad_suf_tree = Tree::from_disk(Some(bad_suf_block));
    assert!(matches!(
        bad_suf_tree.edit(&disk.pager, &touch_k1),
        Err(Error::Corrupt(_))
    ));

    // 5. Disk branch with a corrupt untouched sibling child must be rejected.
    let good_leaf = Page::pack(
        Kind::Leaf,
        &[Entry {
            key: b"a",
            value: b"1",
            overflow: false,
        }],
    )
    .unwrap();
    let good_leaf_block = disk.write_raw_page(good_leaf.bytes(), 1);
    let good_ptr = good_leaf_block.encode();
    let bad_branch = Page::pack(
        Kind::Branch,
        &[
            Entry {
                key: b"a",
                value: &good_ptr,
                overflow: false,
            },
            Entry {
                key: b"z",
                value: b"not-a-block",
                overflow: false,
            },
        ],
    )
    .unwrap();
    let bad_branch_block = disk.write_raw_page(bad_branch.bytes(), 2);
    let bad_branch_tree = Tree::from_disk(Some(bad_branch_block));
    assert!(matches!(
        bad_branch_tree.edit(&disk.pager, &one_edit),
        Err(Error::Corrupt(_))
    ));

    // 6. Recovering existing formatted data produced by the reference encoder.
    let mut rec_disk = DiskFixture::new();
    let mut init = Changes::new();
    for i in 0..100u64 {
        let mut k = b"rec/".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        init.insert(Bytes::from(k), Some(Bytes::from(vec![i as u8; 40])));
    }
    let ref_plan = ref_edit_bounded(&Tree::default(), &rec_disk.pager, &init, usize::MAX).unwrap();
    let sealed_from_ref = rec_disk.seal_and_check(&ref_plan.tree);
    let mut update = Changes::new();
    update.insert(
        Bytes::from(&b"rec/\0\0\0\0\0\0\0\x0a"[..]),
        Some(Bytes::from(vec![0xff; 40])),
    );
    let got = sealed_from_ref.edit(&rec_disk.pager, &update).unwrap();
    let want = ref_edit_bounded(&sealed_from_ref, &rec_disk.pager, &update, usize::MAX).unwrap();
    assert_plans_identical(&got, &want);
    for slot in &got.retired {
        assert!(rec_disk.live.remove(slot));
    }
    let _ = rec_disk.seal_and_check(&got.tree);
}
