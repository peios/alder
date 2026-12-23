//! Bottom-up copy-on-write preparation. Disjoint edits are sorted once by the
//! transaction map. Each affected leaf is merged with its whole sub-batch.
use super::blob::{self, Blob, DESCRIPTOR};
use super::{
    Branch, Child, Counts, Frame, INLINE_LIMIT, Leaf, LeafView, Link, MAX_DEPTH, Node, NodeKind,
    SEGMENT, Tree,
};
use super::{Buffers, Frozen};
use crate::format::{Block, Bytes, Changes, INTERNAL_KEY, MAX_VALUE};
use crate::page::{Kind, Page, SplitEntry};
use crate::pager::{Input, Pager};
use crate::{Error, Result};
use std::cmp::Ordering;
use std::sync::Arc;

mod capture;
#[cfg(test)]
mod diff_tests;
mod team;

type Edit<'a> = (&'a [u8], Option<&'a Bytes>);

/// The full publication result and the old checkpoint slots made unreachable.
/// Those slots stay reserved until the new checkpoint is durable.
pub(crate) struct Plan {
    pub(crate) tree: Tree,
    pub(crate) retired: Vec<u64>,
    /// Frozen nodes made unreachable. The checkpoint that froze them gives
    /// each a slot, which replay from that checkpoint would retire here.
    /// Empty unless a cut is waiting to be settled.
    pub(crate) replaced: Vec<Frozen>,
    /// New allocation charged by this edit, excluding shared subtrees.
    pub(crate) built: usize,
}

struct Patch<'a, 'b> {
    buffers: &'b mut Buffers,
    src: &'a Input<'a>,
    epoch: u32,
    retired: Vec<u64>,
    replaced: Vec<Frozen>,
    remaining: usize,
    capture: capture::Capture<'a>,
}

enum Rewritten {
    Empty,
    One(Child),
    Many(Vec<Child>),
}

impl Rewritten {
    fn extend_into(self, out: &mut Vec<Child>) {
        match self {
            Self::Empty => {}
            Self::One(child) => out.push(child),
            Self::Many(list) => out.extend(list),
        }
    }
}

#[derive(Clone, Copy)]
enum SourceLeaf<'a> {
    Resident(&'a Node, &'a Leaf),
    Fetched(&'a crate::page::View),
}

impl<'a> SourceLeaf<'a> {
    fn view(self) -> LeafView<'a> {
        match self {
            Self::Resident(_, leaf) => LeafView {
                page: &leaf.page,
                pending: &leaf.pending,
                suffixes: &leaf.suffixes,
            },
            Self::Fetched(page) => LeafView {
                page,
                pending: &[],
                suffixes: &[],
            },
        }
    }
}

enum Cell<'a> {
    Inline(&'a [u8]),
    Existing(Blob),
    Large(Bytes),
    Suffix(Link),
}

struct Item<'a> {
    key_head: &'a [u8],
    key_tail: &'a [u8],
    value: Cell<'a>,
}

impl Tree {
    #[cfg(test)]
    pub(crate) fn edit(&self, src: &Pager, edits: &Changes) -> Result<Plan> {
        self.edit_bounded(src, edits, usize::MAX)
    }

    /// A recovery checkpoint can turn previously resident pages into
    /// retirements. Each costs one u64. Even the smallest dirty block is
    /// charged at least 64 bytes (a branch has a child, a leaf has a page,
    /// and the smallest new blob is INLINE_LIMIT - SEGMENT + 2 bytes).
    /// Thus at most budget / 8 extra bytes can be needed to replay a
    /// group accepted under this budget, regardless of the recovery cut.
    pub(crate) fn replay(&self, src: &Pager, edits: &Changes, budget: usize) -> Result<Plan> {
        debug_assert!(self.dirty_count() == 0);
        const {
            assert!(size_of::<Node>() + size_of::<Child>() + 32 >= 64);
            assert!(Leaf::CHARGE >= 64);
            assert!(INLINE_LIMIT - SEGMENT + 2 >= 64);
        }
        let cap = budget.saturating_add(budget / 8);
        match self.edit_bounded(src, edits, cap) {
            Ok(plan) if plan.tree.memory() > budget => Err(Error::RecoveryBudget {
                required: plan.tree.memory(),
            }),
            // Do not finish an oversized plan just to measure it.
            Err(Error::Pressure(crate::Pressure::Planning { .. })) => Err(Error::RecoveryBudget {
                required: budget.saturating_add(1),
            }),
            other => other,
        }
    }

    /// Cap the builder as pages are produced. Scattered small changes may
    /// touch a page per key. Counting only after construction can transiently
    /// materialise orders of magnitude more data than the host permits.
    pub(crate) fn edit_bounded(&self, src: &Pager, edits: &Changes, bytes: usize) -> Result<Plan> {
        self.edit_from(&src.into(), edits, bytes, 0, &mut Buffers::default())
            .map(|(plan, _)| plan)
    }

    /// While each leaf is open, collect the old values in edit order.
    /// Exhausting the capture allowance discards only the optional result.
    /// The physical plan and its accounting are independent of that budget.
    #[cfg(test)]
    pub(crate) fn edit_recording(
        &self,
        src: &Pager,
        edits: &Changes,
        bytes: usize,
        before_bytes: usize,
    ) -> Result<(Plan, Option<Changes>)> {
        let (plan, rows) = self.edit_from(
            &src.into(),
            edits,
            bytes,
            before_bytes,
            &mut Buffers::default(),
        )?;
        if let Some(rows) = &rows {
            assert!(rows.iter().map(|(key, _)| key).eq(edits.keys()));
        }
        Ok((plan, rows.map(|values| values.into_iter().collect())))
    }

    pub(crate) fn edit_from(
        &self,
        src: &Input<'_>,
        edits: &Changes,
        bytes: usize,
        before_bytes: usize,
        buffers: &mut Buffers,
    ) -> Result<(Plan, Option<crate::format::Originals>)> {
        if let Some(help) = &src.help {
            assert!(std::ptr::eq(help.changes(), edits));
        }
        if edits.is_empty() {
            return Ok((
                Plan {
                    tree: self.clone(),
                    retired: Vec::new(),
                    replaced: Vec::new(),
                    built: 0,
                },
                Some(Vec::new()),
            ));
        }
        let mut patch = Patch {
            buffers,
            src,
            epoch: self.epoch,
            retired: Vec::new(),
            replaced: Vec::new(),
            remaining: bytes,
            capture: capture::Capture::new(edits, before_bytes),
        };
        let root = if edits.len() == 1 {
            let (k, v) = edits.iter().next().unwrap();
            if k.len() > INTERNAL_KEY || v.as_ref().is_some_and(|v| v.len() > MAX_VALUE) {
                return Err(Error::Limit("entry size"));
            }
            let single = [(k.as_ref(), v.as_ref())];
            patch.root(self.root.as_ref(), &single, 0)?
        } else {
            let mut rows = Vec::with_capacity(edits.len());
            for (k, v) in edits {
                if k.len() > INTERNAL_KEY || v.as_ref().is_some_and(|v| v.len() > MAX_VALUE) {
                    return Err(Error::Limit("entry size"));
                }
                rows.push((k.as_ref(), v.as_ref()));
            }
            patch.root(self.root.as_ref(), &rows, 0)?
        };
        if root
            .as_ref()
            .is_some_and(|r| r.height() as usize > MAX_DEPTH)
        {
            return Err(Error::Limit("tree depth"));
        }
        let tree = Self {
            root,
            epoch: self.epoch,
        };
        debug_assert!(tree.dirty_count() <= (tree.memory() / 64) as u64);
        Ok((
            Plan {
                tree,
                retired: patch.retired,
                replaced: patch.replaced,
                built: bytes - patch.remaining,
            },
            patch.capture.finish(),
        ))
    }
}

impl Patch<'_, '_> {
    fn root(
        &mut self,
        old: Option<&Link>,
        edits: &[Edit<'_>],
        depth: usize,
    ) -> Result<Option<Link>> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit("tree depth"));
        }
        let children = match old {
            None => self.merge(None, edits, depth)?,
            Some(link) => self.rewrite(link, None, edits, depth)?,
        };
        let mut root = match children {
            Rewritten::Empty => return Ok(None),
            Rewritten::One(child) => child.target,
            Rewritten::Many(mut list) => loop {
                if list.is_empty() {
                    return Ok(None);
                }
                if list.len() == 1 {
                    break list.pop().unwrap().target;
                }
                match parents(list, &mut self.remaining, self.epoch)? {
                    Rewritten::Empty => return Ok(None),
                    Rewritten::One(child) => break child.target,
                    Rewritten::Many(next) => list = next,
                }
            },
        };
        // Collapse an empty level at the root. Non-root branches retain
        // their level even with one child, so every leaf has the same depth.
        // An untouched child can be either resident or already checkpointed.
        // The choice must not affect which levels disappear during replay.
        while root.height() > 1 {
            let frame = root.prepared_frame(self.src)?;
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

    /// The node behind this link leaves the tree. A checkpointed node gives
    /// up its slot. So does a frozen one, once its checkpoint has assigned
    /// the slot. A node of this epoch was never written.
    fn unlink(&mut self, old: &Link) -> Result<()> {
        if let Link::Disk(block) = old {
            return self.retire(block.slot);
        }
        retire_frozen(old, self.epoch, &mut self.remaining, &mut self.replaced)
    }

    fn rewrite(
        &mut self,
        old: &Link,
        known_min: Option<&Bytes>,
        edits: &[Edit<'_>],
        depth: usize,
    ) -> Result<Rewritten> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit("tree depth"));
        }
        self.unlink(old)?;
        let frame = old.prepared_frame(self.src)?;
        match &frame {
            Frame::Resident(node) => {
                if let NodeKind::Leaf(leaf) = &node.kind {
                    return self.merge_source(
                        SourceLeaf::Resident(node, leaf),
                        known_min,
                        edits,
                        depth,
                    );
                }
            }
            Frame::Fetched(page) if page.kind() == Kind::Leaf => {
                return self.merge_source(SourceLeaf::Fetched(page), known_min, edits, depth);
            }
            Frame::Fetched(_) => {}
        }
        if depth == 0
            && edits.len() >= 512
            && self.capture.live()
            && matches!(frame, Frame::Resident(_))
            && let Some(plan) = self.parallel(frame.branch(), edits)?
        {
            return Ok(plan);
        }
        self.rewrite_branch(&frame, edits, depth)
    }

    // Both representations route the same ordered sub-batches. Copy a
    // resident edge only if untouched. Decode a fetched edge directly into
    // the result instead of allocating and then editing a second branch.
    fn rewrite_branch(
        &mut self,
        frame: &Frame<'_>,
        mut edits: &[Edit<'_>],
        depth: usize,
    ) -> Result<Rewritten> {
        if frame.count() == 0 {
            return Err(Error::Corrupt("empty branch"));
        }
        let mut branch = match frame {
            Frame::Resident(_) => Some(frame.branch().clone()),
            Frame::Fetched(_) => None,
        };
        let mut out = Vec::with_capacity(if branch.is_none() { frame.count() } else { 0 });
        let mut cursor = 0;
        while !edits.is_empty() {
            let index = frame.route(edits[0].0);
            let n = if index + 1 == frame.count() {
                edits.len()
            } else {
                edits.partition_point(|(k, _)| frame.after(index + 1, k))
            };
            debug_assert!(n > 0);
            let replacement = match frame {
                Frame::Resident(_) => {
                    let edge = &frame.branch()[index];
                    self.rewrite(&edge.target, Some(&edge.minimum), &edits[..n], depth + 1)?
                }
                Frame::Fetched(_) => {
                    self.rewrite(&frame.child(index)?, None, &edits[..n], depth + 1)?
                }
            };
            match (&mut branch, replacement) {
                (Some(saved), Rewritten::One(child))
                    if Arc::ptr_eq(&saved[index].minimum, &child.minimum)
                        || saved[index].minimum == child.minimum =>
                {
                    saved.replace(index, child.target, self.epoch);
                }
                (_, replacement) => {
                    // First shape change materialises the already edited
                    // prefix. Later changes stream into the same vector.
                    if let Some(saved) = branch.take() {
                        out.reserve(frame.count());
                        out.extend(saved.iter().take(index).cloned());
                    } else {
                        frame.copy_edges(cursor..index, &mut out)?;
                    }
                    replacement.extend_into(&mut out);
                }
            }
            edits = &edits[n..];
            cursor = index + 1;
        }
        if let Some(saved) = branch {
            let child = finish_branch(saved, &mut self.remaining, self.epoch)?;
            return Ok(Rewritten::One(child));
        }
        frame.copy_edges(cursor..frame.count(), &mut out)?;
        parents(out, &mut self.remaining, self.epoch)
    }

    fn merge_source<'a>(
        &mut self,
        src: SourceLeaf<'a>,
        known_min: Option<&Bytes>,
        edits: &[Edit<'a>],
        depth: usize,
    ) -> Result<Rewritten> {
        if edits.len() == 1 {
            let edit = edits[0];
            if edit.0.len() < SEGMENT
                && edit
                    .1
                    .is_none_or(|b| edit.0.len() + b.len() <= INLINE_LIMIT)
                && let Some(rewritten) = self.try_fast_inline(src, known_min, edit)?
            {
                return Ok(rewritten);
            }
        } else if edits.len() <= 64
            && let Some(rewritten) = self.try_batch(src.view().page, known_min, edits)?
        {
            return Ok(rewritten);
        }
        if let SourceLeaf::Resident(old_node, old_leaf) = src
            && let Some(rewritten) =
                self.try_fast_resident_suffix(old_node, old_leaf, known_min, edits, depth)?
        {
            return Ok(rewritten);
        }
        self.merge(Some(src.view()), edits, depth)
    }

    // Keep 4 KiB page temporaries out of the recursive traversal. Long
    // keys may recurse through more than twenty suffix trees.
    #[inline(never)]
    fn try_batch(
        &mut self,
        page: &crate::page::View,
        known_min: Option<&Bytes>,
        edits: &[Edit<'_>],
    ) -> Result<Option<Rewritten>> {
        if !edits.iter().all(|(k, v)| {
            k.len() < SEGMENT && v.is_none_or(|val| k.len() + val.len() <= INLINE_LIMIT)
        }) || !page.all_short_inline(SEGMENT)
        {
            return Ok(None);
        }
        let mut positions = [Err(0); 64];
        let pos = &mut positions[..edits.len()];
        let Some(next) = page.batch(edits.iter().map(|&(k, v)| (k, v.map(|v| v.as_ref()))), pos)
        else {
            return Ok(None);
        };
        charge(&mut self.remaining, Leaf::CHARGE)?;
        for (&(k, _), &slot) in edits.iter().zip(pos.iter()) {
            self.capture.inline(k, slot.ok().map(|i| page.value(i)));
        }
        let minimum = if let Some(min) = known_min
            && next.compare(0, min).is_eq()
        {
            min.clone()
        } else {
            let (head, tail) = next.key_parts(0);
            key_bytes(head, tail)
        };
        Ok(Some(Rewritten::One(Child {
            minimum,
            target: self.buffers.inline(&next, self.epoch),
        })))
    }

    #[inline(never)]
    fn try_fast_inline(
        &mut self,
        src: SourceLeaf<'_>,
        known_min: Option<&Bytes>,
        (k, v): Edit<'_>,
    ) -> Result<Option<Rewritten>> {
        let view = src.view();
        let (new_page, old_value, min_inserted, min_deleted) = match view.page.search(k) {
            Ok(idx) => {
                if view.page.overflow(idx) {
                    return Ok(None);
                }
                if matches!(src, SourceLeaf::Fetched(_)) && !view.page.all_short_inline(SEGMENT) {
                    return Ok(None);
                }
                let page = match v {
                    Some(bytes) => view.page.replace_value(idx, bytes, false),
                    None => view.page.delete_with_same_prefix(idx),
                };
                let Some(page) = page else {
                    return Ok(None);
                };
                (
                    page,
                    Some(view.page.value(idx)),
                    false,
                    idx == 0 && v.is_none(),
                )
            }
            Err(idx) => {
                if matches!(src, SourceLeaf::Fetched(_)) && !view.page.all_short_inline(SEGMENT) {
                    return Ok(None);
                }
                let page = match v {
                    Some(bytes) => view.page.insert_with_same_prefix(idx, k, bytes, false),
                    None => (!view.page.is_empty()).then(|| view.page.expand()),
                };
                let Some(page) = page else {
                    return Ok(None);
                };
                (page, None, idx == 0 && v.is_some(), false)
            }
        };
        let (memory, dirty, height, pending, suffixes) = match src {
            SourceLeaf::Fetched(_) => {
                let memory = Leaf::CHARGE;
                charge(&mut self.remaining, memory)?;
                (memory, 1, 1, Box::default(), Box::default())
            }
            SourceLeaf::Resident(old_node, old_leaf) => {
                let shared: usize = old_leaf.suffixes.iter().map(|s| s.cost().1).sum();
                charge(&mut self.remaining, old_node.memory - shared)?;
                (
                    old_node.memory,
                    old_node.dirty,
                    old_node.height,
                    old_leaf.pending.clone(),
                    old_leaf.suffixes.clone(),
                )
            }
        };
        self.capture.inline(k, old_value);
        let minimum = if min_inserted {
            Arc::from(k)
        } else if !min_deleted
            && let Some(min) = known_min
            && new_page.compare(0, min).is_eq()
        {
            min.clone()
        } else {
            let (h, t) = new_page.key_parts(0);
            key_bytes(h, t)
        };
        if pending.is_empty() && suffixes.is_empty() {
            return Ok(Some(Rewritten::One(Child {
                minimum,
                target: self.buffers.inline(&new_page, self.epoch),
            })));
        }
        let counts = Counts {
            dirty,
            fresh: dirty - stale(&suffixes, self.epoch),
            memory,
        };
        let leaf = NodeKind::Leaf(Leaf::new(&new_page, pending, suffixes));
        let node = Node::new(leaf, height, self.epoch, counts);
        Ok(Some(Rewritten::One(Child {
            minimum,
            target: Link::Dirty(Arc::new(node)),
        })))
    }

    fn try_fast_resident_suffix(
        &mut self,
        old_node: &Node,
        old_leaf: &Leaf,
        known_min: Option<&Bytes>,
        edits: &[Edit<'_>],
        depth: usize,
    ) -> Result<Option<Rewritten>> {
        let Some(&(first, _)) = edits.first() else {
            return Ok(None);
        };
        if first.len() < SEGMENT {
            return Ok(None);
        }
        let prefix = &first[..SEGMENT];
        if !edits.last().unwrap().0.starts_with(prefix) {
            return Ok(None);
        }
        let Ok(idx) = old_leaf.page.search(prefix) else {
            return Ok(None);
        };
        if old_leaf.page.overflow(idx) {
            return Ok(None);
        }
        let raw = old_leaf.page.value(idx);
        if raw.len() != Block::WIDTH || raw[..8] != [0; 8] {
            return Ok(None);
        }
        let Ok(s_idx) = usize::try_from(u64::from_le_bytes(raw[8..16].try_into().unwrap())) else {
            return Ok(None);
        };
        let Some(old_target) = old_leaf.suffixes.get(s_idx) else {
            return Ok(None);
        };
        // All edits belong to this existing suffix subtree. Once `self.root`
        // runs we must not fall back to `merge`, which would recurse again.
        let next = if edits.len() == 1 {
            let single = [(&edits[0].0[SEGMENT..], edits[0].1)];
            self.root(Some(old_target), &single, depth + 1)?
        } else {
            let nested: Vec<_> = edits.iter().map(|&(k, v)| (&k[SEGMENT..], v)).collect();
            self.root(Some(old_target), &nested, depth + 1)?
        };
        let Some(child) = next else {
            let view = LeafView {
                page: &old_leaf.page,
                pending: &old_leaf.pending,
                suffixes: &old_leaf.suffixes,
            };
            let mut out = Vec::with_capacity(old_leaf.page.len().saturating_sub(1));
            for i in 0..old_leaf.page.len() {
                if i != idx {
                    out.push(view.existing(i)?);
                }
            }
            return leaves(out, &mut self.remaining, self.buffers, self.epoch).map(Some);
        };
        self.replace_suffix(old_node, old_leaf, known_min, s_idx, child)
            .map(Some)
    }

    #[inline(never)]
    fn replace_suffix(
        &mut self,
        old_node: &Node,
        old_leaf: &Leaf,
        known_min: Option<&Bytes>,
        s_idx: usize,
        child: Link,
    ) -> Result<Rewritten> {
        let old_target = &old_leaf.suffixes[s_idx];
        let (old_dirty, old_heap) = old_target.cost();
        let (new_dirty, new_heap) = child.cost();
        let memory = old_node.memory - old_heap + new_heap;
        let dirty = old_node.dirty - old_dirty + new_dirty;
        let old_shared: usize = old_leaf.suffixes.iter().map(|s| s.cost().1).sum();
        let new_shared = old_shared - old_heap + new_heap;
        charge(&mut self.remaining, memory - new_shared)?;
        let mut suffixes = old_leaf.suffixes.clone();
        suffixes[s_idx] = child;
        let height = suffixes
            .iter()
            .map(Link::height)
            .max()
            .unwrap_or_default()
            .saturating_add(1);
        let minimum = if let Some(min) = known_min
            && old_leaf.page.compare(0, min).is_eq()
        {
            min.clone()
        } else {
            let (h, t) = old_leaf.page.key_parts(0);
            key_bytes(h, t)
        };
        let counts = Counts {
            dirty,
            fresh: dirty - stale(&suffixes, self.epoch),
            memory,
        };
        let leaf = Leaf::new(&old_leaf.page, old_leaf.pending.clone(), suffixes);
        let node = Node::new(NodeKind::Leaf(leaf), height, self.epoch, counts);
        Ok(Rewritten::One(Child {
            minimum,
            target: Link::Dirty(Arc::new(node)),
        }))
    }

    fn merge<'a>(
        &mut self,
        leaf: Option<LeafView<'a>>,
        mut edits: &[Edit<'a>],
        depth: usize,
    ) -> Result<Rewritten> {
        let len = leaf.map_or(0, |l| l.page.len());
        let mut out = Vec::with_capacity(len.saturating_add(edits.len().min(64)));
        let mut i = 0;
        while i < len || !edits.is_empty() {
            let old = leaf.filter(|_| i < len);
            let (first, value) = match edits.first() {
                Some(&(k, v)) => (k, v),
                None => {
                    out.push(old.unwrap().existing(i)?);
                    i += 1;
                    continue;
                }
            };
            let key = &first[..first.len().min(SEGMENT)];
            let equal = match old.map(|l| l.page.compare(i, key)) {
                Some(Ordering::Less) => {
                    out.push(old.unwrap().existing(i)?);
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
                let previous = equal.map(|l| l.subtree(i - 1)).transpose()?;
                let next = if end == 1 {
                    let single = [(&edits[0].0[SEGMENT..], edits[0].1)];
                    self.root(previous.as_ref(), &single, depth + 1)?
                } else {
                    let nested: Vec<_> = edits[..end]
                        .iter()
                        .map(|&(k, v)| (&k[SEGMENT..], v))
                        .collect();
                    self.root(previous.as_ref(), &nested, depth + 1)?
                };
                if let Some(child) = next {
                    out.push(Item {
                        key_head: key,
                        key_tail: &[],
                        value: Cell::Suffix(child),
                    });
                }
                edits = &edits[end..];
            } else {
                match equal {
                    None => self.capture.inline(key, None),
                    Some(l) if !l.page.overflow(i - 1) => {
                        self.capture.inline(key, Some(l.page.value(i - 1)));
                    }
                    Some(l) => {
                        let raw = l.page.value(i - 1);
                        if let Some(bytes) = blob::resident(raw, l.pending)? {
                            if self.capture.charge(bytes.len()) {
                                self.capture.push(key, Some(bytes.clone()));
                            }
                        } else {
                            let blob = Blob::decode(raw)?;
                            if self.capture.charge(blob.len()) {
                                let bytes =
                                    blob.visit_read(self.src.pager, |at| self.retire(at.slot))?;
                                self.capture.push(key, Some(bytes));
                            } else {
                                blob.visit(self.src.pager, |at| self.retire(at.slot))?;
                            }
                        }
                    }
                }
                if let Some(bytes) = value {
                    let value = if key.len() + bytes.len() <= INLINE_LIMIT {
                        Cell::Inline(bytes)
                    } else {
                        Cell::Large(bytes.clone())
                    };
                    out.push(Item {
                        key_head: key,
                        key_tail: &[],
                        value,
                    });
                }
                edits = &edits[1..];
            }
        }
        leaves(out, &mut self.remaining, self.buffers, self.epoch)
    }
}

impl<'a> LeafView<'a> {
    fn existing(&self, i: usize) -> Result<Item<'a>> {
        let (key_head, key_tail) = self.page.key_parts(i);
        let val = self.page.value(i);
        let value = if key_head.len() + key_tail.len() == SEGMENT {
            Cell::Suffix(self.subtree(i)?)
        } else if !self.page.overflow(i) {
            Cell::Inline(val)
        } else if let Some(v) = blob::resident(val, self.pending)? {
            Cell::Large(v.clone())
        } else {
            Cell::Existing(Blob::decode(val)?)
        };
        Ok(Item {
            key_head,
            key_tail,
            value,
        })
    }
}

impl Frame<'_> {
    fn after(&self, i: usize, key: &[u8]) -> bool {
        match self {
            Self::Resident(_) => self.branch()[i].minimum.as_ref() > key,
            Self::Fetched(page) => page.compare(i, key).is_gt(),
        }
    }

    fn copy_edges(&self, range: std::ops::Range<usize>, out: &mut Vec<Child>) -> Result<()> {
        match self {
            Self::Resident(_) => out.extend(range.map(|i| self.branch()[i].clone())),
            Self::Fetched(page) => {
                for i in range {
                    let (head, tail) = page.key_parts(i);
                    out.push(Child {
                        minimum: key_bytes(head, tail),
                        target: self.child(i)?,
                    });
                }
            }
        }
        Ok(())
    }
}

fn key_bytes(head: &[u8], tail: &[u8]) -> Bytes {
    if tail.is_empty() {
        return Arc::from(head);
    }
    if head.is_empty() {
        return Arc::from(tail);
    }
    let len = head.len() + tail.len();
    if len <= SEGMENT {
        let mut stack = [0u8; SEGMENT];
        stack[..head.len()].copy_from_slice(head);
        stack[head.len()..len].copy_from_slice(tail);
        return Arc::from(&stack[..len]);
    }
    let mut buf = Vec::with_capacity(len);
    buf.extend_from_slice(head);
    buf.extend_from_slice(tail);
    Arc::from(buf)
}

// Leave room for future inserts on nonterminal pages. This split rule is
// part of replay. A completed checkpoint may pack leaves more densely.
fn group_len(entries: &[SplitEntry<'_>]) -> usize {
    let n = fitting_prefix(entries);
    if n == entries.len() {
        n
    } else {
        (n * 4 / 5).max(2).min(n)
    }
}

// Each entry must fit on its own. The size of a sorted prefix is
// monotone, including when its shared key prefix gets shorter.
pub(super) fn fitting_prefix(entries: &[SplitEntry<'_>]) -> usize {
    if Page::fits_split(entries) {
        return entries.len();
    }
    let mut lo = 1;
    let mut hi = entries.len().min(1025);
    while hi - lo > 1 {
        let mid = (lo + hi) / 2;
        if Page::fits_split(&entries[..mid]) {
            lo = mid
        } else {
            hi = mid
        }
    }
    lo
}

fn charge(remaining: &mut usize, n: usize) -> Result<()> {
    *remaining = remaining
        .checked_sub(n)
        .ok_or(Error::Pressure(crate::Pressure::Planning {
            requested: n,
            available: *remaining,
        }))?;
    Ok(())
}

/// Charge one retirement for each block the frozen node's checkpoint writes
/// for it. Replay from that checkpoint retires the page, and a chain only
/// when its value goes, so it never needs more than was charged here.
fn retire_frozen(
    old: &Link,
    epoch: u32,
    remaining: &mut usize,
    replaced: &mut Vec<Frozen>,
) -> Result<()> {
    if let Some(node) = old.frozen(epoch) {
        let frozen = Frozen::new(node);
        let blocks = usize::try_from(frozen.blocks()).unwrap_or(usize::MAX);
        charge(remaining, blocks.saturating_mul(8))?;
        replaced.push(frozen);
    }
    Ok(())
}

/// Dirty blocks under these suffix trees that an earlier epoch built.
fn stale(suffixes: &[Link], epoch: u32) -> u64 {
    suffixes.iter().map(|s| s.cost().0 - s.fresh(epoch)).sum()
}

fn finish_branch(edges: Branch, remaining: &mut usize, epoch: u32) -> Result<Child> {
    let minimum = edges[0].minimum.clone();
    let (node, local) = edges.finish(epoch);
    charge(remaining, local)?;
    Ok(Child {
        minimum,
        target: Link::Dirty(Arc::new(node)),
    })
}

fn parents(edges: Vec<Child>, remaining: &mut usize, epoch: u32) -> Result<Rewritten> {
    if edges.is_empty() {
        return Ok(Rewritten::Empty);
    }
    let dummy = [0; Block::WIDTH];
    let entries: Vec<_> = edges
        .iter()
        .map(|c| SplitEntry {
            key_head: &c.minimum,
            key_tail: &[],
            value: &dummy,
            overflow: false,
        })
        .collect();
    if Page::fits_split(&entries) {
        drop(entries);
        return Ok(Rewritten::One(finish_branch(
            Branch::new(edges, epoch),
            remaining,
            epoch,
        )?));
    }
    let mut groups = Vec::new();
    let mut i = 0;
    while i < entries.len() {
        let n = group_len(&entries[i..]);
        groups.push(n);
        i += n;
    }
    drop(entries);
    let mut result = Vec::with_capacity(groups.len());
    let mut iter = edges.into_iter();
    for n in groups {
        let group: Vec<Child> = iter.by_ref().take(n).collect();
        result.push(finish_branch(Branch::new(group, epoch), remaining, epoch)?);
    }
    Ok(Rewritten::Many(result))
}

#[inline(never)]
fn leaves(
    items: Vec<Item<'_>>,
    remaining: &mut usize,
    buffers: &mut Buffers,
    epoch: u32,
) -> Result<Rewritten> {
    if items.is_empty() {
        return Ok(Rewritten::Empty);
    }
    // Descriptor widths are fixed. Decide all page boundaries before assigning
    // temporary per-leaf indices, which never appear in a persisted image.
    let dummy = [0; DESCRIPTOR];
    let mut entries = Vec::with_capacity(items.len());
    for item in &items {
        let (value, overflow) = match item.value {
            Cell::Inline(bytes) => (bytes, false),
            Cell::Suffix(_) => (&dummy[..Block::WIDTH], false),
            _ => (dummy.as_slice(), true),
        };
        entries.push(SplitEntry {
            key_head: item.key_head,
            key_tail: item.key_tail,
            value,
            overflow,
        });
    }
    let mut descriptors: Vec<(usize, [u8; DESCRIPTOR])> = Vec::new();
    let mut start = 0;
    let mut first_child: Option<Child> = None;
    let mut result: Vec<Child> = Vec::new();
    while start < entries.len() {
        let n = group_len(&entries[start..]);
        let mut memory = Leaf::CHARGE;
        let mut shared = 0;
        let mut dirty = 1;
        let mut fresh = 1;
        let mut pending = Vec::new();
        let mut suffixes = Vec::new();
        descriptors.clear();
        for (offset, item) in items[start..start + n].iter().enumerate() {
            match &item.value {
                Cell::Inline(_) => (),
                Cell::Existing(b) => descriptors.push((offset, b.encode())),
                Cell::Large(bytes) => {
                    descriptors.push((offset, blob::pending(bytes.len(), pending.len())));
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
                    let mut raw = [0u8; DESCRIPTOR];
                    raw[8..16].copy_from_slice(&(suffixes.len() as u64).to_le_bytes());
                    descriptors.push((offset, raw));
                    suffixes.push(target.clone());
                }
            }
        }
        charge(remaining, memory - shared)?;
        let page = if descriptors.is_empty() {
            Page::pack_split(Kind::Leaf, &entries[start..start + n])
        } else {
            let mut group = entries[start..start + n].to_vec();
            for (offset, raw) in &descriptors {
                let entry = &mut group[*offset];
                entry.value = &raw[..entry.value.len()];
            }
            Page::pack_split(Kind::Leaf, &group)
        }
        .ok_or(Error::Corrupt("invalid prepared leaf"))?;
        let target = if pending.is_empty() && suffixes.is_empty() {
            buffers.inline(&page, epoch)
        } else {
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
            let leaf = Leaf::new(&page, pending.into(), suffixes.into());
            Link::Dirty(Arc::new(Node::new(
                NodeKind::Leaf(leaf),
                height,
                epoch,
                counts,
            )))
        };
        let child = Child {
            minimum: key_bytes(items[start].key_head, items[start].key_tail),
            target,
        };
        if first_child.is_none() && result.is_empty() {
            first_child = Some(child);
        } else {
            if let Some(first) = first_child.take() {
                result.push(first);
            }
            result.push(child);
        }
        start += n;
    }
    Ok(match first_child {
        Some(child) => Rewritten::One(child),
        None => Rewritten::Many(result),
    })
}
