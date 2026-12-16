//! Bottom-up copy-on-write preparation. Disjoint edits are sorted once by the
//! transaction map. Each affected leaf is merged with its whole sub-batch.
use super::blob::{self, Blob, DESCRIPTOR};
use super::{
    Child, Frame, INLINE_LIMIT, Leaf, LeafView, Link, MAX_DEPTH, Node, NodeKind, SEGMENT, Tree,
};
use crate::format::{Block, Bytes, Changes, INTERNAL_KEY, MAX_VALUE};
use crate::page::{Entry, Kind, Page, SplitEntry};
use crate::pager::Pager;
use crate::{Error, Result};
use std::cmp::Ordering;
use std::sync::Arc;

#[cfg(test)]
mod diff_tests;

type Edit<'a> = (&'a [u8], Option<&'a Bytes>);

/// The full publication result and the old checkpoint slots made unreachable.
/// Those slots stay reserved until the new checkpoint is durable.
pub(crate) struct Plan {
    pub(crate) tree: Tree,
    pub(crate) retired: Vec<u64>,
}

struct Patch<'a> {
    src: &'a Pager,
    retired: Vec<u64>,
    remaining: usize,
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
    Fetched(&'a Page),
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
    pub(crate) fn edit(&self, src: &Pager, edits: &Changes) -> Result<Plan> {
        self.edit_bounded(src, edits, usize::MAX)
    }

    /// Cap the builder as pages are produced. Scattered small changes may
    /// touch a page per key. Counting only after construction can transiently
    /// materialise orders of magnitude more data than the host permits.
    pub(crate) fn edit_bounded(&self, src: &Pager, edits: &Changes, bytes: usize) -> Result<Plan> {
        if edits.is_empty() {
            return Ok(Plan {
                tree: self.clone(),
                retired: Vec::new(),
            });
        }
        let mut patch = Patch {
            src,
            retired: Vec::new(),
            remaining: bytes,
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
        Ok(Plan {
            tree: Self { root },
            retired: patch.retired,
        })
    }
}

impl Patch<'_> {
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
                match parents(list, &mut self.remaining)? {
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
            let frame = root.frame(self.src)?;
            if frame.leaf().is_some() || frame.count() != 1 {
                break;
            }
            let child = frame.child(0)?;
            if let Link::Disk(block) = root {
                self.retire(block.slot)?;
            }
            root = child;
        }
        Ok(Some(root))
    }

    fn retire(&mut self, slot: u64) -> Result<()> {
        charge(&mut self.remaining, 8)?;
        self.retired.push(slot);
        Ok(())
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
        if let Link::Disk(block) = old {
            self.retire(block.slot)?;
        }
        let frame = old.frame(self.src)?;
        match &frame {
            Frame::Resident(node) => match &node.kind {
                NodeKind::Leaf(leaf) => self.merge_source(
                    SourceLeaf::Resident(node, leaf.as_ref()),
                    known_min,
                    edits,
                    depth,
                ),
                NodeKind::Branch(edges) => {
                    self.rewrite_resident_branch(node, edges.as_ref(), edits, depth)
                }
            },
            Frame::Fetched(page) => {
                if page.kind() == Kind::Leaf {
                    self.merge_source(SourceLeaf::Fetched(page), known_min, edits, depth)
                } else {
                    let edges = frame.edges()?;
                    self.rewrite_fetched_branch(edges, edits, depth)
                }
            }
        }
    }

    fn rewrite_resident_branch(
        &mut self,
        node: &Node,
        edges: &[Child],
        mut edits: &[Edit<'_>],
        depth: usize,
    ) -> Result<Rewritten> {
        if edges.is_empty() {
            return Err(Error::Corrupt("empty branch"));
        }
        if edits.len() == 1 {
            let idx = edges
                .partition_point(|e| e.minimum.as_ref() <= edits[0].0)
                .saturating_sub(1);
            return match self.rewrite(
                &edges[idx].target,
                Some(&edges[idx].minimum),
                edits,
                depth + 1,
            )? {
                Rewritten::One(child) if same_key(&child.minimum, &edges[idx].minimum) => {
                    Ok(Rewritten::One(replace_resident_branch_child(
                        node,
                        edges,
                        idx,
                        child,
                        &mut self.remaining,
                    )?))
                }
                other => {
                    let mut out = Vec::with_capacity(edges.len() + 1);
                    out.extend_from_slice(&edges[..idx]);
                    other.extend_into(&mut out);
                    out.extend_from_slice(&edges[idx + 1..]);
                    parents(out, &mut self.remaining)
                }
            };
        }
        let mut out = Vec::with_capacity(edges.len());
        let mut cursor = 0;
        let mut same_shape = true;
        while !edits.is_empty() {
            let rel = edges[cursor..]
                .partition_point(|e| e.minimum.as_ref() <= edits[0].0)
                .saturating_sub(1);
            let idx = cursor + rel;
            out.extend_from_slice(&edges[cursor..idx]);
            let n = match edges.get(idx + 1) {
                None => edits.len(),
                Some(next) => edits.partition_point(|(k, _)| *k < next.minimum.as_ref()),
            };
            debug_assert!(n > 0);
            match self.rewrite(
                &edges[idx].target,
                Some(&edges[idx].minimum),
                &edits[..n],
                depth + 1,
            )? {
                Rewritten::One(child) => {
                    same_shape &= same_key(&child.minimum, &edges[idx].minimum);
                    out.push(child);
                }
                other => {
                    same_shape = false;
                    other.extend_into(&mut out);
                }
            }
            edits = &edits[n..];
            cursor = idx + 1;
        }
        out.extend_from_slice(&edges[cursor..]);
        if same_shape {
            Ok(Rewritten::One(build_single_branch(
                out,
                &mut self.remaining,
            )?))
        } else {
            parents(out, &mut self.remaining)
        }
    }

    fn rewrite_fetched_branch(
        &mut self,
        mut edges: Vec<Child>,
        mut edits: &[Edit<'_>],
        depth: usize,
    ) -> Result<Rewritten> {
        if edges.is_empty() {
            return Err(Error::Corrupt("empty branch"));
        }
        let mut cursor = 0;
        let mut same_shape = true;
        let mut out: Option<Vec<Child>> = None;
        while !edits.is_empty() {
            let rel = edges[cursor..]
                .partition_point(|e| e.minimum.as_ref() <= edits[0].0)
                .saturating_sub(1);
            let idx = cursor + rel;
            let n = match edges.get(idx + 1) {
                None => edits.len(),
                Some(next) => edits.partition_point(|(k, _)| *k < next.minimum.as_ref()),
            };
            debug_assert!(n > 0);
            let repl = self.rewrite(
                &edges[idx].target,
                Some(&edges[idx].minimum),
                &edits[..n],
                depth + 1,
            )?;
            if let Some(ref mut vec) = out {
                vec.extend_from_slice(&edges[cursor..idx]);
                repl.extend_into(vec);
                same_shape = false;
            } else {
                match repl {
                    Rewritten::One(child) => {
                        same_shape &= same_key(&child.minimum, &edges[idx].minimum);
                        edges[idx] = child;
                    }
                    other => {
                        same_shape = false;
                        let mut vec = Vec::with_capacity(edges.len() + 4);
                        vec.extend_from_slice(&edges[..idx]);
                        other.extend_into(&mut vec);
                        out = Some(vec);
                    }
                }
            }
            edits = &edits[n..];
            cursor = idx + 1;
        }
        let final_edges = match out {
            Some(mut vec) => {
                vec.extend_from_slice(&edges[cursor..]);
                vec
            }
            None => edges,
        };
        if same_shape {
            Ok(Rewritten::One(build_single_branch(
                final_edges,
                &mut self.remaining,
            )?))
        } else {
            parents(final_edges, &mut self.remaining)
        }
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
        }
        if let SourceLeaf::Resident(old_node, old_leaf) = src
            && let Some(rewritten) =
                self.try_fast_resident_suffix(old_node, old_leaf, known_min, edits, depth)?
        {
            return Ok(rewritten);
        }
        self.merge(Some(src.view()), edits, depth)
    }

    fn try_fast_inline(
        &mut self,
        src: SourceLeaf<'_>,
        known_min: Option<&Bytes>,
        (k, v): Edit<'_>,
    ) -> Result<Option<Rewritten>> {
        let view = src.view();
        let (new_page, min_inserted, min_deleted) = match view.page.search(k) {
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
                (page, false, idx == 0 && v.is_none())
            }
            Err(idx) => {
                if matches!(src, SourceLeaf::Fetched(_)) && !view.page.all_short_inline(SEGMENT) {
                    return Ok(None);
                }
                let page = match v {
                    Some(bytes) => view.page.insert_with_same_prefix(idx, k, bytes, false),
                    None => (!view.page.is_empty()).then(|| view.page.clone()),
                };
                let Some(page) = page else {
                    return Ok(None);
                };
                (page, idx == 0 && v.is_some(), false)
            }
        };
        let (memory, dirty, height, pending, suffixes) = match src {
            SourceLeaf::Fetched(_) => {
                let memory = size_of::<Leaf>() + size_of::<Node>() + 16;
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
        let node = Node {
            height,
            kind: NodeKind::Leaf(Box::new(Leaf {
                page: new_page,
                pending,
                suffixes,
            })),
            memory,
            dirty,
        };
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
            return leaves(out, &mut self.remaining).map(Some);
        };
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
        let node = Node {
            height,
            kind: NodeKind::Leaf(Box::new(Leaf {
                page: old_leaf.page.clone(),
                pending: old_leaf.pending.clone(),
                suffixes,
            })),
            memory,
            dirty,
        };
        Ok(Some(Rewritten::One(Child {
            minimum,
            target: Link::Dirty(Arc::new(node)),
        })))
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
                    out.push(Item {
                        key_head: key,
                        key_tail: &[],
                        value,
                    });
                }
                edits = &edits[1..];
            }
        }
        leaves(out, &mut self.remaining)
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

fn same_key(a: &Bytes, b: &Bytes) -> bool {
    Arc::ptr_eq(a, b) || a.as_ref() == b.as_ref()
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

// Test logical size using the exact same compression rule as the encoder.
// The longest fitting prefix is monotone in the number of ordered entries.
// Leave room for future inserts on nonterminal pages.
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

fn group_len_split(entries: &[SplitEntry<'_>]) -> usize {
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
    (lo * 4 / 5).max(2).min(lo)
}

fn charge(remaining: &mut usize, n: usize) -> Result<()> {
    *remaining = remaining
        .checked_sub(n)
        .ok_or(Error::Pressure("tree planning memory"))?;
    Ok(())
}

fn branch_shallow_memory(edges: &[Child]) -> usize {
    let mut shallow = size_of::<Node>() + 16;
    for c in edges {
        shallow += size_of::<Child>() + 16 + c.minimum.len();
    }
    shallow
}

fn build_single_branch(edges: Vec<Child>, remaining: &mut usize) -> Result<Child> {
    let mut memory = size_of::<Node>() + 16;
    let mut shared = 0;
    let mut dirty = 1;
    let mut height = 0u8;
    for c in &edges {
        let (count, heap) = c.target.cost();
        dirty += count;
        shared += heap;
        memory += size_of::<Child>() + 16 + c.minimum.len() + heap;
        height = height.max(c.target.height());
    }
    charge(remaining, memory - shared)?;
    let minimum = edges[0].minimum.clone();
    let node = Node {
        height: height.saturating_add(1),
        kind: NodeKind::Branch(edges.into_boxed_slice()),
        memory,
        dirty,
    };
    Ok(Child {
        minimum,
        target: Link::Dirty(Arc::new(node)),
    })
}

fn replace_resident_branch_child(
    old_node: &Node,
    edges: &[Child],
    idx: usize,
    child: Child,
    remaining: &mut usize,
) -> Result<Child> {
    charge(remaining, branch_shallow_memory(edges))?;
    let (old_dirty, old_heap) = edges[idx].target.cost();
    let (new_dirty, new_heap) = child.target.cost();
    let dirty = old_node.dirty - old_dirty + new_dirty;
    let memory = old_node.memory - old_heap + new_heap;
    let old_height = edges[idx].target.height();
    let new_height = child.target.height();
    let height = if new_height == old_height {
        old_node.height
    } else if new_height > old_height {
        old_node.height.max(new_height.saturating_add(1))
    } else {
        edges
            .iter()
            .enumerate()
            .map(|(i, c)| {
                if i == idx {
                    new_height
                } else {
                    c.target.height()
                }
            })
            .max()
            .unwrap_or_default()
            .saturating_add(1)
    };
    let mut out = Vec::with_capacity(edges.len());
    out.extend_from_slice(&edges[..idx]);
    out.push(child);
    out.extend_from_slice(&edges[idx + 1..]);
    let minimum = edges[0].minimum.clone();
    let node = Node {
        height,
        kind: NodeKind::Branch(out.into_boxed_slice()),
        memory,
        dirty,
    };
    Ok(Child {
        minimum,
        target: Link::Dirty(Arc::new(node)),
    })
}

fn parents(edges: Vec<Child>, remaining: &mut usize) -> Result<Rewritten> {
    if edges.is_empty() {
        return Ok(Rewritten::Empty);
    }
    let dummy = [0; Block::WIDTH];
    let entries: Vec<_> = edges
        .iter()
        .map(|c| Entry {
            key: &c.minimum,
            value: &dummy,
            overflow: false,
        })
        .collect();
    if Page::fits(&entries) {
        drop(entries);
        return Ok(Rewritten::One(build_single_branch(edges, remaining)?));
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
        result.push(build_single_branch(group, remaining)?);
    }
    Ok(Rewritten::Many(result))
}

fn leaves(items: Vec<Item<'_>>, remaining: &mut usize) -> Result<Rewritten> {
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
        let n = group_len_split(&entries[start..]);
        let mut memory = size_of::<Leaf>() + size_of::<Node>() + 16;
        let mut shared = 0;
        let mut dirty = 1;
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
                }
                Cell::Suffix(target) => {
                    let (count, heap) = target.cost();
                    shared += heap;
                    memory += size_of::<Link>() + heap;
                    dirty += count;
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
        let node = Node {
            height: suffixes
                .iter()
                .map(Link::height)
                .max()
                .unwrap_or_default()
                .saturating_add(1),
            kind: NodeKind::Leaf(Box::new(Leaf {
                page,
                pending: pending.into(),
                suffixes: suffixes.into(),
            })),
            memory,
            dirty,
        };
        let child = Child {
            minimum: key_bytes(items[start].key_head, items[start].key_tail),
            target: Link::Dirty(Arc::new(node)),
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
