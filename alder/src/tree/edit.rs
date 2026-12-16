//! Bottom-up copy-on-write preparation. Disjoint edits are sorted once by the
//! transaction map. Each affected leaf is merged with its whole sub-batch.
use super::blob::{self, Blob, DESCRIPTOR};
use super::{Child, INLINE_LIMIT, Leaf, LeafView, Link, MAX_DEPTH, Node, NodeKind, SEGMENT, Tree};
use crate::format::{Block, Bytes, Changes, INTERNAL_KEY, MAX_VALUE};
use crate::page::{Entry, Kind, Page};
use crate::pager::Pager;
use crate::{Error, Result};
use std::cmp::Ordering;
use std::sync::Arc;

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

enum Cell<'a> {
    Inline(&'a [u8]),
    Existing(Blob),
    Large(Bytes),
    Suffix(Link),
}

struct Item<'a> {
    key: Bytes,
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
        let mut rows = Vec::with_capacity(edits.len());
        for (k, v) in edits {
            if k.len() > INTERNAL_KEY || v.as_ref().is_some_and(|v| v.len() > MAX_VALUE) {
                return Err(Error::Limit("entry size"));
            }
            rows.push((k.as_ref(), v.as_ref()));
        }
        let root = patch.root(self.root.as_ref(), &rows, 0)?;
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
        let mut children = match old {
            None => self.merge(None, edits, depth)?,
            Some(link) => self.rewrite(link, edits, depth)?,
        };
        while children.len() > 1 {
            children = parents(children, &mut self.remaining)?;
        }
        let Some(child) = children.pop() else {
            return Ok(None);
        };
        let mut root = child.target;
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

    fn rewrite(&mut self, old: &Link, mut edits: &[Edit<'_>], depth: usize) -> Result<Vec<Child>> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit("tree depth"));
        }
        if let Link::Disk(block) = old {
            self.retire(block.slot)?;
        }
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
        parents(out, &mut self.remaining)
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
                let nested: Vec<_> = edits[..end]
                    .iter()
                    .map(|&(k, v)| (&k[SEGMENT..], v))
                    .collect();
                let previous = equal.map(|l| l.subtree(i - 1)).transpose()?;
                if let Some(child) = self.root(previous.as_ref(), &nested, depth + 1)? {
                    out.push(Item {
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
                    out.push(Item {
                        key: Arc::from(key),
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
        let key: Bytes = self.page.key(i).into();
        let val = self.page.value(i);
        let value = if key.len() == SEGMENT {
            Cell::Suffix(self.subtree(i)?)
        } else if !self.page.overflow(i) {
            Cell::Inline(val)
        } else if let Some(v) = blob::resident(val, self.pending)? {
            Cell::Large(v.clone())
        } else {
            Cell::Existing(Blob::decode(val)?)
        };
        Ok(Item { key, value })
    }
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

fn charge(remaining: &mut usize, n: usize) -> Result<()> {
    *remaining = remaining
        .checked_sub(n)
        .ok_or(Error::Pressure("tree planning memory"))?;
    Ok(())
}

fn parents(edges: Vec<Child>, remaining: &mut usize) -> Result<Vec<Child>> {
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
        let mut memory = size_of::<Node>() + 16;
        let mut shared = 0;
        let mut dirty = 1;
        for c in group {
            let (count, heap) = c.target.cost();
            dirty += count;
            shared += heap;
            memory += size_of::<Child>() + 16 + c.minimum.len() + heap;
        }
        charge(remaining, memory - shared)?;
        let node = Node {
            height: group
                .iter()
                .map(|c| c.target.height())
                .max()
                .unwrap_or_default()
                .saturating_add(1),
            kind: NodeKind::Branch(group.into()),
            memory,
            dirty,
        };
        result.push(Child {
            minimum: group[0].minimum.clone(),
            target: Link::Dirty(Arc::new(node)),
        });
        i += n;
    }
    Ok(result)
}

fn leaves(items: Vec<Item<'_>>, remaining: &mut usize) -> Result<Vec<Child>> {
    // Descriptor widths are fixed. Decide all page boundaries before assigning
    // temporary per-leaf indices, which never appear in a persisted image.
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
        let mut memory = size_of::<Leaf>() + size_of::<Node>() + 16;
        let mut shared = 0;
        let mut dirty = 1;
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
                }
                Cell::Suffix(target) => {
                    let (count, heap) = target.cost();
                    shared += heap;
                    memory += size_of::<Link>() + heap;
                    dirty += count;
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
        result.push(Child {
            minimum: items[start].key.clone(),
            target: Link::Dirty(Arc::new(node)),
        });
        start += n;
    }
    Ok(result)
}
