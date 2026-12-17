//! Seal only dirty pages, bottom up. An existing pointer is reused verbatim.
//! Restart checks the entire graph before permitting any allocation.
use super::blob::{self, Blob, DESCRIPTOR};
use super::{Branch, INLINE_LIMIT, Leaf, Link, MAX_DEPTH, NodeKind, Prewrite, SEGMENT, Tree};
use crate::format::{Block, INTERNAL_KEY};
use crate::page::{Kind, Page, SplitEntry};
use crate::pager::{Pager, Sink};
use crate::{Error, Result};

enum Output<'a> {
    Exact,
    Pack(&'a mut u64),
    Prewritten(&'a Prewrite),
}

impl Tree {
    pub(crate) fn seal(&self, sink: &mut impl Sink) -> Result<Option<Block>> {
        self.emit(sink, &mut Output::Exact)
    }

    /// Only when starting a new redo chain or staging a private tree.
    /// Replaying another frame against different splits can exceed the
    /// reservation made when that frame was admitted.
    pub(crate) fn seal_packed(&self, sink: &mut impl Sink) -> Result<(Option<Block>, u64)> {
        let mut saved = 0;
        let root = self.emit(sink, &mut Output::Pack(&mut saved))?;
        Ok((root, saved))
    }

    pub(crate) fn seal_prewritten(
        &self,
        sink: &mut impl Sink,
        written: &Prewrite,
    ) -> Result<Option<Block>> {
        self.emit(sink, &mut Output::Prewritten(written))
    }

    fn emit(&self, sink: &mut impl Sink, mode: &mut Output<'_>) -> Result<Option<Block>> {
        self.root
            .as_ref()
            .map(|root| root.seal(sink, 0, mode))
            .transpose()
    }

    /// Visit must reject duplicate slots, out-of-arena references, and aliases.
    pub(crate) fn inventory(
        &self,
        src: &Pager,
        mut visit: impl FnMut(Block) -> Result<()>,
    ) -> Result<()> {
        match self.root {
            None => Ok(()),
            Some(Link::Disk(root)) => {
                let mut check = Check {
                    src,
                    visit: &mut visit,
                };
                check.node(root, 0, 0, None, None).map(|_| ())
            }
            Some(Link::Dirty(_)) => Err(Error::Invalid("inventory requires a sealed root")),
        }
    }
}

impl Link {
    fn seal(&self, sink: &mut impl Sink, depth: usize, mode: &mut Output<'_>) -> Result<Block> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit("tree depth"));
        }
        let Link::Dirty(node) = self else {
            let Link::Disk(block) = self else {
                unreachable!()
            };
            return Ok(*block);
        };
        match &node.kind {
            NodeKind::Leaf(leaf) => {
                if let Output::Prewritten(written) = mode
                    && let Some(at) = written.find(node)
                {
                    sink.sealed(at, &leaf.page);
                    return Ok(at);
                }
                leaf.seal(sink, depth, node.height)
            }
            NodeKind::Branch(edges) => {
                // Each eligible leaf contributes exactly one dirty block.
                // Reject lightly touched branches before allocating scratch.
                if node.height == 2
                    && node.dirty == 1 + edges.len() as u64
                    && let Output::Pack(saved) = mode
                    && let Some(at) = pack_leaves(sink, edges, saved)?
                {
                    return Ok(at);
                }
                let mut addresses = Vec::with_capacity(edges.len());
                for edge in edges.iter() {
                    addresses.push(edge.target.seal(sink, depth + 1, mode)?.encode());
                }
                emit_branch(sink, edges, &addresses, node.height)
            }
        }
    }
}

// Repartition a single branch only when all its leaves are already being
// rewritten. Never read a clean page or move the minimum under its parent.
// Bound scratch for tiny records and skip branches with little free space.
#[inline(never)]
fn pack_leaves(sink: &mut impl Sink, edges: &Branch, saved: &mut u64) -> Result<Option<Block>> {
    if edges.len() < 4 {
        return Ok(None);
    }
    let mut pages = Vec::with_capacity(edges.len());
    let mut rows = 0;
    let mut used = 0;
    for edge in edges.iter() {
        let Link::Dirty(node) = &edge.target else {
            return Ok(None);
        };
        let NodeKind::Leaf(leaf) = &node.kind else {
            return Ok(None);
        };
        if !leaf.pending.is_empty() || !leaf.suffixes.is_empty() {
            return Ok(None);
        }
        rows += leaf.page.len();
        if rows > 1024 {
            return Ok(None);
        }
        used += leaf.page.used();
        pages.push(&leaf.page);
    }
    if used > pages.len() * 7 * crate::format::BLOCK_SIZE / 8 {
        return Ok(None);
    }
    let mut entries = Vec::with_capacity(rows);
    for page in pages {
        for i in 0..page.len() {
            let (key_head, key_tail) = page.key_parts(i);
            entries.push(SplitEntry {
                key_head,
                key_tail,
                value: page.value(i),
                overflow: page.overflow(i),
            });
        }
    }
    let mut groups = Vec::new();
    let mut parent = Vec::new();
    let mut rest = entries.as_slice();
    while let Some(first) = rest.first() {
        let n = super::edit::fitting_prefix(rest);
        // On pages with at least six rows, leave space for one more
        // typical insert. Filling every page makes random additions split
        // most of the new tree. Keep the final page together if it fits.
        let n = if n >= 6 && n < rest.len() { n - 1 } else { n };
        let (group, tail) = rest.split_at(n);
        groups.push(group);
        if groups.len() >= edges.len() {
            return Ok(None);
        }
        parent.push(SplitEntry {
            value: &[0; Block::WIDTH],
            overflow: false,
            ..*first
        });
        rest = tail;
    }
    // New separator keys can be longer. Check every boundary before the
    // first write so a failed attempt can fall back without wasting slots.
    if !Page::fits_split(&parent) {
        return Ok(None);
    }
    let mut pointers = Vec::with_capacity(groups.len());
    for group in groups {
        pointers.push(put_page(sink, Kind::Leaf, group, 1)?.encode());
    }
    for (entry, ptr) in parent.iter_mut().zip(&pointers) {
        entry.value = ptr;
    }
    *saved += (edges.len() - parent.len()) as u64;
    put_page(sink, Kind::Branch, &parent, 2).map(Some)
}

#[inline(never)]
fn emit_branch(
    sink: &mut impl Sink,
    edges: &Branch,
    pointers: &[[u8; Block::WIDTH]],
    height: u8,
) -> Result<Block> {
    let items: Vec<_> = edges
        .iter()
        .zip(pointers)
        .map(|(edge, v)| SplitEntry {
            key_head: &edge.minimum,
            key_tail: &[],
            value: v,
            overflow: false,
        })
        .collect();
    put_page(sink, Kind::Branch, &items, height)
}

#[inline(never)]
fn put_page(
    sink: &mut impl Sink,
    kind: Kind,
    items: &[SplitEntry<'_>],
    height: u8,
) -> Result<Block> {
    let page =
        Page::pack_split(kind, items).ok_or(Error::Corrupt("checkpoint page layout changed"))?;
    sink.put_page(&page, height)
}

impl Leaf {
    fn seal(&self, sink: &mut impl Sink, depth: usize, height: u8) -> Result<Block> {
        if self.pending.is_empty() && self.suffixes.is_empty() {
            return sink.put_page(&self.page, height);
        }
        let mut children = Vec::with_capacity(self.suffixes.len());
        for child in &self.suffixes {
            children.push(child.seal(sink, depth + 1, &mut Output::Exact)?.encode());
        }
        let mut values = Vec::with_capacity(self.pending.len());
        for v in &self.pending {
            values.push(Blob::write(v, sink)?.encode());
        }
        self.emit(sink, &children, &values, height)
    }

    fn emit(
        &self,
        sink: &mut impl Sink,
        children: &[[u8; Block::WIDTH]],
        values: &[[u8; DESCRIPTOR]],
        height: u8,
    ) -> Result<Block> {
        let mut children = children.iter();
        let mut values = values.iter();
        let len = self.page.len();
        let mut entries = Vec::with_capacity(len);
        for i in 0..len {
            let (key_head, key_tail) = self.page.key_parts(i);
            let raw = self.page.value(i);
            let overflow = self.page.overflow(i);
            let value = if key_head.len() + key_tail.len() == SEGMENT {
                children
                    .next()
                    .ok_or(Error::Corrupt("missing suffix"))?
                    .as_slice()
            } else if overflow && blob::resident(raw, &self.pending)?.is_some() {
                values
                    .next()
                    .ok_or(Error::Corrupt("missing overflow"))?
                    .as_slice()
            } else {
                raw
            };
            entries.push(SplitEntry {
                key_head,
                key_tail,
                value,
                overflow,
            });
        }
        if children.next().is_some() || values.next().is_some() {
            return Err(Error::Corrupt("unreferenced pending payload"));
        }
        put_page(sink, Kind::Leaf, &entries, height)
    }
}

struct Check<'a, F> {
    src: &'a Pager,
    visit: &'a mut F,
}

impl<F: FnMut(Block) -> Result<()>> Check<'_, F> {
    fn node(
        &mut self,
        at: Block,
        depth: usize,
        offset: usize,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<usize> {
        if depth >= MAX_DEPTH || offset > INTERNAL_KEY {
            return Err(Error::Corrupt("excessive tree depth"));
        }
        (self.visit)(at)?;
        let page = self.src.fetch(at)?;
        if page.is_empty()
            || lower.is_some_and(|k| !page.compare(0, k).is_eq())
            || upper.is_some_and(|k| !page.compare(page.len() - 1, k).is_lt())
        {
            return Err(Error::Corrupt("invalid subtree bounds"));
        }
        let mut child_depth = None;
        let mut height = 1;
        let mut key = Vec::new();
        for i in 0..page.len() {
            let (head, tail) = page.key_parts(i);
            let len = head.len() + tail.len();
            if len > SEGMENT || offset + len > INTERNAL_KEY {
                return Err(Error::Corrupt("key exceeds format limit"));
            }
            let value = page.value(i);
            if page.kind() == Kind::Branch {
                page.key_into(i, &mut key);
                let edge = (i + 1 < page.len()).then(|| page.key(i + 1));
                let child = Block::decode(value)?;
                height = height.max(usize::from(child.height) + 1);
                let level = self.node(
                    child,
                    depth + 1,
                    offset,
                    Some(&key),
                    edge.as_deref().or(upper),
                )?;
                if child_depth.replace(level).is_some_and(|d| d != level) {
                    return Err(Error::Corrupt("unequal subtree heights"));
                }
            } else if len == SEGMENT {
                if page.overflow(i) {
                    return Err(Error::Corrupt("invalid suffix flags"));
                }
                let child = Block::decode(value)?;
                height = height.max(usize::from(child.height) + 1);
                self.node(child, depth + 1, offset + SEGMENT, None, None)?;
            } else if page.overflow(i) {
                Blob::decode(value)?.visit(self.src, &mut self.visit)?;
            } else if len + value.len() > INLINE_LIMIT {
                return Err(Error::Corrupt("oversized inline value"));
            }
        }
        if height != usize::from(at.height) {
            return Err(Error::Corrupt("bad subtree height"));
        }
        Ok(child_depth.unwrap_or(0) + 1)
    }
}
