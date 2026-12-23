//! Seal only dirty pages, bottom up. An existing pointer is reused verbatim.
//! Restart checks the entire graph before permitting any allocation.
mod ahead;
mod packing;
use super::blob::{self, Blob, DESCRIPTOR};
use super::{
    Branch, INLINE_LIMIT, Leaf, Link, MAX_DEPTH, NodeKind, Prewrite, SEGMENT, Sealed, Tree,
};
use crate::format::{Block, INTERNAL_KEY};
use crate::page::{Kind, Page, SplitEntry, View};
use crate::pager::{Pager, Sink};
use crate::{Error, Result};
use ahead::Ahead;

enum Output<'a> {
    Exact,
    /// Exact, and each node keeps the address it was written at.
    Frozen,
    Pack(&'a mut u64),
    Prewritten(&'a Prewrite),
}

impl Tree {
    pub(crate) fn seal(&self, sink: &mut impl Sink) -> Result<Option<Block>> {
        self.emit(sink, &mut Output::Exact)
    }

    /// Seal the tree that [Self::cut] left behind, in the exact shape.
    /// Every node written records its slot and those of its overflow
    /// chains, for [Self::settle] and for the nodes replaced since the cut.
    /// A node can be sealed this way once.
    pub(crate) fn seal_frozen(&self, sink: &mut impl Sink) -> Result<Option<Block>> {
        self.emit(sink, &mut Output::Frozen)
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
        visit: impl FnMut(Block) -> Result<()>,
    ) -> Result<()> {
        self.inspect(src, Ahead::Off, visit)
    }

    pub(crate) fn inventory_on_open(
        &self,
        src: &Pager,
        slots: std::ops::Range<u64>,
        live: u64,
        visit: impl FnMut(Block) -> Result<()>,
    ) -> Result<()> {
        self.inspect(src, Ahead::new(slots, live), visit)
    }

    fn inspect(
        &self,
        src: &Pager,
        ahead: Ahead,
        mut visit: impl FnMut(Block) -> Result<()>,
    ) -> Result<()> {
        match self.root {
            None => Ok(()),
            Some(Link::Disk(root)) => {
                let mut check = Check {
                    src,
                    visit: &mut visit,
                    ahead,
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
        let frozen = matches!(mode, Output::Frozen);
        let mut chains = Vec::new();
        let at = match &node.kind {
            NodeKind::Leaf(leaf) => {
                if let Output::Prewritten(written) = mode
                    && let Some(at) = written.find(node)
                {
                    sink.sealed(at, &leaf.page);
                    return Ok(at);
                }
                leaf.seal(sink, depth, node.height, frozen.then_some(&mut chains))?
            }
            NodeKind::Branch(edges) => {
                // Each eligible leaf contributes exactly one dirty block, so
                // a run needs at least two besides the branch itself.
                if node.height == 2
                    && node.dirty >= 3
                    && let Output::Pack(saved) = mode
                    && let Some(at) = packing::pack_runs(sink, edges, depth + 1, saved)?
                {
                    return Ok(at);
                }
                let mut addresses = Vec::with_capacity(edges.len());
                for edge in edges.iter() {
                    addresses.push(edge.target.seal(sink, depth + 1, mode)?.encode());
                }
                emit_branch(sink, edges, &addresses, node.height)?
            }
        };
        if frozen {
            let record = Box::new(Sealed {
                at,
                chains: chains.into(),
            });
            node.sealed
                .set(record)
                .map_err(|_| Error::Corrupt("node sealed twice"))?;
        }
        Ok(at)
    }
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

// Expand a compact resident page outside the recursive seal frames.
#[inline(never)]
fn put_view(sink: &mut impl Sink, page: &View, height: u8) -> Result<Block> {
    sink.put_page(&page.expand(), height)
}

impl Leaf {
    /// With `chains`, seal the suffix trees as frozen too and list the slot
    /// of every overflow block written for this leaf.
    fn seal(
        &self,
        sink: &mut impl Sink,
        depth: usize,
        height: u8,
        mut chains: Option<&mut Vec<u64>>,
    ) -> Result<Block> {
        if self.pending.is_empty() && self.suffixes.is_empty() {
            return put_view(sink, &self.page, height);
        }
        let mut below = if chains.is_some() {
            Output::Frozen
        } else {
            Output::Exact
        };
        let mut children = Vec::with_capacity(self.suffixes.len());
        for child in &self.suffixes {
            children.push(child.seal(sink, depth + 1, &mut below)?.encode());
        }
        let mut values = Vec::with_capacity(self.pending.len());
        for v in &self.pending {
            values.push(Blob::write(v, sink, chains.as_deref_mut())?.encode());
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
            let row = self.page.entry(i);
            let value = if row.key_head.len() + row.key_tail.len() == SEGMENT {
                children
                    .next()
                    .ok_or(Error::Corrupt("missing suffix"))?
                    .as_slice()
            } else if row.overflow && blob::resident(row.value, &self.pending)?.is_some() {
                values
                    .next()
                    .ok_or(Error::Corrupt("missing overflow"))?
                    .as_slice()
            } else {
                row.value
            };
            entries.push(SplitEntry { value, ..row });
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
    ahead: Ahead,
}

impl<F: FnMut(Block) -> Result<()>> Check<'_, F> {
    fn visit(&mut self, at: Block) -> Result<()> {
        (self.visit)(at)?;
        self.ahead.arrive(self.src, at.slot);
        Ok(())
    }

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
        self.visit(at)?;
        let page = self.src.fetch(at)?;
        if page.is_empty()
            || lower.is_some_and(|k| !page.compare(0, k).is_eq())
            || upper.is_some_and(|k| !page.compare(page.len() - 1, k).is_lt())
        {
            return Err(Error::Corrupt("invalid subtree bounds"));
        }
        if at.height <= 3 && page.kind() == Kind::Branch {
            self.ahead.siblings(self.src, &page);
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
                Blob::decode(value)?.visit(self.src, |block| self.visit(block))?;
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
