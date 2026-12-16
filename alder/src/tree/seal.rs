//! Seal only dirty pages, bottom up. An existing pointer is reused verbatim.
//! Restart checks the entire graph before permitting any allocation.
use super::blob::{self, Blob, DESCRIPTOR};
use super::{Child, INLINE_LIMIT, Leaf, Link, MAX_DEPTH, NodeKind, SEGMENT, Tree};
use crate::format::{Block, INTERNAL_KEY};
use crate::page::{Entry, Kind, Page, SplitEntry};
use crate::pager::{Pager, Sink};
use crate::{Error, Result};

impl Tree {
    pub(crate) fn seal(&self, sink: &mut impl Sink) -> Result<Option<Block>> {
        self.root
            .as_ref()
            .map(|root| root.seal(sink, 0))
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
    fn seal(&self, sink: &mut impl Sink, depth: usize) -> Result<Block> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit("tree depth"));
        }
        let Link::Dirty(node) = self else {
            let Link::Disk(block) = self else {
                unreachable!()
            };
            return Ok(*block);
        };
        let mut at = match &node.kind {
            NodeKind::Leaf(leaf) => leaf.seal(sink, depth),
            NodeKind::Branch(edges) => {
                let mut addresses = Vec::with_capacity(edges.len());
                for edge in edges {
                    addresses.push(edge.target.seal(sink, depth + 1)?.encode());
                }
                emit_branch(sink, edges, &addresses)
            }
        }?;
        at.height = node.height;
        Ok(at)
    }
}

#[inline(never)]
fn emit_branch(
    sink: &mut impl Sink,
    edges: &[Child],
    pointers: &[[u8; Block::WIDTH]],
) -> Result<Block> {
    let items: Vec<_> = edges
        .iter()
        .zip(pointers)
        .map(|(edge, v)| Entry {
            key: &edge.minimum,
            value: v,
            overflow: false,
        })
        .collect();
    put_page(sink, Kind::Branch, &items)
}

#[inline(never)]
fn put_page(sink: &mut impl Sink, kind: Kind, items: &[Entry<'_>]) -> Result<Block> {
    let page = Page::pack(kind, items).ok_or(Error::Corrupt("checkpoint page layout changed"))?;
    sink.put(page.bytes())
}

impl Leaf {
    fn seal(&self, sink: &mut impl Sink, depth: usize) -> Result<Block> {
        if self.pending.is_empty() && self.suffixes.is_empty() {
            return sink.put(self.page.bytes());
        }
        let mut children = Vec::with_capacity(self.suffixes.len());
        for child in &self.suffixes {
            children.push(child.seal(sink, depth + 1)?.encode());
        }
        let mut values = Vec::with_capacity(self.pending.len());
        for v in &self.pending {
            values.push(Blob::write(v, sink)?.encode());
        }
        self.emit(sink, &children, &values)
    }

    fn emit(
        &self,
        sink: &mut impl Sink,
        children: &[[u8; Block::WIDTH]],
        values: &[[u8; DESCRIPTOR]],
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
        let page = Page::pack_split(Kind::Leaf, &entries)
            .ok_or(Error::Corrupt("checkpoint page layout changed"))?;
        sink.put(page.bytes())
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
            page.key_into(i, &mut key);
            if key.len() > SEGMENT || offset + key.len() > INTERNAL_KEY {
                return Err(Error::Corrupt("key exceeds format limit"));
            }
            let value = page.value(i);
            if page.kind() == Kind::Branch {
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
            } else if key.len() == SEGMENT {
                if page.overflow(i) {
                    return Err(Error::Corrupt("invalid suffix flags"));
                }
                let child = Block::decode(value)?;
                height = height.max(usize::from(child.height) + 1);
                self.node(child, depth + 1, offset + SEGMENT, None, None)?;
            } else if page.overflow(i) {
                Blob::decode(value)?.visit(self.src, &mut self.visit)?;
            } else if key.len() + value.len() > INLINE_LIMIT {
                return Err(Error::Corrupt("oversized inline value"));
            }
        }
        if height != usize::from(at.height) {
            return Err(Error::Corrupt("bad subtree height"));
        }
        Ok(child_depth.unwrap_or(0) + 1)
    }
}
