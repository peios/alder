//! Ordered immutable pages. Current writes share untouched children, including
//! disk references. A checkpoint only has to write the resident dirty paths.
//!
//! Each internal entry stores its child's *minimum* key, even the first entry.
//! The first child also accepts insertions below the current minimum. Changing
//! a minimum rebuilds the affected ancestors, so splits and deletes never leave
//! stale lower bounds behind. Branches use shared keys in memory.
mod blob;
mod branch;
#[cfg(test)]
mod costs;
mod edit;
#[cfg(test)]
mod leaf_tests;
mod prewrite;
mod recycling;
mod relocate;
mod seal;
mod settle;
#[cfg(test)]
mod tests;

pub(crate) use edit::Plan;
pub(crate) use prewrite::Prewrite;
pub(crate) use recycling::Buffers;
pub(crate) use settle::Frozen;

use crate::format::{Block, Bytes};
use crate::page::{Holder, Kind, Page, SIZE, View};
use crate::pager::{Cached, Input, Pager, Prefetch};
use crate::range::Interval;
use crate::{Error, Result};
use blob::Blob;
use branch::Branch;
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

// Count routing nodes inside suffix trees as well. Long shared-key
// families may need several levels per segment. Keep a ceiling even on
// checksummed input to bound recursive stack use in the decoder.
const MAX_DEPTH: usize = 128;
// Exactly SEGMENT bytes in a leaf denotes a suffix subtree. A key ending
// here is its empty suffix, before all extensions of the same prefix.
const SEGMENT: usize = 768;
// Two maximum-size rows, a ten-byte page header and two four-byte
// slots fit even with disjoint keys. Part of the replay layout version.
const INLINE_LIMIT: usize = 2039;

/// Every node an edit builds carries the epoch of its tree. A cut starts the
/// next epoch without touching a node. A resident node of an earlier epoch
/// is then frozen: it belongs to the checkpoint that the cut began.
#[derive(Clone, Default)]
pub(crate) struct Tree {
    root: Option<Link>,
    epoch: u32,
}

#[derive(Clone)]
enum Link {
    Disk(Block),
    Dirty(Arc<Node>),
}

struct Node {
    kind: NodeKind,
    height: u8,
    epoch: u32,
    dirty: u64,
    /// The part of `dirty` that was born in this node's own epoch. The two
    /// differ only while frozen nodes remain below.
    fresh: u64,
    memory: usize,
    /// Where the seal of a frozen tree wrote this node. Written once.
    sealed: OnceLock<Box<Sealed>>,
}

/// The slot of a sealed node, and every slot of the overflow chains written
/// for a leaf's resident values. Its page names only the head of each chain.
struct Sealed {
    at: Block,
    chains: Box<[u64]>,
}

impl Node {
    fn new(kind: NodeKind, height: u8, epoch: u32, counts: Counts) -> Self {
        Self {
            kind,
            height,
            epoch,
            dirty: counts.dirty,
            fresh: counts.fresh,
            memory: counts.memory,
            sealed: OnceLock::new(),
        }
    }
}

#[derive(Clone, Copy)]
struct Counts {
    dirty: u64,
    fresh: u64,
    memory: usize,
}

enum NodeKind {
    Leaf(Box<Leaf>),
    Branch(Branch),
}

/// One allocation holds the fields and the page rounded to its allocation
/// unit. A full page has exactly the layout of an inline 4 KiB array.
struct Leaf<B: ?Sized = [u8]> {
    pending: Box<[Bytes]>,
    suffixes: Box<[Link]>,
    page: Page<B>,
}

const _: () = assert!(size_of::<Leaf<[u8; SIZE]>>() == size_of::<Leaf<[u8; 0]>>() + SIZE);

struct Parts {
    pending: Box<[Bytes]>,
    suffixes: Box<[Link]>,
}

impl Holder for Parts {
    type Output = Leaf;
    fn hold<const N: usize>(self, page: Page<[u8; N]>) -> Box<Leaf> {
        Box::new(Leaf {
            pending: self.pending,
            suffixes: self.suffixes,
            page,
        })
    }
}

impl Leaf {
    fn new(page: &View, pending: Box<[Bytes]>, suffixes: Box<[Link]>) -> Box<Self> {
        page.compact_into(Parts { pending, suffixes })
    }

    // Charge every leaf as a full page. Omitting zero padding should not
    // change checkpoint timing or admit redo that a build with full-sized
    // leaves could not replay under the same budget.
    const CHARGE: usize = size_of::<Leaf<[u8; SIZE]>>() + size_of::<Node>() + 16;

    /// One block for the page and one for each block of a resident value.
    /// Suffix trees are nodes of their own.
    fn blocks(&self) -> u64 {
        1 + self
            .pending
            .iter()
            .map(|v| blob::blocks(v.len()))
            .sum::<u64>()
    }
}

#[derive(Clone)]
struct Child {
    minimum: Bytes,
    target: Link,
}

enum Frame<'a> {
    Resident(&'a Node),
    Fetched(Arc<Cached>),
}

#[derive(Clone, Copy)]
struct LeafView<'a> {
    page: &'a crate::page::View,
    pending: &'a [Bytes],
    suffixes: &'a [Link],
}

impl Link {
    fn height(&self) -> u8 {
        match self {
            Self::Disk(b) => b.height,
            Self::Dirty(n) => n.height,
        }
    }

    fn frame(&self, src: &Pager) -> Result<Frame<'_>> {
        self.prepared_frame(&src.into())
    }

    fn prepared_frame(&self, src: &Input<'_>) -> Result<Frame<'_>> {
        match self {
            Self::Dirty(n) => Ok(Frame::Resident(n)),
            Self::Disk(block) => Ok(Frame::Fetched(src.fetch(*block)?)),
        }
    }

    fn cost(&self) -> (u64, usize) {
        match self {
            Self::Disk(_) => (0, 0),
            Self::Dirty(n) => (n.dirty, n.memory),
        }
    }

    /// Dirty blocks below this link that were born in `epoch`. A node of
    /// another epoch holds none, because nothing newer can lie below it.
    fn fresh(&self, epoch: u32) -> u64 {
        match self {
            Self::Dirty(n) if n.epoch == epoch => n.fresh,
            _ => 0,
        }
    }

    /// A resident node that an earlier epoch built.
    fn frozen(&self, epoch: u32) -> Option<&Arc<Node>> {
        match self {
            Self::Dirty(n) if n.epoch != epoch => Some(n),
            _ => None,
        }
    }
}

impl<'a> Frame<'a> {
    fn leaf(&self) -> Option<LeafView<'_>> {
        match self {
            Self::Fetched(p) if p.kind() == Kind::Leaf => Some(LeafView {
                page: p,
                pending: &[],
                suffixes: &[],
            }),
            Self::Resident(Node {
                kind: NodeKind::Leaf(l),
                ..
            }) => Some(LeafView {
                page: &l.page,
                pending: &l.pending,
                suffixes: &l.suffixes,
            }),
            _ => None,
        }
    }

    fn branch(&self) -> &'a Branch {
        match self {
            Self::Resident(Node {
                kind: NodeKind::Branch(c),
                ..
            }) => c,
            _ => unreachable!("not a resident branch"),
        }
    }

    fn count(&self) -> usize {
        match self {
            Self::Fetched(p) => p.len(),
            _ => self.branch().len(),
        }
    }

    fn route(&self, key: &[u8]) -> usize {
        match self {
            Self::Fetched(p) => match p.search(key) {
                Ok(i) => i,
                Err(i) => i.saturating_sub(1),
            },
            _ => self.branch().route(key),
        }
    }

    fn child(&self, i: usize) -> Result<Link> {
        match self {
            Self::Fetched(page) => {
                if i >= page.len() || page.overflow(i) {
                    return Err(Error::Corrupt("invalid branch entry"));
                }
                Ok(Link::Disk(Block::decode(page.value(i))?))
            }
            _ => Ok(self.branch()[i].target.clone()),
        }
    }

    #[cfg(test)]
    fn edges(&self) -> Result<Vec<Child>> {
        match self {
            Self::Fetched(p) => (0..p.len())
                .map(|i| {
                    Ok(Child {
                        minimum: p.key(i).into(),
                        target: self.child(i)?,
                    })
                })
                .collect(),
            _ => Ok(self.branch().iter().cloned().collect()),
        }
    }
}

impl LeafView<'_> {
    fn subtree(&self, i: usize) -> Result<Link> {
        let bytes = self.page.value(i);
        if self.page.overflow(i) || bytes.len() != Block::WIDTH {
            return Err(Error::Corrupt("bad suffix reference"));
        }
        if bytes[..8] != [0; 8] {
            return Ok(Link::Disk(Block::decode(bytes)?));
        }
        let n = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        usize::try_from(n)
            .ok()
            .and_then(|n| self.suffixes.get(n))
            .cloned()
            .ok_or(Error::Corrupt("unresolved suffix reference"))
    }

    fn load(&self, index: usize, src: &Pager, out: &mut Vec<u8>) -> Result<()> {
        let val = self.page.value(index);
        if !self.page.overflow(index) {
            out.extend_from_slice(val);
        } else if let Some(data) = blob::resident(val, self.pending)? {
            out.extend_from_slice(data);
        } else {
            Blob::decode(val)?.read(src, out)?;
        }
        Ok(())
    }

    fn span(&self, range: &Interval) -> std::ops::Range<usize> {
        let (low, high) = range.bounds();
        let search = |k: &[u8], skip: bool| match self.page.search(k) {
            Ok(i) => i + usize::from(skip),
            Err(i) => i,
        };
        let start = match low.map(|k| &k[..k.len().min(SEGMENT)]) {
            Bound::Unbounded => 0,
            Bound::Included(k) => search(k, false),
            Bound::Excluded(k) => search(k, k.len() < SEGMENT),
        };
        let end = match high.map(|k| &k[..k.len().min(SEGMENT)]) {
            Bound::Unbounded => self.page.len(),
            Bound::Included(k) => search(k, true),
            Bound::Excluded(k) => search(k, k.len() == SEGMENT),
        };
        start..end
    }
}

pub(crate) type Row = (Vec<u8>, Vec<u8>);

/// One bounded, restartable chunk. No borrowed storage survives a call.
#[derive(Clone, Copy)]
pub(crate) struct Chunk {
    pub(crate) reverse: bool,
    pub(crate) keys_only: bool,
    pub(crate) rows: usize,
    pub(crate) bytes: usize,
}

impl Tree {
    pub(crate) fn clean_root(&self) -> Option<Block> {
        if let Some(Link::Disk(b)) = &self.root {
            Some(*b)
        } else {
            None
        }
    }

    /// No resident node survives, so the epoch can start again.
    pub(crate) fn from_disk(root: Option<Block>) -> Self {
        Self {
            root: root.map(Link::Disk),
            epoch: 0,
        }
    }

    pub(crate) fn dirty_count(&self) -> u64 {
        self.root.as_ref().map_or(0, |x| x.cost().0)
    }

    /// Dirty blocks born since the last cut. Equal to [Self::dirty_count]
    /// unless a cut is waiting for [Self::settle].
    pub(crate) fn fresh_count(&self) -> u64 {
        self.root.as_ref().map_or(0, |x| x.fresh(self.epoch))
    }

    /// Start the next epoch. This tree stays as the frozen one, for
    /// [Self::seal_frozen]. The returned tree shares every node with it and
    /// takes the edits that follow. At most one cut may be unsettled.
    pub(crate) fn cut(&self) -> Result<Self> {
        if self.dirty_count() != self.fresh_count() {
            return Err(Error::Invalid("a cut is already waiting to be settled"));
        }
        Ok(Self {
            root: self.root.clone(),
            epoch: self.epoch.wrapping_add(1),
        })
    }

    pub(crate) fn height(&self) -> u64 {
        self.root
            .as_ref()
            .map_or(0, |link| u64::from(link.height()))
    }

    pub(crate) fn memory(&self) -> usize {
        self.root.as_ref().map_or(0, |x| x.cost().1)
    }

    pub(crate) fn get_into(&self, src: &Pager, key: &[u8], out: &mut Vec<u8>) -> Result<bool> {
        out.clear();
        self.lookup(src, key, Some(out))
    }

    pub(crate) fn lookup(
        &self,
        src: &Pager,
        key: &[u8],
        out: Option<&mut Vec<u8>>,
    ) -> Result<bool> {
        self.lookup_from(&src.into(), key, out)
    }

    fn lookup_from(&self, src: &Input<'_>, key: &[u8], out: Option<&mut Vec<u8>>) -> Result<bool> {
        let mut found = false;
        self.follow(
            key,
            |b| src.fetch(b).map(Some),
            |leaf, i| {
                found = true;
                if let Some(out) = out {
                    leaf.load(i, src.pager, out)?;
                }
                Ok(())
            },
        )?;
        Ok(found)
    }

    /// Omit any value read. Stop as soon as the frame allowance is full.
    pub(crate) fn prefetch(&self, src: &Pager, key: &[u8], saved: &mut Prefetch) -> Result<bool> {
        self.follow(key, |b| saved.fetch(src, b), |_, _| Ok(()))
    }

    /// A miss completes the walk. Only a fetch declined by the caller
    /// returns false. Keep routing through suffixes identical for both paths.
    fn follow(
        &self,
        mut key: &[u8],
        mut fetch: impl FnMut(Block) -> Result<Option<Arc<Cached>>>,
        found: impl FnOnce(LeafView<'_>, usize) -> Result<()>,
    ) -> Result<bool> {
        let Some(mut link) = self.root.as_ref() else {
            return Ok(true);
        };
        // Borrow resident links down to the leaf. Only disk and
        // segmented-key transitions need an owned temporary.
        let mut owned;
        for _ in 0..MAX_DEPTH {
            let frame = match link {
                Link::Dirty(n) => Frame::Resident(n),
                Link::Disk(at) => match fetch(*at)? {
                    Some(page) => Frame::Fetched(page),
                    None => return Ok(false),
                },
            };
            if let Some(leaf) = frame.leaf() {
                let Ok(i) = leaf.page.search(&key[..key.len().min(SEGMENT)]) else {
                    return Ok(true);
                };
                if key.len() >= SEGMENT {
                    owned = leaf.subtree(i)?;
                    link = &owned;
                    key = &key[SEGMENT..];
                    continue;
                }
                found(leaf, i)?;
                return Ok(true);
            }
            let index = frame.route(key);
            link = match &frame {
                Frame::Resident(_) => &frame.branch()[index].target,
                Frame::Fetched(_) => {
                    owned = frame.child(index)?;
                    &owned
                }
            };
        }
        Err(Error::Corrupt("tree exceeds maximum depth"))
    }

    #[cfg(test)]
    pub(crate) fn get(&self, src: &Pager, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_from(&src.into(), key)
    }

    pub(crate) fn get_from(&self, src: &Input<'_>, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut out = Vec::new();
        Ok(self.lookup_from(src, key, Some(&mut out))?.then_some(out))
    }

    pub(crate) fn scan(&self, src: &Pager, range: &Interval, chunk: Chunk) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        if let Some(root) = &self.root
            && !range.empty()
            && chunk.rows > 0
        {
            let mut scan = Walk {
                src,
                chunk,
                output: &mut rows,
                prefix: Vec::new(),
            };
            scan.visit(root, range, 0)?;
        }
        Ok(rows)
    }
}

struct Walk<'a> {
    prefix: Vec<u8>,
    src: &'a Pager,
    chunk: Chunk,
    output: &'a mut Vec<Row>,
}

impl Walk<'_> {
    fn visit(&mut self, link: &Link, range: &Interval, depth: usize) -> Result<bool> {
        if depth >= MAX_DEPTH {
            return Err(Error::Corrupt("tree exceeds maximum depth"));
        }
        let frame = link.frame(self.src)?;
        if let Some(leaf) = frame.leaf() {
            let span = leaf.span(range);
            // A short request often spans several leaves. Reserve its
            // result once. For an open-ended walk start with one span.
            if self.output.is_empty() && !span.is_empty() {
                let rows = if self.chunk.rows <= 64 {
                    self.chunk.rows
                } else {
                    span.len().min(32)
                };
                self.output.reserve(rows);
            }
            for j in 0..span.len() {
                let i = if self.chunk.reverse {
                    span.end - 1 - j
                } else {
                    span.start + j
                };
                let row = leaf.page.entry(i);
                if row.key_head.len() + row.key_tail.len() == SEGMENT {
                    let key = leaf.page.key(i);
                    let inner = suffix_range(range, &key);
                    self.prefix.extend_from_slice(&key);
                    let stop = self.visit(&leaf.subtree(i)?, &inner, depth + 1)?;
                    self.prefix.truncate(self.prefix.len() - SEGMENT);
                    if stop {
                        return Ok(true);
                    }
                    continue;
                }
                let mut key =
                    Vec::with_capacity(self.prefix.len() + row.key_head.len() + row.key_tail.len());
                key.extend_from_slice(&self.prefix);
                key.extend_from_slice(row.key_head);
                key.extend_from_slice(row.key_tail);
                let value = if self.chunk.keys_only {
                    Vec::new()
                } else if !row.overflow {
                    row.value.to_vec()
                } else {
                    let mut value = Vec::new();
                    leaf.load(i, self.src, &mut value)?;
                    value
                };
                self.chunk.bytes = self.chunk.bytes.saturating_sub(key.len() + value.len());
                self.output.push((key, value));
                if self.output.len() >= self.chunk.rows || self.chunk.bytes == 0 {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let (low, high) = range.bounds();
        let start = match low {
            Bound::Included(k) | Bound::Excluded(k) => frame.route(k),
            Bound::Unbounded => 0,
        };
        let end = match high {
            Bound::Included(k) | Bound::Excluded(k) => frame.route(k) + 1,
            Bound::Unbounded => frame.count(),
        };
        for j in 0..end.saturating_sub(start) {
            let i = if self.chunk.reverse {
                end - 1 - j
            } else {
                start + j
            };
            if self.visit(&frame.child(i)?, range, depth + 1)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn suffix_range(range: &Interval, prefix: &[u8]) -> Interval {
    let trim = |bound: &Bound<Bytes>| match bound {
        Bound::Included(k) if k.starts_with(prefix) => Bound::Included(Bytes::from(&k[SEGMENT..])),
        Bound::Excluded(k) if k.starts_with(prefix) => Bound::Excluded(Bytes::from(&k[SEGMENT..])),
        _ => Bound::Unbounded,
    };
    Interval {
        low: trim(&range.low),
        high: trim(&range.high),
    }
}
