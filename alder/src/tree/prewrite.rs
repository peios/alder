//! Spread some of the next checkpoint's data writes over commits.
//! These blocks are never authoritative until the usual anchor switch.
//! Keep only weak identities. Losing a dirty page frees its contents,
//! but its address cannot be recycled while the identity is recorded.
use super::{Link, Node, NodeKind, Tree};
use crate::Result;
use crate::format::Block;
use crate::page::View;
use std::sync::{Arc, Weak};

pub(crate) struct Prewrite {
    leaves: Vec<(Weak<Node>, Option<Block>)>,
    next: usize,
    offered: usize,
    step: usize,
    written: usize,
    reused: usize,
    pub(crate) cursor: u64,
}

/// Only self-contained leaves above suffix trees. Both passes visit
/// exclusively resident paths, and never need to read the device.
fn visit(link: &Link, f: &mut impl FnMut(&Arc<Node>) -> Result<()>) -> Result<()> {
    if let Link::Dirty(node) = link {
        match &node.kind {
            NodeKind::Branch(edges) => {
                for child in edges.iter() {
                    visit(&child.target, f)?;
                }
            }
            NodeKind::Leaf(leaf) if leaf.pending.is_empty() && leaf.suffixes.is_empty() => f(node)?,
            _ => {}
        }
    }
    Ok(())
}

impl Prewrite {
    pub(crate) fn new(tree: &Tree, groups: u64) -> Result<Self> {
        let mut leaves = Vec::with_capacity(tree.dirty_count() as usize);
        if let Some(root) = &tree.root {
            visit(root, &mut |node| {
                leaves.push((Arc::downgrade(node), None));
                Ok(())
            })?;
        }
        // Start near three quarters full. Aim to finish with headroom
        // for a larger last group, but bound the work in any one turn.
        let step = (leaves.len() as u64 * 4).div_ceil(groups).clamp(1, 64) as usize;
        Ok(Self {
            leaves,
            next: 0,
            offered: 0,
            step,
            written: 0,
            reused: 0,
            cursor: 0,
        })
    }

    pub(crate) fn bytes(&self) -> usize {
        // A Weak may retain the control block and Node. The actual page
        // is boxed, and is freed on the last strong reference.
        size_of::<Self>()
            + self.leaves.capacity()
                * (size_of::<(Weak<Node>, Option<Block>)>()
                    + size_of::<Node>()
                    + 2 * size_of::<usize>())
    }

    pub(crate) fn advance(
        &mut self,
        mut write: impl FnMut(&View) -> Result<Option<Block>>,
    ) -> Result<()> {
        for (weak, at) in self.leaves.iter_mut().skip(self.next).take(self.step) {
            if let Some(node) = weak.upgrade() {
                let NodeKind::Leaf(leaf) = &node.kind else {
                    unreachable!()
                };
                let Some(block) = write(&leaf.page)? else {
                    break;
                };
                *at = Some(block);
                self.written += 1;
            }
            self.next += 1;
        }
        Ok(())
    }

    /// Send each batch at most once. Ignore short tails and sparse runs
    /// so that a foreground commit never asks for a file-wide walk.
    pub(crate) fn writeback(&mut self) -> Option<std::ops::Range<u64>> {
        const BATCH: usize = 128;
        const MIN_WRITES: usize = 32;
        const MAX_SPAN: u64 = (16 << 20) / crate::format::BLOCK_SIZE as u64;
        if self.next - self.offered < BATCH && self.next < self.leaves.len() {
            return None;
        }
        let pending = &self.leaves[self.offered..self.next];
        self.offered = self.next;
        let mut slots = pending.iter().filter_map(|(_, at)| at.map(|b| b.slot));
        let first = slots.next()?;
        let last = slots.next_back()?;
        // Slots increase monotonically. Count the two endpoints as well
        // as the written leaves in between. Skipped leaves have no slot.
        (last - first < MAX_SPAN && slots.count() + 2 >= MIN_WRITES).then_some(first..last + 1)
    }

    /// The final tree can differ from the sampled tree. Claim a slot
    /// only if this root still uses that exact immutable allocation.
    pub(crate) fn claim_live(
        &mut self,
        tree: &Tree,
        mut claim: impl FnMut(Block) -> Result<()>,
    ) -> Result<usize> {
        self.leaves.truncate(self.next);
        self.leaves
            .retain(|(node, at)| at.is_some() && node.strong_count() != 0);
        self.leaves.sort_unstable_by_key(|(node, _)| node.as_ptr());
        let mut reused = 0;
        if let Some(root) = &tree.root {
            visit(root, &mut |node| match self.find(node) {
                Some(block) => {
                    reused += 1;
                    claim(block)
                }
                None => Ok(()),
            })?;
        }
        self.reused = reused;
        Ok(reused)
    }

    // If over one eighth went stale, this workload is turning over too
    // quickly for early writes to pay for themselves.
    pub(crate) fn wasteful(&self) -> bool {
        self.written == 0 || self.reused * 8 < self.written * 7
    }

    pub(super) fn find(&self, node: &Arc<Node>) -> Option<Block> {
        let index = self
            .leaves
            .binary_search_by_key(&Arc::as_ptr(node), |(n, _)| n.as_ptr())
            .ok()?;
        self.leaves[index].1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hints_skip_gaps_and_small_tails_and_do_not_repeat() -> Result<()> {
        let mut batch = Prewrite::new(&Tree::default(), 32)?;
        let append = |first: u64, count: usize, stride: u64| {
            (0..count).map(move |i| {
                let at = Block {
                    slot: first + stride * i as u64,
                    height: 1,
                    digest: [1; 16],
                };
                (Weak::new(), Some(at))
            })
        };
        batch.leaves.extend(append(2, 128, 1));
        batch.leaves.extend(append(200, 128, 64));
        batch.leaves.extend(append(9000, 128, 2));
        batch.leaves.extend(append(10000, 32, 1));
        // Discard the first and last candidates of the first batch.
        batch.leaves[0].1 = None;
        batch.leaves[127].1 = None;
        batch.next = 127;
        assert_eq!(batch.writeback(), None);
        batch.next = 128;
        assert_eq!(batch.writeback(), Some(3..129));
        assert_eq!(batch.writeback(), None);
        batch.next = 256;
        assert_eq!(batch.writeback(), None);
        batch.next = 384;
        assert_eq!(batch.writeback(), Some(9000..9255));
        batch.next = batch.leaves.len();
        assert_eq!(batch.writeback(), Some(10000..10032));
        assert_eq!(batch.writeback(), None);
        batch.leaves.extend(append(11000, 31, 1));
        batch.next = batch.leaves.len();
        assert_eq!(batch.writeback(), None);
        Ok(())
    }
}
