//! Finish a checkpoint that was cut while edits carried on. The frozen tree
//! has been sealed and every node in it knows its address. Give the live
//! tree the links that replay from that checkpoint would find on disk.
use super::{Counts, Leaf, Link, Node, NodeKind, Tree};
use crate::{Error, Result};
use std::sync::Arc;

/// A node of the frozen tree that a later edit replaced. Its slots are known
/// only once its checkpoint has sealed it.
pub(crate) struct Frozen(Arc<Node>);

impl Frozen {
    pub(super) fn new(node: &Arc<Node>) -> Self {
        Self(node.clone())
    }

    #[cfg(test)]
    pub(super) fn address(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }

    /// Blocks its checkpoint writes for this node alone: its page, and the
    /// overflow chains of a leaf's resident values.
    pub(crate) fn blocks(&self) -> u64 {
        match &self.0.kind {
            NodeKind::Leaf(leaf) => leaf.blocks(),
            NodeKind::Branch(_) => 1,
        }
    }

    /// Bytes charged for this node alone. The frozen tree holds a replaced
    /// node until its checkpoint finishes, so its memory is still in use
    /// though the live tree no longer counts it.
    pub(crate) fn bytes(&self) -> usize {
        let below = match &self.0.kind {
            NodeKind::Leaf(leaf) => leaf.suffixes.iter().map(|s| s.cost().1).sum(),
            NodeKind::Branch(edges) => edges.shared(),
        };
        self.0.memory - below
    }

    /// The slots that left the tree with this node. A new leaf that kept a
    /// resident value holds it in memory and writes its chain again, so the
    /// old chain goes with the old page.
    pub(crate) fn slots(&self, out: &mut Vec<u64>) -> Result<()> {
        let sealed = self
            .0
            .sealed
            .get()
            .ok_or(Error::Corrupt("frozen node was not sealed"))?;
        if 1 + sealed.chains.len() as u64 != self.blocks() {
            return Err(Error::Corrupt("frozen node sealed in another shape"));
        }
        out.push(sealed.at.slot);
        out.extend_from_slice(&sealed.chains);
        Ok(())
    }
}

impl Tree {
    /// Replace every link to a frozen node with the address it was sealed
    /// at, and rebuild the nodes of this epoch above such links. Costs are
    /// then those of the same edits replayed from the sealed root, except
    /// that a resident value carried over from a frozen leaf stays resident.
    /// The work follows the nodes built since the cut, not the frozen tree.
    pub(crate) fn settle(&self) -> Result<Self> {
        let root = match &self.root {
            Some(link) => Some(link.settle(self.epoch)?.unwrap_or_else(|| link.clone())),
            None => None,
        };
        let tree = Self {
            root,
            epoch: self.epoch,
        };
        if tree.dirty_count() != tree.fresh_count() {
            return Err(Error::Corrupt("frozen node left after settling"));
        }
        Ok(tree)
    }
}

impl Link {
    /// None when nothing below is frozen.
    fn settle(&self, epoch: u32) -> Result<Option<Link>> {
        let Link::Dirty(node) = self else {
            return Ok(None);
        };
        if node.epoch != epoch {
            let sealed = node
                .sealed
                .get()
                .ok_or(Error::Corrupt("frozen node was not sealed"))?;
            return Ok(Some(Link::Disk(sealed.at)));
        }
        if node.dirty == node.fresh {
            return Ok(None);
        }
        let next = match &node.kind {
            NodeKind::Branch(branch) => {
                let mut next = branch.clone();
                next.relink(epoch, |link| link.settle(epoch))?;
                next.finish(epoch).0
            }
            NodeKind::Leaf(leaf) => {
                let mut suffixes = leaf.suffixes.clone();
                let mut counts = Counts {
                    dirty: node.dirty,
                    fresh: node.fresh,
                    memory: node.memory,
                };
                for suffix in suffixes.iter_mut() {
                    if let Some(link) = suffix.settle(epoch)? {
                        let (old_dirty, old_memory) = suffix.cost();
                        let (dirty, memory) = link.cost();
                        counts.dirty = counts.dirty - old_dirty + dirty;
                        counts.memory = counts.memory - old_memory + memory;
                        *suffix = link;
                    }
                }
                let leaf = Leaf::new(&leaf.page, leaf.pending.clone(), suffixes);
                Node::new(NodeKind::Leaf(leaf), node.height, epoch, counts)
            }
        };
        Ok(Some(Link::Dirty(Arc::new(next))))
    }
}
