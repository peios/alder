//! Reuse allocations across queued publishers, even on different threads.
//! The buffer follows the active turn. It dies when the queue empties.
use super::{Counts, Leaf, Link, Node, NodeKind};
use crate::page::View;
use std::sync::{Arc, OnceLock};

#[derive(Default)]
pub(crate) struct Buffers(Vec<Arc<Node>>);

impl Buffers {
    pub(super) fn split(&mut self, denom: usize) -> Self {
        Self(self.0.split_off(self.0.len() - self.0.len() / denom))
    }

    /// Also cap the handoff if the host shrank the budget between turns.
    pub(crate) fn limit(&mut self, budget: usize) -> usize {
        // A spare can still hold a full page. Bound the pool as if each did.
        let limit = ((budget / 8).min(8 << 20)) / (Leaf::CHARGE + 16);
        self.0.truncate(limit);
        limit
    }

    #[cfg(test)]
    pub(super) fn spares(&self) -> &[Arc<Node>] {
        &self.0
    }

    pub(crate) fn collect(&mut self, old: super::Tree, budget: usize) {
        let limit = self.limit(budget);
        if let Some(link) = &old.root {
            self.visit(link, limit);
        }
    }

    fn visit(&mut self, link: &Link, limit: usize) {
        let Link::Dirty(n) = link else { return };
        // Counts only guide selection. get_mut is mandatory before reuse.
        if self.0.len() >= limit || Arc::strong_count(n) != 1 {
            return;
        }
        match &n.kind {
            NodeKind::Leaf(leaf) if leaf.pending.is_empty() && leaf.suffixes.is_empty() => {
                self.0.push(n.clone());
            }
            NodeKind::Branch(branch) => {
                for e in branch.unshared() {
                    if self.0.len() == limit {
                        break;
                    }
                    self.visit(&e.target, limit);
                }
            }
            _ => {}
        }
    }

    /// Reuse a spare node and, when the sizes match, its page allocation.
    /// A spare can come from a tree that a checkpoint froze and sealed. It
    /// must not carry that epoch or that address into its new life.
    pub(super) fn inline(&mut self, page: &View, epoch: u32) -> Link {
        while let Some(mut node) = self.0.pop() {
            if let Some(n) = Arc::get_mut(&mut node) {
                let NodeKind::Leaf(leaf) = &mut n.kind else {
                    unreachable!()
                };
                if !leaf.page.overwrite(page) {
                    *leaf = Leaf::new(page, Box::default(), Box::default());
                }
                debug_assert_eq!(n.memory, Leaf::CHARGE);
                debug_assert_eq!((n.dirty, n.fresh), (1, 1));
                n.epoch = epoch;
                n.sealed = OnceLock::new();
                return Link::Dirty(node);
            }
        }
        let counts = Counts {
            dirty: 1,
            fresh: 1,
            memory: Leaf::CHARGE,
        };
        let leaf = Leaf::new(page, Box::default(), Box::default());
        Link::Dirty(Arc::new(Node::new(NodeKind::Leaf(leaf), 1, epoch, counts)))
    }
}
