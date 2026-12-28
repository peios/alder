//! Blocks and nodes that have left the tree but cannot be reused yet.
//!
//! An edit retires the slots of blocks that the anchor behind it still
//! names. They become free once both anchors name another tree. While a
//! checkpoint is in flight there are two sets of them: those retired before
//! its cut, which its job frees, and those retired since.
//!
//! An edit beside a checkpoint in flight can also replace a node of the
//! frozen tree. That node has no slot until the checkpoint has written it,
//! and the frozen tree keeps it in memory until the finish.
//!
//! After a maintenance publication the blocks of the former tree wait for
//! something else: the last view that still reads it.
use super::arena::Held;
use crate::tree::{Frozen, Plan};
use crate::{Error, Pressure, Result};

#[derive(Default)]
pub(super) struct Ledger {
    /// Slots retired since the anchor, or since the cut of the checkpoint
    /// in flight.
    retired: Vec<u64>,
    /// How many were retired before that cut. Counted from the anchor
    /// behind it they are still retirements. The job has the list.
    before: usize,
    /// Frozen nodes that edits replaced since the cut.
    replaced: Vec<Frozen>,
    /// Blocks the checkpoint writes for those nodes.
    blocks: u64,
    /// Bytes those nodes still occupy.
    bytes: usize,
    /// Blocks of the former tree while views may read it.
    held: Option<Held>,
    /// How many of them the anchor doesn't count, or won't once the
    /// checkpoint in flight is done.
    aside: u64,
    /// How many of them are in `retired`. The next checkpoint adds them.
    leaving: u64,
}

/// What the ledger comes to, with or without the edits of a plan.
#[derive(Clone, Copy)]
pub(super) struct Dues {
    /// Blocks that the anchor counts as live and the tree no longer has.
    pub(super) gone: u64,
    /// Bytes of every list that waits for a checkpoint.
    pub(super) listed: usize,
    /// Bytes of the nodes that a checkpoint in flight keeps.
    pub(super) kept: usize,
    /// Blocks that checkpoint writes for them.
    pub(super) replaced: u64,
    /// Blocks of the former tree that this one no longer has.
    pub(super) aside: u64,
}

impl Ledger {
    pub(super) fn dues(&self) -> Dues {
        let gone = self.before + self.retired.len();
        Dues {
            gone: gone as u64,
            listed: (gone + self.replaced.len()) * size_of::<u64>(),
            kept: self.bytes,
            replaced: self.blocks,
            aside: self.aside + self.leaving,
        }
    }

    pub(super) fn dues_after(&self, plan: &Plan) -> Dues {
        let now = self.dues();
        let listed = plan.retired.len() + plan.replaced.len();
        Dues {
            gone: now.gone + plan.retired.len() as u64,
            listed: now.listed + listed * size_of::<u64>(),
            kept: now.kept + plan.replaced.iter().map(Frozen::bytes).sum::<usize>(),
            replaced: now.replaced + plan.replaced.iter().map(Frozen::blocks).sum::<u64>(),
            aside: now.aside + self.count_held(&plan.retired),
        }
    }

    /// Memory of the lists themselves.
    pub(super) fn overhead(&self) -> usize {
        8 * (self.retired.capacity() + self.replaced.capacity())
            + self.held.as_ref().map_or(0, Held::bytes)
    }

    /// The slots that a blocking checkpoint frees.
    pub(super) fn retired(&self) -> &[u64] {
        &self.retired
    }

    /// Make [Self::add] infallible for this plan.
    pub(super) fn reserve(&mut self, plan: &Plan) -> Result<()> {
        room(&mut self.retired, plan.retired.len())?;
        room(&mut self.replaced, plan.replaced.len())
    }

    pub(super) fn add(&mut self, retired: Vec<u64>, replaced: Vec<Frozen>) {
        self.leaving += self.count_held(&retired);
        self.blocks += replaced.iter().map(Frozen::blocks).sum::<u64>();
        self.bytes += replaced.iter().map(Frozen::bytes).sum::<usize>();
        self.replaced.extend(replaced);
        if self.retired.is_empty() && self.retired.capacity() < retired.len() {
            self.retired = retired;
        } else {
            self.retired.extend(retired);
        }
    }

    /// Give a new checkpoint in flight the slots it frees.
    pub(super) fn cut(&mut self) -> Vec<u64> {
        debug_assert!(self.before == 0 && self.replaced.is_empty());
        self.aside += std::mem::take(&mut self.leaving);
        self.before = self.retired.len();
        std::mem::take(&mut self.retired)
    }

    /// The checkpoint in flight is done, and its anchor counts every slot
    /// from before the cut as free. The nodes that edits replaced give up
    /// the slots it wrote them to, as the same edits replayed from the new
    /// anchor would retire them. Returns those nodes, to be freed away from
    /// the writer position.
    pub(super) fn land(&mut self) -> Result<Vec<Frozen>> {
        let expected = self.retired.len() as u64 + self.blocks;
        room(&mut self.retired, self.blocks as usize)?;
        for node in &self.replaced {
            node.slots(&mut self.retired)?;
        }
        if self.retired.len() as u64 != expected {
            return Err(Error::Corrupt("replaced nodes sealed in another shape"));
        }
        (self.before, self.blocks, self.bytes) = (0, 0, 0);
        Ok(std::mem::take(&mut self.replaced))
    }

    /// A blocking checkpoint has replaced both anchors.
    pub(super) fn clear(&mut self) {
        debug_assert!(self.before == 0 && self.replaced.is_empty());
        self.aside += std::mem::take(&mut self.leaving);
        self.retired = Vec::new();
    }

    /// How many of these slots the current tree shared with the former one.
    /// They don't become free with the others.
    fn count_held(&self, retired: &[u64]) -> u64 {
        self.held.as_ref().map_or(0, |held| {
            retired.iter().filter(|&&s| held.contains(s)).count() as u64
        })
    }

    /// Hold the former tree. `aside` of its blocks are in no other.
    pub(super) fn hold(&mut self, held: Held, aside: u64) {
        debug_assert!(self.held.is_none() && self.retired.is_empty());
        self.held = Some(held);
        self.aside = aside;
    }

    pub(super) fn holds(&self) -> bool {
        self.held.is_some()
    }

    pub(super) fn let_go(&mut self) {
        self.held = None;
        (self.aside, self.leaving) = (0, 0);
    }

    /// Blocks that no checkpoint may write to and no anchor counts. See
    /// [Dues::aside] for those that the current tree doesn't count.
    pub(super) fn aside(&self) -> u64 {
        self.aside
    }
}

fn room<T>(list: &mut Vec<T>, additional: usize) -> Result<()> {
    list.try_reserve(additional)
        .map_err(|_| Error::Pressure(Pressure::Retirements { additional }))
}
