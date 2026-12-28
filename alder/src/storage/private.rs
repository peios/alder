//! Exclusive maintenance. All reads use one private root. Only the final
//! switch becomes public. The tree before it stays readable after it, until
//! [Storage::free_former]. No frame, reader or checkpoint can refer to a
//! private page before that switch, so its storage may be reused as soon
//! as the next private batch no longer needs it.
use super::arena::index::Index;
use super::meta::{Anchor, Switch, Tip};
use super::{Arena, Storage};
use crate::device::FileId;
use crate::format::{Block, Changes};
use crate::pager::Pager;
use crate::tree::Tree;
use crate::{Error, Result};
use std::io;
use std::sync::Arc;

/// An allocation map for the private tree and a count of the original pages
/// removed so far. Together with Storage::arena this covers exactly the union
/// of both live roots without retaining a list of operations or changed keys.
pub(crate) struct Private {
    lease: Arc<()>,
    origin: Anchor,
    arena: Arena,
    removed: u64,
    root: Option<Block>,
    extra_slots: u64,
}

impl Private {
    pub(crate) fn tree(&self) -> Tree {
        Tree::from_disk(self.root)
    }
    pub(crate) fn bytes(&self) -> usize {
        self.arena.bytes()
    }
    pub(crate) fn extra_pages(&self) -> u64 {
        self.arena.live + self.removed - self.origin.live
    }
    pub(super) fn let_go(&mut self) {
        self.arena.let_go();
    }
}

impl Storage {
    /// Hold the exclusive maintenance lease until this value is committed or
    /// dropped. No other writer or outstanding private read may overlap stage.
    pub(crate) fn begin_private(&mut self, extra_bytes: u64) -> Result<Private> {
        self.halt.check()?;
        // The switch starts a chain at a later sequence, so the log must be
        // at its start. An overlapped checkpoint leaves it further on.
        if self.pending()
            || !self.log.at_start()
            || self.flight.is_some()
            || self.private.strong_count() != 0
        {
            return Err(Error::Busy);
        }
        let lease = Arc::new(());
        self.private = Arc::downgrade(&lease);
        Ok(Private {
            lease,
            origin: self.anchor,
            arena: self.arena.clone(),
            removed: 0,
            root: self.anchor.root,
            extra_slots: extra_bytes / super::BLOCK,
        })
    }

    /// Replace a fresh private copy of the base with an empty tree, so the
    /// following stages build a compact replacement. Every original page
    /// counts as removed. Storage::arena alone keeps them all unavailable
    /// for allocation, including inside the split path of stage, until the
    /// switch. Finishing then frees every original slot for reuse.
    pub(crate) fn reset_private(&self, work: &mut Private) -> Result<()> {
        self.check_origin(work)?;
        if work.root != work.origin.root || work.removed != 0 {
            return Err(Error::Invalid("maintenance already staged changes"));
        }
        work.root = None;
        work.arena = Arena::default();
        work.removed = work.origin.live;
        Ok(())
    }

    fn check_origin(&self, work: &Private) -> Result<()> {
        self.halt.check()?;
        if work.origin != self.anchor
            || self.pending()
            || !self.private.ptr_eq(&Arc::downgrade(&work.lease))
        {
            return Err(Error::StaleHandle);
        }
        Ok(())
    }

    pub(crate) fn stage(
        &mut self,
        work: &mut Private,
        pager: &Pager,
        changes: &Changes,
    ) -> Result<()> {
        self.check_origin(work)?;
        if changes.is_empty() {
            return Ok(());
        }
        match self.part(work, pager, changes, None) {
            Err(Error::Pressure(crate::Pressure::Planning { .. })) if changes.len() > 1 => (),
            other => return other,
        }
        // Protect both the committed base and the private root at entry.
        // Any successfully emitted sub-batches can then be discarded on
        // error, without retaining their writes or undoing a single page.
        let frozen = self.arena.union(&work.arena);
        let mut trial = Private {
            lease: work.lease.clone(),
            origin: work.origin,
            arena: work.arena.clone(),
            removed: work.removed,
            root: work.root,
            extra_slots: work.extra_slots,
        };
        self.parts(&mut trial, pager, changes.clone(), &frozen)?;
        trial.removed = self.arena.absent_from(&trial.arena);
        trial.arena.unprotect();
        *work = trial;
        Ok(())
    }

    fn parts(
        &mut self,
        work: &mut Private,
        pager: &Pager,
        mut changes: Changes,
        frozen: &Arena,
    ) -> Result<()> {
        let mid = changes.keys().nth(changes.len() / 2).unwrap().clone();
        let right = changes.split_off(&mid);
        for half in [changes, right] {
            match self.part(work, pager, &half, Some(frozen)) {
                Err(Error::Pressure(crate::Pressure::Planning { .. })) if half.len() > 1 => {
                    self.parts(work, pager, half, frozen)?
                }
                other => other?,
            }
        }
        Ok(())
    }

    fn part(
        &mut self,
        work: &mut Private,
        pager: &Pager,
        changes: &Changes,
        frozen: Option<&Arena>,
    ) -> Result<()> {
        let plan = work
            .tree()
            .edit_bounded(pager, changes, self.limits.dirty)?;
        let additional = work.extra_pages() + plan.tree.dirty_count();
        if additional > work.extra_slots {
            return Err(Error::Pressure(crate::Pressure::Scratch {
                required: additional.saturating_mul(super::BLOCK),
                limit: work.extra_slots * super::BLOCK,
            }));
        }
        let aside = self.ledger.aside();
        let needed = work.origin.live + additional + aside;
        let d = self.device.as_ref();
        let mut limits = self.limits;
        limits.data = limits.data.min(
            (work.origin.live + work.extra_slots + aside)
                .saturating_mul(super::BLOCK)
                .saturating_add(super::DATA_START),
        );
        self.halt
            .guard_growth(self.log.ensure(d, limits, needed, 0))?;
        // Up to here any budget rejection leaves the private view unchanged.
        // A failed emission invalidates the private allocation map and stops
        // the instance. No durable publication has yet been attempted.
        let base = frozen.unwrap_or(&self.arena);
        let mode = super::arena::Seal::Private(base);
        work.root = self
            .halt
            .guard(work.arena.seal(d, self.log.slots(), &plan.tree, mode))?;
        work.removed += self
            .halt
            .guard(work.arena.release_except(&plan.retired, Some(base)))?;
        Ok(())
    }

    /// last normally advances by one. A new, independent restored database
    /// can instead import a complete logical snapshot at its source sequence.
    ///
    /// Every block of the replaced tree stays as it is until
    /// [Self::free_former], so its readers need not finish first. There can
    /// be only one such tree, and [Error::Busy] refuses a second. `shared`
    /// tells whether anybody reads it. If not, its blocks are free at once
    /// and don't count against the room that a full device must have. A view
    /// that opens after that question can still find such a device short.
    pub(crate) fn finish_private(
        &mut self,
        work: &mut Private,
        last: u64,
        shared: bool,
    ) -> Result<Tree> {
        self.check_origin(work)?;
        if self.holds_former() {
            return Err(Error::Busy);
        }
        if last <= self.seq() || last == u64::MAX {
            return Err(Error::Limit("maintenance sequence"));
        }
        let spare = (self.reserve.data_bytes / super::BLOCK).max(work.tree().height());
        match self.ensure(work.arena.live + work.removed + spare, 0) {
            Err(Error::Pressure(_)) if !shared => {
                if work.arena.live > self.anchor.live {
                    self.ensure(work.arena.live + spare, 0)?;
                }
            }
            other => other?,
        }
        let mut anchor = Anchor {
            live: work.arena.live,
            root: work.root,
            ..self.anchor.next(Tip::fresh(self.layout(), last)?)?
        };
        let index = Index::prepare(self.limits.checks, &self.log, &mut anchor, &work.arena)?;
        let d = self.device.as_ref();
        self.halt
            .guard(d.sync_contents(FileId::Data).map_err(Error::Io))?;
        // That barrier also covered a second anchor left by a checkpoint.
        self.exposed = false;
        // A valid first anchor can make the entire new tree recoverable
        // even if the write reports failure. Never promise to roll it back.
        // The log witness follows both anchors. Written first, a crash
        // would leave it ahead of every anchor with no frame to bridge them.
        if let Err(e) = anchor
            .install(d, Switch::Done)
            .and_then(|()| self.log.advance(d, anchor.tip))
            .and_then(|()| Index::write(index, d))
        {
            self.halt.stop();
            return Err(Error::Indeterminate(match e {
                Error::Io(e) => e,
                other => io::Error::other(other),
            }));
        }
        work.arena.unprotect();
        let former = std::mem::replace(&mut self.arena, std::mem::take(&mut work.arena));
        let (held, aside) = former.hold_in(&mut self.arena);
        self.ledger.hold(held, aside);
        // The new anchor invalidates this lease even if its handle lives on.
        self.private = std::sync::Weak::new();
        self.anchor = anchor;
        self.peak = anchor.live;
        self.current = Tree::from_disk(anchor.root);
        Ok(self.current.clone())
    }
}
