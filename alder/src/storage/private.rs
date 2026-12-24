//! Exclusive maintenance. All reads use one private root. Only the final
//! switch becomes public. No frame, reader or checkpoint can refer to a
//! private page before that switch, so its storage may be reused as soon
//! as the next private batch no longer needs it.
use super::arena::index::Index;
use super::meta::{Anchor, Record, Tip};
use super::{Arena, Storage};
use crate::device::FileId;
use crate::format::{Block, Changes, fresh_id};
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
}

impl Storage {
    /// Hold the exclusive maintenance lease until this value is committed or
    /// dropped. No other writer or outstanding private read may overlap stage.
    pub(crate) fn begin_private(&mut self, extra_bytes: u64) -> Result<Private> {
        if self.stopped {
            return Err(Error::Stopped);
        }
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
        if self.stopped {
            return Err(Error::Stopped);
        }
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
        let needed = work.origin.live + additional;
        let d = self.device.as_ref();
        let mut limits = self.limits;
        limits.data = limits.data.min(
            (work.origin.live + work.extra_slots)
                .saturating_mul(super::BLOCK)
                .saturating_add(super::DATA_START),
        );
        match self.log.ensure(d, limits, needed, 0) {
            Ok(()) => (),
            Err(e @ Error::Pressure(_)) => return Err(e),
            Err(e) => {
                self.stopped = true;
                return Err(e);
            }
        }
        // Up to here any budget rejection leaves the private view unchanged.
        // A failed emission invalidates the private allocation map and stops
        // the instance. No durable publication has yet been attempted.
        let base = frozen.unwrap_or(&self.arena);
        work.root = work
            .arena
            .seal(
                d,
                self.log.slots(),
                &plan.tree,
                super::arena::Seal::Private(base),
            )
            .inspect_err(|_| self.stopped = true)?;
        work.removed += work
            .arena
            .release_except(&plan.retired, Some(base))
            .inspect_err(|_| self.stopped = true)?;
        Ok(())
    }

    /// last normally advances by one. A new, independent restored database
    /// can instead import a complete logical snapshot at its source sequence.
    pub(crate) fn finish_private(&mut self, work: &mut Private, last: u64) -> Result<Tree> {
        self.check_origin(work)?;
        if last <= self.seq() || last == u64::MAX {
            return Err(Error::Limit("maintenance sequence"));
        }
        if work.arena.live > self.anchor.live {
            let spare = (self.reserve.data_bytes / super::BLOCK).max(work.tree().height());
            let needed = work.arena.live + spare;
            self.log
                .ensure(self.device.as_ref(), self.limits, needed, 0)
                .inspect_err(|e| {
                    if !matches!(e, Error::Pressure(_)) {
                        self.stopped = true
                    }
                })?;
        }
        let tip = Tip {
            seq: last,
            layout: self.layout(),
            offset: self.layout().start(),
            previous: fresh_id()?,
        };
        let generation = self
            .anchor
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("checkpoint generations exhausted"))?;
        let mut anchor = Anchor {
            db: self.anchor.db,
            generation,
            tip,
            live: work.arena.live,
            root: work.root,
        };
        let index = Index::prepare(self.limits.checks, &self.log, &mut anchor, &work.arena)?;
        let d = self.device.as_ref();
        d.sync(FileId::Data).inspect_err(|_| self.stopped = true)?;
        // That barrier also covered a second anchor left by a checkpoint.
        self.exposed = false;
        // A valid first anchor can make the entire new tree recoverable
        // even if the write reports failure. Never promise to roll it back.
        // The log witness follows both anchors. Written first, a crash
        // would leave it ahead of every anchor with no frame to bridge them.
        if let Err(e) = anchor
            .write(d, 0)
            .and_then(|()| anchor.write(d, 1))
            .and_then(|()| self.log.advance(d, anchor.tip))
            .and_then(|()| Index::write(index, d))
        {
            self.stopped = true;
            return Err(Error::Indeterminate(match e {
                Error::Io(e) => e,
                other => io::Error::other(other),
            }));
        }
        work.arena.unprotect();
        self.arena = std::mem::take(&mut work.arena);
        // The new anchor invalidates this lease even if its handle lives on.
        self.private = std::sync::Weak::new();
        self.anchor = anchor;
        self.peak = anchor.live;
        self.current = Tree::from_disk(anchor.root);
        Ok(self.current.clone())
    }
}
