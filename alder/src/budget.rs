//! Host-managed memory limits. The current limits move together under
//! publication exclusion. Concurrent transaction staging uses a single
//! counter of remaining credits, even during a resize.
use crate::lease::Gate;
use crate::{Database, Error, Options, Result};
use std::sync::atomic;

mod staging;
pub(crate) use staging::Staging;

/// Byte limits for the four adjustable parts of an opening. Start with
/// [Database::memory_budget] and change only the fields of interest.
///
/// These limit charges to Alder, not total process memory. Allow separately
/// for the catalog, allocator, page bitmap, in-flight requests, temporary
/// recovery and encoding buffers, and the results held by your application.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryBudget {
    /// Capacity reserved for clean pages. Zero disables caching.
    pub cache_bytes: usize,
    /// Allow the clean cache to borrow from the unused part of
    /// [Self::dirty_bytes] on disk. Off by default. Ignored for a zero
    /// cache and in memory. Recovery uses the fixed split.
    ///
    /// A checkpoint makes space available to cache more pages. Commits
    /// evict borrowed pages as the dirty tree grows. This can improve reads
    /// between bursts at the cost of extra work on a write. It leaves the
    /// write and replay limits unchanged. The combined limit covers the
    /// published tree, retirements and cache, excluding temporary plans,
    /// private work and pages still referenced by in-flight operations.
    pub share_page_budget: bool,
    /// Dirty pages and retirements, or the complete memory-only database.
    pub dirty_bytes: usize,
    /// Before-values and conflict evidence for live views.
    pub history_bytes: usize,
    /// Shared limit for pending edits and observations across all writers.
    pub staging_bytes: usize,
}

impl Default for MemoryBudget {
    fn default() -> Self {
        Options::default().memory_budget()
    }
}

impl Options {
    /// The initial targets for databases opened with these options.
    pub fn memory_budget(&self) -> MemoryBudget {
        MemoryBudget {
            cache_bytes: self.cache_bytes,
            share_page_budget: self.share_page_budget,
            dirty_bytes: self.dirty_bytes,
            history_bytes: self.history_bytes,
            staging_bytes: self.staging_bytes,
        }
    }
}

impl Database {
    /// The current targets for this opening, shared across all handles.
    pub fn memory_budget(&self) -> MemoryBudget {
        self.inner.visible.read().unwrap().budget
    }

    /// Set a fixed clean page budget, turn off [MemoryBudget::share_page_budget]
    /// and immediately evict excess pages.
    /// In-flight operations can still own references to evicted frames.
    pub fn resize_cache(&self, bytes: usize) {
        let mut view = self.inner.visible.write().unwrap();
        self.inner.pager.resize(bytes);
        view.budget.cache_bytes = bytes;
        view.budget.share_page_budget = false;
    }

    /// Reduce the shared staging limit toward `target` and return the new
    /// limit in bytes. A larger target leaves the current limit unchanged.
    /// A zero target is invalid. During maintenance this returns [Error::Busy].
    ///
    /// Unlike [Self::set_memory_budget], this can make partial progress.
    /// It takes available space out of circulation without cancelling any
    /// pending edits. If the returned limit exceeds the target, call again
    /// after writers finish. No further reduction happens automatically.
    pub fn shrink_staging_to(&self, target: usize) -> Result<usize> {
        if target == 0 {
            return Err(Error::Invalid("zero staging budget"));
        }
        let db = &self.inner;
        let mut view = db.visible.write().map_err(|_| Error::Stopped)?;
        db.check()?;
        let reg = db.registry.lock().map_err(|_| Error::Stopped)?;
        if reg.gate() != Gate::Open {
            return Err(Error::Busy);
        }
        let limit = &mut view.budget.staging_bytes;
        *limit = db.staging.shrink_to(*limit, target);
        Ok(*limit)
    }

    /// Apply new targets to this opening. Per-transaction limits, view
    /// lifetimes and file sizes are unchanged. Changing the full budget
    /// during maintenance returns [Error::Busy].
    ///
    /// On disk, a smaller dirty budget can trigger a checkpoint. Shrinking
    /// history can also advance durability to free an old boundary. These
    /// effects and history reclamation may occur even when a live snapshot,
    /// private edits or a memory-only tree prevent the requested reduction.
    /// In that case the call returns [Error::Pressure], the previous limits
    /// remain in force and all live transactions keep their views.
    ///
    /// A successful change never relies on replaying an older group under
    /// a reduced dirty budget. Use at least the most recent writing budget
    /// on restart. Reclaimed memory may stay with the system allocator.
    pub fn set_memory_budget(&self, target: MemoryBudget) -> Result<()> {
        if target.dirty_bytes == 0 || target.staging_bytes == 0 {
            return Err(Error::Invalid("zero dirty or staging budget"));
        }
        let db = &self.inner;
        let mut writer = db.lock_writer()?;
        db.check()?;
        if db.registry.lock().unwrap().gate() != Gate::Open {
            return Err(Error::Busy);
        }
        if let Some(storage) = writer.as_mut() {
            let view = db.visible.read().unwrap();
            let checkpoint = target.dirty_bytes < view.budget.dirty_bytes && storage.pending();
            let flush = target.history_bytes < view.history.bytes() && view.seq > view.durable;
            drop(view);
            if checkpoint {
                db.checkpoint_settled(storage)?;
            } else if flush {
                storage.sync().inspect_err(|_| db.stop())?;
                db.visible.write().unwrap().advance();
            }
        }

        let mut view = db.visible.write().unwrap();
        if view.tree.memory() > target.dirty_bytes {
            return Err(Error::Pressure(crate::Pressure::Memory {
                required: view.tree.memory(),
                limit: target.dirty_bytes,
            }));
        }
        if view.history.bytes() > target.history_bytes {
            let mut registry = db.registry.lock().unwrap();
            registry.expire();
            view.prune(&registry, db.persistent);
            if view.history.bytes() > target.history_bytes {
                return Err(Error::Pressure(crate::Pressure::History {
                    required: view.history.bytes(),
                    limit: target.history_bytes,
                }));
            }
        }

        // Race staging against the actual reduction, never a separate
        // comparison with a stale usage sample. Nothing fallible follows.
        db.staging
            .resize(view.budget.staging_bytes, target.staging_bytes)?;
        if let Some(storage) = writer.as_mut() {
            storage.set_dirty_budget(target.dirty_bytes);
        }
        view.budget = target;
        db.pager.resize(view.cache_limit());
        Ok(())
    }
}
