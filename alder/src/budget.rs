//! Host-managed memory limits. The current limits move together under
//! publication exclusion. Concurrent transaction staging uses a single
//! counter of remaining credits, even during a resize.
use crate::lease::Gate;
use crate::{Database, Error, Options, Result};
use std::sync::atomic::Ordering::Relaxed;

/// Byte limits for the four adjustable parts of an opening. Start with
/// [Database::memory_budget] and change only the fields of interest.
///
/// These limit charges to Alder, not total process memory. Allow separately
/// for the catalog, allocator, page bitmap, in-flight requests, temporary
/// recovery and encoding buffers, and the results held by your application.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryBudget {
    /// Clean pages held between operations. Zero disables caching.
    pub cache_bytes: usize,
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

    /// Change the clean page budget and immediately evict excess pages.
    /// In-flight operations can still own references to evicted frames.
    pub fn resize_cache(&self, bytes: usize) {
        let mut view = self.inner.visible.write().unwrap();
        self.inner.pager.resize(bytes);
        view.budget.cache_bytes = bytes;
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
        let mut writer = db.writer.lock().unwrap();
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
                db.checkpoint(storage)?;
            } else if flush {
                storage.sync().inspect_err(|_| db.stop())?;
                db.visible.write().unwrap().advance();
            }
        }

        let mut view = db.visible.write().unwrap();
        if view.tree.memory() > target.dirty_bytes {
            return Err(Error::Pressure("memory database size"));
        }
        if view.history.bytes() > target.history_bytes {
            let mut registry = db.registry.lock().unwrap();
            registry.expire();
            view.prune(&registry, db.persistent);
            if view.history.bytes() > target.history_bytes {
                return Err(Error::Pressure("snapshot history"));
            }
        }

        // Race staging against the actual reduction, never a separate
        // comparison with a stale usage sample. Nothing fallible follows.
        let old = view.budget.staging_bytes;
        if target.staging_bytes < old {
            let shrink = old - target.staging_bytes;
            db.staging_free
                .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(shrink))
                .map_err(|_| Error::Pressure("total staging budget"))?;
        } else if target.staging_bytes > old {
            db.staging_free
                .fetch_add(target.staging_bytes - old, Relaxed);
        }
        if let Some(storage) = writer.as_mut() {
            storage.set_dirty_budget(target.dirty_bytes);
        }
        if view.budget.cache_bytes != target.cache_bytes {
            db.pager.resize(target.cache_bytes);
        }
        view.budget = target;
        Ok(())
    }
}
