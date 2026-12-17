//! Long atomic changes are always explicit. Ordinary writers never enter
//! this path automatically. The unpublished tree has one owner. Readers
//! continue on the committed tree until the final publication gate closes.
use crate::commit::extend;
use crate::engine::Inner;
use crate::format::Changes;
use crate::lease::Lease;
use crate::pending::Pending;
use crate::storage::{BLOCK, Private};
use crate::write::Transaction;
use crate::{Database, Durability, Error, Position, ReadTransaction, Receipt, Result};
use std::sync::{Arc, TryLockError};

/// Bounds for a deliberately exclusive writer. Each individual batch also
/// has to fit ordinary transaction and dirty memory limits.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct MaintenanceOptions {
    /// Maximum simultaneous space for private pages in addition to the
    /// original checkpoint. Includes old and new copies during a batch.
    pub scratch_bytes: u64,
    /// Maximum total number of staged row changes, summed across batches.
    pub max_edits: u64,
    /// Maximum sum of private edit charges across all batches.
    pub max_bytes: u64,
    /// Optionally require the input to match this exact durable snapshot.
    pub expected: Option<Position>,
}

impl Default for MaintenanceOptions {
    fn default() -> Self {
        Self {
            scratch_bytes: 1 << 30,
            max_edits: 16 << 20,
            max_bytes: 4 << 30,
            expected: None,
        }
    }
}

/// Exclusive writer mode. Construct through [Database::maintenance].
#[doc(hidden)]
pub struct Bulk {
    db: Arc<Inner>,
    work: Option<Private>,
    limits: MaintenanceOptions,
    edits: u64,
    bytes: u64,
    active: bool,
}

impl Bulk {
    fn finish(&mut self) {
        if self.active {
            drop(self.work.take());
            self.db.registry.lock().unwrap().finish();
            self.active = false;
        }
    }
}

impl Drop for Bulk {
    fn drop(&mut self) {
        self.finish()
    }
}

/// An explicitly selected, persistent, exclusive writer. Readers can still
/// use the committed tree during staging. Drop to abort before publication.
/// Publishing ends exclusivity. As with an ordinary handle, the transaction
/// keeps the database files open until the handle itself is dropped.
pub type Maintenance = Transaction<Bulk>;

impl Database {
    /// Reserve the only writer and checkpoint the input. Returns [Error::Busy]
    /// if a writer is active. Readers can stay open until [Maintenance::try_publish].
    pub fn maintenance(&self, limits: MaintenanceOptions) -> Result<Maintenance> {
        let db = &self.inner;
        db.check()?;
        if !db.persistent {
            return Err(Error::MemoryOnly);
        }
        let mut writer = db.writer.try_lock().map_err(busy)?;
        db.check()?;
        let storage = writer.as_mut().ok_or(Error::MemoryOnly)?;
        db.registry.lock().unwrap().begin()?;
        let mut mode = Bulk {
            db: db.clone(),
            work: None,
            limits,
            edits: 0,
            bytes: 0,
            active: true,
        };
        if limits
            .expected
            .is_some_and(|pos| pos.database() != db.id || pos.sequence() != storage.seq())
        {
            return Err(Error::Conflict);
        }
        if storage.seq() >= u64::MAX - 1 {
            return Err(Error::Limit("maintenance sequence"));
        }
        db.checkpoint(storage)?;
        let work = storage.begin_private(limits.scratch_bytes)?;
        let tree = work.tree();
        mode.work = Some(work);
        let view = db.visible.read().unwrap();
        let read = ReadTransaction {
            disk: None,
            lease: Lease::private(db.clone()),
            seq: view.seq,
            stable: false,
            catalog: view.catalog.clone(),
            catalog_epoch: view.catalog_epoch,
            pending: Some(Box::new(Pending::new(db.clone(), false))),
            private: Some(tree),
            closed: false,
        };
        Ok(Transaction { read, mode })
    }

    /// Begin [Self::maintenance] with a compact, sorted copy of the entire
    /// committed contents in place of the base, so pages left sparse by
    /// deletions become free for reuse after publication. The data file
    /// does not shrink. Store handles, the database identity, the catalog
    /// and journal keys are preserved. No journal record is added.
    ///
    /// The copy is staged in bounded batches before this returns and counts
    /// toward every limit. Allow enough `scratch_bytes` for the compacted
    /// tree and working pages. Each copied row counts as one edit, including
    /// catalog rows. A temporary reader occupies one view slot during the
    /// copy and can expire under [crate::Options::view_lifetime].
    /// Add further changes if needed,
    /// then [Maintenance::try_publish] at the next sequence, or drop to keep
    /// the original. Readers continue on the original until publication.
    pub fn repack(&self, limits: MaintenanceOptions) -> Result<Maintenance> {
        let mut m = self.maintenance(limits)?;
        let source = self.read()?;
        // Maintenance excluded ordinary writes before the read began.
        debug_assert_eq!(source.seq, m.read.seq);
        {
            let mut writer = self.inner.lock_writer()?;
            let storage = writer.as_mut().ok_or(Error::MemoryOnly)?;
            let work = m.mode.work.as_mut().unwrap();
            storage.reset_private(work)?;
            m.read.private = Some(work.tree());
        }
        source.copy_into(&mut m, &self.inner.options)?;
        drop(source);
        Ok(m)
    }
}

fn busy<T>(error: TryLockError<T>) -> Error {
    match error {
        TryLockError::WouldBlock => Error::Busy,
        TryLockError::Poisoned(_) => Error::Stopped,
    }
}

impl Transaction<Bulk> {
    /// Move this batch into the private tree. Reads in this transaction see
    /// previous batches, including their provisional journal keys. Other
    /// readers cannot see any of them. No durability is promised yet.
    pub fn stage(&mut self) -> Result<()> {
        self.check()?;
        let batch = self.read.pending.as_ref().unwrap();
        if batch.count() == 0 {
            return Ok(());
        }
        let mut edits = Changes::new();
        extend(&mut edits, batch, self.read.seq + 1);
        let ordinal = batch.first_ordinal + batch.appends.len() as u32;
        self.stage_changes(&edits, batch.bytes() as u64)?;
        let mut next = Pending::new(self.mode.db.clone(), false);
        next.first_ordinal = ordinal;
        self.read.pending = Some(Box::new(next));
        Ok(())
    }

    pub(crate) fn stage_changes(&mut self, edits: &Changes, charge: u64) -> Result<()> {
        self.check()?;
        let mode = &mut self.mode;
        let n = mode
            .edits
            .checked_add(edits.len() as u64)
            .filter(|&v| v <= mode.limits.max_edits)
            .ok_or(Error::Limit("maintenance edits"))?;
        let bytes = mode
            .bytes
            .checked_add(charge)
            .filter(|&v| v <= mode.limits.max_bytes)
            .ok_or(Error::Limit("maintenance total bytes"))?;
        let work = mode.work.as_mut().unwrap();
        let mut writer = mode.db.lock_writer()?;
        let storage = writer.as_mut().unwrap();
        let result = storage.stage(work, &mode.db.pager, edits);
        if storage.stopped() || matches!(result, Err(Error::Corrupt(_))) {
            mode.db.stop()
        } else {
            mode.db.visible.write().unwrap().refresh(storage);
        }
        result?;
        self.read.private = Some(work.tree());
        mode.edits = n;
        mode.bytes = bytes;
        Ok(())
    }

    /// Count of changes already moved to the private tree.
    pub fn staged_edits(&self) -> u64 {
        self.mode.edits
    }
    /// Live private page bytes in addition to the original checkpoint.
    pub fn scratch_bytes(&self) -> u64 {
        self.mode
            .work
            .as_ref()
            .map_or(0, |w| w.extra_pages() * BLOCK)
    }
    /// Approximate extra allocator bookkeeping held by this writer.
    pub fn allocator_bytes(&self) -> usize {
        self.mode.work.as_ref().map_or(0, Private::bytes)
    }

    /// Admit new committed readers again after a refused publication attempt.
    /// Existing readers continue to see the old tree.
    pub fn resume_reads(&self) -> Result<()> {
        self.check()?;
        self.mode.db.registry.lock().unwrap().resume();
        Ok(())
    }

    /// Flush the last private batch, close new reader admission and try
    /// to publish the complete tree at one durable sequence. This never
    /// waits for a snapshot to be dropped. [Error::Busy] keeps all work
    /// and the closed gate. A capacity refusal before the switch also
    /// preserves the private tree. If readers were already excluded, the
    /// gate stays closed. Retry, [Self::resume_reads], or drop to abort.
    ///
    /// Successful publication closes this transaction. After an
    /// [Error::Indeterminate] verify storage before recovering the database
    /// and use an application request identifier to establish the outcome.
    pub fn try_publish(&mut self) -> Result<Receipt> {
        self.stage()?;
        self.publish_at(self.read.seq + 1)
    }

    pub(crate) fn publish_at(&mut self, sequence: u64) -> Result<Receipt> {
        self.check()?;
        let db = self.mode.db.clone();
        db.registry.lock().unwrap().drain()?;
        let mut writer = db.writer.try_lock().map_err(busy)?;
        // Drain physical operations, including any operation spanning
        // expiry. No new registration can succeed while the gate is closed.
        {
            let view = db.visible.try_write().map_err(busy)?;
            if !db.pager.drained(view.bank) {
                return Err(Error::Busy);
            }
        }
        let storage = writer.as_mut().unwrap();
        let work = self.mode.work.as_mut().unwrap();
        let result = storage.finish_private(work, sequence);
        if storage.stopped() || matches!(result, Err(Error::Corrupt(_))) {
            db.stop()
        } else if let Err(e @ (Error::Pressure(_) | Error::Limit(_))) = result {
            db.visible.write().unwrap().refresh(storage);
            return Err(e);
        }
        self.read.closed = true;
        self.read.private = None;
        if let Ok(tree) = &result {
            let mut view = db.visible.write().unwrap();
            view.refresh(storage);
            view.tree = tree.clone();
            view.seq = sequence;
            view.history.clear();
            view.catalog = self.read.catalog.clone();
            view.catalog_epoch = sequence;
            view.advance();
        }
        self.mode.finish();
        result?;
        Ok(Receipt {
            instance: db.instance,
            sequence,
            appends: self.read.pending.as_ref().unwrap().first_ordinal,
            durability: Durability::Durable,
        })
    }
}
