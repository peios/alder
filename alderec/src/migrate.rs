//! Replace a collection with a new record format in one maintenance
//! publication. The original committed snapshot is the only source.
use crate::layout::{self, PRIMARY};
use crate::{Collection, Error, Record, Result, Scan, decode};
use alder::{Database, Maintenance, MaintenanceOptions};
use std::marker::PhantomData;

impl<R: Record> Collection<R> {
    /// Convert every record to format `S` under the same collection name.
    /// Reserves the exclusive maintenance writer, then reads the committed
    /// collection at that same sequence. Ordinary writers are refused with
    /// `Busy` until the result is published or dropped. Views from before the
    /// publication see the original collection for as long as they are open.
    ///
    /// The staged work removes every original row and index entry, drops
    /// the store, creates a new generation for `S` with its own indexes,
    /// and inserts each converted record in the original primary-key order.
    /// A repeated converted primary key fails with `Error::Unique("primary")`.
    /// Any error, including a stale handle, a malformed record, a unique
    /// claim, an expired view, an exceeded limit or a panic, abandons all
    /// work. The returned transaction has passed [Collection::verify].
    ///
    /// Call [Maintenance::publish] to make the result visible, or drop it
    /// to abort. Open the new handle with [Collection::open] on the
    /// returned transaction. Other edits staged in it publish atomically
    /// with the migration. `batch_rows` bounds source records per stage and
    /// is capped internally. Reduce it for wide records or many index
    /// entries. The total edits are roughly the original keys plus the new
    /// keys. The database must be persistent.
    ///
    /// After publication every original [Collection] handle is stale, and
    /// stored references to the old [Collection::id] no longer resolve.
    /// `convert` can also change primary and index keys. Rows elsewhere,
    /// such as other collections, stores or journals, are not updated.
    /// Update or revalidate such references yourself, for example in the
    /// returned transaction.
    pub fn migrate<S: Record>(
        &self,
        db: &Database,
        limits: MaintenanceOptions,
        batch_rows: usize,
        convert: impl FnMut(R) -> Result<S>,
    ) -> Result<Maintenance> {
        if batch_rows == 0 {
            return Err(Error::Limit("empty migration batch"));
        }
        let owner = layout::owner::<S>()?;
        let mut work = db.maintenance(limits)?;
        let per_row = S::INDEXES.len().max(R::INDEXES.len()) + 1;
        let rows = batch_rows
            .min(work.batch_limits().edits / per_row)
            .clamp(1, 512);
        let records = self.convert_into(db, &mut work, &owner, rows, convert)?;
        let target = Collection::<S>::open(&work, self.name())?;
        if target.verify(&work)?.records != records {
            return Err(Error::Inconsistent("primary"));
        }
        Ok(work)
    }

    // The original snapshot and its cursor end here, before the caller
    // can attempt publication.
    fn convert_into<S: Record>(
        &self,
        db: &Database,
        work: &mut Maintenance,
        owner: &str,
        rows: usize,
        mut convert: impl FnMut(R) -> Result<S>,
    ) -> Result<u64> {
        let original = db.read()?;
        if original.sequence() != work.sequence() {
            return Err(alder::Error::Conflict.into());
        }
        // A point probe checks this exact generation even when it is empty.
        original.contains_key(&self.store, [0, 0])?;
        loop {
            let keys = work.keys(&self.store, Scan::all().limit(rows))?;
            if keys.is_empty() {
                break;
            }
            for key in keys {
                work.remove(&self.store, key)?;
            }
            work.stage()?;
        }
        work.drop_store(&self.store)?;
        let target = Collection::<S> {
            store: work.create_managed(self.name(), owner)?,
            marker: PhantomData,
        };
        // Replace the catalog key in its own batch. One converted row and
        // its indexes can consume the entire per-batch edit allowance.
        work.stage()?;
        let mut records = 0u64;
        let mut pending = 0;
        for row in original.cursor(&self.store, PRIMARY.scan(&Scan::all()))? {
            let (key, value) = row?;
            let record = convert(decode::<R>(&key[2..], &value)?)?;
            if !target.insert(work, &record)? {
                return Err(Error::Unique("primary"));
            }
            records += 1;
            pending += 1;
            if pending == rows {
                work.stage()?;
                pending = 0;
            }
        }
        work.stage()?;
        Ok(records)
    }
}
