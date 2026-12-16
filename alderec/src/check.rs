//! Verify one snapshot. Repairs rebuild from primary data in a private
//! maintenance tree. No partially rebuilt ordering can be published.
use crate::change::Generated;
use crate::layout::PRIMARY;
use crate::{Collection, Error, Record, Result, Scan, decode};
use alder::{Database, Maintenance, MaintenanceOptions, ReadTransaction};
use std::ops::Bound::{Excluded, Included};

#[cfg(test)]
mod tests;

/// Counts in a checked collection at one transaction boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Verification {
    /// Number of primary records.
    pub records: u64,
    /// Total number of secondary entries, including multi-valued indexes.
    pub entries: u64,
}

impl<R: Record> Collection<R> {
    /// Decode every record, regenerate its secondary keys and projections,
    /// and check for missing, mismatched or surplus entries. Streams the
    /// collection. Each record's generated entries must fit one batch.
    pub fn verify(&self, tx: &ReadTransaction) -> Result<Verification> {
        let mut records = 0;
        let mut expected = vec![0u64; R::INDEXES.len()];
        for row in tx.cursor(&self.store, PRIMARY.scan(&Scan::all()))? {
            let (key, value) = row?;
            let pk = &key[2..];
            let record = decode::<R>(pk, &value)?;
            records += 1;
            let mut entries = Generated::new(tx.batch_limits());
            entries.extract(pk, &record)?;
            for (k, (path, projection)) in entries.rows {
                if tx.get(&self.store, &k)?.as_deref() != Some(&projection) {
                    return Err(Error::Inconsistent(path.name));
                }
                expected[usize::from(path.id) - 1] += 1;
            }
        }
        let total = expected.iter().sum();
        // Every expected entry is present. Matching counts then exclude
        // extra keys without keeping the complete expected index in memory.
        for raw in tx.key_cursor(&self.store, Scan::all())? {
            let k = raw?;
            let id = match k.as_slice() {
                [a, b, ..] => usize::from(u16::from_be_bytes([*a, *b])),
                _ => return Err(Error::Malformed("short collection key")),
            };
            if id > 0 {
                let count = expected
                    .get_mut(id - 1)
                    .ok_or(Error::Malformed("unknown index"))?;
                *count = count
                    .checked_sub(1)
                    .ok_or(Error::Inconsistent(R::INDEXES[id - 1].name))?;
            }
        }
        if let Some(i) = expected.iter().position(|n| *n != 0) {
            return Err(Error::Inconsistent(R::INDEXES[i].name));
        }
        Ok(Verification {
            records,
            entries: total,
        })
    }

    /// Build fresh secondary indexes from the current primary records.
    /// Reserves the exclusive maintenance writer. Existing committed readers
    /// continue to see the original collection. An error aborts all work.
    ///
    /// Call [Maintenance::try_publish] on the result to make it visible.
    /// Dropping the result abandons the rebuild. `batch_rows` is the maximum
    /// number of source rows per stage. Reduce it for wide projections.
    /// Duplicate unique claims or a malformed primary record fail the rebuild.
    pub fn rebuild_indexes(
        &self,
        db: &Database,
        limits: MaintenanceOptions,
        batch_rows: usize,
    ) -> Result<Maintenance> {
        if batch_rows == 0 {
            return Err(Error::Limit("empty rebuild batch"));
        }
        let mut work = db.maintenance(limits)?;
        let rows = batch_rows.min(work.batch_limits().edits).min(512);
        let end = (R::INDEXES.len() as u16 + 1).to_be_bytes();
        loop {
            // Staged removals make the next bounded prefix start at the
            // first remaining entry. Never delete primary keys.
            let old = work.keys(
                &self.store,
                Scan::range(1u16.to_be_bytes()..end).limit(rows),
            )?;
            if old.is_empty() {
                break;
            }
            for key in old {
                work.remove(&self.store, key)?;
            }
            work.stage()?;
        }
        let mut next = Included(vec![0, 0]);
        loop {
            let scan = Scan::from_bounds(next, Excluded(vec![0, 1])).limit(rows);
            let mut keys = work.keys(&self.store, scan)?;
            if keys.is_empty() {
                break;
            }
            let mut entries = Generated::new(work.batch_limits());
            for key in &keys {
                let value = work
                    .get(&self.store, key)?
                    .ok_or(Error::Inconsistent("primary"))?;
                entries.extract(&key[2..], &decode::<R>(&key[2..], &value)?)?;
            }
            for (key, (path, value)) in entries.rows {
                if path.unique && work.contains_key(&self.store, &key)? {
                    return Err(Error::Unique(path.name));
                }
                work.put(&self.store, key, value)?;
            }
            work.stage()?;
            next = Excluded(keys.pop().unwrap());
        }
        self.verify(&work)?;
        Ok(work)
    }
}
