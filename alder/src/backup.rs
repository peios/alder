//! Logical backup. Stream a single registered view into a new database.
//! Preserve store generations and stamp order. Give the destination a new
//! database identity so stale barriers and feed positions cannot cross over.
use crate::device::Files;
use crate::format::Changes;
use crate::range::Interval;
use crate::store::Catalog;
use crate::tree::Chunk;
use crate::{Database, Error, Maintenance, MaintenanceOptions, Options, ReadTransaction, Result};
use std::path::Path;

impl Database {
    /// Make an independent, writable copy in a new directory. On disk the
    /// source is synced before registering a durable snapshot. To select a
    /// precise earlier boundary use [ReadTransaction::backup] directly.
    /// The source may be memory-only. Linux publishes the completed copy by
    /// renaming its directory without replacing an existing destination.
    pub fn backup(&self, path: impl AsRef<Path>) -> Result<Database> {
        let snapshot = if self.is_persistent() {
            self.sync()?;
            self.read_durable()?
        } else {
            self.read()?
        };
        snapshot.backup(path)
    }
}

impl ReadTransaction {
    /// Copy this exact durable or memory-only read view. The result has a
    /// new database identity and the same journal keys. Source store handles
    /// and positions are invalid on the copy. Reopen the stores by name.
    pub fn backup(&self, path: impl AsRef<Path>) -> Result<Database> {
        self.backup_with(path, &self.lease.db.options)
    }

    /// As [Self::backup], using the specified host controls on the new copy.
    /// The source snapshot stays registered during the export. A long export
    /// can therefore cause history pressure for concurrent writers.
    pub fn backup_with(&self, path: impl AsRef<Path>, options: &Options) -> Result<Database> {
        self.check()?;
        if self.pending.is_some() || (self.lease.db.persistent && !self.stable) {
            return Err(Error::Invalid(
                "backup requires a durable or memory-only read snapshot",
            ));
        }
        options.limits()?;
        if !cfg!(target_os = "linux") {
            return Err(Error::Invalid(
                "atomic backup publication is only qualified on Linux",
            ));
        }
        Files::build(path.as_ref(), |device| {
            let db = Database::from_device(options.clone(), Some((device, true)))?;
            if self.seq == 0 {
                return Ok(db);
            }
            let mut dest = db.maintenance(MaintenanceOptions {
                scratch_bytes: options.data_file_bytes,
                max_edits: u64::MAX,
                max_bytes: u64::MAX,
                expected: None,
            })?;
            self.copy_into(&mut dest, options)?;
            dest.read.catalog =
                Catalog::load(dest.read.private.as_ref().unwrap(), &db.inner.pager)?;
            dest.publish_at(self.seq)?;
            Ok(db)
        })
    }

    /// Stage every row of this view, catalog included, into an empty
    /// private tree in bounded batches sized from the given options. The
    /// destination's catalog and publication remain the caller's choice.
    pub(crate) fn copy_into(&self, dest: &mut Maintenance, options: &Options) -> Result<()> {
        let mut range = Interval::default();
        let chunk = Chunk {
            reverse: false,
            keys_only: false,
            rows: 2048.min(options.max_edits),
            bytes: (options.dirty_bytes / 4).clamp(1, 2 << 20),
        };
        loop {
            let batch = self.chunk(&range, chunk)?;
            let edits = batch
                .rows
                .into_iter()
                .map(|(k, v)| (k.into(), Some(v.into())))
                .collect();
            stage(dest, edits)?;
            match batch.resume {
                Some(last) => range.advance(last, false),
                None => return Ok(()),
            }
        }
    }
}

fn stage(dest: &mut Maintenance, mut edits: Changes) -> Result<()> {
    if edits.is_empty() {
        return Ok(());
    }
    let bytes = edits
        .iter()
        .map(|(k, v)| (k.len() + 96 + v.as_ref().map_or(0, |v| v.len())) as u64)
        .sum();
    match dest.stage_changes(&edits, bytes) {
        Err(Error::Pressure(_)) if edits.len() > 1 => {
            let middle = edits.keys().nth(edits.len() / 2).unwrap().clone();
            let right = edits.split_off(&middle);
            stage(dest, edits)?;
            stage(dest, right)
        }
        result => result,
    }
}
