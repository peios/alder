//! Write planning has two steps. Extract all original and final index entries,
//! then check the final state and stage one Core batch. No intermediate
//! index deletion can escape a failed call or make a valid key swap fail.
use crate::layout::{self, Extract, Path};
use crate::{Collection, Error, Record, Result, decode};
use alder::{BatchLimits, MAX_VALUE_SIZE, Transaction};
use std::collections::BTreeMap;

/// One requested edit in [Collection::apply].
pub enum Change<'a, R> {
    /// Insert or replace the record under its own primary key.
    Put(&'a R),
    /// Delete the primary key, whether or not it is present.
    Remove(&'a [u8]),
}

/// Destination for keys from an [index extractor](crate::Index::many).
/// Propagate any error from these methods. Skipping a record is as simple
/// as emitting no keys.
pub struct Entries<'a> {
    path: Path,
    primary: &'a [u8],
    output: &'a mut Generated,
}

impl Entries<'_> {
    /// Include a record under this key.
    pub fn add(&mut self, key: impl AsRef<[u8]>) -> Result<()> {
        self.cover(key, [])
    }

    /// Include a record and a small value a query can read without a
    /// second lookup. Repeating an identical entry in one record is benign.
    /// Two projections for the same key of one record fail with
    /// [Error::Definition], even on a unique index.
    pub fn cover(&mut self, key: impl AsRef<[u8]>, projection: impl AsRef<[u8]>) -> Result<()> {
        let (key, value) = self
            .path
            .encode(self.primary, key.as_ref(), projection.as_ref())?;
        if let Some((_, existing)) = self.output.rows.get(&key) {
            return if *existing == value {
                Ok(())
            } else if self.path.unique && !existing.starts_with(&value[..2 + self.primary.len()]) {
                // Unique entries start with the length-prefixed primary
                // key. A distinct record already claimed this key.
                Err(Error::Unique(self.path.name))
            } else {
                Err(Error::Definition(
                    "conflicting projections for the same key",
                ))
            };
        }
        self.output.cost.charge(key.len(), value.len())?;
        self.output.rows.insert(key, (self.path, value));
        Ok(())
    }
}

struct Budget(BatchLimits);

impl Budget {
    fn charge(&mut self, key: usize, value: usize) -> Result<()> {
        let bytes = key.saturating_add(value).saturating_add(112);
        if self.0.edits == 0 || bytes > self.0.bytes {
            return Err(Error::Limit("record batch"));
        }
        self.0.bytes -= bytes;
        self.0.edits -= 1;
        Ok(())
    }
}

type Edits = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

pub(crate) struct Generated {
    cost: Budget,
    pub(crate) rows: BTreeMap<Vec<u8>, (Path, Vec<u8>)>,
}

impl Generated {
    pub(crate) fn new(limits: BatchLimits) -> Self {
        Self {
            cost: Budget(limits),
            rows: BTreeMap::new(),
        }
    }

    pub(crate) fn extract<R: Record>(&mut self, primary: &[u8], record: &R) -> Result<()> {
        for (i, index) in R::INDEXES.iter().enumerate() {
            let mut dest = Entries {
                path: index.path(i),
                primary,
                output: self,
            };
            match index.extractor {
                Extract::Scalar(f) => dest.add(f(record))?,
                Extract::Many(f) => f(record, &mut dest)?,
            }
        }
        Ok(())
    }
}

impl<R: Record> Collection<R> {
    /// Insert a new record. Returns false without changing any data if its
    /// primary key is already present. A unique-index collision is an error.
    pub fn insert<M>(&self, tx: &mut Transaction<M>, record: &R) -> Result<bool> {
        self.plan(tx, [Change::Put(record)], true)
            .map(|present| !present)
    }

    /// Insert or update by primary key, maintaining all secondary entries.
    pub fn put<M>(&self, tx: &mut Transaction<M>, record: &R) -> Result<()> {
        self.apply(tx, [Change::Put(record)])
    }

    /// Delete the record and all its index entries. Returns whether it was present.
    pub fn remove<M>(&self, tx: &mut Transaction<M>, key: impl AsRef<[u8]>) -> Result<bool> {
        self.plan(tx, [Change::Remove(key.as_ref())], false)
    }

    /// Stage several records as one edit. Use this when records exchange
    /// unique keys. Each primary key may occur once in the input. A failure
    /// leaves all previous writes intact, though any reads are still observed.
    /// Both the old and new sets of index entries must separately fit the
    /// batch limits, as must the final Core patch.
    pub fn apply<'a, M>(
        &self,
        tx: &mut Transaction<M>,
        changes: impl IntoIterator<Item = Change<'a, R>>,
    ) -> Result<()> {
        self.plan(tx, changes, false).map(|_| ())
    }

    fn plan<'a, M>(
        &self,
        tx: &mut Transaction<M>,
        changes: impl IntoIterator<Item = Change<'a, R>>,
        insert: bool,
    ) -> Result<bool> {
        let limits = tx.batch_limits();
        let mut before = Generated::new(limits);
        let mut after = Generated::new(limits);
        let mut patch = Edits::new();
        let mut present = false;
        for change in changes {
            let key = match change {
                Change::Put(record) => layout::primary(record.primary_key().as_ref())?,
                Change::Remove(key) => layout::primary(key)?,
            };
            if patch.contains_key(&key) {
                return Err(Error::DuplicatePrimary);
            }
            let pk = &key[2..];
            if insert {
                if tx.contains_key(&self.store, &key)? {
                    return Ok(true);
                }
            } else if R::INDEXES.is_empty() {
                // With no index dependencies a blind put needs no old value.
                if matches!(change, Change::Remove(_)) {
                    present = tx.contains_key(&self.store, &key)?;
                }
            } else if let Some(old) = tx.get(&self.store, &key)? {
                present = true;
                before.extract(pk, &decode::<R>(pk, &old)?)?;
            }
            let value = match change {
                Change::Put(record) => {
                    let bytes = record.encode()?;
                    if bytes.len() > MAX_VALUE_SIZE {
                        return Err(Error::Limit("record value"));
                    }
                    after.cost.charge(key.len(), bytes.len())?;
                    after.extract(pk, record)?;
                    Some(bytes)
                }
                Change::Remove(_) => {
                    after.cost.charge(key.len(), 0)?;
                    None
                }
            };
            patch.insert(key, value);
        }

        // A claim released here belongs to an observed old record.
        // Validate it before replacing or removing another record's claim.
        for (key, (path, old)) in before.rows {
            if after.rows.get(&key).is_some_and(|(_, v)| *v == old) {
                after.rows.remove(&key);
                continue;
            }
            if path.unique && tx.get(&self.store, &key)?.as_deref() != Some(old.as_slice()) {
                return Err(Error::Inconsistent(path.name));
            }
            patch.insert(key, None);
        }
        for (key, (path, value)) in after.rows {
            if path.unique && !patch.contains_key(&key) && tx.contains_key(&self.store, &key)? {
                return Err(Error::Unique(path.name));
            }
            patch.insert(key, Some(value));
        }
        tx.apply(&self.store, patch)?;
        Ok(present)
    }
}
