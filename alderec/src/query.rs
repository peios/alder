//! Queries describe an explicit access path. The same path can return
//! references, projected entries or complete records in the same snapshot.
use crate::layout::{PRIMARY, Path};
use crate::{Collection, Error, Record, Result, Scan, decode};
use alder::{Cursor, KeyCursor, ReadTransaction};

/// A primary or secondary index entry. The primary ordering has no
/// projection, and its index key is already its primary key.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct IndexEntry {
    /// The logical index key, including embedded zero bytes.
    pub key: Vec<u8>,
    primary: Option<Vec<u8>>,
    /// Projection emitted by [crate::Entries::cover], empty for key-only reads.
    pub projection: Vec<u8>,
}

impl IndexEntry {
    pub(crate) fn charge(&self) -> usize {
        // Allow for a partially occupied Vec as well as the payload.
        (2 * size_of::<Self>())
            .saturating_add(self.key.capacity())
            .saturating_add(self.primary.as_ref().map_or(0, Vec::capacity))
            .saturating_add(self.projection.capacity())
    }

    /// Primary key of the associated record.
    pub fn primary_key(&self) -> &[u8] {
        self.primary.as_deref().unwrap_or(&self.key)
    }
}

/// A reusable query over one explicit ordering. It owns its bounds and does
/// not hold a snapshot. Each execution uses the supplied transaction.
pub struct Query<'a, R> {
    collection: &'a Collection<R>,
    pub(crate) path: Path,
    pub(crate) scan: Scan,
}

impl<R> Clone for Query<'_, R> {
    fn clone(&self) -> Self {
        Self {
            collection: self.collection,
            path: self.path,
            scan: self.scan.clone(),
        }
    }
}

impl<R> std::fmt::Debug for Query<'_, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Query")
            .field("collection", &self.collection)
            .field("ordering", &self.path)
            .field("scan", &self.scan)
            .finish()
    }
}

impl<R: Record> Collection<R> {
    /// Visit primary keys in byte order.
    pub fn primary(&self) -> Query<'_, R> {
        Query {
            collection: self,
            path: PRIMARY,
            scan: Scan::all(),
        }
    }

    /// Select a declared secondary index. Equal entries are ordered by
    /// primary key. A multi-valued index can return a record more than once.
    pub fn index(&self, name: &str) -> Result<Query<'_, R>> {
        let (i, index) = R::INDEXES
            .iter()
            .enumerate()
            .find(|(_, idx)| idx.name == name)
            .ok_or_else(|| Error::UnknownIndex(name.to_owned()))?;
        Ok(Query {
            collection: self,
            path: index.path(i),
            scan: Scan::all(),
        })
    }

    /// Point lookup by a unique secondary key.
    pub fn get_unique(
        &self,
        tx: &ReadTransaction,
        index: &str,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<R>> {
        let q = self.index(index)?;
        if !q.is_unique() {
            return Err(Error::Query("lookup requires a unique index"));
        }
        q.equal(key).records(tx)?.next().transpose()
    }
}

impl<R: Record> Query<'_, R> {
    /// Select bounds, direction and limit, replacing any earlier selection.
    #[must_use]
    pub fn select(mut self, scan: Scan) -> Self {
        self.scan = scan;
        self
    }

    /// Select all rows with this exact logical key, replacing earlier bounds.
    /// A key too large for the index has no matches.
    #[must_use]
    pub fn equal(self, key: impl AsRef<[u8]>) -> Self {
        self.select(Scan::exact(key))
    }

    /// Whether at most one record can occur at an index key.
    pub fn is_unique(&self) -> bool {
        self.path.unique
    }

    /// The selected secondary index name. None denotes the primary ordering.
    pub fn index_name(&self) -> Option<&'static str> {
        (self.path.id != 0).then_some(self.path.name)
    }

    /// Stream logical keys, primary keys and any covering bytes. No record
    /// lookup is needed. On the primary path only keys are read.
    pub fn entries<'t>(&self, tx: &'t ReadTransaction) -> Result<IndexCursor<'t>> {
        self.execute(tx, true)
    }

    /// As [Self::entries], skipping projection data. Non-unique index and
    /// primary scans skip overflow values. Unique entries store the referenced
    /// primary key inside their value and must read it.
    pub fn keys<'t>(&self, tx: &'t ReadTransaction) -> Result<IndexCursor<'t>> {
        self.execute(tx, false)
    }

    fn execute<'t>(&self, tx: &'t ReadTransaction, projections: bool) -> Result<IndexCursor<'t>> {
        let scan = self.path.scan(&self.scan);
        let store = &self.collection.store;
        let source = if self.path.id == 0 || (!self.path.unique && !projections) {
            Source::Keys(tx.key_cursor(store, scan)?)
        } else {
            Source::Rows(tx.cursor(store, scan)?)
        };
        Ok(IndexCursor {
            path: self.path,
            projections,
            source,
            failed: false,
        })
    }

    /// Stream entire records in query order. Secondary results are resolved
    /// through the primary index in the same view. Application predicates can
    /// use ordinary Rust iteration on these results.
    pub fn records<'t>(&self, tx: &'t ReadTransaction) -> Result<Records<'t, R>> {
        let source = if self.path.id == 0 {
            Rows::Primary(tx.cursor(&self.collection.store, self.path.scan(&self.scan))?)
        } else {
            Rows::Secondary(self.keys(tx)?)
        };
        Ok(Records {
            tx,
            collection: self.collection.clone(),
            source,
            failed: false,
        })
    }
}

enum Source<'t> {
    Keys(KeyCursor<'t>),
    Rows(Cursor<'t>),
}

/// A stream of index entries in a single transaction. Ends after an error.
pub struct IndexCursor<'t> {
    path: Path,
    projections: bool,
    source: Source<'t>,
    failed: bool,
}

impl Iterator for IndexCursor<'_> {
    type Item = Result<IndexEntry>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let next = match &mut self.source {
            Source::Keys(keys) => keys.next()?.map(|k| (k, Vec::new())),
            Source::Rows(rows) => rows.next()?,
        };
        let row = next
            .map_err(Error::from)
            .and_then(|(mut key, mut projection)| {
                let bad = || Error::Inconsistent(self.path.name);
                if !key.starts_with(&self.path.id.to_be_bytes()) {
                    return Err(bad());
                }
                key.drain(..2);
                let primary = if self.path.id == 0 {
                    None
                } else if self.path.unique {
                    if self.path.width.is_some_and(|w| w != key.len()) || projection.len() < 2 {
                        return Err(bad());
                    }
                    let n = u16::from_be_bytes([projection[0], projection[1]]) as usize;
                    let pk = projection.get(2..2 + n).ok_or_else(bad)?.to_vec();
                    if pk.len() > alder::MAX_KEY_SIZE - 2 {
                        return Err(bad());
                    }
                    if self.projections {
                        projection.drain(..2 + n);
                    } else {
                        projection = Vec::new();
                    }
                    Some(pk)
                } else {
                    Some(self.path.split(&mut key)?)
                };
                Ok(IndexEntry {
                    key,
                    primary,
                    projection,
                })
            });
        self.failed = row.is_err();
        Some(row)
    }
}

impl std::iter::FusedIterator for IndexCursor<'_> {}

enum Rows<'t> {
    Primary(Cursor<'t>),
    Secondary(IndexCursor<'t>),
}

/// A stream of decoded records in a single transaction. Ends after an error.
pub struct Records<'t, R> {
    tx: &'t ReadTransaction,
    collection: Collection<R>,
    source: Rows<'t>,
    failed: bool,
}

impl<R: Record> Iterator for Records<'_, R> {
    type Item = Result<R>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let row = match &mut self.source {
            Rows::Primary(rows) => rows.next()?.map_err(Error::from).and_then(|(key, value)| {
                let pk = key
                    .strip_prefix(&[0, 0])
                    .ok_or(Error::Malformed("primary index"))?;
                decode(pk, &value)
            }),
            Rows::Secondary(rows) => rows.next()?.and_then(|entry| {
                self.collection
                    .get(self.tx, entry.primary_key())?
                    .ok_or(Error::Inconsistent(rows.path.name))
            }),
        };
        self.failed = row.is_err();
        Some(row)
    }
}

impl<R: Record> std::iter::FusedIterator for Records<'_, R> {}
