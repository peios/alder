use crate::format::{Bytes, Changes};
use crate::history::History;
use crate::lease::Lease;
use crate::merge::{self, Batch};
use crate::pager::Pager;
use crate::pending::Pending;
use crate::range::Interval;
use crate::store::Catalog;
use crate::tree::{Chunk, Tree};
use crate::{DatabaseId, Error, Position, Result, Scan, Store, StoreKind};
use std::sync::Arc;

/// A key and its value, both owned by the caller.
pub type Row = (Vec<u8>, Vec<u8>);

/// Upper bounds for a single batch of edits. Observations and existing
/// changes can consume part of these allowances. Actual admission also
/// depends on the group format, available memory and storage space.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct BatchLimits {
    /// Maximum count of distinct edited keys and unresolved appends.
    pub edits: usize,
    /// Maximum charge including private edits and observations.
    pub bytes: usize,
}

/// A stable snapshot across all stores. Writers use this same read interface
/// with their pending edits layered on top. Cursors borrow their transaction.
#[must_use = "a read transaction protects its snapshot until dropped or expired"]
pub struct ReadTransaction {
    pub(crate) disk: Option<(crate::format::Block, usize, u64)>,
    pub(crate) lease: Lease,
    pub(crate) seq: u64,
    pub(crate) stable: bool,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) catalog_epoch: u64,
    pub(crate) pending: Option<Box<Pending>>,
    pub(crate) private: Option<Tree>,
    pub(crate) closed: bool,
}

impl ReadTransaction {
    /// Per-batch bounds for this database opening. Useful for limiting the
    /// temporary work of encoding records or updating secondary indexes.
    pub fn batch_limits(&self) -> BatchLimits {
        let db = &self.lease.db;
        let options = &db.options;
        let staging = db.visible.read().unwrap().budget.staging_bytes;
        BatchLimits {
            edits: options.max_edits,
            bytes: options.transaction_bytes.min(staging),
        }
    }

    /// Identity of this database.
    pub fn database_id(&self) -> DatabaseId {
        self.lease.db.id
    }
    /// The last sequence included in the original snapshot, before private edits.
    pub fn sequence(&self) -> u64 {
        self.seq
    }

    /// A position suitable for restarting a durable export. Only present on
    /// a committed read snapshot known to be durable at registration.
    pub fn durable_position(&self) -> Option<Position> {
        self.stable.then_some(Position {
            database: self.database_id(),
            sequence: self.seq,
        })
    }

    #[inline]
    pub(crate) fn check(&self) -> Result<()> {
        if self.closed {
            return Err(Error::Invalid("closed transaction"));
        }
        self.lease.check(self.seq)
    }

    /// Get a byte store or journal by name at this snapshot.
    pub fn store(&self, name: &str) -> Result<Store> {
        self.check()?;
        self.catalog.get(name, None)
    }

    /// Open a store belonging to an extension. This deliberate escape hatch
    /// is a format guard for cooperating libraries, not an access check.
    pub fn managed_store(&self, name: &str, owner: &str) -> Result<Store> {
        self.check()?;
        self.catalog.get(name, Some(owner))
    }

    /// Names and roles of all stores, sorted by name.
    pub fn stores(&self) -> Result<impl Iterator<Item = (&str, StoreKind)>> {
        self.check()?;
        Ok(self.catalog.list())
    }

    pub(crate) fn checked_key(&self, store: &Store, key: &[u8]) -> Result<Bytes> {
        self.check()?;
        self.catalog.check(store)?;
        store.key(key)
    }

    /// Read an exact key. A present zero-length value differs from absence.
    pub fn get(&self, store: &Store, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        let mut value = Vec::new();
        Ok(self.get_into(store, key, &mut value)?.then_some(value))
    }

    /// Read a key into caller-provided storage. Clears the vector on absence.
    pub fn get_into(
        &self,
        store: &Store,
        key: impl AsRef<[u8]>,
        out: &mut Vec<u8>,
    ) -> Result<bool> {
        self.lookup(store, key.as_ref(), Some(out))
    }

    /// Test presence without copying a value or reading overflow data.
    pub fn contains_key(&self, store: &Store, key: impl AsRef<[u8]>) -> Result<bool> {
        self.lookup(store, key.as_ref(), None)
    }

    /// Look up keys in input order, retaining duplicates and misses.
    pub fn get_many<I, K>(&self, store: &Store, keys: I) -> Result<Vec<Option<Vec<u8>>>>
    where
        I: IntoIterator<Item = K>,
        K: AsRef<[u8]>,
    {
        self.check()?;
        self.catalog.check(store)?;
        keys.into_iter().map(|k| self.get(store, k)).collect()
    }

    fn lookup(&self, store: &Store, key: &[u8], mut out: Option<&mut Vec<u8>>) -> Result<bool> {
        if let Some(buf) = &mut out {
            buf.clear()
        }
        self.check()?;
        self.catalog.check(store)?;
        if let Some(p) = &self.pending {
            let key = store.key(key)?;
            if let Some(value) = p.changes.get(&key) {
                return Ok(copy(value.as_deref(), out));
            }
            p.observe(&key)?;
            return self.lookup_internal(&key, out);
        }
        store.with_key(key, |k| self.lookup_internal(k, out))
    }

    fn lookup_internal(&self, key: &[u8], out: Option<&mut Vec<u8>>) -> Result<bool> {
        self.with_tree(
            |history| history.and_then(|h| h.prior(self.seq, key)).cloned(),
            |tree, pager, old| match old {
                Some(value) => Ok(copy(value.as_deref(), out)),
                None => tree.lookup(pager, key, out),
            },
        )
    }

    /// Return the first pair in the requested direction, respecting a zero limit.
    pub fn seek(&self, store: &Store, mut scan: Scan) -> Result<Option<Row>> {
        scan.limit = Some(scan.limit.unwrap_or(1).min(1));
        self.cursor(store, scan)?.next().transpose()
    }

    /// Stream pairs in a bounded, restartable cursor. The database holds no
    /// page latch or borrowed frame while the application processes a row.
    pub fn cursor(&self, store: &Store, scan: Scan) -> Result<Cursor<'_>> {
        Cursor::new(self, store, scan, false)
    }

    /// Stream only keys. Overflow values are skipped.
    pub fn key_cursor(&self, store: &Store, scan: Scan) -> Result<KeyCursor<'_>> {
        Ok(KeyCursor(Cursor::new(self, store, scan, true)?))
    }

    /// Collect the selected pairs. Use [Self::cursor] for a large result.
    pub fn scan(&self, store: &Store, scan: Scan) -> Result<Vec<Row>> {
        let mut cursor = self.cursor(store, scan)?;
        if cursor.remaining == 0 || self.pending.is_some() {
            return cursor.collect();
        }
        let mut rows = cursor.fetch()?;
        cursor.remaining -= rows.len();
        for (k, _) in &mut rows {
            k.drain(..16);
        }
        if cursor.remaining != 0 && !cursor.exhausted {
            for row in cursor {
                rows.push(row?);
            }
        }
        self.check()?;
        Ok(rows)
    }

    /// Collect only the keys. Use [Self::key_cursor] for a large result.
    pub fn keys(&self, store: &Store, scan: Scan) -> Result<Vec<Vec<u8>>> {
        self.key_cursor(store, scan)?.collect()
    }

    /// Read a journal strictly after an earlier durable boundary. Checks the
    /// database and sequence. The application owns journal identity, retention
    /// and detection of trimmed history.
    pub fn since(&self, journal: &Store, position: Position) -> Result<Cursor<'_>> {
        if self.durable_position().is_none()
            || self.database_id() != position.database()
            || self.seq < position.sequence()
            || journal.kind() != StoreKind::Journal
        {
            return Err(Error::Invalid("journal resume position"));
        }
        self.cursor(journal, Scan::range(position.after()..))
    }

    // Capture a coherent logical view before dropping the publication
    // guard. Only the physical bank pin spans disk waits. An expiry can
    // reclaim history, but it cannot reclaim the root or the shadow values
    // already owned by this call.
    fn with_tree<P, T>(
        &self,
        prepare: impl FnOnce(Option<&History>) -> P,
        read: impl FnOnce(&Tree, &Pager, P) -> Result<T>,
    ) -> Result<T> {
        let db = &self.lease.db;
        let on_error = |e: &Error| {
            // Maintenance views may share pages with the public root.
            // A failed integrity check invalidates either view.
            if matches!(e, Error::Corrupt(_)) {
                db.stop();
            }
        };
        if let Some(tree) = &self.private {
            self.check()?;
            return read(tree, &db.pager, prepare(None)).inspect_err(on_error);
        }
        // A fully checkpointed snapshot needs no history until its pages
        // can be reused. Drop a stale pin before taking publication access.
        if let Some((root, bank, generation)) = self.disk
            && let Some(_pin) = db.pager.pin_if_current(bank, generation)
        {
            self.check()?;
            return read(&Tree::from_disk(Some(root)), &db.pager, prepare(None))
                .inspect_err(on_error);
        }
        let current = db.visible.read().unwrap();
        self.check()?;
        let history = (current.seq != self.seq).then_some(&current.history);
        let prepared = prepare(history);
        if !db.persistent {
            return read(&current.tree, &db.pager, prepared).inspect_err(on_error);
        }
        // Declared before the pin, so freed after it. This can be the last
        // reference to a tree that a checkpoint replaced. Freeing it takes
        // milliseconds, and the publisher waits for every pin.
        let tree = current.tree.clone();
        let _pin = db.pager.pin(current.bank);
        drop(current);
        read(&tree, &db.pager, prepared).inspect_err(on_error)
    }

    pub(crate) fn chunk(&self, range: &Interval, chunk: Chunk) -> Result<Batch> {
        let own: Option<&Changes> = self
            .pending
            .as_ref()
            .map(|p| &p.changes)
            .filter(|c| !c.is_empty());
        self.with_tree(
            |history| merge::prepare(history.map(|h| (h, self.seq)), own, range, chunk),
            |tree, pager, window| window.read(tree, pager),
        )
    }
}

fn copy(bytes: Option<&[u8]>, out: Option<&mut Vec<u8>>) -> bool {
    if let (Some(buf), Some(bytes)) = (out, bytes) {
        buf.extend_from_slice(bytes)
    }
    bytes.is_some()
}

/// Ordered snapshot iterator. Once exhausted or failed, stays exhausted.
#[must_use = "the range is read only as the cursor advances"]
pub struct Cursor<'a> {
    txn: &'a ReadTransaction,
    original: Interval,
    range: Interval,
    reverse: bool,
    keys_only: bool,
    remaining: usize,
    buffer: std::vec::IntoIter<Row>,
    exhausted: bool,
    observation: Option<usize>,
}

impl<'a> Cursor<'a> {
    fn new(txn: &'a ReadTransaction, store: &Store, scan: Scan, keys_only: bool) -> Result<Self> {
        txn.check()?;
        txn.catalog.check(store)?;
        let range = scan.internal(&store.id())?;
        Ok(Self {
            txn,
            original: if txn.pending.as_ref().is_some_and(|p| p.tracks()) {
                range.clone()
            } else {
                Interval::default()
            },
            range,
            reverse: scan.reversed,
            keys_only,
            remaining: scan.limit.unwrap_or(usize::MAX),
            buffer: Vec::new().into_iter(),
            exhausted: false,
            observation: None,
        })
    }

    #[inline]
    fn take_next(&mut self) -> Result<Option<Row>> {
        self.txn.check()?;
        let tracker = self.txn.pending.as_ref().filter(|p| p.tracks());
        loop {
            if let Some((mut key, value)) = self.buffer.next() {
                if let Some(p) = tracker {
                    let span = self.original.through(key.as_slice().into(), self.reverse);
                    p.observe_span(&mut self.observation, span)?;
                }
                self.remaining -= 1;
                // The observation owns its internal key. Reuse the
                // buffered allocation for the application key.
                key.drain(..16);
                return Ok(Some((key, value)));
            }
            if self.exhausted {
                if let Some(p) = tracker {
                    p.observe_span(&mut self.observation, self.original.clone())?
                }
                return Ok(None);
            }
            self.buffer = self.fetch()?.into_iter();
        }
    }

    fn fetch(&mut self) -> Result<Vec<Row>> {
        let chunk = Chunk {
            reverse: self.reverse,
            keys_only: self.keys_only,
            rows: self.remaining.min(128),
            bytes: 128 << 10,
        };
        let batch = self.txn.chunk(&self.range, chunk)?;
        if let Some(last) = batch.resume {
            self.range.advance(last, self.reverse);
        } else {
            self.exhausted = true
        }
        Ok(batch.rows)
    }
}

impl Iterator for Cursor<'_> {
    type Item = Result<Row>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        match self.take_next() {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => {
                self.remaining = 0;
                None
            }
            Err(e) => {
                self.remaining = 0;
                Some(Err(e))
            }
        }
    }
}
impl std::iter::FusedIterator for Cursor<'_> {}

/// Ordered keys without the value payload.
#[must_use = "the range is read only as the cursor advances"]
pub struct KeyCursor<'a>(Cursor<'a>);
impl Iterator for KeyCursor<'_> {
    type Item = Result<Vec<u8>>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|r| r.map(|(k, _)| k))
    }
}
impl std::iter::FusedIterator for KeyCursor<'_> {}
