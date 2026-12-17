//! Mutations shared by ordinary and explicit maintenance transactions.
use crate::engine::Inner;
use crate::format::{Changes, MAX_VALUE};
use crate::pending::{Claim, Pending, cost};
use crate::read::ReadTransaction;
use crate::store::{Store, StoreKind};
use crate::{Durability, Error, Receipt, Result, Scan};
use std::ops::Deref;
use std::sync::Arc;

/// The write interface. Both modes also provide all [ReadTransaction] methods.
/// An ordinary transaction publishes through [WriteTransaction::commit].
/// Maintenance publishes all its batches through [crate::Maintenance::try_publish].
#[must_use = "dropping a transaction aborts its pending edits"]
pub struct Transaction<M> {
    pub(crate) read: ReadTransaction,
    pub(crate) mode: M,
}

/// Ordinary write mode. Construct through [crate::Database::write].
#[doc(hidden)]
pub struct Ordinary;

/// A private patch over a stable read snapshot. No database lock is held
/// during application work. Call [Self::commit] or drop it to abort.
pub type WriteTransaction = Transaction<Ordinary>;

impl<M> Deref for Transaction<M> {
    type Target = ReadTransaction;
    fn deref(&self) -> &Self::Target {
        &self.read
    }
}

impl<M> Transaction<M> {
    pub(crate) fn edits(&mut self) -> &mut Pending {
        self.read.pending.as_mut().unwrap()
    }

    /// Current per-transaction charge, including tracked observations.
    pub fn staged_bytes(&self) -> usize {
        self.read.pending.as_ref().map_or(0, |p| p.bytes())
    }

    /// Create a store with arbitrary byte keys and values.
    pub fn create_store(&mut self, name: &str) -> Result<Store> {
        self.create(name, StoreKind::Bytes, None)
    }

    /// Create a store whose keys are assigned by [Self::append].
    pub fn create_journal(&mut self, name: &str) -> Result<Store> {
        self.create(name, StoreKind::Journal, None)
    }

    /// Create a store for an extension with a stable format name. Ordinary
    /// store lookup will refuse it. A matching [ReadTransaction::managed_store]
    /// call opts in to the extension's maintenance obligations.
    pub fn create_managed(&mut self, name: &str, owner: &str) -> Result<Store> {
        self.create(name, StoreKind::Managed, Some(owner))
    }

    fn create(&mut self, name: &str, kind: StoreKind, owner: Option<&str>) -> Result<Store> {
        self.check()?;
        if self.catalog.has(name) {
            return Err(Error::AlreadyExists);
        }
        let store = Store::fresh(name, kind, owner)?;
        self.edits()
            .set(store.catalog_key(), Some(&store.encoded()))?;
        Arc::make_mut(&mut self.read.catalog).insert(store.clone());
        self.edits().catalog_changed = true;
        Ok(store)
    }

    /// Delete a store and its rows in this transaction. This operation must
    /// fit the ordinary edit limits. Clear a very large store in explicit
    /// maintenance batches before dropping its empty catalog entry. Drops
    /// conflict with new rows in this store under either isolation policy.
    ///
    /// Each deletion is charged to staging as the scan reaches it. Until the
    /// drop is merged, deletions of rows this transaction already staged are
    /// charged alongside those rows, so the drop can briefly need staging
    /// for its full size, not only its net change.
    pub fn drop_store(&mut self, store: &Store) -> Result<()> {
        self.check()?;
        self.catalog.check(store)?;
        if self.edits().appends.iter().any(|(id, _)| *id == store.id()) {
            return Err(Error::Invalid("store has pending appends"));
        }
        let key = store.catalog_key();
        let mut claim = Claim::new(&self.lease.db);
        claim.grow(cost(&key, None))?;
        let mut changes = Changes::from([(key.clone(), None)]);
        let budget = &self.lease.db.options;
        let mut charge = 0usize;
        for key in self.key_cursor(store, Scan::all())? {
            let k = store.key(&key?)?;
            let n = cost(&k, None);
            charge = charge.saturating_add(n);
            if changes.len() >= budget.max_edits || charge > budget.transaction_bytes {
                return Err(Error::Limit("drop store batch"));
            }
            claim.grow(n)?;
            changes.insert(k, None);
        }
        self.edits()
            .drop_store(changes, &mut claim, &key, store.id())?;
        Arc::make_mut(&mut self.read.catalog).remove(store);
        Ok(())
    }

    /// Insert or replace a row. Concurrent changes to this key conflict even
    /// when the application did not read the old value.
    pub fn put(
        &mut self,
        store: &Store,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<()> {
        check_put(store)?;
        let k = self.checked_key(store, key.as_ref())?;
        let value = checked(value.as_ref())?;
        self.edits().set(k, Some(value))
    }

    /// Stage a put only if the key is absent. The test is part of the transaction.
    pub fn insert(
        &mut self,
        store: &Store,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<bool> {
        check_put(store)?;
        let k = key.as_ref();
        if self.contains_key(store, k)? {
            return Ok(false);
        }
        self.put(store, k, value)?;
        Ok(true)
    }

    /// Delete a key, including from a journal. Deleting an absent key still
    /// counts as a write for conflicts.
    pub fn remove(&mut self, store: &Store, key: impl AsRef<[u8]>) -> Result<()> {
        let k = self.checked_key(store, key.as_ref())?;
        self.edits().set(k, None)
    }

    /// Compare against a value (or absence) and stage a replacement (or
    /// deletion) on success. A true result is provisional until commit.
    pub fn compare_exchange(
        &mut self,
        store: &Store,
        key: impl AsRef<[u8]>,
        expected: Option<&[u8]>,
        replacement: Option<&[u8]>,
    ) -> Result<bool> {
        let key = key.as_ref();
        if self.get(store, key)?.as_deref() != expected {
            return Ok(false);
        }
        match replacement {
            Some(value) => self.put(store, key, value)?,
            None => self.remove(store, key)?,
        }
        Ok(true)
    }

    /// Stage a bounded set of puts and deletes together. None deletes a key.
    /// Later edits of the same key override earlier ones. A failed batch
    /// leaves the previous patch intact, useful for maintaining indexes.
    ///
    /// Each edit is charged to staging before its value is copied, so a
    /// batch that does not fit is refused early. Until the batch is merged,
    /// edits of rows this transaction already staged are charged alongside
    /// those rows, so the batch can briefly need staging for its full size,
    /// not only its net change.
    pub fn apply<I, K, V>(&mut self, store: &Store, edits: I) -> Result<()>
    where
        I: IntoIterator<Item = (K, Option<V>)>,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.check()?;
        self.catalog.check(store)?;
        // Drops run in reverse order. Aborted batches must release the
        // rows before their credits become available to other writers.
        let mut claim = Claim::new(&self.lease.db);
        let mut patch = Changes::new();
        let mut charge = 0usize;
        let budget = &self.lease.db.options;
        for (key, value) in edits {
            let k = store.key(key.as_ref())?;
            let value = match &value {
                Some(value) => {
                    check_put(store)?;
                    Some(checked(value.as_ref())?)
                }
                None => None,
            };
            let n = cost(&k, value);
            charge = charge.saturating_add(n);
            if charge > budget.transaction_bytes {
                return Err(Error::Limit("edit batch"));
            }
            // A later edit of the same key returns the earlier one's credits.
            match patch.remove(&k) {
                Some(old) => {
                    let prior = cost(&k, old.as_deref());
                    drop(old);
                    claim.shrink(prior);
                }
                None if patch.len() >= budget.max_edits => {
                    return Err(Error::Limit("edit count"));
                }
                None => (),
            }
            claim.grow(n)?;
            patch.insert(k, value.map(Arc::from));
        }
        self.edits().apply(patch, &mut claim)
    }

    /// Queue a journal entry. Returns a transaction-wide ordinal for use
    /// with [Receipt::stamp]. Unresolved appends are invisible to a scan.
    pub fn append(&mut self, store: &Store, value: impl AsRef<[u8]>) -> Result<u32> {
        self.check()?;
        self.catalog.check(store)?;
        if store.kind() != StoreKind::Journal {
            return Err(Error::Invalid("append requires a journal"));
        }
        let value = checked(value.as_ref())?;
        self.edits().append(store.id(), value)
    }
}

fn check_put(store: &Store) -> Result<()> {
    if store.kind() == StoreKind::Journal {
        return Err(Error::Invalid("journal keys are assigned at commit"));
    }
    Ok(())
}

fn checked(v: &[u8]) -> Result<&[u8]> {
    if v.len() > MAX_VALUE {
        return Err(Error::Limit("value size"));
    }
    Ok(v)
}

impl Transaction<Ordinary> {
    /// Validate and publish using the database's default durability.
    /// Even an empty write transaction receives a sequence and can force
    /// a log flush. Drop the transaction if no validation or receipt is needed.
    pub fn commit(self) -> Result<Receipt> {
        let durability = self.lease.db.durability();
        self.commit_with(durability)
    }

    /// Validate and publish with a requested durability. A conflict requires
    /// a fresh transaction. Do not blindly retry an [Error::Indeterminate].
    pub fn commit_with(self, durability: Durability) -> Result<Receipt> {
        self.check()?;
        let db = self.lease.db.clone();
        if !db.persistent && durability != Durability::Volatile {
            return Err(Error::MemoryOnly);
        }
        Inner::submit(&db, self.read, durability, false)
    }

    /// Commit durably with permission to consume the data margin set by
    /// [crate::Database::set_space_reserve]. This request runs in its own
    /// group. All conflict, recovery space and memory checks still apply.
    /// Check [crate::Stats::space_available] afterwards and replenish as
    /// needed before relying on the same allowance for another operation.
    pub fn commit_using_reserve(self) -> Result<Receipt> {
        self.check()?;
        let db = self.lease.db.clone();
        if !db.persistent {
            return Err(Error::MemoryOnly);
        }
        Inner::submit(&db, self.read, Durability::Durable, true)
    }
}
