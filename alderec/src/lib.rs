//! Optional typed records on top of [Alder](alder).
//!
//! A collection uses one managed store. Its rows and secondary indexes change
//! in the caller's transaction alongside other collections, byte stores and
//! journals. It has no independent writer, cache or log.
//!
//! The record format and API are experimental. Keep recoverable source data.

#![deny(unsafe_code)]

mod change;
mod check;
mod error;
mod join;
mod key;
mod layout;
mod migrate;
mod query;

pub use alder::Scan;
pub use change::{Change, Entries};
pub use check::Verification;
pub use error::{Error, Result};
pub use join::Matches;
pub use key::{Key, KeyError, KeyReader};
pub use layout::Index;
pub use query::{IndexCursor, IndexEntry, Query, Records};

use alder::{ReadTransaction, Store, Transaction};
use std::marker::PhantomData;

/// A durable mapping between an application record and bytes.
///
/// Keep the key, codec and index extraction deterministic. The stored key is
/// passed separately to the decoder so it need not be repeated in the value.
/// The result of decoding must produce the same key and index entries.
/// Test the round trip before storing real records. Writes do not decode
/// their own output. An unreadable record with indexes also prevents a
/// normal update or removal, since both depend on the old index entries.
pub trait Record: Sized + 'static {
    /// Stable, versioned identifier of the application format, such as
    /// `example.contacts/1`. Change it if an encoding or extractor changes.
    const FORMAT: &'static str;

    /// Ordered declarations. Their names, order, widths and uniqueness are
    /// part of the format. A list with no entries is valid.
    const INDEXES: &'static [Index<Self>] = &[];

    /// The stable, byte-ordered identity of this row, unique in its collection.
    fn primary_key(&self) -> impl AsRef<[u8]>;

    /// Encode the stored value. Empty values are allowed.
    fn encode(&self) -> Result<Vec<u8>>;

    /// Decode a row. Return an error on malformed or incompatible input.
    fn decode(primary_key: &[u8], value: &[u8]) -> Result<Self>;
}

/// A typed handle to one generation of a collection. It can be reused in
/// later transactions on the same opening, including maintenance batches.
pub struct Collection<R> {
    store: Store,
    marker: PhantomData<fn() -> R>,
}

impl<R> Clone for Collection<R> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            marker: PhantomData,
        }
    }
}

impl<R> std::fmt::Debug for Collection<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Collection")
            .field("name", &self.store.name())
            .field("id", &self.store.id())
            .finish()
    }
}

impl<R: Record> Collection<R> {
    /// Create an empty collection and all of its indexes in one catalog edit.
    pub fn create<M>(tx: &mut Transaction<M>, name: &str) -> Result<Self> {
        let store = tx.create_managed(name, &layout::owner::<R>()?)?;
        Ok(Self {
            store,
            marker: PhantomData,
        })
    }

    /// Open an existing collection. Reject a different format or index declaration.
    pub fn open(tx: &ReadTransaction, name: &str) -> Result<Self> {
        let store = tx
            .managed_store(name, &layout::owner::<R>()?)
            .map_err(|e| match e {
                alder::Error::Managed => Error::WrongFormat,
                other => other.into(),
            })?;
        Ok(Self {
            store,
            marker: PhantomData,
        })
    }

    /// The catalog name of this collection.
    pub fn name(&self) -> &str {
        self.store.name()
    }

    /// Stable identity of this generation within the database.
    pub fn id(&self) -> [u8; 16] {
        self.store.id()
    }

    /// Drop this collection, including its indexes. The whole deletion
    /// must fit the current batch.
    pub fn drop_collection<M>(&self, tx: &mut Transaction<M>) -> Result<()> {
        tx.drop_store(&self.store)?;
        Ok(())
    }

    /// Look up a record by primary key, in the caller's transaction.
    pub fn get(&self, tx: &ReadTransaction, key: impl AsRef<[u8]>) -> Result<Option<R>> {
        let key = key.as_ref();
        tx.get(&self.store, layout::primary(key)?)?
            .map(|v| decode(key, &v))
            .transpose()
    }

    /// Check a primary key without reading the stored value.
    pub fn contains(&self, tx: &ReadTransaction, key: impl AsRef<[u8]>) -> Result<bool> {
        Ok(tx.contains_key(&self.store, layout::primary(key.as_ref())?)?)
    }

    /// Fetch records in input order, including repeated keys and misses.
    pub fn get_many<I, K>(&self, tx: &ReadTransaction, keys: I) -> Result<Vec<Option<R>>>
    where
        I: IntoIterator<Item = K>,
        K: AsRef<[u8]>,
    {
        let keys = keys
            .into_iter()
            .map(|k| layout::primary(k.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let rows = tx.get_many(&self.store, &keys)?;
        keys.into_iter()
            .zip(rows)
            .map(|(k, v)| v.map(|v| decode(&k[2..], &v)).transpose())
            .collect()
    }
}

fn decode<R: Record>(key: &[u8], value: &[u8]) -> Result<R> {
    let record = R::decode(key, value)?;
    if record.primary_key().as_ref() != key {
        return Err(Error::Malformed(
            "decoded primary key differs from the stored key",
        ));
    }
    Ok(record)
}
