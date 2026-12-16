//! Store names are catalog keys. User rows begin with a random nonzero
//! generation, so an obsolete handle can never address a recreated store.
use crate::format::{Bytes, Id, fresh_id};
use crate::pager::Pager;
use crate::range::Interval;
use crate::tree::{Chunk, Tree};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const CATALOG: Id = [0; 16];
const MAX_NAME: usize = 1024;

/// Role of a named ordered store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreKind {
    /// Arbitrary ordered keys and values.
    Bytes,
    /// Keys are assigned to appends in commit order. Entries can be erased.
    Journal,
    /// Opened explicitly by the named higher-level format.
    Managed,
}

/// A cheap, cloneable handle to one store generation in one database opening.
#[derive(Debug, Clone)]
pub struct Store(Arc<Definition>);

#[derive(Debug)]
struct Definition {
    name: Arc<str>,
    generation: Id,
    kind: StoreKind,
    owner: Option<Arc<str>>,
}

impl Store {
    /// The name at which the store was created.
    pub fn name(&self) -> &str {
        &self.0.name
    }
    /// The store's write policy.
    pub fn kind(&self) -> StoreKind {
        self.0.kind
    }
    /// Stable generation of this store. A drop followed by recreation assigns
    /// a different value. Check both database and store identities in a feed.
    pub fn id(&self) -> [u8; 16] {
        self.0.generation
    }

    pub(crate) fn key(&self, k: &[u8]) -> Result<Bytes> {
        self.with_key(k, |k| Ok(Arc::from(k)))
    }

    /// Point reads borrow a complete internal key on the stack. For
    /// writes, convert that same slice directly to an owned key once.
    pub(crate) fn with_key<T>(&self, k: &[u8], f: impl FnOnce(&[u8]) -> Result<T>) -> Result<T> {
        if k.len() > crate::MAX_KEY_SIZE {
            return Err(Error::Limit("key size"));
        }
        let len = 16 + k.len();
        let mut space = [0; 128];
        let Some(key) = space.get_mut(..len) else {
            let mut large = Vec::with_capacity(len);
            large.extend_from_slice(&self.id());
            large.extend_from_slice(k);
            return f(&large);
        };
        key[..16].copy_from_slice(&self.id());
        key[16..].copy_from_slice(k);
        f(key)
    }

    pub(crate) fn catalog_key(&self) -> Bytes {
        join(CATALOG, self.name().as_bytes())
    }

    pub(crate) fn encoded(&self) -> Bytes {
        let mut value = Vec::with_capacity(17 + self.0.owner.as_ref().map_or(0, |s| s.len()));
        value.extend_from_slice(&self.id());
        value.push(match self.kind() {
            StoreKind::Bytes => 0,
            StoreKind::Journal => 1,
            StoreKind::Managed => 2,
        });
        if let Some(owner) = &self.0.owner {
            value.extend_from_slice(owner.as_bytes())
        }
        value.into()
    }

    pub(crate) fn fresh(name: &str, kind: StoreKind, owner: Option<&str>) -> Result<Self> {
        if !valid(name)
            || owner.is_some_and(|s| !valid(s))
            || (kind == StoreKind::Managed) != owner.is_some()
        {
            return Err(Error::Invalid(
                "store name or manager (1..1024 UTF-8 bytes)",
            ));
        }
        Ok(Self(Arc::new(Definition {
            name: name.into(),
            generation: fresh_id()?,
            kind,
            owner: owner.map(Into::into),
        })))
    }

    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        let bad = Error::Corrupt("invalid store catalog entry");
        if key.len() < 16 || value.len() < 17 {
            return Err(bad);
        }
        let name = std::str::from_utf8(&key[16..]).ok().filter(|s| valid(s));
        let generation = value[..16].try_into().unwrap();
        let (kind, owner) = match (value[16], &value[17..]) {
            (0, []) => (StoreKind::Bytes, None),
            (1, []) => (StoreKind::Journal, None),
            (2, s) => match std::str::from_utf8(s).ok().filter(|s| valid(s)) {
                Some(s) => (StoreKind::Managed, Some(s.into())),
                None => return Err(bad),
            },
            _ => return Err(bad),
        };
        if generation == CATALOG {
            return Err(bad);
        }
        Ok(Self(Arc::new(Definition {
            name: name.ok_or(bad)?.into(),
            generation,
            kind,
            owner,
        })))
    }
}

fn valid(s: &str) -> bool {
    !s.is_empty() && s.len() <= MAX_NAME
}

pub(crate) fn join(id: Id, suffix: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(16 + suffix.len());
    out.extend_from_slice(&id);
    out.extend_from_slice(suffix);
    out.into()
}

#[derive(Default, Clone)]
pub(crate) struct Catalog {
    entries: BTreeMap<Arc<str>, Store>,
}

impl Catalog {
    pub(crate) fn load(tree: &Tree, pager: &Pager) -> Result<Arc<Catalog>> {
        let mut catalog = Self::default();
        let mut ids = BTreeSet::new();
        let mut range = Interval::prefix(&CATALOG);
        let chunk = Chunk {
            reverse: false,
            keys_only: false,
            rows: 256,
            bytes: 256 << 10,
        };
        loop {
            let rows = tree.scan(pager, &range, chunk)?;
            let Some((key, _)) = rows.last() else { break };
            range.advance(key.as_slice().into(), false);
            for (key, value) in rows {
                let store = Store::decode(&key, &value)?;
                if !ids.insert(store.id()) {
                    return Err(Error::Corrupt("duplicate store identity"));
                }
                catalog.insert(store);
            }
        }
        Ok(Arc::new(catalog))
    }

    pub(crate) fn check(&self, store: &Store) -> Result<()> {
        if self
            .entries
            .get(store.name())
            .is_some_and(|s| Arc::ptr_eq(&s.0, &store.0))
        {
            Ok(())
        } else {
            Err(Error::StaleHandle)
        }
    }

    pub(crate) fn get(&self, name: &str, owner: Option<&str>) -> Result<Store> {
        let store = self.entries.get(name).ok_or(Error::NotFound)?;
        if store.0.owner.as_deref() != owner {
            return Err(Error::Managed);
        }
        Ok(store.clone())
    }
    pub(crate) fn has(&self, name: &str) -> bool {
        self.entries.contains_key(name)
    }
    pub(crate) fn insert(&mut self, store: Store) {
        self.entries.insert(store.0.name.clone(), store);
    }
    pub(crate) fn remove(&mut self, store: &Store) {
        self.entries.remove(store.name());
    }
    pub(crate) fn list(&self) -> impl Iterator<Item = (&str, StoreKind)> {
        self.entries.values().map(|s| (s.name(), s.kind()))
    }
}
