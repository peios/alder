//! Store names are catalog keys. User rows begin with a random nonzero
//! generation, so an obsolete handle can never address a recreated store.
#[cfg(test)]
use crate::campaign::store_id as fresh_id;
#[cfg(not(test))]
use crate::format::fresh_id;
use crate::format::{Bytes, Id};
use crate::pager::Pager;
use crate::range::Interval;
use crate::tree::{Chunk, Tree};
use crate::{Error, Result};
use std::collections::BTreeSet;
use std::sync::Arc;

#[cfg(test)]
mod tests;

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

    fn charge(&self) -> usize {
        // One handle, one definition, the UTF-8 payloads and the Arc
        // counters for the definition and each separately allocated string.
        let counters = 2 * size_of::<usize>();
        size_of::<Self>()
            + size_of::<Definition>()
            + self.name().len()
            + 2 * counters
            + self.0.owner.as_ref().map_or(0, |s| s.len() + counters)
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

// A private catalog edit or a snapshot across a create should share
// unchanged stores. Clone one pointer per block, then just the affected
// blocks of handles. Every block except a sole block is at least 1/4 full.
const BLOCK: usize = 128;

// Snapshot registration changes the Arc count on every open and drop.
// Keep that traffic off the cache line containing the directory itself.
#[repr(align(64))]
#[derive(Default, Clone)]
pub(crate) struct Catalog {
    blocks: Vec<Arc<Vec<Store>>>,
    definitions: usize,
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
                if catalog
                    .blocks
                    .last()
                    .and_then(|b| b.last())
                    .is_some_and(|last| last.name() >= store.name())
                {
                    return Err(Error::Corrupt("unordered store catalog"));
                }
                if !ids.insert(store.id()) {
                    return Err(Error::Corrupt("duplicate store identity"));
                }
                catalog.insert(store);
            }
        }
        Ok(Arc::new(catalog))
    }

    pub(crate) fn bytes(&self) -> usize {
        self.definitions
            + self.blocks.len() * (size_of::<Vec<Store>>() + 2 * size_of::<usize>())
            + self.blocks.capacity() * size_of::<Arc<Vec<Store>>>()
    }

    // The final store name in each block is its inclusive upper bound.
    // New names above the last such bound extend the rightmost block.
    fn block(&self, name: &str) -> usize {
        let last = self.blocks.len() - 1;
        self.blocks[..last].partition_point(|b| b.last().unwrap().name() < name)
    }

    fn lookup(&self, name: &str) -> Option<&Store> {
        let block = match self.blocks.as_slice() {
            [] => return None,
            [single] => single,
            _ => &self.blocks[self.block(name)],
        };
        block
            .binary_search_by(|s| s.name().cmp(name))
            .ok()
            .map(|i| &block[i])
    }

    pub(crate) fn check(&self, store: &Store) -> Result<()> {
        // In small catalogs a handle check need not dereference any names.
        let same = |s: &Store| Arc::ptr_eq(&s.0, &store.0);
        let present = match self.blocks.as_slice() {
            [block] if block.len() <= 8 => block.iter().any(same),
            _ => self.lookup(store.name()).is_some_and(same),
        };
        if present {
            Ok(())
        } else {
            Err(Error::StaleHandle)
        }
    }

    pub(crate) fn get(&self, name: &str, owner: Option<&str>) -> Result<Store> {
        let store = self.lookup(name).ok_or(Error::NotFound)?;
        if store.0.owner.as_deref() != owner {
            return Err(Error::Managed);
        }
        Ok(store.clone())
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.lookup(name).is_some()
    }

    pub(crate) fn insert(&mut self, store: Store) {
        self.definitions += store.charge();
        if self.blocks.is_empty() {
            self.blocks.push(Arc::new(vec![store]));
            return;
        }
        let b = self.block(store.name());
        let block = Arc::make_mut(&mut self.blocks[b]);
        let i = block.partition_point(|other| other.name() < store.name());
        debug_assert!(
            block
                .get(i)
                .is_none_or(|other| other.name() != store.name())
        );
        block.insert(i, store);
        self.split_if_full(b);
    }

    fn split_if_full(&mut self, b: usize) {
        let len = self.blocks[b].len();
        if len > BLOCK {
            let tail = Arc::make_mut(&mut self.blocks[b]).split_off(len / 2);
            self.blocks.insert(b + 1, Arc::new(tail));
        }
    }

    pub(crate) fn remove(&mut self, store: &Store) {
        let b = self.block(store.name());
        let block = Arc::make_mut(&mut self.blocks[b]);
        let index = block
            .binary_search_by(|s| s.name().cmp(store.name()))
            .unwrap();
        self.definitions -= block.remove(index).charge();
        let n = block.len();
        if n == 0 {
            self.blocks.remove(b);
        } else if n < BLOCK / 4 && self.blocks.len() > 1 {
            // Combine with one neighbor and divide again only if necessary.
            let left = b.min(self.blocks.len() - 2);
            let right = Arc::unwrap_or_clone(self.blocks.remove(left + 1));
            Arc::make_mut(&mut self.blocks[left]).extend(right);
            self.split_if_full(left);
        }
        if self.blocks.len() < self.blocks.capacity() / 4 {
            self.blocks.shrink_to_fit();
        }
    }

    pub(crate) fn list(&self) -> impl Iterator<Item = (&str, StoreKind)> {
        self.blocks
            .iter()
            .flat_map(|block| block.iter())
            .map(|s| (s.name(), s.kind()))
    }
}
