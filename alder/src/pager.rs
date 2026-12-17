//! Cache only immutable blocks identified by the complete on-disk reference.
//! A stale reader cannot put the former contents of a reused slot into a new view.
mod epoch;
mod prefetch;
pub(crate) use prefetch::{Input, Prefetch};
#[cfg(test)]
mod tests;
use crate::device::{Device, FileId};
use crate::format::{Block, hash};
use crate::page::{Page, SIZE};
use crate::{Error, Result};
use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, Weak};

/// Covers a frame, its Arc, clock entry and hash table allocation estimate.
const FRAME_COST: usize = SIZE + 256;
const SHARDS: usize = 32;

pub(crate) trait Sink {
    fn put(&mut self, bytes: &[u8; SIZE]) -> Result<Block>;

    /// Record a freshly packed tree page under the exact reference used
    /// by its parent. Blob writes never enter the page cache here.
    fn put_page(&mut self, page: &Page, height: u8) -> Result<Block> {
        let at = Block {
            height,
            ..self.put(page.bytes())?
        };
        self.sealed(at, page);
        Ok(at)
    }

    fn sealed(&self, _at: Block, _page: &Page) {}
}

/// Separate the allocation containing the bytes from its weak control
/// block. Hints on parked threads cannot keep a page or a file alive.
pub(crate) struct Cached {
    page: Box<Page>,
    owner: Arc<()>,
    recent: AtomicBool,
    resident: AtomicBool,
}

impl Deref for Cached {
    type Target = Page;

    fn deref(&self) -> &Page {
        &self.page
    }
}

impl Cached {
    fn touch(&self) {
        if !self.recent.load(Relaxed) {
            self.recent.store(true, Relaxed);
        }
    }
}

// Repeatedly taking the same lock to find the root serializes otherwise
// independent readers. Try the last four upper levels first. Hints may
// miss, be evicted, collide, or refer to another open database.
struct Hint(Block, Weak<Cached>);
const LOW_HINTS: usize = 32;
const LEVELS: usize = LOW_HINTS + 4;
static NEXT: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static HINTS: RefCell<[Option<Hint>; LEVELS]> = const { RefCell::new([const {None}; LEVELS]) };
    static STRIPE: usize = NEXT.fetch_add(1, Relaxed) % SHARDS;
}

#[repr(align(64))]
#[derive(Default)]
struct Shard {
    clock: Mutex<Clock>,
    hits: AtomicU64,
    pins: [RwLock<()>; 2],
}

#[derive(Default)]
struct Clock {
    // A slot locates a candidate. Only an exact match including the type
    // and digest is a hit. The hand advances on demand misses only.
    index: HashMap<u64, usize>,
    pages: Vec<(Block, Entry)>,
    hand: usize,
    capacity: usize,
}

enum Entry {
    Page(Arc<Cached>),
    Value {
        bytes: Arc<[u8; SIZE]>,
        recent: bool,
    },
}

impl Drop for Entry {
    fn drop(&mut self) {
        if let Self::Page(page) = self {
            page.resident.store(false, Relaxed);
        }
    }
}

impl Clock {
    fn get(&self, at: Block) -> Option<Arc<Cached>> {
        let (id, Entry::Page(page)) = &self.pages[*self.index.get(&at.slot)?] else {
            return None;
        };
        if *id != at {
            return None;
        }
        page.touch();
        Some(page.clone())
    }

    fn value(&mut self, at: Block) -> Option<Arc<[u8; SIZE]>> {
        let (id, Entry::Value { bytes, recent }) = &mut self.pages[*self.index.get(&at.slot)?]
        else {
            return None;
        };
        if *id != at {
            return None;
        }
        *recent = true;
        Some(bytes.clone())
    }

    fn install(&mut self, at: Block, entry: Entry) {
        if self.capacity == 0 {
            return;
        }
        if let Entry::Page(page) = &entry {
            page.resident.store(true, Relaxed);
        }
        if let Some(&i) = self.index.get(&at.slot) {
            if self.pages[i].0 != at {
                self.pages[i] = (at, entry);
            }
        } else if self.pages.len() < self.capacity {
            self.index.insert(at.slot, self.pages.len());
            self.pages.push((at, entry));
        } else {
            let i = self.victim();
            self.index.remove(&self.pages[i].0.slot);
            self.index.insert(at.slot, i);
            self.pages[i] = (at, entry);
        }
    }

    /// A checkpoint can take spare capacity or replace a recycled slot.
    /// Never evict an unrelated page for speculative work.
    fn offer(&mut self, at: Block, make: impl FnOnce() -> Arc<Cached>) {
        if self.pages.len() < self.capacity || self.index.contains_key(&at.slot) {
            self.install(at, Entry::Page(make()));
        }
    }

    /// Concurrent hint hits can set recent without the shard lock.
    /// Give each entry at most one second chance on a miss.
    fn victim(&mut self) -> usize {
        for _ in 0..self.pages.len() {
            let i = self.hand;
            self.hand = if i + 1 == self.pages.len() { 0 } else { i + 1 };
            let recent = match &mut self.pages[i].1 {
                Entry::Page(page) => page.recent.swap(false, Relaxed),
                Entry::Value { recent, .. } => std::mem::take(recent),
            };
            if !recent {
                return i;
            }
        }
        let i = self.hand;
        self.hand = if i + 1 == self.pages.len() { 0 } else { i + 1 };
        i
    }

    fn retire(&mut self, slot: u64) {
        if let Some(i) = self.index.remove(&slot) {
            self.pages.swap_remove(i);
            if i != self.pages.len() {
                *self.index.get_mut(&self.pages[i].0.slot).unwrap() = i;
            }
            if self.hand >= self.pages.len() {
                self.hand = 0;
            }
        }
    }

    fn resize(&mut self, count: usize) {
        if count < self.capacity {
            while self.pages.len() > count {
                let i = if count == 0 {
                    self.pages.len() - 1
                } else {
                    self.victim()
                };
                self.retire(self.pages[i].0.slot);
            }
            self.pages.shrink_to_fit();
            self.index.shrink_to_fit();
        }
        self.capacity = count;
    }
}

pub(crate) struct Pager {
    epoch: epoch::Epoch,
    file: Option<Arc<dyn Device>>,
    shards: Box<[Shard]>,
    owner: Arc<()>,
    reads: AtomicU64,
    cached: AtomicBool,
    prefetches: Arc<AtomicUsize>,
}

impl Pager {
    pub(crate) fn generation(&self) -> u64 {
        self.epoch.current()
    }

    fn stripe(&self, bank: usize) -> &RwLock<()> {
        &self.shards[STRIPE.with(|i| *i)].pins[bank]
    }

    /// Pin the current physical root under publication read access. A
    /// pin spans one operation. Never reacquire publication access while
    /// pinned. Only file-backed databases have physical slots.
    pub(crate) fn pin(&self, bank: usize) -> RwLockReadGuard<'_, ()> {
        self.stripe(bank).read().unwrap()
    }

    /// A previously observed clean root needs a checked pin instead.
    pub(crate) fn pin_if_current(
        &self,
        bank: usize,
        epoch: u64,
    ) -> Option<RwLockReadGuard<'_, ()>> {
        self.epoch.pin(self.stripe(bank), epoch)
    }

    /// The publisher switched banks under exclusive publication access.
    /// Invalidate cached roots and wait out prior operations before reuse.
    pub(crate) fn drain(&self, bank: usize) {
        self.epoch
            .drain(self.shards.iter().map(|s| &s.pins[bank]), true);
    }

    /// Maintenance has closed admission and holds publication access.
    /// A read may still be in flight even after its lease has expired.
    pub(crate) fn drained(&self, bank: usize) -> bool {
        self.epoch
            .drain(self.shards.iter().map(|s| &s.pins[bank]), false)
    }

    pub(crate) fn new(file: Option<Arc<dyn Device>>, capacity: usize) -> Self {
        let n = if file.is_some() { SHARDS } else { 0 };
        let pager = Self {
            epoch: epoch::Epoch::default(),
            file,
            shards: (0..n).map(|_| Shard::default()).collect(),
            owner: Arc::new(()),
            reads: AtomicU64::new(0),
            cached: AtomicBool::new(false),
            prefetches: Arc::default(),
        };
        pager.resize(capacity);
        pager
    }

    pub(crate) fn resize(&self, bytes: usize) {
        let n = bytes / FRAME_COST;
        self.cached.store(n > 0, Relaxed);
        for (i, shard) in self.shards.iter().enumerate() {
            shard
                .clock
                .lock()
                .unwrap()
                .resize(n / SHARDS + usize::from(i < n % SHARDS));
        }
    }

    pub(crate) fn has_cache(&self) -> bool {
        self.cached.load(Relaxed)
    }

    pub(crate) fn prefetch_full(&self) -> bool {
        self.prefetch_count() >= prefetch::MAX_FRAMES
    }

    pub(crate) fn prefetch_count(&self) -> usize {
        self.prefetches.load(Relaxed)
    }

    pub(crate) fn stats(&self) -> (usize, u64, u64) {
        let frames: usize = self
            .shards
            .iter()
            .map(|s| s.clock.lock().unwrap().pages.len())
            .sum();
        (
            frames * FRAME_COST,
            self.reads.load(Relaxed),
            self.shards
                .iter()
                .fold(0u64, |sum, s| sum.wrapping_add(s.hits.load(Relaxed))),
        )
    }

    pub(crate) fn fetch(&self, at: Block) -> Result<Arc<Cached>> {
        if at.height == 0 {
            return Err(Error::Corrupt("overflow pointer used for a tree node"));
        }
        let Some(shard) = self.shards.get(at.slot as usize % SHARDS) else {
            return Err(Error::Corrupt("persistent reference in a memory database"));
        };
        let level = if at.height == 2 {
            at.slot as usize % LOW_HINTS
        } else {
            LOW_HINTS + (at.height as usize % 4)
        };
        let hint = at.height > 1;
        if hint
            && let Ok(Some(hit)) = HINTS.try_with(|hints| {
                let hints = hints.borrow();
                let Hint(block, weak) = hints[level].as_ref()?;
                if *block != at {
                    return None;
                }
                let hit = weak.upgrade()?;
                (Arc::ptr_eq(&self.owner, &hit.owner) && hit.resident.load(Relaxed)).then_some(hit)
            })
        {
            hit.touch();
            STRIPE.with(|i| self.shards[*i].hits.fetch_add(1, Relaxed));
            return Ok(hit);
        }
        let candidate = shard.clock.lock().unwrap().get(at);
        if let Some(cached) = candidate {
            if hint {
                let _ = HINTS.try_with(|hints| {
                    hints.borrow_mut()[level] = Some(Hint(at, Arc::downgrade(&cached)));
                });
            }
            STRIPE.with(|i| self.shards[*i].hits.fetch_add(1, Relaxed));
            return Ok(cached);
        }
        // Never hold a shard lock while reading. Simultaneous misses for the
        // same block may make redundant reads, but can never publish a stale fill.
        let page = self.frame(
            Page::load(|b| self.load_into(at, b))?.ok_or(Error::Corrupt("invalid tree page"))?,
        );
        shard
            .clock
            .lock()
            .unwrap()
            .install(at, Entry::Page(page.clone()));
        Ok(page)
    }

    fn frame(&self, page: Box<Page>) -> Arc<Cached> {
        Arc::new(Cached {
            page,
            owner: self.owner.clone(),
            recent: AtomicBool::new(false),
            resident: AtomicBool::new(false),
        })
    }

    /// This is only a cache eviction. Physical protection is unchanged.
    /// A concurrent reader can finish using the old frame or refill it.
    pub(crate) fn retire(&self, slots: &[u64]) {
        for &slot in slots {
            let shard = &self.shards[slot as usize % SHARDS];
            shard.clock.lock().unwrap().retire(slot);
        }
    }

    pub(crate) fn frames(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.clock.lock().unwrap().capacity)
            .sum()
    }

    /// A cache hit can reuse the exact bytes that were written. The full
    /// reference includes both the slot and its digest, even on slot reuse.
    pub(crate) fn seed(&self, at: Block, page: &Page) {
        debug_assert_ne!(at.height, 0);
        if let Some(shard) = self.shards.get(at.slot as usize % SHARDS) {
            shard
                .clock
                .lock()
                .unwrap()
                .offer(at, || self.frame(Box::new(page.clone())));
        }
    }

    /// Admit only a one-block value reached by an actual value read.
    /// Inventory and retirement must still inspect the underlying device.
    pub(crate) fn value(&self, at: Block) -> Result<Arc<[u8; SIZE]>> {
        if at.height != 0 {
            return Err(Error::Corrupt("invalid blob pointer"));
        }
        let Some(shard) = self.shards.get(at.slot as usize % SHARDS) else {
            return Err(Error::Corrupt("persistent reference in a memory database"));
        };
        if let Some(bytes) = shard.clock.lock().unwrap().value(at) {
            shard.hits.fetch_add(1, Relaxed);
            return Ok(bytes);
        }
        let bytes = Arc::new(self.load(at)?);
        shard.clock.lock().unwrap().install(
            at,
            Entry::Value {
                bytes: bytes.clone(),
                recent: false,
            },
        );
        Ok(bytes)
    }

    pub(crate) fn load(&self, at: Block) -> Result<[u8; SIZE]> {
        let mut bytes = [0; SIZE];
        self.load_into(at, &mut bytes)?;
        Ok(bytes)
    }

    fn load_into(&self, at: Block, bytes: &mut [u8; SIZE]) -> Result<()> {
        let device = self
            .file
            .as_deref()
            .ok_or(Error::Corrupt("missing device"))?;
        device.read(FileId::Data, at.slot * SIZE as u64, bytes)?;
        self.reads.fetch_add(1, Relaxed);
        if hash(bytes) != at.digest {
            return Err(Error::Corrupt("block checksum mismatch"));
        }
        Ok(())
    }
}
