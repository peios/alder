//! Cache only immutable blocks identified by the complete on-disk reference.
//! A stale reader cannot put the former contents of a reused slot into a new view.
mod epoch;
mod prefetch;
pub(crate) use prefetch::{Input, Prefetch};
#[cfg(test)]
mod tests;
use crate::device::{Device, FileId};
use crate::format::{Block, hash};
use crate::page::{Page, SIZE, View};
use crate::{Error, Result};
use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, Weak};

/// Charge for the Arc, clock entry and hash table allocation estimate.
const OVERHEAD: usize = 256;
const FRAME_COST: usize = SIZE + OVERHEAD;
const SHARDS: usize = 32;
// Age on misses in this shard. Do not write to a hot shared cache line
// on every traversal of the root.
const CREDIT: u8 = 7;
const SAMPLE: usize = 8;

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

    fn sealed(&self, _at: Block, _page: &View) {}
}

/// Separate the allocation containing the bytes from its weak control
/// block. Hints on parked threads cannot keep a page or a file alive.
pub(crate) struct Cached {
    page: Box<View>,
    owner: Arc<()>,
    credit: AtomicU8,
    resident: AtomicBool,
}

impl Deref for Cached {
    type Target = View;

    fn deref(&self) -> &View {
        &self.page
    }
}

impl Cached {
    fn touch(&self) {
        if self.credit.load(Relaxed) != CREDIT {
            self.credit.store(CREDIT, Relaxed);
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
    cache: Mutex<Cache>,
    hits: AtomicU64,
    pins: [RwLock<()>; 2],
}

/// A small database may only ever use a handful of shards. Keep their
/// replacement state out of the idle cost, including after a full trim.
#[derive(Default)]
struct Cache {
    capacity: usize,
    active: Option<Box<Clock>>,
}

impl Cache {
    fn resize(&mut self, frames: usize) {
        self.capacity = frames;
        if frames == 0 {
            self.active = None;
        } else if let Some(clock) = &mut self.active {
            clock.resize(frames);
        }
    }

    fn for_fill(&mut self) -> Option<&mut Clock> {
        if self.capacity == 0 {
            return None;
        }
        Some(self.active.get_or_insert_with(|| {
            Box::new(Clock {
                capacity: self.capacity,
                ..Clock::default()
            })
        }))
    }
}

#[derive(Default)]
struct Clock {
    // A slot locates a candidate. Only an exact match including the type
    // and digest is a hit. The hand advances on demand misses only.
    index: HashMap<u64, usize>,
    pages: Vec<(Block, Entry)>,
    hand: usize,
    capacity: usize,
    used: usize,
    // A tag only influences eviction. No tag can satisfy a lookup.
    deferred: [u16; 16],
}

enum Entry {
    Page(Arc<Cached>),
    Value { bytes: Arc<[u8; SIZE]>, credit: u8 },
}

impl Entry {
    fn cost(&self) -> usize {
        match self {
            Self::Page(cached) => size_of_val(&*cached.page) + OVERHEAD,
            Self::Value { .. } => FRAME_COST,
        }
    }

    fn age(&mut self) -> u8 {
        match self {
            Self::Page(page) => {
                // A racing hint can refresh this estimate. Only the shard
                // lock controls membership, charges and eviction.
                let left = page.credit.load(Relaxed);
                if left > 0 {
                    page.credit.store(left - 1, Relaxed)
                }
                left
            }
            Self::Value { credit, .. } => std::mem::replace(credit, credit.saturating_sub(1)),
        }
    }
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
        let (id, Entry::Value { bytes, credit }) = &mut self.pages[*self.index.get(&at.slot)?]
        else {
            return None;
        };
        if *id != at {
            return None;
        }
        *credit = CREDIT;
        Some(bytes.clone())
    }

    fn available(&self) -> usize {
        self.capacity * FRAME_COST - self.used
    }

    fn install(&mut self, at: Block, entry: Entry) -> bool {
        if self.capacity == 0 {
            return false;
        }
        if let Some(&i) = self.index.get(&at.slot) {
            if self.pages[i].0 == at {
                return true;
            }
            self.retire(at.slot);
        }
        let cost = entry.cost();
        if cost > self.available() {
            // A single pass through cold pages should not sweep out the
            // entire working set. Give a returning miss a bounded way in
            // even when the old working set is still marked hot.
            let i = (at.slot as usize / SHARDS) % self.deferred.len();
            let tag = u16::from_le_bytes([at.digest[0], at.digest[1]]) | 1;
            let repeat = self.deferred[i] == tag;
            while cost > self.available() {
                let next = if repeat {
                    self.victim()
                } else {
                    let next = self.step();
                    if self.pages[next].1.age() != 0 {
                        self.deferred[i] = tag;
                        return false;
                    }
                    next
                };
                self.retire(self.pages[next].0.slot);
            }
            self.deferred[i] = 0;
        }
        if let Entry::Page(page) = &entry {
            page.resident.store(true, Relaxed);
        }
        self.used += cost;
        self.index.insert(at.slot, self.pages.len());
        self.pages.push((at, entry));
        true
    }

    /// A checkpoint can take spare capacity or replace a recycled slot.
    /// Never evict an unrelated page for speculative work.
    fn offer(&mut self, at: Block, cost: usize, make: impl FnOnce() -> Arc<Cached>) {
        let available = self.available();
        if available >= cost
            || self
                .index
                .get(&at.slot)
                .is_some_and(|&i| self.pages[i].1.cost() + available >= cost)
        {
            self.install(at, Entry::Page(make()));
        }
    }

    fn step(&mut self) -> usize {
        let i = self.hand;
        self.hand = if i + 1 == self.pages.len() { 0 } else { i + 1 };
        i
    }

    /// Force progress on a returning miss or an explicit cache shrink.
    fn victim(&mut self) -> usize {
        let mut pick = self.hand;
        let mut lowest = u8::MAX;
        for _ in 0..SAMPLE.min(self.pages.len()) {
            let i = self.step();
            let credit = self.pages[i].1.age();
            if credit == 0 {
                return i;
            }
            if credit < lowest {
                pick = i;
                lowest = credit;
            }
        }
        pick
    }

    fn retire(&mut self, slot: u64) {
        if let Some(i) = self.index.remove(&slot) {
            self.used -= self.pages[i].1.cost();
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
            self.deferred.fill(0);
            while self.used > count * FRAME_COST {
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
    capacity: AtomicUsize,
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
            capacity: AtomicUsize::new(0),
            prefetches: Arc::default(),
        };
        pager.resize(capacity);
        pager
    }

    pub(crate) fn resize(&self, bytes: usize) {
        let n = if self.file.is_some() {
            bytes / FRAME_COST
        } else {
            0
        };
        // Resizes are serialised by publication exclusion. The single
        // publisher may also shrink under a shared guard before publishing.
        if self.capacity.load(Relaxed) == n {
            return;
        }
        self.capacity.store(n, Relaxed);
        for (i, shard) in self.shards.iter().enumerate() {
            shard
                .cache
                .lock()
                .unwrap()
                .resize(n / SHARDS + usize::from(i < n % SHARDS));
        }
    }

    pub(crate) fn has_cache(&self) -> bool {
        self.capacity.load(Relaxed) != 0
    }

    pub(crate) fn prefetch_full(&self) -> bool {
        self.prefetch_count() >= prefetch::MAX_FRAMES
    }

    pub(crate) fn prefetch_count(&self) -> usize {
        self.prefetches.load(Relaxed)
    }

    pub(crate) fn stats(&self) -> (usize, u64, u64) {
        let bytes: usize = self
            .shards
            .iter()
            .map(|s| {
                s.cache
                    .lock()
                    .unwrap()
                    .active
                    .as_ref()
                    .map_or(0, |c| c.used)
            })
            .sum();
        (
            bytes,
            self.reads.load(Relaxed),
            self.shards
                .iter()
                .fold(0u64, |sum, s| sum.wrapping_add(s.hits.load(Relaxed))),
        )
    }

    /// Start no more than 128 KiB per hint. Kernels can limit a single
    /// WILLNEED to one read-ahead window even for a much larger range.
    pub(crate) fn read_ahead(&self, slots: std::ops::Range<u64>) {
        if let Some(file) = &self.file {
            const STEP: usize = 128 * 1024 / SIZE;
            let end = slots.end;
            for slot in slots.step_by(STEP) {
                let count = (end - slot).min(STEP as u64);
                file.read_ahead(slot * SIZE as u64, count as usize * SIZE);
            }
        }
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
        let candidate = shard
            .cache
            .lock()
            .unwrap()
            .active
            .as_ref()
            .and_then(|c| c.get(at));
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
        if let Some(clock) = shard.cache.lock().unwrap().for_fill() {
            clock.install(at, Entry::Page(page.clone()));
        }
        Ok(page)
    }

    fn frame(&self, page: Box<View>) -> Arc<Cached> {
        Arc::new(Cached {
            page,
            owner: self.owner.clone(),
            credit: AtomicU8::new(0),
            resident: AtomicBool::new(false),
        })
    }

    /// This is only a cache eviction. Physical protection is unchanged.
    /// A concurrent reader can finish using the old frame or refill it.
    pub(crate) fn retire(&self, slots: &[u64]) {
        for &slot in slots {
            let shard = &self.shards[slot as usize % SHARDS];
            if let Some(clock) = &mut shard.cache.lock().unwrap().active {
                clock.retire(slot);
            }
        }
    }

    pub(crate) fn frames(&self) -> usize {
        self.capacity.load(Relaxed)
    }

    /// A cache hit can reuse the exact bytes that were written. The full
    /// reference includes both the slot and its digest, even on slot reuse.
    pub(crate) fn seed(&self, at: Block, page: &View) {
        debug_assert_ne!(at.height, 0);
        if let Some(shard) = self.shards.get(at.slot as usize % SHARDS)
            && let Some(clock) = shard.cache.lock().unwrap().for_fill()
        {
            clock.offer(at, page.allocation() + OVERHEAD, || {
                self.frame(page.compact())
            });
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
        if let Some(bytes) = shard
            .cache
            .lock()
            .unwrap()
            .active
            .as_mut()
            .and_then(|c| c.value(at))
        {
            shard.hits.fetch_add(1, Relaxed);
            return Ok(bytes);
        }
        let bytes = Arc::new(self.load(at)?);
        if let Some(clock) = shard.cache.lock().unwrap().for_fill() {
            clock.install(
                at,
                Entry::Value {
                    bytes: bytes.clone(),
                    credit: 0,
                },
            );
        }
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
