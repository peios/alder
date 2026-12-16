//! Cache only immutable blocks identified by the complete on-disk reference.
//! A stale reader cannot put the former contents of a reused slot into a new view.
#[cfg(test)]
mod tests;
use crate::device::{Device, FileId};
use crate::format::{Block, hash};
use crate::page::{Page, SIZE};
use crate::{Error, Result};
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, Weak};

/// Covers a frame, its Arc, clock entry and hash table allocation estimate.
const FRAME_COST: usize = SIZE + 256;
const SHARDS: usize = 16;

pub(crate) trait Sink {
    fn put(&mut self, bytes: &[u8; SIZE]) -> Result<Block>;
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
const LEVELS: usize = 4;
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
    pages: HashMap<Block, Entry>,
    queue: VecDeque<Block>,
    capacity: usize,
}

// One replacement policy and charge for both kinds of physical block.
// Overflow bytes are never exposed through a parsed-page type.
enum Entry {
    Page(Arc<Cached>),
    Value {
        bytes: Arc<[u8; SIZE]>,
        recent: bool,
    },
}

impl Clock {
    fn get(&self, at: Block) -> Option<Arc<Cached>> {
        let Entry::Page(page) = self.pages.get(&at)? else {
            return None;
        };
        page.touch();
        Some(page.clone())
    }

    fn value(&mut self, at: Block) -> Option<Arc<[u8; SIZE]>> {
        let Entry::Value { bytes, recent } = self.pages.get_mut(&at)? else {
            return None;
        };
        *recent = true;
        Some(bytes.clone())
    }

    fn install(&mut self, at: Block, entry: Entry) {
        if self.capacity == 0 || self.pages.contains_key(&at) {
            return;
        }
        self.trim(self.capacity - 1);
        self.queue.push_back(at);
        if let Entry::Page(page) = &entry {
            page.resident.store(true, Relaxed);
        }
        self.pages.insert(at, entry);
    }

    fn trim(&mut self, to: usize) {
        // Concurrent hint hits can set recent without the shard lock.
        // Give each entry at most one second chance per trim.
        let mut chances = self.queue.len();
        while self.queue.len() > to {
            let at = self.queue.pop_front().unwrap();
            let entry = self.pages.get_mut(&at).unwrap();
            let hit = to != 0
                && chances != 0
                && match entry {
                    Entry::Page(page) => page.recent.swap(false, Relaxed),
                    Entry::Value { recent, .. } => std::mem::take(recent),
                };
            if hit {
                chances -= 1;
                self.queue.push_back(at);
            } else {
                if let Entry::Page(page) = entry {
                    page.resident.store(false, Relaxed);
                }
                self.pages.remove(&at);
            }
        }
    }

    fn resize(&mut self, count: usize) {
        if count < self.capacity {
            self.trim(count);
            self.pages.shrink_to_fit();
            self.queue.shrink_to_fit();
        }
        self.capacity = count;
    }
}

pub(crate) struct Pager {
    file: Option<Arc<dyn Device>>,
    shards: Box<[Shard]>,
    owner: Arc<()>,
    reads: AtomicU64,
}

impl Pager {
    /// Pin a physical root while holding publication read access. Stripe
    /// pins by thread so unrelated readers need not write one cache line.
    /// A pin spans a single operation. Never reacquire publication access
    /// while pinned. Only file-backed databases have physical slots.
    pub(crate) fn pin(&self, bank: usize) -> RwLockReadGuard<'_, ()> {
        let stripe = STRIPE.with(|i| *i);
        self.shards[stripe].pins[bank].read().unwrap()
    }

    /// The publisher has switched banks under exclusive publication
    /// access, so the old bank cannot gain readers. Wait only for those
    /// already working on these pages before allowing any slot reuse.
    pub(crate) fn drain(&self, bank: usize) {
        for shard in &self.shards {
            drop(shard.pins[bank].write().unwrap());
        }
    }

    /// Called only with maintenance admission closed and publication
    /// excluded. A read can still be in flight after its lease expired.
    pub(crate) fn drained(&self, bank: usize) -> bool {
        self.shards.iter().all(|s| s.pins[bank].try_write().is_ok())
    }

    pub(crate) fn new(file: Option<Arc<dyn Device>>, capacity: usize) -> Self {
        let n = if file.is_some() { SHARDS } else { 0 };
        let pager = Self {
            file,
            shards: (0..n).map(|_| Shard::default()).collect(),
            owner: Arc::new(()),
            reads: AtomicU64::new(0),
        };
        pager.resize(capacity);
        pager
    }

    pub(crate) fn resize(&self, bytes: usize) {
        let n = bytes / FRAME_COST;
        for (i, shard) in self.shards.iter().enumerate() {
            shard
                .clock
                .lock()
                .unwrap()
                .resize(n / SHARDS + usize::from(i < n % SHARDS));
        }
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
        let level = at.height as usize % LEVELS;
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
        if let Some(cached) = shard.clock.lock().unwrap().get(at) {
            if hint {
                let _ = HINTS.try_with(|hints| {
                    hints.borrow_mut()[level] = Some(Hint(at, Arc::downgrade(&cached)));
                });
            }
            shard.hits.fetch_add(1, Relaxed);
            return Ok(cached);
        }
        // Never hold a shard lock while reading. Simultaneous misses for the
        // same block may make redundant reads, but can never publish a stale fill.
        let bytes = self.load(at)?;
        let page = Arc::new(Cached {
            page: Box::new(Page::parse(bytes).ok_or(Error::Corrupt("invalid tree page"))?),
            owner: self.owner.clone(),
            recent: AtomicBool::new(false),
            resident: AtomicBool::new(false),
        });
        shard
            .clock
            .lock()
            .unwrap()
            .install(at, Entry::Page(page.clone()));
        Ok(page)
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
        let device = self
            .file
            .as_deref()
            .ok_or(Error::Corrupt("missing device"))?;
        let mut bytes = [0; SIZE];
        device.read(FileId::Data, at.slot * SIZE as u64, &mut bytes)?;
        self.reads.fetch_add(1, Relaxed);
        if hash(&bytes) != at.digest {
            return Err(Error::Corrupt("block checksum mismatch"));
        }
        Ok(bytes)
    }
}
