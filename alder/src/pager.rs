//! Cache only immutable blocks identified by the complete on-disk reference.
//! A stale reader cannot put the former contents of a reused slot into a new view.
use crate::device::{Device, FileId};
use crate::format::{Block, hash};
use crate::page::{Page, SIZE};
use crate::{Error, Result};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// Covers a frame, its Arc, clock entry and hash table allocation estimate.
const FRAME_COST: usize = SIZE + 256;
const SHARDS: usize = 16;

pub(crate) trait Sink {
    fn put(&mut self, bytes: &[u8; SIZE]) -> Result<Block>;
}

struct Cached {
    page: Arc<Page>,
    recent: bool,
}

#[derive(Default)]
struct Clock {
    pages: HashMap<Block, Cached>,
    queue: VecDeque<Block>,
    capacity: usize,
}

impl Clock {
    fn get(&mut self, at: Block) -> Option<Arc<Page>> {
        self.pages.get_mut(&at).map(|entry| {
            entry.recent = true;
            entry.page.clone()
        })
    }

    fn install(&mut self, at: Block, page: Arc<Page>) {
        if self.capacity == 0 || self.pages.contains_key(&at) {
            return;
        }
        self.trim(self.capacity - 1);
        self.queue.push_back(at);
        self.pages.insert(
            at,
            Cached {
                page,
                recent: false,
            },
        );
    }

    fn trim(&mut self, to: usize) {
        while self.queue.len() > to {
            let at = self.queue.pop_front().unwrap();
            let entry = self.pages.get_mut(&at).unwrap();
            if entry.recent && to != 0 {
                entry.recent = false;
                self.queue.push_back(at);
            } else {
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
    shards: Box<[Mutex<Clock>]>,
    reads: AtomicU64,
    hits: AtomicU64,
}

impl Pager {
    pub(crate) fn new(file: Option<Arc<dyn Device>>, capacity: usize) -> Self {
        let n = if file.is_some() { SHARDS } else { 0 };
        let pager = Self {
            file,
            shards: (0..n).map(|_| Mutex::new(Clock::default())).collect(),
            reads: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        };
        pager.resize(capacity);
        pager
    }

    pub(crate) fn resize(&self, bytes: usize) {
        let n = bytes / FRAME_COST;
        for (i, clock) in self.shards.iter().enumerate() {
            clock
                .lock()
                .unwrap()
                .resize(n / SHARDS + usize::from(i < n % SHARDS));
        }
    }

    pub(crate) fn stats(&self) -> (usize, u64, u64) {
        let frames: usize = self
            .shards
            .iter()
            .map(|s| s.lock().unwrap().pages.len())
            .sum();
        (
            frames * FRAME_COST,
            self.reads.load(Relaxed),
            self.hits.load(Relaxed),
        )
    }

    pub(crate) fn fetch(&self, at: Block) -> Result<Arc<Page>> {
        let Some(shard) = self.shards.get(at.slot as usize % SHARDS) else {
            return Err(Error::Corrupt("persistent reference in a memory database"));
        };
        if let Some(cached) = shard.lock().unwrap().get(at) {
            self.hits.fetch_add(1, Relaxed);
            return Ok(cached);
        }
        // Never hold a shard lock while reading. Simultaneous misses for the
        // same block may make redundant reads, but can never publish a stale fill.
        let bytes = self.load(at)?;
        let page = Arc::new(Page::parse(bytes).ok_or(Error::Corrupt("invalid tree page"))?);
        shard.lock().unwrap().install(at, page.clone());
        Ok(page)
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
