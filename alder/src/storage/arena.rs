//! Reconstructed from the selected checkpoint before allocation. A short
//! bitmap for each occupied 16 MiB region costs one bit per 4 KiB slot.
//! Sparse or damaged addresses cannot ask for one huge flat allocation.
pub(super) mod index;
mod pipeline;

use super::{BLOCK, DATA_START};
use crate::device::{Device, FileId};
use crate::format::{BLOCK_SIZE, Block, hash};
use crate::page::View;
use crate::pager::{Pager, Sink};
use crate::tree::{Prewrite, Tree};
use crate::{Error, Result};
use std::collections::BTreeMap;
use std::sync::Arc;

const WORDS: usize = 64;
const BITS: u64 = WORDS as u64 * 64;
const START: u64 = DATA_START / BLOCK;
const RUN_PAGES: usize = 16;

fn coalesce(pages: u64) -> bool {
    // On Linux a 64 KiB write can populate the file cache with large
    // folios. Later scattered 4 KiB updates can then dirty much more
    // than one block. For 1–16 MiB checkpoints the smaller writes won
    // back much of that traffic. Keep batching for bulk transfers.
    pages >= RUN_PAGES as u64 && !(cfg!(target_os = "linux") && (256..=4096).contains(&pages))
}

pub(super) enum Seal<'a> {
    /// Both anchors will switch to a new log chain.
    Checkpoint(&'a Pager, Option<&'a mut Prewrite>),
    /// A checkpoint of a tree that was cut. Written like any checkpoint,
    /// but in the exact shape, and every node keeps its address.
    Frozen(&'a Pager),
    /// Keep the exact shape used for admission.
    Replay,
    /// No allocation may overlap the original tree.
    Private(&'a Arena),
}

type Map = BTreeMap<u64, Box<[u64; WORDS]>>;

fn word_at(map: &Map, id: u64) -> u64 {
    map.get(&(id / BITS))
        .map_or(0, |m| m[((id % BITS) / 64) as usize])
}

/// Every block of the tree that views from before a maintenance publication
/// still read. The current tree can share some of them, and frees those one
/// by one. None may be written until the last such view has gone.
#[derive(Clone)]
pub(super) struct Held(Arc<Map>);

impl Held {
    pub(super) fn contains(&self, slot: u64) -> bool {
        slot.checked_sub(START)
            .is_some_and(|id| word_at(&self.0, id) & bit(id) != 0)
    }

    pub(super) fn bytes(&self) -> usize {
        map_bytes(&self.0)
    }
}

#[derive(Default, Clone)]
pub(super) struct Arena {
    map: Map,
    /// Unavailable too, but no part of the tree and not counted in `live`.
    held: Option<Held>,
    free_from: u64,
    pub live: u64,
}

impl Arena {
    pub(super) fn load(tree: &Tree, pager: &Pager, slots: u64, expected: u64) -> Result<Self> {
        Self::walk(tree, pager, slots, expected, true).map(|(arena, _)| arena)
    }

    pub(super) fn inspect(
        tree: &Tree,
        pager: &Pager,
        slots: u64,
        expected: u64,
    ) -> Result<(Self, u64)> {
        Self::walk(tree, pager, slots, expected, false)
    }

    fn walk(
        tree: &Tree,
        pager: &Pager,
        slots: u64,
        expected: u64,
        opening: bool,
    ) -> Result<(Self, u64)> {
        let mut arena = Self::default();
        let mut pointers = 0;
        let visit = |block: Block| {
            let id = block
                .slot
                .checked_sub(START)
                .filter(|id| *id < slots)
                .ok_or(Error::Corrupt("page exceeds provisioned data"))?;
            let word = arena.word(id);
            if *word & bit(id) != 0 {
                return Err(Error::Corrupt("duplicate page in checkpoint"));
            }
            *word |= bit(id);
            arena.live += 1;
            // Bound the number of blocks containing pointers. Height > 1
            // covers branches and leaves with suffix trees. Each chain of
            // n overflow blocks accounts for n-1 links plus its leaf.
            pointers += u64::from(block.height != 1);
            Ok(())
        };
        if opening {
            tree.inventory_on_open(pager, START..START + slots, expected, visit)?;
        } else {
            tree.inventory(pager, visit)?;
        }
        if arena.live != expected {
            return Err(Error::Corrupt("incorrect checkpoint live count"));
        }
        Ok((arena, pointers))
    }

    /// With H live blocks above live + pointers there are H + pointers
    /// free slots below. Moving all H needs at most one more copy per
    /// pointer-bearing block still below. An earlier cutoff is safe if
    /// even a complete second copy fits in the holes before it. This
    /// helps long overflow chains written above a freed generation.
    pub(super) fn compact_end(&self, pointers: u64) -> u64 {
        let bound = self.live + pointers;
        let mut end = 0;
        for _ in 0..self.live {
            let Some(slot) = self.next_free(end, bound) else {
                return bound;
            };
            end = slot + 1;
        }
        end
    }

    /// The destination is disjoint from every source block, even those
    /// we are moving. Rebuild the resulting bitmap from the written graph
    /// and check that it fits entirely below the new end before publication.
    pub(super) fn relocate(
        &self,
        tree: &Tree,
        pager: &Pager,
        device: &dyn Device,
        slots: u64,
    ) -> Result<(Tree, Self)> {
        let mut scratch = Arena::default();
        let mut writer = Writer {
            arena: &mut scratch,
            device,
            slots,
            protected: Some(self),
            seed: None,
            writeback: None,
            queue: None,
            start: 0,
            run: Vec::new(),
        };
        let next = tree.relocate(pager, &mut writer, START + slots)?;
        writer.write_run()?;
        drop(scratch);
        let (arena, _) = Self::inspect(&next, pager, slots, self.live)?;
        Ok((next, arena))
    }

    fn word(&mut self, id: u64) -> &mut u64 {
        let chunk = self
            .map
            .entry(id / BITS)
            .or_insert_with(|| Box::new([0; WORDS]));
        &mut chunk[((id % BITS) / 64) as usize]
    }

    fn occupied(&self, id: u64) -> u64 {
        word_at(&self.map, id) | self.held.as_ref().map_or(0, |held| word_at(&held.0, id))
    }

    /// Keep every block of this map away from `next`, which replaces it, and
    /// count those that `next` doesn't use.
    pub(super) fn hold_in(mut self, next: &mut Self) -> (Held, u64) {
        let aside = self.absent_from(next);
        let held = Held(Arc::new(std::mem::take(&mut self.map)));
        next.held = Some(held.clone());
        (held, aside)
    }

    /// How many held blocks are not part of this tree.
    #[cfg(test)]
    pub(super) fn held_elsewhere(&self) -> Option<u64> {
        let held = self.held.as_ref()?;
        let mut aside = 0;
        for (k, words) in held.0.iter() {
            let own = self.map.get(k);
            for (i, &word) in words.iter().enumerate() {
                aside += u64::from((word & !own.map_or(0, |own| own[i])).count_ones());
            }
        }
        Some(aside)
    }

    /// Nothing reads the blocks of [Self::hold_in] any more.
    pub(super) fn let_go(&mut self) {
        self.held = None;
        self.free_from = 0;
    }

    fn allocate(&mut self, slots: u64, protected: Option<&Self>) -> Result<u64> {
        let mut id = self.free_from;
        while id < slots {
            let unavailable = self.occupied(id) | protected.map_or(0, |old| old.occupied(id));
            if unavailable != u64::MAX {
                let next = id + u64::from(unavailable.trailing_ones());
                if next >= slots {
                    break;
                }
                *self.word(next) |= bit(next);
                self.free_from = id;
                self.live += 1;
                return Ok(next + START);
            }
            id += 64;
        }
        Err(Error::Corrupt("checkpoint exhausted its reservation"))
    }

    pub(super) fn release(&mut self, slots: &[u64]) -> Result<()> {
        self.release_except(slots, None).map(|_| ())
    }

    // During maintenance the original tree is still the only valid root.
    // Its removed pages drop out of our live count but stay unavailable
    // for allocation until both anchors switch.
    pub(super) fn release_except(
        &mut self,
        slots: &[u64],
        protected: Option<&Self>,
    ) -> Result<u64> {
        let mut kept = 0;
        for &slot in slots {
            let id = slot
                .checked_sub(START)
                .ok_or(Error::Corrupt("retired an anchor"))?;
            let word = self.word(id);
            if *word & bit(id) == 0 {
                return Err(Error::Corrupt("retired a free page"));
            }
            *word &= !bit(id);
            if protected.is_some_and(|base| base.occupied(id) & bit(id) != 0) {
                kept += 1;
            } else {
                self.free_from = self.free_from.min(id & !63);
            }
            self.live -= 1;
        }
        Ok(kept)
    }

    pub(super) fn unprotect(&mut self) {
        self.free_from = 0;
    }

    pub(super) fn union(&self, other: &Self) -> Self {
        let mut result = self.clone();
        for (k, words) in &other.map {
            let entry = result.map.entry(*k).or_insert_with(|| Box::new([0; WORDS]));
            for (dst, &src) in entry.iter_mut().zip(words.iter()) {
                result.live += u64::from((src & !*dst).count_ones());
                *dst |= src;
            }
        }
        result
    }

    pub(super) fn absent_from(&self, other: &Self) -> u64 {
        self.map
            .iter()
            .map(|(k, words)| {
                let rhs = other.map.get(k);
                words
                    .iter()
                    .enumerate()
                    .map(|(i, &src)| u64::from((src & !rhs.map_or(0, |b| b[i])).count_ones()))
                    .sum::<u64>()
            })
            .sum()
    }

    pub(super) fn bytes(&self) -> usize {
        map_bytes(&self.map)
    }

    /// Count through the highest block in use, excluding the two anchors.
    /// Also drop empty trailing chunks. After truncation they may lie
    /// beyond the end of the next checkpoint's allocation map.
    pub(super) fn trim_span(&mut self) -> u64 {
        while self
            .map
            .last_key_value()
            .is_some_and(|(_, words)| words.iter().all(|&word| word == 0))
        {
            self.map.pop_last();
        }
        let held = self.held.as_ref().map_or(0, |held| span(&held.0));
        span(&self.map).max(held)
    }

    // Search [id, end), including a possible partial word at either end.
    fn next_free(&self, mut id: u64, end: u64) -> Option<u64> {
        while id < end {
            let skipped = self.occupied(id) | (bit(id) - 1);
            id = (id & !63) + u64::from(skipped.trailing_ones());
            if skipped != u64::MAX {
                return (id < end).then_some(id);
            }
        }
        None
    }

    // These slots are free in the current checkpoint. Only a checkpoint
    // can allocate them. A single monotone cursor keeps tentative writes
    // disjoint without reserving memory proportional to the data file.
    pub(super) fn prewrite(
        &self,
        device: &dyn Device,
        slots: u64,
        batch: &mut Prewrite,
    ) -> Result<()> {
        let mut id = batch.cursor.max(self.free_from);
        // Bound the search even through a long stretch of occupied space.
        let end = (id + 16_384).min(slots);
        batch.advance(|page| {
            let Some(next) = self.next_free(id, end) else {
                id = end;
                return Ok(None);
            };
            let slot = START + next;
            let page = page.expand();
            device.write(FileId::Data, slot * BLOCK, page.bytes())?;
            id = next + 1;
            Ok(Some(Block {
                slot,
                height: 1,
                digest: hash(page.bytes()),
            }))
        })?;
        batch.cursor = id;
        if let Some(range) = batch.writeback() {
            device.start_writeback(
                range.start * BLOCK,
                (range.end - range.start) as usize * BLOCK_SIZE,
            )?;
        }
        Ok(())
    }

    pub(super) fn seal(
        &mut self,
        device: &dyn Device,
        slots: u64,
        tree: &Tree,
        mode: Seal<'_>,
    ) -> Result<Option<Block>> {
        let expected = self.live + tree.dirty_count();
        if expected > slots {
            return Err(Error::Corrupt("insufficient checkpoint space"));
        }
        // Never stream a bulk checkpoint through a smaller cache.
        let replay = matches!(&mode, Seal::Replay);
        let frozen = matches!(&mode, Seal::Frozen(_));
        let (protected, seed, mut ready) = match mode {
            Seal::Checkpoint(p, batch) => (
                None,
                (tree.dirty_count() <= p.frames() as u64).then_some(p),
                batch,
            ),
            Seal::Frozen(p) => (
                None,
                (tree.dirty_count() <= p.frames() as u64).then_some(p),
                None,
            ),
            Seal::Private(arena) => (Some(arena), None, None),
            Seal::Replay => (None, None, None),
        };
        if let Some(batch) = ready.as_deref_mut() {
            // Claim all reusable slots before the first ordinary allocation.
            // If none survived, the usual packing policy can still apply.
            let reused = batch.claim_live(tree, |at| {
                let id = at
                    .slot
                    .checked_sub(START)
                    .filter(|&id| id < slots)
                    .ok_or(Error::Corrupt("bad prewritten address"))?;
                let word = self.word(id);
                if *word & bit(id) != 0 {
                    return Err(Error::Corrupt("prewritten slot in use"));
                }
                *word |= bit(id);
                self.live += 1;
                Ok(())
            })?;
            if reused == 0 {
                ready = None;
            }
        }
        let pages = tree.dirty_count();
        let large = !replay && protected.is_none() && pages >= 2048;
        let emit = |queue: Option<Box<pipeline::Queue>>| {
            let mut writer = Writer {
                arena: self,
                device,
                slots,
                protected,
                seed,
                writeback: (large && queue.is_none()).then(Writeback::default),
                start: 0,
                run: if queue.is_none() && coalesce(pages) {
                    Vec::with_capacity(RUN_PAGES * BLOCK_SIZE)
                } else {
                    Vec::new()
                },
                queue,
            };
            // Private changes install a complete root without a redo frame.
            // Only replay has later frames admitted against the exact splits.
            let result = if let Some(batch) = ready {
                (tree.seal_prewritten(&mut writer, batch)?, 0)
            } else if frozen {
                (tree.seal_frozen(&mut writer)?, 0)
            } else if !replay {
                tree.seal_packed(&mut writer)?
            } else {
                (tree.seal(&mut writer)?, 0)
            };
            writer.write_run()?;
            if let Some(queue) = writer.queue {
                queue.finish()?;
            }
            Ok(result)
        };
        let (root, saved) =
            if large && std::thread::available_parallelism().is_ok_and(|n| n.get() > 1) {
                pipeline::run(device, coalesce(pages), emit)?
            } else {
                emit(None)?
            };
        if self.live + saved != expected {
            return Err(Error::Corrupt("incorrect dirty page count"));
        }
        Ok(root)
    }
}

fn map_bytes(map: &Map) -> usize {
    map.len() * (WORDS * 8 + 64)
}

/// One past the highest block in this map.
fn span(map: &Map) -> u64 {
    map.iter()
        .rev()
        .find_map(|(&chunk, words)| {
            let i = words.iter().rposition(|&word| word != 0)?;
            let used = 64 - words[i].leading_zeros();
            Some(chunk * BITS + i as u64 * 64 + u64::from(used))
        })
        .unwrap_or(0)
}

fn bit(id: u64) -> u64 {
    1 << (id % 64)
}

#[test]
fn early_writes_skip_occupied_spans_without_revisiting_holes() {
    let mut arena = Arena::default();
    let end = BITS * 5 + 7;
    let holes = [0, 1, 31, 63, 64, 65, BITS - 1, end - 1];
    for id in 0..end {
        if !holes.contains(&id) {
            *arena.word(id) |= bit(id);
        }
    }
    for id in 0..=end {
        let expected = holes.iter().copied().find(|&n| n >= id);
        let split = (id + 16_384).min(end);
        let first = arena.next_free(id, split);
        assert_eq!(first, expected.filter(|&n| n < split));
        assert_eq!(first.or_else(|| arena.next_free(split, end)), expected);
    }
}

#[test]
fn span_tracks_the_highest_set_bit_across_empty_chunks() {
    let mut arena = Arena::default();
    let ids = [0, 63, 64, BITS - 1, BITS, 32 * BITS + 65];
    for id in ids {
        *arena.word(id) |= bit(id);
        arena.live += 1;
    }
    for id in ids.into_iter().rev() {
        assert_eq!(arena.trim_span(), id + 1);
        assert_eq!(arena.map.last_key_value().unwrap().0, &(id / BITS));
        arena.release(&[START + id]).unwrap();
    }
    assert_eq!(arena.trim_span(), 0);
    assert!(arena.map.is_empty());
}

struct Writer<'a> {
    arena: &'a mut Arena,
    device: &'a dyn Device,
    slots: u64,
    protected: Option<&'a Arena>,
    seed: Option<&'a Pager>,
    writeback: Option<Writeback>,
    queue: Option<Box<pipeline::Queue>>,
    start: u64,
    run: Vec<u8>,
}

/// For large checkpoints, let the device start writing one batch while
/// we build the next. The ordinary data barrier still covers the entire
/// checkpoint. Count only consecutive bytes, never bridge a live page.
#[derive(Default)]
struct Writeback {
    first: u64,
    written: usize,
}

impl Writeback {
    fn sent(&mut self, offset: u64, bytes: usize) -> Option<(u64, usize)> {
        const BATCH: usize = 4 << 20;
        if self.written == 0 || offset != self.first + self.written as u64 {
            self.first = offset;
            self.written = 0;
        }
        self.written += bytes;
        if self.written < BATCH {
            return None;
        }
        Some((self.first, std::mem::take(&mut self.written)))
    }
}

#[test]
fn checkpoint_writeback_never_crosses_gaps() {
    let mut batch = Writeback::default();
    let start = 2 * BLOCK;
    let mib = 1 << 20;
    for i in 0..3 {
        assert_eq!(batch.sent(start + i * mib, mib as usize), None);
    }
    // Even one live block separates the two ranges.
    let first = start + 3 * mib + BLOCK;
    for i in 0..3 {
        assert_eq!(batch.sent(first + i * mib, mib as usize), None);
    }
    assert_eq!(
        batch.sent(first + 3 * mib, mib as usize),
        Some((first, 4 << 20))
    );
    assert_eq!(batch.sent(first + 4 * mib, mib as usize), None);
}

impl Writer<'_> {
    fn sent(&mut self, offset: u64, bytes: usize) -> Result<()> {
        if let Some(batch) = &mut self.writeback
            && let Some((start, length)) = batch.sent(offset, bytes)
        {
            self.device.start_writeback(start, length)?;
        }
        Ok(())
    }

    // Coalesce only consecutive free slots. A hole can contain another
    // generation's live data. The caller checks the last write before
    // syncing the data file and installing either anchor.
    fn write_run(&mut self) -> Result<()> {
        if !self.run.is_empty() {
            self.device.write(FileId::Data, self.start, &self.run)?;
            self.sent(self.start, self.run.len())?;
            self.run.clear();
        }
        Ok(())
    }
}

impl Sink for Writer<'_> {
    fn put(&mut self, bytes: &[u8; BLOCK_SIZE]) -> Result<Block> {
        let slot = self.arena.allocate(self.slots, self.protected)?;
        let offset = slot * BLOCK;
        if let Some(queue) = &mut self.queue {
            queue.push(offset, bytes)?;
        } else if self.run.capacity() == 0 {
            self.device.write(FileId::Data, offset, bytes)?;
            self.sent(offset, bytes.len())?;
        } else {
            if self.run.len() == RUN_PAGES * BLOCK_SIZE
                || self.start + self.run.len() as u64 != offset
            {
                self.write_run()?;
            }
            if self.run.is_empty() {
                self.start = offset;
            }
            self.run.extend_from_slice(bytes);
        }
        Ok(Block {
            slot,
            height: 0,
            digest: hash(bytes),
        })
    }

    fn sealed(&self, at: Block, page: &View) {
        if let Some(pager) = self.seed {
            pager.seed(at, page);
        }
    }
}
