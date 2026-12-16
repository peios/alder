//! Reconstructed from the selected checkpoint before allocation. A short
//! bitmap for each occupied 16 MiB region costs one bit per 4 KiB slot.
//! Sparse or damaged addresses cannot ask for one huge flat allocation.
use super::{BLOCK, DATA_START};
use crate::device::{Device, FileId};
use crate::format::{BLOCK_SIZE, Block, hash};
use crate::pager::{Pager, Sink};
use crate::tree::Tree;
use crate::{Error, Result};
use std::collections::BTreeMap;

const WORDS: usize = 64;
const BITS: u64 = WORDS as u64 * 64;
const START: u64 = DATA_START / BLOCK;

#[derive(Default)]
pub(super) struct Arena {
    map: BTreeMap<u64, Box<[u64; WORDS]>>,
    free_from: u64,
    pub live: u64,
}

impl Arena {
    pub(super) fn load(tree: &Tree, pager: &Pager, slots: u64, expected: u64) -> Result<Self> {
        let mut arena = Self::default();
        tree.inventory(pager, |block| {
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
            Ok(())
        })?;
        if arena.live != expected {
            return Err(Error::Corrupt("incorrect checkpoint live count"));
        }
        Ok(arena)
    }

    fn word(&mut self, id: u64) -> &mut u64 {
        let chunk = self
            .map
            .entry(id / BITS)
            .or_insert_with(|| Box::new([0; WORDS]));
        &mut chunk[((id % BITS) / 64) as usize]
    }

    fn allocate(&mut self, slots: u64) -> Result<u64> {
        let mut id = self.free_from;
        while id < slots {
            let word = self.word(id);
            if *word != u64::MAX {
                let next = id + u64::from(word.trailing_ones());
                if next >= slots {
                    break;
                }
                *word |= bit(next);
                self.free_from = id;
                self.live += 1;
                return Ok(next + START);
            }
            id += 64;
        }
        Err(Error::Corrupt("checkpoint exhausted its reservation"))
    }

    pub(super) fn release(&mut self, slots: &[u64]) -> Result<()> {
        for &slot in slots {
            let id = slot
                .checked_sub(START)
                .ok_or(Error::Corrupt("retired an anchor"))?;
            let word = self.word(id);
            if *word & bit(id) == 0 {
                return Err(Error::Corrupt("retired a free page"));
            }
            *word &= !bit(id);
            self.free_from = self.free_from.min(id & !63);
            self.live -= 1;
        }
        Ok(())
    }

    pub(super) fn bytes(&self) -> usize {
        self.map.len() * (WORDS * 8 + 64)
    }

    pub(super) fn seal(
        &mut self,
        device: &dyn Device,
        slots: u64,
        tree: &Tree,
    ) -> Result<Option<Block>> {
        let expected = self.live + tree.dirty_count();
        if expected > slots {
            return Err(Error::Corrupt("insufficient checkpoint space"));
        }
        let root = tree.seal(&mut Writer {
            arena: self,
            device,
            slots,
        })?;
        if self.live != expected {
            return Err(Error::Corrupt("incorrect dirty page count"));
        }
        Ok(root)
    }
}

fn bit(id: u64) -> u64 {
    1 << (id % 64)
}

struct Writer<'a> {
    arena: &'a mut Arena,
    device: &'a dyn Device,
    slots: u64,
}

impl Sink for Writer<'_> {
    fn put(&mut self, bytes: &[u8; BLOCK_SIZE]) -> Result<Block> {
        let slot = self.arena.allocate(self.slots)?;
        self.device.write(FileId::Data, slot * BLOCK, bytes)?;
        Ok(Block {
            slot,
            height: 0,
            digest: hash(bytes),
        })
    }
}
