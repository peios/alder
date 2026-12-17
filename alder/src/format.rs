use crate::{Error, Result};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Identity, key and value encodings shared by the engine and recovery.
pub(crate) type Id = [u8; 16];
pub(crate) type Bytes = Arc<[u8]>;
pub(crate) type Changes = BTreeMap<Bytes, Option<Bytes>>;
/// Previous values in the same strict order as the distinct edit keys.
pub(crate) type Originals = Vec<(Bytes, Option<Bytes>)>;
pub(crate) const INTERNAL_KEY: usize = 16 * 1024 + 16;
pub(crate) const MAX_VALUE: usize = 16 << 20;
pub(crate) const MAX_GROUP: usize = 64 << 20;
pub(crate) const MAX_EDITS: usize = 262_144;
pub(crate) const BLOCK_SIZE: usize = 4096;
pub(crate) const FORMAT: u32 = 1;

pub(crate) fn fresh_id() -> Result<Id> {
    let mut id = [0; 16];
    loop {
        getrandom::fill(&mut id).map_err(std::io::Error::other)?;
        if id != [0; 16] {
            return Ok(id);
        }
    }
}

pub(crate) fn hash(bytes: &[u8]) -> Id {
    blake3::hash(bytes).as_bytes()[..16].try_into().unwrap()
}

/// Each stored pointer authenticates its target. Slots 0 and 1 contain the
/// checkpoint anchors and are never valid data pointers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Block {
    pub(crate) slot: u64,
    /// Longest path to a leaf, counting suffix subtrees. Zero for raw blob blocks.
    pub(crate) height: u8,
    pub(crate) digest: Id,
}

impl Block {
    pub(crate) const WIDTH: usize = 24;

    pub(crate) fn encode(self) -> [u8; Self::WIDTH] {
        let mut raw = [0; Self::WIDTH];
        raw[..8].copy_from_slice(&self.slot.to_le_bytes());
        raw[7] = self.height;
        raw[8..].copy_from_slice(&self.digest);
        raw
    }

    pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != Self::WIDTH {
            return Err(Error::Corrupt("bad block address size"));
        }
        let slot = u64::from_le_bytes(raw[..8].try_into().unwrap()) & ((1u64 << 56) - 1);
        if !(2..(i64::MAX as u64 / BLOCK_SIZE as u64)).contains(&slot) {
            return Err(Error::Corrupt("invalid block address"));
        }
        Ok(Self {
            slot,
            height: raw[7],
            digest: raw[8..].try_into().unwrap(),
        })
    }
}
