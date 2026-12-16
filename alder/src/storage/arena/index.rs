//! Optional acceleration for large openings. A reset anchor always starts
//! its log chain with a fresh seed. With page checks on read, use the digest
//! of a freshly salted allocation map as that seed. The anchor thus binds
//! the exact map to the exact root, including when a later checkpoint has
//! identical contents. Older readers already treat the seed as opaque.
//!
//! Place a copy at the end of the provisioned log only AFTER both anchors
//! are durable. The log can overwrite it immediately. An absent or torn
//! copy costs a full walk. An actual I/O failure on either shared file
//! still fails the operation, including a write after both anchors stick.
//! An interrupted recovery which still needs later frames never resets the
//! chain and must never write a map. Verify the log first on every open.

use super::{Arena, START, WORDS, bit};
use crate::device::{Device, FileId};
use crate::format::hash;
use crate::storage::BLOCK;
#[cfg(test)]
use crate::storage::LOG_START;
use crate::storage::log::Log;
use crate::storage::meta::{Anchor, Tip};
use crate::{Error, PageChecks, Result};

const MAGIC: &[u8; 8] = b"ALDERMAP";
const HEADER: usize = 32;
// Bound transient memory and the additional write per full checkpoint.
// At one bit per slot this covers databases up to almost 256 GiB.
const MAX: u64 = 8 << 20;

pub(in crate::storage) struct Index {
    offset: u64,
    bytes: Vec<u8>,
}

impl Index {
    fn empty(checks: PageChecks, log: &Log, start: Tip, end: u64) -> Option<Self> {
        if checks != PageChecks::OnRead || start.offset != start.layout.start() || log.slots() == 0
        {
            return None;
        }
        let size = (HEADER as u64 + log.slots().div_ceil(8)).next_multiple_of(BLOCK);
        let offset = log.proof.log_len.checked_sub(size)?;
        if size > MAX || offset < end {
            return None;
        }
        Some(Self {
            offset,
            bytes: vec![0; size as usize],
        })
    }

    /// Supply a new, random log seed in `next.tip.previous`. It will be
    /// replaced with the digest only when there is room to save the map.
    pub(in crate::storage) fn prepare(
        checks: PageChecks,
        log: &Log,
        next: &mut Anchor,
        arena: &Arena,
    ) -> Result<Option<Self>> {
        if next.live != arena.live {
            return Err(Error::Corrupt("incorrect checkpoint allocation count"));
        }
        let Some(mut index) = Self::empty(checks, log, next.tip, next.tip.layout.start()) else {
            return Ok(None);
        };
        let bytes = &mut index.bytes;
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..24].copy_from_slice(&next.tip.previous);
        bytes[24..HEADER].copy_from_slice(&log.slots().to_le_bytes());
        for (&chunk, words) in &arena.map {
            let start = HEADER + chunk as usize * WORDS * 8;
            for (out, word) in bytes[start..].chunks_exact_mut(8).zip(words.iter()) {
                out.copy_from_slice(&word.to_le_bytes());
            }
        }
        next.tip.previous = hash(bytes);
        Ok(Some(index))
    }

    pub(in crate::storage) fn write(index: Option<Self>, d: &dyn Device) -> Result<()> {
        if let Some(index) = index {
            d.write(FileId::Log, index.offset, &index.bytes)?;
        }
        Ok(())
    }
}

pub(in crate::storage) fn read(
    d: &dyn Device,
    checks: PageChecks,
    log: &Log,
    anchor: Anchor,
    end: Tip,
) -> Result<Option<Arena>> {
    let Some(index) = Index::empty(checks, log, anchor.tip, end.offset) else {
        return Ok(None);
    };
    let mut bytes = index.bytes;
    d.read(FileId::Log, index.offset, &mut bytes)?;
    if &bytes[..8] != MAGIC
        || bytes[24..HEADER] != log.slots().to_le_bytes()
        || hash(&bytes) != anchor.tip.previous
    {
        // Normal for a different epoch, policy, length or a torn map.
        return Ok(None);
    }

    let mut arena = Arena::default();
    let words = bytes[HEADER..].chunks_exact(8);
    for (i, raw) in words.enumerate() {
        let word = u64::from_le_bytes(raw.try_into().unwrap());
        if word == 0 {
            continue;
        }
        let id = i as u64 * 64;
        if id + u64::from(64 - word.leading_zeros()) > log.slots() {
            return Err(Error::Corrupt("allocation beyond data file"));
        }
        *arena.word(id) = word;
        arena.live += u64::from(word.count_ones());
    }
    if arena.live != anchor.live
        || anchor.root.is_some_and(|root| {
            let id = root.slot - START;
            arena.occupied(id) & bit(id) == 0
        })
    {
        return Err(Error::Corrupt("allocation map disagrees with checkpoint"));
    }
    Ok(Some(arena))
}

#[test]
fn sparse_map_round_trips_across_chunks_and_blocks() {
    use crate::fault::{FaultDevice, Image};
    use crate::storage::Storage;
    use std::sync::Arc;

    let d = FaultDevice::new(Image::empty());
    let limits = crate::Options::default().limits().unwrap();
    let mut storage = Storage::create(Arc::new(d.clone()), limits).unwrap();
    let policy = PageChecks::OnRead;
    let log = &mut storage.log;
    log.ensure(&d, limits, 98_400, 8 * BLOCK).unwrap();
    let slots = log.slots();
    let mut map = Arena::default();
    let boundary = (BLOCK - HEADER as u64) * 8;
    for id in [0, 63, 64, 4095, 4096, boundary - 1, boundary, slots - 1] {
        *map.word(id) |= bit(id);
        map.live += 1;
    }
    let mut header = storage.anchor;
    header.live = map.live;
    header.root = Some(crate::format::Block {
        slot: START + slots - 1,
        digest: [9; 16],
        height: 1,
    });
    let index = Index::prepare(policy, log, &mut header, &map)
        .unwrap()
        .unwrap();
    assert!(index.bytes.len() > BLOCK as usize);
    let mut end = header.tip;
    end.offset = index.offset;
    Index::write(Some(index), &d).unwrap();
    let copy = read(&d, policy, log, header, end).unwrap().unwrap();
    assert_eq!(copy.live, map.live);
    assert_eq!(copy.map, map.map);
    end.offset += BLOCK;
    assert!(read(&d, policy, log, header, end).unwrap().is_none());
    log.proof.data_len = (MAX * 8 + START) * BLOCK;
    assert!(Index::empty(policy, log, header.tip, LOG_START).is_none());
}
