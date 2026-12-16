//! Two independent 4 KiB records in each file. The two data anchors are
//! installed one at a time and both must stick before recycling any space.
//! Log records alternate. A surviving witness must always prove a recoverable
//! prefix, even if interrupted before its own barrier. Either that entire
//! prefix crossed an earlier barrier, or the only exception is a final
//! one-block frame stored in full in this witness as well as in the log.
use super::{BLOCK, DATA_START, LOG_START};
use crate::device::{Device, FileId};
use crate::format::{BLOCK_SIZE, Block, FORMAT, Id, hash};
use crate::{Error, Result};

const CHECK: usize = BLOCK_SIZE - 16;
const SPLITS: u32 = 1;
// Only the log metadata supports v2. Old readers reject it explicitly.
const WITH_COPY: u32 = 2;
const COPY_START: usize = 88;
const CAPACITY: usize = CHECK - COPY_START;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Tip {
    pub seq: u64,
    pub offset: u64,
    pub previous: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Anchor {
    pub db: Id,
    pub generation: u64,
    pub tip: Tip,
    pub live: u64,
    pub root: Option<Block>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Witness {
    pub db: Id,
    pub generation: u64,
    pub tip: Tip,
    pub data_len: u64,
    pub log_len: u64,
}

pub(super) trait Record: Sized + Copy + Eq {
    const FILE: FileId;
    const MAGIC: [u8; 8];

    fn fields(&self) -> (Id, u64, Tip);
    fn body(&self, bytes: &mut [u8]);
    fn parse(db: Id, generation: u64, tip: Tip, body: &[u8]) -> Result<Self>;

    fn header(&self) -> [u8; BLOCK_SIZE] {
        let (db, generation, tip) = self.fields();
        let mut raw = [0; BLOCK_SIZE];
        raw[..8].copy_from_slice(&Self::MAGIC);
        raw[8..12].copy_from_slice(&FORMAT.to_le_bytes());
        raw[12..16].copy_from_slice(&SPLITS.to_le_bytes());
        raw[16..32].copy_from_slice(&db);
        raw[32..40].copy_from_slice(&generation.to_le_bytes());
        raw[40..48].copy_from_slice(&tip.seq.to_le_bytes());
        raw[48..56].copy_from_slice(&tip.offset.to_le_bytes());
        raw[56..72].copy_from_slice(&tip.previous);
        self.body(&mut raw[72..CHECK]);
        raw
    }

    fn bytes(&self) -> [u8; BLOCK_SIZE] {
        let mut raw = self.header();
        let seal = hash(&raw[..CHECK]);
        raw[CHECK..].copy_from_slice(&seal);
        raw
    }

    fn write(self, device: &dyn Device, slot: usize) -> Result<()> {
        device.write(Self::FILE, slot as u64 * BLOCK, &self.bytes())?;
        device.sync(Self::FILE)?;
        Ok(())
    }

    fn read(device: &dyn Device, slot: usize) -> Result<Option<Self>> {
        let mut raw = [0; BLOCK_SIZE];
        device.read(Self::FILE, slot as u64 * BLOCK, &mut raw)?;
        if raw[CHECK..] != hash(&raw[..CHECK]) {
            return Ok(None);
        }
        if raw[..8] != Self::MAGIC {
            return Err(Error::Corrupt("unexpected file header"));
        }
        let copied = Self::FILE == FileId::Log && raw[8..12] == WITH_COPY.to_le_bytes();
        if (!copied && raw[8..12] != FORMAT.to_le_bytes()) || raw[12..16] != SPLITS.to_le_bytes() {
            return Err(Error::UnsupportedFormat);
        }
        let db = raw[16..32].try_into().unwrap();
        let generation = number(&raw[32..]);
        let tip = Tip {
            seq: number(&raw[40..]),
            offset: number(&raw[48..]),
            previous: raw[56..72].try_into().unwrap(),
        };
        if db == [0; 16]
            || generation == 0
            || tip.seq == u64::MAX
            || tip.offset < LOG_START
            || !tip.offset.is_multiple_of(BLOCK)
        {
            return Err(Error::Corrupt("invalid persistent metadata"));
        }
        let record = Self::parse(db, generation, tip, &raw[72..CHECK])?;
        if copied {
            // All bytes through COPY_START are mandatory witness fields.
            // Verify the data even when the primary frame happens to be intact.
            recover_copy(&raw, tip)?;
        } else if record.header()[..CHECK] != raw[..CHECK] {
            return Err(Error::Corrupt("noncanonical persistent metadata"));
        }
        Ok(Some(record))
    }

    /// Returns the latest complete record and its slot. Never retry an I/O
    /// error as a torn write, nor roll back a valid but unsupported record.
    fn latest(device: &dyn Device) -> Result<(Self, usize)> {
        match (Self::read(device, 0)?, Self::read(device, 1)?) {
            (None, None) => Err(Error::Corrupt("no valid file header")),
            (Some(a), None) => Ok((a, 0)),
            (None, Some(b)) => Ok((b, 1)),
            (Some(a), Some(b)) => {
                let (aid, ag, at) = a.fields();
                let (bid, bg, bt) = b.fields();
                if aid != bid
                    || (ag == bg && a != b)
                    || (ag < bg && at.seq > bt.seq)
                    || (bg < ag && bt.seq > at.seq)
                {
                    return Err(Error::Corrupt("inconsistent file headers"));
                }
                Ok(if bg > ag { (b, 1) } else { (a, 0) })
            }
        }
    }
}

fn number(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

impl Record for Anchor {
    const FILE: FileId = FileId::Data;
    const MAGIC: [u8; 8] = *b"ALDERDAT";

    fn fields(&self) -> (Id, u64, Tip) {
        (self.db, self.generation, self.tip)
    }

    fn body(&self, bytes: &mut [u8]) {
        bytes[..8].copy_from_slice(&self.live.to_le_bytes());
        if let Some(block) = self.root {
            bytes[8..32].copy_from_slice(&block.encode());
        }
    }

    fn parse(db: Id, generation: u64, tip: Tip, body: &[u8]) -> Result<Self> {
        let live = number(body);
        let root = if live == 0 {
            None
        } else {
            Some(Block::decode(&body[8..32])?)
        };
        Ok(Self {
            db,
            generation,
            tip,
            live,
            root,
        })
    }
}

impl Record for Witness {
    const FILE: FileId = FileId::Log;
    const MAGIC: [u8; 8] = *b"ALDERLOG";

    fn fields(&self) -> (Id, u64, Tip) {
        (self.db, self.generation, self.tip)
    }

    fn body(&self, bytes: &mut [u8]) {
        bytes[..8].copy_from_slice(&self.data_len.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.log_len.to_le_bytes());
    }

    fn parse(db: Id, generation: u64, tip: Tip, body: &[u8]) -> Result<Self> {
        let data_len = number(body);
        let log_len = number(&body[8..]);
        let valid = |len: u64| len <= i64::MAX as u64 && len.is_multiple_of(BLOCK);
        if !valid(data_len) || data_len < DATA_START || !valid(log_len) || log_len < tip.offset {
            return Err(Error::Corrupt("invalid provisioned file length"));
        }
        Ok(Self {
            db,
            generation,
            tip,
            data_len,
            log_len,
        })
    }
}

/// The witness already contains the frame seal as its tip. The remaining
/// bytes of a small frame are its leading CAPACITY bytes and a run of zeros.
/// Check the exact bytes, so this also works for values ending in zeros.
impl Witness {
    pub(super) fn fits(frame: &[u8]) -> bool {
        frame.len() == BLOCK_SIZE && frame[CAPACITY..CHECK].iter().all(|b| *b == 0)
    }

    pub(super) fn write_with_copy(self, d: &dyn Device, slot: usize, frame: &[u8]) -> Result<()> {
        debug_assert!(Self::fits(frame));
        debug_assert_eq!(frame[CHECK..], self.tip.previous);
        let mut raw = self.header();
        raw[8..12].copy_from_slice(&WITH_COPY.to_le_bytes());
        raw[COPY_START..CHECK].copy_from_slice(&frame[..CAPACITY]);
        let seal = hash(&raw[..CHECK]);
        raw[CHECK..].copy_from_slice(&seal);
        d.write(Self::FILE, slot as u64 * BLOCK, &raw)?;
        d.sync(Self::FILE)?;
        Ok(())
    }

    pub(super) fn copy(self, d: &dyn Device, slot: usize) -> Result<Option<Box<[u8; BLOCK_SIZE]>>> {
        let mut raw = [0; BLOCK_SIZE];
        d.read(Self::FILE, slot as u64 * BLOCK, &mut raw)?;
        if raw[8..12] != WITH_COPY.to_le_bytes() {
            return Ok(None);
        }
        let mut expected = self.header();
        expected[8..12].copy_from_slice(&WITH_COPY.to_le_bytes());
        if raw[..COPY_START] != expected[..COPY_START] || raw[CHECK..] != hash(&raw[..CHECK]) {
            return Err(Error::Corrupt("log witness changed during recovery"));
        }
        Ok(Some(recover_copy(&raw, self.tip)?))
    }
}

fn recover_copy(raw: &[u8; BLOCK_SIZE], tip: Tip) -> Result<Box<[u8; BLOCK_SIZE]>> {
    let mut frame = Box::new([0; BLOCK_SIZE]);
    frame[..CAPACITY].copy_from_slice(&raw[COPY_START..CHECK]);
    frame[CHECK..].copy_from_slice(&tip.previous);
    if tip.offset < LOG_START + BLOCK || hash(&frame[..CHECK]) != tip.previous {
        return Err(Error::Corrupt("invalid embedded log frame"));
    }
    Ok(frame)
}
