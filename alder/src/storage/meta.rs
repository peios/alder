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
// Replay must use exactly the group layout charged at admission. Revision
// 2 raises the maximum inline entry from 984 to 2039 bytes.
const SPLITS: u32 = 2;
// Both log slots use this version, including plain (zero payload) records.
// A reader which cannot repair interrupted copies must reject both slots.
const LOG_FORMAT: u32 = 2;
const COPY_START: usize = 88;
const CAPACITY: usize = CHECK - COPY_START;
/// Conservative body size for a single-barrier commit. The actual frame
/// can still fit if a longer record happens to end with enough zero bytes.
pub(crate) const COPY_BODY: usize = CAPACITY - crate::redo::HEADER;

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

pub(super) struct Selected<T> {
    pub record: T,
    pub slot: usize,
    // False for an interrupted write or for a legacy version. A legacy
    // winner must itself be replaced last, after the other slot is stable.
    current: [bool; 2],
}

pub(super) trait Record: Sized + Copy + Eq {
    const FILE: FileId;
    const MAGIC: [u8; 8];
    const VERSION: u32 = FORMAT;

    fn fields(&self) -> (Id, u64, Tip);
    fn body(&self, bytes: &mut [u8]);
    fn parse(db: Id, generation: u64, tip: Tip, body: &[u8]) -> Result<Self>;

    fn header(&self) -> [u8; BLOCK_SIZE] {
        let (db, generation, tip) = self.fields();
        let mut raw = [0; BLOCK_SIZE];
        raw[..8].copy_from_slice(&Self::MAGIC);
        raw[8..12].copy_from_slice(&Self::VERSION.to_le_bytes());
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
        Ok(Self::read_versioned(device, slot)?.map(|(record, _)| record))
    }

    fn read_versioned(device: &dyn Device, slot: usize) -> Result<Option<(Self, bool)>> {
        let mut raw = [0; BLOCK_SIZE];
        device.read(Self::FILE, slot as u64 * BLOCK, &mut raw)?;
        if raw[CHECK..] != hash(&raw[..CHECK]) {
            return Ok(None);
        }
        if raw[..8] != Self::MAGIC {
            return Err(Error::Corrupt("unexpected file header"));
        }
        let current = raw[8..12] == Self::VERSION.to_le_bytes();
        if (!current && raw[8..12] != FORMAT.to_le_bytes()) || raw[12..16] != SPLITS.to_le_bytes() {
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
        if Self::FILE == FileId::Log && current && has_copy(&raw) {
            // All bytes through COPY_START are mandatory witness fields.
            // Verify the data even when the primary frame happens to be intact.
            recover_copy(&raw, tip)?;
        } else if record.header()[12..CHECK] != raw[12..CHECK] {
            return Err(Error::Corrupt("noncanonical persistent metadata"));
        }
        Ok(Some((record, current)))
    }

    /// Returns the latest complete record and its slot. Never retry an I/O
    /// error as a torn write, nor roll back a valid but unsupported record.
    fn latest(device: &dyn Device) -> Result<Selected<Self>> {
        let versions = [
            Self::read_versioned(device, 0)?,
            Self::read_versioned(device, 1)?,
        ];
        let current = versions.map(|v| v.is_some_and(|(_, current)| current));
        let (record, slot) = match versions {
            [None, None] => return Err(Error::Corrupt("no valid file header")),
            [Some((a, _)), None] => (a, 0),
            [None, Some((b, _))] => (b, 1),
            [Some((a, _)), Some((b, _))] => {
                let (aid, ag, at) = a.fields();
                let (bid, bg, bt) = b.fields();
                if aid != bid
                    || (ag == bg && a != b)
                    || (ag < bg && at.seq > bt.seq)
                    || (bg < ag && bt.seq > at.seq)
                {
                    return Err(Error::Corrupt("inconsistent file headers"));
                }
                if bg > ag { (b, 1) } else { (a, 0) }
            }
        };
        Ok(Selected {
            record,
            slot,
            current,
        })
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
    const VERSION: u32 = LOG_FORMAT;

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

    pub(super) fn with_copy(self, frame: &[u8]) -> [u8; BLOCK_SIZE] {
        debug_assert!(Self::fits(frame));
        debug_assert_eq!(frame[CHECK..], self.tip.previous);
        let mut raw = self.header();
        raw[COPY_START..CHECK].copy_from_slice(&frame[..CAPACITY]);
        let seal = hash(&raw[..CHECK]);
        raw[CHECK..].copy_from_slice(&seal);
        raw
    }

    pub(super) fn copy(self, d: &dyn Device, slot: usize) -> Result<Option<Box<[u8; BLOCK_SIZE]>>> {
        let mut raw = [0; BLOCK_SIZE];
        d.read(Self::FILE, slot as u64 * BLOCK, &mut raw)?;
        if raw[8..12] != LOG_FORMAT.to_le_bytes() || !has_copy(&raw) {
            return Ok(None);
        }
        let expected = self.header();
        if raw[..COPY_START] != expected[..COPY_START] || raw[CHECK..] != hash(&raw[..CHECK]) {
            return Err(Error::Corrupt("log witness changed during recovery"));
        }
        Ok(Some(recover_copy(&raw, self.tip)?))
    }
}

fn has_copy(raw: &[u8; BLOCK_SIZE]) -> bool {
    raw[COPY_START..CHECK].iter().any(|b| *b != 0)
}

impl Selected<Witness> {
    /// Run after the selected chain is synced but before trimming files,
    /// repairing anchors or changing the log seed. A later partial write
    /// could otherwise complete a torn witness from the previous epoch.
    /// If this repair itself completes that witness, its chain is still
    /// available and the next open can recover it in the usual way.
    pub(super) fn restore_pair(&self, d: &dyn Device) -> Result<()> {
        if self.current == [true, true] {
            return Ok(());
        }
        let other = 1 - self.slot;
        if !self.current[self.slot] {
            self.record.write(d, other)?;
            self.record.write(d, self.slot)
        } else if let Some(frame) = self.record.copy(d, self.slot)? {
            d.write(
                FileId::Log,
                other as u64 * BLOCK,
                &self.record.with_copy(&frame[..]),
            )?;
            d.sync(FileId::Log)?;
            Ok(())
        } else {
            self.record.write(d, other)
        }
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
