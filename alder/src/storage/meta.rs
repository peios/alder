//! Two independent 4 KiB records in each file, each at the start of its own
//! region of [GUARD] bytes. The two data anchors are
//! installed one at a time. The first must stick before the second is
//! written or any space is recycled. The second must stick before the first
//! is written again, and by default before any space is recycled as well.
//! Log records alternate. A surviving witness must always prove a recoverable
//! prefix, even if interrupted before its own barrier. Either that entire
//! prefix crossed an earlier barrier, or the only exception is a final
//! frame stored in full in this witness as well as in the log. An extended
//! witness owns one dedicated 64 KiB area in its region. Neither the other
//! witness nor the log can overwrite that area. The header authenticates
//! the copy.
use super::{BLOCK, DATA_START, GUARD, LOG_START};
use crate::device::{Device, FileId};
use crate::format::{BLOCK_SIZE, Block, Id, fresh_id, hash};
use crate::{Error, LogLayout, Result};

const CHECK: usize = BLOCK_SIZE - 16;
// Replay must use exactly the group layout charged at admission. Revision
// 2 raises the maximum inline entry from 984 to 2039 bytes.
const SPLITS: u32 = 2;
// Versions 1 to 3 kept both copies of a header in adjacent blocks. In
// versions 4 and 5 a chain of frames was one run of blocks, and a build that
// expects that would call a log damaged whose chain went back to the start.
// All five are refused. Both files and both slots carry the same version.
const COMPACT_FORMAT: u32 = 6;
// Use a distinct version in BOTH files. An opener that does not know the
// layout must refuse the database even if the newest witness is torn or
// has no copy.
const EXTENDED_FORMAT: u32 = 7;
const AREA: u64 = 64 << 10;
// The final block of an area stays unused. Earlier layouts needed that to
// keep the last copy apart from the first frame. The documented capacity of
// 60 KiB still follows from it.
const MAX_COPY: u64 = AREA - BLOCK;
const EXTERNAL: &[u8; 8] = b"ALDX0001";
const COPY_START: usize = 88;
const CAPACITY: usize = CHECK - COPY_START;
/// Conservative body size for a single-barrier commit. The actual frame
/// can still fit if a longer record happens to end with enough zero bytes.
pub(crate) const COPY_BODY: usize = CAPACITY - crate::redo::HEADER;

impl LogLayout {
    pub(super) fn start(self) -> u64 {
        LOG_START
    }

    pub(crate) fn copy_body(self) -> usize {
        match self {
            Self::Compact => COPY_BODY,
            Self::Extended => MAX_COPY as usize - crate::redo::HEADER - 16,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Tip {
    pub layout: LogLayout,
    pub seq: u64,
    pub offset: u64,
    pub previous: Id,
}

impl Tip {
    /// The start of a new chain at the start of the file. No frame of any
    /// earlier chain can name its random seed.
    pub(super) fn fresh(layout: LogLayout, seq: u64) -> Result<Self> {
        Ok(Self {
            layout,
            seq,
            offset: layout.start(),
            previous: fresh_id()?,
        })
    }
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
    // False for an interrupted write.
    complete: [bool; 2],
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
        let version = match tip.layout {
            LogLayout::Compact => COMPACT_FORMAT,
            LogLayout::Extended => EXTENDED_FORMAT,
        };
        raw[8..12].copy_from_slice(&version.to_le_bytes());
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
        device.write(Self::FILE, header(slot), &self.bytes())?;
        device.sync(Self::FILE)?;
        Ok(())
    }

    fn read(device: &dyn Device, slot: usize) -> Result<Option<Self>> {
        let mut raw = [0; BLOCK_SIZE];
        device.read(Self::FILE, header(slot), &mut raw)?;
        if raw[CHECK..] != hash(&raw[..CHECK]) {
            return Ok(None);
        }
        if raw[..8] != Self::MAGIC {
            return Err(Error::Corrupt("unexpected file header"));
        }
        let version = u32::from_le_bytes(raw[8..12].try_into().unwrap());
        let layout = match version {
            COMPACT_FORMAT => LogLayout::Compact,
            EXTENDED_FORMAT => LogLayout::Extended,
            _ => return Err(Error::UnsupportedFormat),
        };
        if raw[12..16] != SPLITS.to_le_bytes() {
            return Err(Error::UnsupportedFormat);
        }
        let db = raw[16..32].try_into().unwrap();
        let generation = number(&raw[32..]);
        let tip = Tip {
            layout,
            seq: number(&raw[40..]),
            offset: number(&raw[48..]),
            previous: raw[56..72].try_into().unwrap(),
        };
        if db == [0; 16]
            || generation == 0
            || tip.seq == u64::MAX
            || tip.offset < layout.start()
            || !tip.offset.is_multiple_of(BLOCK)
        {
            return Err(Error::Corrupt("invalid persistent metadata"));
        }
        let record = Self::parse(db, generation, tip, &raw[72..CHECK])?;
        if Self::FILE == FileId::Log && has_copy(&raw) {
            // All bytes through COPY_START are mandatory witness fields.
            // Verify the data even when the primary frame happens to be intact.
            if recover_copy(device, slot, &raw, tip)?.is_none() {
                // The header can reach disk before its companion copy.
                // A broken pair is an interrupted slot, even when the
                // primary frame happens to be complete.
                return Ok(None);
            }
        } else if record.header()[12..CHECK] != raw[12..CHECK] {
            return Err(Error::Corrupt("noncanonical persistent metadata"));
        }
        Ok(Some(record))
    }

    /// Returns the latest complete record and its slot. Never retry an I/O
    /// error as a torn write, nor roll back a valid but unsupported record.
    fn latest(device: &dyn Device) -> Result<Selected<Self>> {
        let copies = [Self::read(device, 0)?, Self::read(device, 1)?];
        let complete = copies.map(|copy| copy.is_some());
        let (record, slot) = match copies {
            [None, None] => return Err(Error::Corrupt("no valid file header")),
            [Some(a), None] => (a, 0),
            [None, Some(b)] => (b, 1),
            [Some(a), Some(b)] => {
                let (aid, ag, at) = a.fields();
                let (bid, bg, bt) = b.fields();
                if aid != bid
                    || at.layout != bt.layout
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
            complete,
        })
    }
}

/// What replacing both anchors does next. Every switch to a new tree runs
/// these steps in this order, once a barrier covers the pages of that tree
/// and the witness is not behind it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Switch {
    FirstAnchor,
    FirstBarrier,
    SecondAnchor,
    SecondBarrier,
    Done,
}

impl Switch {
    pub(super) fn step(self, d: &dyn Device, anchor: &Anchor) -> Result<Self> {
        Ok(match self {
            Self::FirstAnchor => {
                d.write(FileId::Data, header(0), &anchor.bytes())?;
                Self::FirstBarrier
            }
            // One torn write could leave neither anchor, so the second is
            // not touched while the first may be torn. From here on the
            // first alone names the new tree durably.
            Self::FirstBarrier => {
                d.sync_contents(FileId::Data)?;
                Self::SecondAnchor
            }
            Self::SecondAnchor => {
                d.write(FileId::Data, header(1), &anchor.bytes())?;
                Self::SecondBarrier
            }
            // Keeps a spare name for the tree should the first be lost
            // later, and must come before the first is written again.
            Self::SecondBarrier => {
                d.sync_contents(FileId::Data)?;
                Self::Done
            }
            Self::Done => Self::Done,
        })
    }
}

impl Anchor {
    /// The one after this, with a new tree still to be filled in.
    pub(super) fn next(&self, tip: Tip) -> Result<Self> {
        Ok(Self {
            db: self.db,
            generation: self
                .generation
                .checked_add(1)
                .ok_or(Error::Limit("checkpoint generations exhausted"))?,
            tip,
            live: 0,
            root: None,
        })
    }

    /// Replace both anchors, up to but not including `end`.
    pub(super) fn install(&self, d: &dyn Device, end: Switch) -> Result<()> {
        let mut next = Switch::FirstAnchor;
        while next != end {
            next = next.step(d, self)?;
        }
        Ok(())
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
    pub(super) fn fits(&self, frame: &[u8]) -> bool {
        Self::inline(frame)
            || (self.tip.layout == LogLayout::Extended && frame.len() as u64 <= MAX_COPY)
    }

    fn inline(frame: &[u8]) -> bool {
        frame.len() == BLOCK_SIZE && frame[CAPACITY..CHECK].iter().all(|b| *b == 0)
    }

    /// Overwrite only the losing slot and its own area. The caller must
    /// apply the appropriate log barrier before changing the winner.
    pub(super) fn write_copy(self, d: &dyn Device, slot: usize, frame: &[u8]) -> Result<()> {
        debug_assert!(self.fits(frame));
        debug_assert_eq!(frame[frame.len() - 16..], self.tip.previous);
        let mut raw = self.header();
        if Self::inline(frame) {
            raw[COPY_START..CHECK].copy_from_slice(&frame[..CAPACITY]);
        } else {
            raw[COPY_START..COPY_START + 8].copy_from_slice(EXTERNAL);
            raw[COPY_START + 8..COPY_START + 16]
                .copy_from_slice(&(frame.len() as u64).to_le_bytes());
            d.write(FileId::Log, area(slot), frame)?;
        }
        let seal = hash(&raw[..CHECK]);
        raw[CHECK..].copy_from_slice(&seal);
        d.write(FileId::Log, header(slot), &raw)?;
        Ok(())
    }

    pub(super) fn copy(self, d: &dyn Device, slot: usize) -> Result<Option<Box<[u8]>>> {
        let mut raw = [0; BLOCK_SIZE];
        d.read(Self::FILE, header(slot), &mut raw)?;
        if !has_copy(&raw) {
            return Ok(None);
        }
        let expected = self.header();
        if raw[..COPY_START] != expected[..COPY_START] || raw[CHECK..] != hash(&raw[..CHECK]) {
            return Err(Error::Corrupt("log witness changed during recovery"));
        }
        let frame = recover_copy(d, slot, &raw, self.tip)?
            .ok_or(Error::Corrupt("log copy changed during recovery"))?;
        Ok(Some(frame))
    }
}

/// Earlier layouts kept both copies in the first two blocks of files that
/// can be shorter than one region. Name such a file before a length check
/// calls it truncated. A torn first copy still reads as truncated.
pub(super) fn refuse_older(d: &dyn Device) -> Result<()> {
    if d.len(FileId::Data)? < BLOCK {
        return Ok(());
    }
    let mut raw = [0; BLOCK_SIZE];
    d.read(FileId::Data, 0, &mut raw)?;
    let version = u32::from_le_bytes(raw[8..12].try_into().unwrap());
    if raw[CHECK..] == hash(&raw[..CHECK]) && raw[..8] == Anchor::MAGIC && version < COMPACT_FORMAT
    {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

/// Where each file keeps copy `slot` of its header.
pub(super) fn header(slot: usize) -> u64 {
    debug_assert!(slot < 2);
    slot as u64 * GUARD
}

/// Where an extended log keeps the frame copy that belongs to witness `slot`.
fn area(slot: usize) -> u64 {
    debug_assert!(slot < 2);
    header(slot) + BLOCK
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
        if self.complete == [true, true] {
            return Ok(());
        }
        let other = 1 - self.slot;
        if let Some(frame) = self.record.copy(d, self.slot)? {
            self.record.write_copy(d, other, &frame)?;
            d.sync(FileId::Log)?;
            Ok(())
        } else {
            self.record.write(d, other)
        }
    }
}

fn recover_copy(
    d: &dyn Device,
    slot: usize,
    raw: &[u8; BLOCK_SIZE],
    tip: Tip,
) -> Result<Option<Box<[u8]>>> {
    if &raw[COPY_START..COPY_START + 8] == EXTERNAL {
        let len = number(&raw[COPY_START + 8..]);
        if tip.layout != LogLayout::Extended
            || len == 0
            || len > MAX_COPY
            || !len.is_multiple_of(BLOCK)
            || tip.offset < tip.layout.start() + len
            || raw[COPY_START + 16..CHECK].iter().any(|b| *b != 0)
        {
            return Err(Error::Corrupt("invalid extended log copy"));
        }
        let mut frame = vec![0; len as usize].into_boxed_slice();
        d.read(FileId::Log, area(slot), &mut frame)?;
        let (body, seal) = frame.split_at(frame.len() - 16);
        return Ok((seal == tip.previous && hash(body) == tip.previous).then_some(frame));
    }
    let mut frame = Box::new([0; BLOCK_SIZE]);
    frame[..CAPACITY].copy_from_slice(&raw[COPY_START..CHECK]);
    frame[CHECK..].copy_from_slice(&tip.previous);
    if tip.offset < tip.layout.start() + BLOCK || hash(&frame[..CHECK]) != tip.previous {
        return Err(Error::Corrupt("invalid embedded log frame"));
    }
    Ok(Some(frame))
}
