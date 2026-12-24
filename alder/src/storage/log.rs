use super::meta::{self, Record, Tip, Witness};
use super::{BLOCK, DATA_START, LOG_START, Limits};
use crate::device::{Device, FileId};
use crate::format::{BLOCK_SIZE, Changes};
use crate::{Error, Result, redo};
use std::io;

enum Update<'a> {
    Reservation,
    Contents(Option<&'a [u8]>),
}

/// Only the publisher may install this frame. Encoding performs no
/// database I/O. The helper gets the same immutable edits as the tree.
pub(super) struct Encoded {
    base: Tip,
    last: u64,
    frame: (Vec<u8>, crate::format::Id),
}

impl Encoded {
    pub(super) fn start(
        input: &crate::pager::Input<'_>,
        changes: &Changes,
        base: Tip,
        last: u64,
        bytes: u64,
    ) -> Option<std::sync::mpsc::Receiver<Result<Self>>> {
        let help = input.help.as_ref()?;
        if help.count() <= help.tree_helpers() || bytes > 4 << 20 {
            return None;
        }
        assert!(std::ptr::eq(help.changes(), changes));
        Some(help.submit(help.count() - 1, move |_, edits| {
            Ok(Self {
                base,
                last,
                frame: redo::encode(base.seq + 1, last, base.previous, edits)?,
            })
        }))
    }
}

/// The log. Frames form a chain, in which each names the one before it. A
/// chain starts at the position that an anchor names and runs on from there.
/// A cut may send it back to the start of the file, into space that was
/// free before the cut. It does so at most once after any anchor that a
/// crash can recover from, because the next cut waits until both anchors
/// name this one.
pub(super) struct Log {
    pub proof: Witness,
    slot: usize,
    pub tip: Tip,
    wrap: Option<Wrap>,
}

/// A chain that went back to the start of the file, seen from the anchor
/// before that.
#[derive(Clone, Copy)]
struct Wrap {
    /// Where the first run ends.
    left: u64,
    /// Where the first run begins. The anchor there may still be the one a
    /// crash recovers from, so the second run must end before it.
    bound: u64,
}

pub(super) struct Verified {
    pub(super) end: Tip,
    // Only the frame ending exactly at the latest witness can need repair.
    pub(super) repair: Option<(u64, Box<[u8]>)>,
    /// Where the first run ends if the chain went back to the start.
    pub(super) left: Option<u64>,
}

impl Log {
    pub(super) fn new(proof: Witness, slot: usize, tip: Tip) -> Self {
        Self {
            proof,
            slot,
            tip,
            wrap: None,
        }
    }

    /// Whether a cut here can send the chain back to the start. Only space
    /// that the anchor behind the cut already left free counts. Half the
    /// length of the chain is enough: commits take less than that while a
    /// checkpoint is in flight, or they wait for it.
    pub(super) fn can_wrap(&self, anchor: Tip) -> bool {
        let free = anchor.offset - anchor.layout.start();
        free != 0 && free * 2 >= self.tip.offset - anchor.offset
    }

    /// Go on at the start of the file. Everything up to the tip belongs to
    /// the chain of `anchor`, and stays until that is no longer needed.
    pub(super) fn wrap(&mut self, anchor: Tip) {
        self.wrap = Some(Wrap {
            left: self.tip.offset,
            bound: anchor.offset,
        });
        self.tip.offset = anchor.layout.start();
    }

    /// Both anchors now name a position after the first run.
    pub(super) fn unbind(&mut self) {
        self.wrap = None;
    }

    /// Where the next frame has to end, in a file of at most `file` bytes.
    pub(super) fn limit(&self, file: u64) -> u64 {
        self.wrap.map_or(file, |wrap| wrap.bound)
    }

    /// Bytes that recovery from `anchor` would replay.
    pub(super) fn chain(&self, anchor: Tip) -> u64 {
        match self.wrap {
            Some(wrap) => wrap.left - wrap.bound + self.tip.offset - anchor.layout.start(),
            None => self.tip.offset - anchor.offset,
        }
    }

    pub(super) fn at_start(&self) -> bool {
        self.tip.offset == self.tip.layout.start()
    }

    pub(super) fn slots(&self) -> u64 {
        (self.proof.data_len - DATA_START) / BLOCK
    }

    /// No recorded bytes outside the verified chain can influence replay.
    /// Check the entire chain and required witness before repairing either file.
    pub(super) fn verify(&self, d: &dyn Device, start: Tip) -> Result<Verified> {
        if start.offset > self.proof.log_len {
            return Err(Error::Corrupt("checkpoint outside log"));
        }
        let physical = d.len(FileId::Log)?;
        let mut here = start;
        let mut repair = None;
        let mut left = None;
        let mut proved = here.seq >= self.proof.tip.seq;
        loop {
            let next = if let Some((next, _)) = follow(d, start, here, physical)? {
                next
            } else if !proved
                && let Some(raw) = self.proof.copy(d, self.slot)?
                && places(start, here, physical)
                    .into_iter()
                    .flatten()
                    .any(|(at, through)| {
                        let end = at.offset + raw.len() as u64;
                        end == self.proof.tip.offset && end <= through
                    })
            {
                // Never bridge a gap, hide an I/O error, substitute for
                // another linked frame, or install a copy from an old epoch.
                let Some((seq, seal, _)) = redo::decode(&raw[..], here.seq + 1, here.previous)?
                else {
                    return Err(Error::Corrupt("unlinked embedded log frame"));
                };
                if seq != self.proof.tip.seq || seal != self.proof.tip.previous {
                    return Err(Error::Corrupt("embedded log frame at wrong position"));
                }
                repair = Some((self.proof.tip.offset - raw.len() as u64, raw));
                self.proof.tip
            } else {
                break;
            };
            if next.offset > self.proof.log_len {
                return Err(Error::Corrupt("frame outside provisioned log"));
            }
            // A frame ends after it begins, except across the way back.
            if next.offset <= here.offset {
                left = Some(here.offset);
            }
            here = next;
            if here == self.proof.tip {
                proved = true;
            }
        }
        if !proved {
            return Err(Error::Corrupt("lost or damaged durable log prefix"));
        }
        Ok(Verified {
            end: here,
            repair,
            left,
        })
    }

    /// Both the enlarged files and their new reservation must be durable
    /// before any transaction may rely on the space, even a weak commit.
    pub(super) fn ensure(
        &mut self,
        d: &dyn Device,
        limits: Limits,
        slots: u64,
        log_bytes: u64,
    ) -> Result<()> {
        let data = slots
            .checked_mul(BLOCK)
            .and_then(|v| v.checked_add(DATA_START))
            .ok_or(Error::Limit("data file size"))?;
        let log = self
            .tip
            .offset
            .checked_add(log_bytes)
            .ok_or(Error::Limit("log file size"))?;
        let log_limit = self.limit(limits.log);
        if data > limits.data || log > log_limit {
            return Err(Error::Pressure(if data > limits.data {
                crate::Pressure::DataFile {
                    required: data,
                    limit: limits.data,
                }
            } else {
                crate::Pressure::LogFile {
                    required: log,
                    limit: log_limit,
                }
            }));
        }
        let mut next = self.proof;
        // Reserve the exact paired requirement first. Speculative growth
        // of one file must not consume the other file's last available page.
        for (file, old, minimum) in [
            (FileId::Data, next.data_len, data),
            (FileId::Log, next.log_len, log),
        ] {
            if minimum > old {
                d.grow(file, minimum).map_err(|e| match e.kind() {
                    io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
                        Error::Pressure(crate::Pressure::StorageFull)
                    }
                    _ => Error::Io(e),
                })?;
            }
        }
        next.data_len = grow(d, FileId::Data, next.data_len, data, limits.data)?;
        next.log_len = grow(d, FileId::Log, next.log_len, log, limits.log)?;
        if next != self.proof {
            self.install(d, next, Update::Reservation)?;
        }
        Ok(())
    }

    /// Both anchors name this exact reset tip. Replace the losing witness
    /// first, then its peer. Either length is safe until the first barrier.
    /// Never truncate a file while a crash could still require its old end.
    pub(super) fn trim(&mut self, d: &dyn Device, data_len: u64, log_len: u64) -> Result<u64> {
        // A failed paired growth can leave extra, unclaimed space in
        // just one file. Release it even if the proof need not change.
        let data = d.len(FileId::Data)?;
        let log = d.len(FileId::Log)?;
        if data < self.proof.data_len || log < self.proof.log_len {
            return Err(Error::Corrupt("database file was truncated"));
        }
        if data_len > self.proof.data_len || log_len > self.proof.log_len {
            return Err(Error::Corrupt("trim would increase a reservation"));
        }
        let next = Witness {
            tip: self.tip,
            data_len,
            log_len,
            ..self.proof
        };
        if data_len != self.proof.data_len || log_len != self.proof.log_len {
            self.install(d, next, Update::Reservation)?;
            self.proof.write(d, 1 - self.slot)?;
        }
        for (file, old, end) in [(FileId::Log, log, log_len), (FileId::Data, data, data_len)] {
            if old != end {
                d.recover_length(file, end)?;
                d.sync(file)?;
            }
        }
        Ok((data - data_len) + (log - log_len))
    }

    fn install(&mut self, d: &dyn Device, mut next: Witness, update: Update<'_>) -> Result<()> {
        next.generation = self
            .proof
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("log generations exhausted"))?;
        let slot = 1 - self.slot;
        match update {
            Update::Reservation => next.write(d, slot)?,
            Update::Contents(copy) => {
                debug_assert_eq!(self.proof.log_len, next.log_len);
                debug_assert_eq!(self.proof.data_len, next.data_len);
                if let Some(frame) = copy {
                    next.write_copy(d, slot, frame)?;
                } else {
                    d.write(FileId::Log, meta::header(slot), &next.bytes())?;
                }
                d.sync_contents(FileId::Log)?;
            }
        }
        self.slot = 1 - self.slot;
        self.proof = next;
        Ok(())
    }

    /// No fallible validation after issuing a frame. A partial write could
    /// have reached the device in full. Nothing further may follow an error.
    pub(super) fn append(
        &mut self,
        d: &dyn Device,
        last: u64,
        changes: &Changes,
        durable: bool,
        encoded: Option<Encoded>,
    ) -> Result<()> {
        let (raw, previous) = match encoded {
            Some(ready) if ready.base == self.tip && ready.last == last => ready.frame,
            _ => redo::encode(self.tip.seq + 1, last, self.tip.previous, changes)?,
        };
        let offset = self.tip.offset + raw.len() as u64;
        if offset > self.limit(self.proof.log_len) {
            return Err(Error::Corrupt("log append exceeds reservation"));
        }
        // Log reuse starts at a durable anchor, or at a cut that has just
        // confirmed the whole chain. Otherwise demand an exact witness of
        // the preceding frame. A weak prefix always needs the ordinary two
        // barriers, even if its last edit would fit.
        let copy = durable
            && (self.tip.offset == self.tip.layout.start() || self.tip == self.proof.tip)
            && self.proof.fits(&raw);
        d.write(FileId::Log, self.tip.offset, &raw)
            .map_err(Error::Indeterminate)?;
        self.tip = Tip {
            layout: self.tip.layout,
            seq: last,
            offset,
            previous,
        };
        if durable {
            self.confirm(d, copy.then_some(raw.as_slice()))
                .map_err(|e| match e {
                    Error::Io(e) => Error::Indeterminate(e),
                    other => Error::Indeterminate(io::Error::other(other)),
                })?;
        }
        Ok(())
    }

    pub(super) fn flush(&mut self, d: &dyn Device) -> Result<()> {
        self.confirm(d, None)
    }

    /// A publication without a frame, such as maintenance, starts a fresh
    /// chain at a later sequence. Both anchors must already name this tip
    /// durably. Recording it here lets recovery refuse a stale pair of
    /// anchors, exactly as it does after an ordinary checkpoint. No frame
    /// precedes the tip, so the witness needs only its own barrier.
    pub(super) fn advance(&mut self, d: &dyn Device, tip: Tip) -> Result<()> {
        debug_assert_eq!(self.tip.offset, self.tip.layout.start());
        debug_assert_eq!(tip.offset, tip.layout.start());
        debug_assert!(tip.seq > self.proof.tip.seq);
        self.tip = tip;
        self.install(d, Witness { tip, ..self.proof }, Update::Contents(None))
    }

    /// The witness does not yet name the last frame. Only weak commits
    /// and a recovered weak tail leave the log in this state.
    pub(super) fn unconfirmed(&self) -> bool {
        self.proof.tip.seq < self.tip.seq
    }

    fn confirm(&mut self, d: &dyn Device, copy: Option<&[u8]>) -> Result<()> {
        if self.unconfirmed() {
            if copy.is_none() {
                d.sync_contents(FileId::Log)?;
            }
            self.install(
                d,
                Witness {
                    tip: self.tip,
                    ..self.proof
                },
                Update::Contents(copy),
            )?;
        }
        Ok(())
    }
}

/// Where the frame after `here` can begin, in the chain that starts at
/// `base`, and the offset it has to end by. The first run lies at `base` or
/// after it. A cut can have ended it anywhere, and the chain then goes on at
/// the start of the file, in the space before `base`.
fn places(base: Tip, here: Tip, physical: u64) -> [Option<(Tip, u64)>; 2] {
    let start = Tip {
        offset: here.layout.start(),
        ..here
    };
    if here.offset < base.offset {
        [Some((here, base.offset)), None]
    } else {
        let back = (base.offset > start.offset).then_some((start, base.offset));
        [Some((here, physical)), back]
    }
}

/// The frame after `here` in the chain that starts at `base`: the position
/// after it, and its edits. A frame belongs to the chain only if it names
/// the frame before it, whose digest covers a random seed. No frame of an
/// earlier pass over the same space can do that.
pub(super) fn follow(
    d: &dyn Device,
    base: Tip,
    here: Tip,
    physical: u64,
) -> Result<Option<(Tip, Changes)>> {
    for (at, through) in places(base, here, physical).into_iter().flatten() {
        if let Some(found) = read(d, at, through)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

fn read(d: &dyn Device, tip: Tip, through: u64) -> Result<Option<(Tip, Changes)>> {
    let remaining = through.saturating_sub(tip.offset);
    if remaining < BLOCK {
        return Ok(None);
    }
    let mut block = [0; BLOCK_SIZE];
    d.read(FileId::Log, tip.offset, &mut block)?;
    let first = tip.seq + 1;
    let Some(len) = redo::header_len(&block, first, tip.previous)? else {
        return Ok(None);
    };
    if len as u64 > remaining {
        return Ok(None);
    }
    let mut raw;
    let bytes: &[u8] = if len == BLOCK_SIZE {
        &block
    } else {
        raw = vec![0; len];
        raw[..BLOCK_SIZE].copy_from_slice(&block);
        d.read(FileId::Log, tip.offset + BLOCK, &mut raw[BLOCK_SIZE..])?;
        &raw
    };
    Ok(
        redo::decode(bytes, first, tip.previous)?.map(|(seq, previous, changes)| {
            (
                Tip {
                    layout: tip.layout,
                    seq,
                    offset: tip.offset + len as u64,
                    previous,
                },
                changes,
            )
        }),
    )
}

/// Modest geometric growth of the space after the headers. On a small or
/// almost full disk retry the exact reservation before returning pressure.
/// A failed flush is never retried.
fn grow(d: &dyn Device, file: FileId, old: u64, need: u64, limit: u64) -> Result<u64> {
    if need <= old {
        return Ok(old);
    }
    let start = match file {
        FileId::Data => DATA_START,
        FileId::Log => LOG_START,
    };
    let (used, needed) = (old - start, need - start);
    // Two working blocks accommodate an initial tree and a copy, or
    // two small commits. Catch up to the normal growth schedule when
    // the database outgrows that first allocation.
    let target = start
        + if used == 0 && needed <= 2 * BLOCK {
            2 * BLOCK
        } else if used < 8 * BLOCK {
            8 * BLOCK
        } else {
            used + (used / 2).clamp(8 * BLOCK, 1024 * BLOCK)
        };
    let wanted = need.max(target).next_multiple_of(BLOCK).min(limit);
    let mut n = wanted;
    loop {
        match d.grow(file, n) {
            Ok(()) => {
                d.sync(file)?;
                return Ok(n);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
                ) =>
            {
                if n != need {
                    n = need;
                } else {
                    return Err(Error::Pressure(crate::Pressure::StorageFull));
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
}

pub(super) fn check_lengths(d: &dyn Device, data: u64, log: u64, limits: Limits) -> Result<()> {
    if data < DATA_START
        || log < LOG_START
        || d.len(FileId::Data)? < data
        || d.len(FileId::Log)? < log
    {
        return Err(Error::Corrupt("database file was truncated"));
    }
    if data > limits.data || log > limits.log {
        return Err(Error::Limit("existing files exceed host limits"));
    }
    Ok(())
}
