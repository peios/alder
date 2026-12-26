//! Single ordered disk publisher. Read calls only need Pager. The publisher
//! must drain prior physical readers before returning to ordinary writes
//! or private staging after a switch. Either can reuse released slots.
//! Ordinary checkpoints retain logical snapshots through history.
//! A maintenance switch instead requires every old snapshot to finish first.
//!
//! The data file contains two anchors and immutable blocks. The log file
//! contains two alternating length/flush witnesses and complete redo frames.
//! A checkpoint switches both anchors before the log can start another chain.
//! Commits that overlap one carry the chain on, and may take it back to the
//! start of the file.
mod arena;
mod flight;
pub(crate) use flight::{Finished, Runner, Spent};
mod log;
mod meta;
#[cfg(test)]
pub(crate) use meta::COPY_BODY;
mod pace;
mod private;
#[cfg(target_os = "linux")]
mod restore;
pub(crate) use private::Private;
#[cfg(test)]
mod tests;

use self::arena::Arena;
use self::flight::{Flight, Job, Shared};
use self::log::Log;
use self::meta::{Anchor, Record, Tip, Witness};
use self::pace::Pace;
use crate::device::{Device, FileId};
use crate::format::{BLOCK_SIZE, Changes, Id, fresh_id};
use crate::halt::Halt;
use crate::pager::Pager;
use crate::tree::{Frozen, Plan, Prewrite, Tree};
use crate::{Error, LogLayout, PageChecks, Result, SpaceReserve, redo};
use std::panic::resume_unwind;
use std::sync::{Arc, Weak};
use std::time::Duration;
use std::{io, thread};

pub(crate) const BLOCK: u64 = BLOCK_SIZE as u64;
/// Each copy of a file's header has a region of this size to itself, and
/// nothing else is ever written there. The copy sits at the start of its
/// region, followed in an extended log by its frame copy. A torn write
/// that also destroys the storage around it therefore reaches one copy at
/// most. The fault tests cover aligned units of up to 512 KiB.
pub(crate) const GUARD: u64 = 1 << 20;
pub(crate) const DATA_START: u64 = 2 * GUARD;
pub(crate) const LOG_START: u64 = 2 * GUARD;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub(crate) layout: Option<LogLayout>,
    pub(crate) checks: PageChecks,
    pub(crate) data: u64,
    pub(crate) log: u64,
    pub(crate) dirty: usize,
}

impl Limits {
    pub(crate) fn validate(self) -> Result<()> {
        let valid = |n: u64| n <= i64::MAX as u64 && n.is_multiple_of(BLOCK);
        if !valid(self.data)
            || !valid(self.log)
            || self.data < DATA_START + BLOCK
            || self.log < LOG_START + BLOCK
        {
            return Err(Error::Invalid(
                "file limits must be multiples of 4096 with room for a block after the headers",
            ));
        }
        Ok(())
    }
}

pub(crate) struct Storage {
    used_index: bool,
    device: Arc<dyn Device>,
    limits: Limits,
    reserve: SpaceReserve,
    anchor: Anchor,
    current: Tree,
    private: Weak<()>,
    log: Log,
    arena: Arena,
    retired: Vec<u64>,
    peak: u64,
    prewrite: Option<Box<Prewrite>>,
    groups: u64,
    skip_prewrite: u8,
    pace: Pace,
    /// Leave the second anchor of an ordinary checkpoint to the next
    /// barrier on the data file.
    defer: bool,
    /// The second anchor was written and no barrier has covered it yet.
    /// The first anchor is then the only durable name for the tree, so it
    /// must not be rewritten until this is false again.
    exposed: bool,
    /// Checkpoint through a cut: seal the tree in the shape it has in
    /// memory, then settle. No leaf is packed or written early.
    exact: bool,
    /// Whether the caller asked for that. Overlapped checkpoints need it
    /// whatever the caller asked for, and give it back when they end.
    exact_wanted: bool,
    /// Let commits overlap a checkpoint: cut when half the dirty budget is
    /// in use, then write the frozen tree away from the writer position.
    overlap: bool,
    /// A checkpoint between its cut and its finish. The anchor, the peak
    /// and the retirements above still describe the checkpoint before it.
    /// Its job has the allocation map.
    flight: Option<Flight>,
    stopped: bool,
    /// The same for the whole instance, which can stop for reasons of its
    /// own. The thread of a checkpoint in flight reads and sets it.
    halt: Arc<Halt>,
}

impl Storage {
    pub(crate) fn create(device: Arc<dyn Device>, limits: Limits) -> Result<Self> {
        limits.validate()?;
        let layout = limits.layout.unwrap_or_default();
        let db = fresh_id()?;
        let tip = Tip {
            layout,
            seq: 0,
            offset: layout.start(),
            previous: fresh_id()?,
        };
        let anchor = Anchor {
            db,
            generation: 1,
            tip,
            live: 0,
            root: None,
        };
        let proof = Witness {
            db,
            generation: 1,
            tip,
            data_len: DATA_START,
            log_len: layout.start(),
        };
        let d = device.as_ref();
        if d.len(FileId::Data)? != 0 || d.len(FileId::Log)? != 0 {
            return Err(Error::AlreadyExists);
        }
        d.grow(FileId::Log, layout.start())?;
        d.grow(FileId::Data, DATA_START)?;
        d.write(FileId::Log, meta::header(0), &proof.bytes())?;
        proof.write(d, 1)?;
        d.write(FileId::Data, meta::header(0), &anchor.bytes())?;
        anchor.write(d, 1)?;
        Ok(Self {
            used_index: false,
            device,
            limits,
            reserve: SpaceReserve::default(),
            anchor,
            current: Tree::default(),
            private: Weak::new(),
            log: Log::new(proof, 1, tip),
            arena: Arena::default(),
            retired: Vec::new(),
            peak: 0,
            prewrite: None,
            groups: 0,
            skip_prewrite: 0,
            pace: Pace::default(),
            defer: false,
            exposed: false,
            exact: false,
            exact_wanted: false,
            overlap: false,
            flight: None,
            stopped: false,
            halt: Arc::default(),
        })
    }

    // Recovery and offline restore must agree exactly on the winning
    // records, lengths and recoverable prefix before they change any file.
    fn inspect(
        d: &dyn Device,
        limits: Limits,
    ) -> Result<(
        meta::Selected<Anchor>,
        meta::Selected<Witness>,
        Log,
        log::Verified,
    )> {
        limits.validate()?;
        meta::refuse_older(d)?;
        log::check_lengths(d, DATA_START, LOG_START, limits)?;
        let selected = Anchor::latest(d)?;
        let anchor = selected.record;
        let layout = anchor.tip.layout;
        if limits.layout.is_some_and(|wanted| wanted != layout) {
            return Err(Error::Invalid(
                "log layout differs from the existing database",
            ));
        }
        let witnesses = Witness::latest(d)?;
        let proof = witnesses.record;
        if proof.tip.layout != layout {
            return Err(Error::Corrupt("log layout differs between files"));
        }
        if proof.db != anchor.db {
            return Err(Error::Corrupt("different database identities"));
        }
        log::check_lengths(d, proof.data_len, proof.log_len, limits)?;
        let log = Log::new(proof, witnesses.slot, anchor.tip);
        let verified = log.verify(d, anchor.tip)?;
        Ok((selected, witnesses, log, verified))
    }

    pub(crate) fn open(
        device: Arc<dyn Device>,
        pager: &Pager,
        limits: Limits,
    ) -> Result<(Self, Tree)> {
        let d = device.as_ref();
        let (selected, witnesses, log, verified) = Self::inspect(d, limits)?;
        let (anchor, at) = (selected.record, selected.slot);
        let proof = witnesses.record;
        let mut tree = Tree::from_disk(anchor.root);
        let end = verified.end;
        let cached = arena::index::read(d, limits.checks, &log, anchor, end)?;
        let used_index = cached.is_some();
        let arena = match cached {
            Some(map) => map,
            None => Arena::load(&tree, pager, log.slots(), anchor.live)?,
        };

        // A process crash may have left the winning anchor and log solely in
        // the OS cache. Re-establish them before touching the other anchor
        // or discarding even an apparently unused tail.
        // Leave the witness untouched. Another crash either leaves its
        // copy usable again or retains the complete primary frame.
        if let Some((offset, bytes)) = verified.repair {
            d.write(FileId::Log, offset, &bytes[..])?;
        }
        d.sync(FileId::Log)?;
        witnesses.restore_pair(d)?;
        d.sync(FileId::Data)?;
        d.recover_length(FileId::Log, proof.log_len)?;
        d.recover_length(FileId::Data, proof.data_len)?;
        d.sync(FileId::Log)?;
        d.sync(FileId::Data)?;
        // Rewrite the other anchor even when it reads as equal. A copy
        // read from the cache is no evidence that storage holds it: a
        // deferred second anchor reaches storage only with a later
        // barrier, and one that failed covers nothing afterwards.
        anchor.write(d, 1 - at)?;
        let mut storage = Self {
            used_index,
            device,
            limits,
            reserve: SpaceReserve::default(),
            anchor,
            current: Tree::default(),
            private: Weak::new(),
            log,
            arena,
            retired: Vec::new(),
            peak: anchor.live,
            prewrite: None,
            groups: 0,
            skip_prewrite: 0,
            pace: Pace::default(),
            defer: false,
            exposed: false,
            exact: false,
            exact_wanted: false,
            overlap: false,
            flight: None,
            stopped: false,
            halt: Arc::default(),
        };
        while storage.log.tip != end {
            let (d, base) = (storage.device.as_ref(), storage.anchor.tip);
            let (next, changes) = log::follow(d, base, storage.log.tip, proof.log_len)?
                .ok_or(Error::Corrupt("log changed during recovery"))?;
            let plan = loop {
                if !storage.pending() {
                    break tree.replay(pager, &changes, limits.dirty)?;
                }
                match tree.edit_bounded(pager, &changes, limits.dirty) {
                    Ok(plan) if storage.dirty_cost(&plan) <= limits.dirty => break plan,
                    Ok(_) | Err(Error::Pressure(crate::Pressure::Planning { .. })) => (),
                    Err(e) => return Err(e),
                }
                // Keep the exact continuation of the old chain in both
                // anchors. A second crash can resume at this boundary.
                tree = storage.seal(&tree, false, None)?;
            };
            let (required, live) = storage.requirements(&plan)?;
            if required > storage.log.slots() {
                return Err(Error::Corrupt("missing recovery reservation"));
            }
            storage.peak = storage.peak.max(live);
            if storage.retired.is_empty() {
                storage.retired = plan.retired;
            } else {
                storage.retired.extend(plan.retired);
            }
            tree = plan.tree;
            storage.log.tip = next;
        }
        if proof.log_len > anchor.tip.layout.start() {
            // Even where the first frame was torn, never reuse its seed.
            tree = storage.seal(&tree, true, None)?;
        }
        storage.current = tree.clone();
        Ok((storage, tree))
    }

    pub(crate) fn layout(&self) -> LogLayout {
        self.anchor.tip.layout
    }

    pub(crate) fn id(&self) -> Id {
        self.anchor.db
    }
    pub(crate) fn used_index(&self) -> bool {
        self.used_index
    }

    /// Called under publisher exclusion. Reconstruct the exact durable
    /// base and compare it to the map that currently controls allocation.
    /// Ignore clean cache hits and any optional map stored in the log.
    pub(crate) fn verify(&self) -> Result<()> {
        self.verify_and_count().map(|_| ())
    }

    fn verify_and_count(&self) -> Result<u64> {
        // The anchors are changing and the job has the allocation map.
        if self.flight.is_some() {
            return Err(Error::Busy);
        }
        let d = self.device.as_ref();
        for slot in 0..2 {
            if Anchor::read(d, slot)? != Some(self.anchor) || Witness::read(d, slot)?.is_none() {
                return Err(Error::Corrupt("damaged file header"));
            }
        }
        if Witness::latest(d)?.record != self.log.proof {
            return Err(Error::Corrupt("unexpected log witness"));
        }
        log::check_lengths(
            d,
            self.log.proof.data_len,
            self.log.proof.log_len,
            self.limits,
        )?;
        let pager = Pager::new(Some(self.device.clone()), 0);
        let tree = Tree::from_disk(self.anchor.root);
        let (arena, pointers) = Arena::inspect(&tree, &pager, self.log.slots(), self.anchor.live)?;
        if self.arena.live != arena.live || arena.absent_from(&self.arena) != 0 {
            return Err(Error::Corrupt("incorrect allocation map"));
        }
        let log = self.log.verify(d, self.anchor.tip)?;
        if log.end != self.log.tip || log.repair.is_some() {
            return Err(Error::Corrupt("damaged active log"));
        }
        Ok(pointers)
    }
    pub(crate) fn seq(&self) -> u64 {
        self.log.tip.seq
    }
    pub(crate) fn checkpoint_seq(&self) -> u64 {
        self.anchor.tip.seq
    }
    pub(crate) fn pending(&self) -> bool {
        self.seq() != self.checkpoint_seq()
    }

    /// A blocking checkpoint would free something: dirty memory and
    /// retired slots where commits are pending, and the log wherever the
    /// anchor sits inside a chain.
    pub(crate) fn reclaimable(&self) -> bool {
        self.pending() || !self.log.at_start()
    }

    /// A checkpoint would cost little beside the log it lets later commits
    /// reuse. Require the dirty blocks to fit in both 1 MiB and a third of
    /// the used log. Limit the data file too, bounding retirements and map
    /// construction.
    fn cheap(&self) -> bool {
        let used = self.log_used() / BLOCK;
        let pages = self.current.dirty_count();
        used >= 64 && self.log.slots() <= 4096 && pages <= 256 && used >= 3 * pages
    }

    /// The next few commits would grow the log.
    fn crowded(&self) -> bool {
        self.log.proof.log_len - self.log.tip.offset < 16 * BLOCK
    }

    /// A cut now would keep the log from growing. It has room for two
    /// chains: the first ends half way, so that the second can end before
    /// the log is full and send the third back into the space of the first.
    fn fold(&self) -> bool {
        let start = self.layout().start();
        let half = (self.log.proof.log_len - start) / 2;
        let first = self.anchor.tip.offset == start;
        self.cheap() && (self.crowded() || first && self.log_used() >= half)
    }

    /// Reuse the existing log when a durable group would grow it. Beside
    /// overlapped checkpoints a cut does that, see [Self::cut_due].
    pub(crate) fn recycle(&self, changes: &Changes) -> bool {
        if self.overlap || !self.pending() || !self.crowded() || !self.cheap() {
            return false;
        }
        let left = self.log.proof.log_len - self.log.tip.offset;
        // Every frame occupies at least one block. With a short tail,
        // check the exact padded length only for a bounded group. The
        // normal preparation path still handles larger groups and errors.
        left == 0
            || (changes.len() <= 256
                && redo::encoded_len(changes).is_ok_and(|bytes| bytes as u64 > left))
    }

    pub(crate) fn stopped(&self) -> bool {
        self.stopped
    }

    /// A smaller budget must never inherit a log produced under a larger
    /// one. The host checkpoints under the old limit before reducing it.
    pub(crate) fn set_dirty_budget(&mut self, bytes: usize) {
        debug_assert!(bytes >= self.limits.dirty || !self.pending());
        self.limits.dirty = bytes;
    }

    /// Aim for checkpoints that take about this long. See [Pace].
    pub(crate) fn set_pause(&mut self, target: Option<Duration>) {
        self.pace.set(target);
    }

    /// Whether an ordinary checkpoint returns before a barrier covers its
    /// second anchor.
    pub(crate) fn set_deferred(&mut self, defer: bool) {
        self.defer = defer;
    }

    /// Whether a checkpoint goes through a cut and keeps the exact shape.
    /// Early page writes stop, because such a checkpoint cannot claim them.
    /// Overlapped checkpoints are always exact.
    pub(crate) fn set_exact(&mut self, exact: bool) {
        self.exact_wanted = exact;
        self.exact = exact || self.overlap;
        if self.exact {
            self.prewrite = None;
        }
    }

    /// Whether commits may overlap a checkpoint. A checkpoint already in
    /// flight carries on either way.
    pub(crate) fn set_overlap(&mut self, overlap: bool) {
        self.overlap = overlap;
        self.set_exact(self.exact_wanted);
    }

    /// Half the dirty budget is in use, or this checkpoint's share of the
    /// log, and no checkpoint is in flight. The other half of the budget
    /// takes the commits that overlap the next one.
    pub(crate) fn cut_due(&self) -> bool {
        self.overlap
            && self.flight.is_none()
            && self.pending()
            && self.private.strong_count() == 0
            && (self.current.memory() + 8 * self.retired.len() >= self.limits.dirty / 2
                || self.log_used() >= self.log_share()
                || self.fold())
    }

    /// How long the chain may get before a cut. The log holds the chains of
    /// two checkpoints before a cut can send it back to its start. A quarter
    /// of the limit stays for the commits that overlap a slow checkpoint.
    /// Eight dirty budgets are enough for both chains, because a page that
    /// was rewritten so often costs little to write once.
    fn log_share(&self) -> u64 {
        let room = self.limits.log - self.layout().start();
        (room / 8 * 3).min((self.limits.dirty as u64).saturating_mul(4))
    }

    /// Confirm a second anchor that a checkpoint left to a later barrier.
    pub(crate) fn settle(&mut self) -> Result<()> {
        if self.exposed {
            if self.stopped {
                return Err(Error::Stopped);
            }
            self.device
                .sync_contents(FileId::Data)
                .inspect_err(|_| self.stopped = true)?;
            self.exposed = false;
        }
        Ok(())
    }

    /// The pause target asks for a checkpoint before the next group. A
    /// private tree forbids one, and then the dirty budget still bounds it.
    ///
    /// Commits do not wait for an overlapped checkpoint, so the target does
    /// not apply to one.
    pub(crate) fn due(&self) -> bool {
        !self.overlap
            && self.pending()
            && self.private.strong_count() == 0
            && self
                .pace
                .pages()
                .is_some_and(|pages| self.current.dirty_count() >= pages)
    }

    /// Dirty bytes at which the next checkpoint is expected.
    fn horizon(&self) -> usize {
        let paced = self.pace.pages().unwrap_or(u64::MAX).saturating_mul(BLOCK);
        self.limits
            .dirty
            .min(usize::try_from(paced).unwrap_or(usize::MAX))
    }

    pub(crate) fn file_sizes(&self) -> (u64, u64) {
        (self.log.proof.data_len, self.log.proof.log_len)
    }
    /// Bytes of log that recovery would replay.
    pub(crate) fn log_used(&self) -> u64 {
        self.log.chain(self.anchor.tip)
    }
    pub(crate) fn overhead(&self) -> usize {
        let map = match &self.flight {
            Some(flight) => flight.held + 8 * flight.replaced.capacity(),
            None => self.arena.bytes(),
        };
        map + 8 * self.retired.capacity() + self.prewrite.as_ref().map_or(0, |p| p.bytes())
    }
    pub(crate) fn retirement_bytes(&self) -> usize {
        let flying = self
            .flight
            .as_ref()
            .map_or(0, |flight| flight.before + flight.replaced.len());
        (self.retired.len() + flying) * size_of::<u64>()
    }
    /// Blocks in use. While a checkpoint is in flight the retirements from
    /// before its cut still count against the anchor behind it.
    pub(crate) fn live(&self) -> u64 {
        let before = self.flight.as_ref().map_or(0, |flight| flight.before);
        self.anchor.live - (before + self.retired.len()) as u64 + self.current.dirty_count()
    }

    pub(crate) fn reserve(&self) -> SpaceReserve {
        self.reserve
    }

    pub(crate) fn available(&self) -> SpaceReserve {
        SpaceReserve {
            data_bytes: (self.log.slots() - self.live()) * BLOCK,
            log_bytes: self.log.proof.log_len - self.layout().start(),
        }
    }

    fn check_shrink(&self) -> Result<u64> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        if self.log.tip != self.anchor.tip
            || !self.log.at_start()
            || self.private.strong_count() != 0
            || self.flight.is_some()
        {
            return Err(Error::Busy);
        }
        Ok(self.anchor.live + self.current.height().max(self.reserve.data_bytes / BLOCK))
    }

    /// Only on a clean checkpoint. The caller must publish a changed
    /// root and drain its predecessor before trimming or reusing space.
    pub(crate) fn compact(&mut self) -> Result<Option<Tree>> {
        let minimum = self.check_shrink()?;
        let span = self.arena.trim_span();
        if span <= minimum {
            return Ok(None);
        }
        self.relocate(span).inspect_err(|_| self.stopped = true)
    }

    fn relocate(&mut self, span: u64) -> Result<Option<Tree>> {
        let target = self.arena.compact_end(self.verify_and_count()?);
        if target >= span {
            return Ok(None);
        }
        let pager = Pager::new(Some(self.device.clone()), 0);
        let (tree, arena) =
            self.arena
                .relocate(&self.current, &pager, self.device.as_ref(), target)?;
        self.arena = arena;
        self.current = self.seal(&tree, true, None)?;
        Ok(Some(self.current.clone()))
    }

    /// Called only after switching roots and draining old physical readers.
    /// Do not spend the host's reserve or grow a file to restore a spent one.
    pub(crate) fn trim_files(&mut self) -> Result<u64> {
        let minimum = self.check_shrink()?;
        let slots = self.arena.trim_span().max(minimum);
        let (data, log) = self.file_sizes();
        let data_end = data.min(DATA_START + slots * BLOCK);
        let log_end = log.min(self.layout().start() + self.reserve.log_bytes.max(BLOCK));
        self.log
            .trim(self.device.as_ref(), data_end, log_end)
            .inspect_err(|_| self.stopped = true)
    }

    pub(crate) fn set_reserve(&mut self, request: SpaceReserve) -> Result<()> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        if self.private.strong_count() != 0 {
            return Err(Error::Busy);
        }
        let round = |n: u64| {
            n.checked_next_multiple_of(BLOCK)
                .ok_or(Error::Limit("reserve size"))
        };
        let reserve = SpaceReserve {
            data_bytes: round(request.data_bytes)?,
            log_bytes: round(request.log_bytes)?,
        };
        if reserve.data_bytes > self.limits.data - DATA_START
            || reserve.log_bytes > self.limits.log - self.layout().start()
        {
            return Err(Error::Limit("reserve exceeds file limits"));
        }
        // The durable space proof is shared with normal admission. No
        // emergency-only blocks need identity, ownership or recovery rules.
        let slots = self.live() + reserve.data_bytes / BLOCK;
        let used = self.log.tip.offset - self.layout().start();
        let bytes = reserve.log_bytes.saturating_sub(used);
        self.ensure(slots, bytes).inspect_err(|e| {
            if !matches!(e, Error::Pressure(_)) {
                self.stopped = true;
            }
        })?;
        self.reserve = reserve;
        Ok(())
    }

    /// Provision both files. Growing the data file ends with a barrier on
    /// it. While a checkpoint is in flight that barrier goes between two of
    /// its steps, and a failure of either stops the other: the system
    /// reports a lost write to one of them only.
    fn ensure(&mut self, slots: u64, bytes: u64) -> Result<()> {
        let d = self.device.as_ref();
        let end = slots.saturating_mul(BLOCK).saturating_add(DATA_START);
        let grows = end > self.log.proof.data_len;
        let Some(flight) = self.flight.as_ref().filter(|_| grows) else {
            return self.log.ensure(d, self.limits, slots, bytes);
        };
        let mut job = flight.job.hold()?;
        if job.failed {
            return Err(self.halt.why());
        }
        self.log
            .ensure(d, self.limits, slots, bytes)
            .inspect_err(|e| job.failed = !matches!(e, Error::Pressure(_)))
    }

    /// Nodes that edits have replaced and the frozen tree of a checkpoint in
    /// flight keeps in memory until its finish.
    pub(crate) fn kept_bytes(&self) -> usize {
        self.flight.as_ref().map_or(0, |flight| flight.bytes)
    }

    /// Whether the instance has stopped, for whoever shares this storage.
    pub(crate) fn halt(&self) -> Arc<Halt> {
        self.halt.clone()
    }

    /// Memory the dirty budget pays for. The frozen tree of a checkpoint in
    /// flight keeps every node that an edit replaced, so those still count,
    /// and so does each list that waits for the finish.
    fn dirty_cost(&self, plan: &Plan) -> usize {
        let mut listed = self.retired.len() + plan.retired.len();
        let mut kept = 0;
        if let Some(flight) = &self.flight {
            listed += flight.before + flight.replaced.len() + plan.replaced.len();
            kept = flight.bytes + plan.replaced.iter().map(Frozen::bytes).sum::<usize>();
        }
        plan.tree
            .memory()
            .saturating_add(kept)
            .saturating_add(listed.saturating_mul(8))
    }

    /// For a cut x followed by y, x occupies at most the previous peak.
    /// Every image y cannot share with x was born since our anchor. Thus the
    /// whole arena needs Peak + dirty(y) slots. The provision is monotonic
    /// until *both* new anchors are stable. This also covers intermediate
    /// checkpoints during recovery on a machine with less working memory.
    fn requirements(&self, plan: &Plan) -> Result<(u64, u64)> {
        let dirty = plan.tree.dirty_count();
        let before = self.flight.as_ref().map_or(0, |flight| flight.before);
        let live = self
            .anchor
            .live
            .checked_sub((before + self.retired.len() + plan.retired.len()) as u64)
            .ok_or(Error::Corrupt("more retirements than live slots"))?
            + dirty;
        // A checkpoint in flight will install an anchor that counts the
        // frozen tree as live. From then on recovery replays only the
        // commits after the cut, the replaced frozen nodes are retirements
        // and the blocks built since the cut are the dirty ones. That count
        // is the one above so long as every frozen block is still in the
        // tree or was replaced. And it needs no more room: its peak began at
        // the cut, and it writes no more than the tree has built since.
        if let Some(flight) = &self.flight {
            let replaced = plan.replaced.iter().map(Frozen::blocks).sum::<u64>();
            if flight.dirty + plan.tree.fresh_count() != dirty + flight.blocks + replaced {
                return Err(Error::Corrupt("frozen block neither kept nor replaced"));
            }
        }
        Ok((self.peak + dirty, live))
    }

    #[cfg(test)]
    pub(crate) fn commit(
        &mut self,
        pager: &Pager,
        changes: &Changes,
        last: u64,
        durable: bool,
        spend: bool,
    ) -> Result<(Tree, usize)> {
        self.prepare(
            &pager.into(),
            changes,
            last,
            spend,
            0,
            &mut crate::tree::Buffers::default(),
        )?
        .0
        .commit(durable)
    }

    /// Bind the plan to this root and to exactly the changes that will
    /// be encoded. While it exists the caller can flush earlier groups,
    /// but cannot checkpoint, replace the tree or substitute another log.
    pub(crate) fn prepare<'a>(
        &'a mut self,
        pager: &crate::pager::Input<'_>,
        changes: &'a Changes,
        last: u64,
        spend: bool,
        before_bytes: usize,
        buffers: &mut crate::tree::Buffers,
    ) -> Result<(Prepared<'a>, Option<crate::format::Originals>)> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        if self.private.strong_count() != 0 {
            return Err(Error::Busy);
        }
        if spend && self.reserve == SpaceReserve::default() {
            return Err(Error::Invalid("no space reserve configured"));
        }
        if last <= self.seq() || last == u64::MAX {
            return Err(Error::Limit("commit sequence"));
        }
        let bytes = redo::encoded_len(changes)? as u64;
        if bytes > self.limits.log - self.layout().start() {
            return Err(Error::Limit("frame exceeds log capacity"));
        }
        // A full log requires a new root and a fresh chain, or the end of
        // the checkpoint in flight if that is what holds the space. Do not
        // read cold paths, collect old values or encode a frame against a
        // root we already know the caller will have to replace.
        let end = self.log.tip.offset + bytes;
        let limit = self.log.limit(self.limits.log);
        if end > limit {
            return Err(Error::Pressure(crate::Pressure::LogFile {
                required: end,
                limit,
            }));
        }
        // One plan, from the exact current physical root, in exactly the
        // grouping the replay engine will see. Never accept a caller's plan.
        let frame = log::Encoded::start(pager, changes, self.log.tip, last, bytes);
        let work = self
            .current
            .edit_from(pager, changes, self.limits.dirty, before_bytes, buffers)
            .map_err(|e| match e {
                Error::Pressure(crate::Pressure::Planning { .. }) if !self.pending() => {
                    Error::Limit("dirty memory budget")
                }
                Error::Pressure(crate::Pressure::Planning {
                    requested,
                    available,
                }) => Error::Pressure(crate::Pressure::Dirty {
                    required: self
                        .limits
                        .dirty
                        .saturating_sub(available)
                        .saturating_add(requested),
                    limit: self.limits.dirty,
                }),
                other => other,
            });
        // Even a refused group must be completely joined before retrying.
        let encoded = match frame {
            None => None,
            Some(rx) => Some(
                rx.recv()
                    .map_err(|_| std::io::Error::other("log preparation interrupted"))??,
            ),
        };
        let (plan, before) = work?;
        // Outside a flight every checkpoint settles before it returns, so
        // the tree that takes commits holds no frozen node to replace.
        if !plan.replaced.is_empty() && self.flight.is_none() {
            return Err(Error::Corrupt("edit replaced a frozen node"));
        }
        if self.dirty_cost(&plan) > self.limits.dirty {
            return Err(if self.pending() {
                Error::Pressure(crate::Pressure::Dirty {
                    required: self.dirty_cost(&plan),
                    limit: self.limits.dirty,
                })
            } else {
                Error::Limit("dirty memory budget")
            });
        }
        Ok((
            Prepared {
                storage: self,
                encoded,
                changes,
                last,
                spend,
                bytes,
                plan,
            },
            before,
        ))
    }

    pub(crate) fn sync(&mut self) -> Result<()> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        self.log
            .flush(self.device.as_ref())
            .inspect_err(|_| self.stopped = true)
    }

    // Spread small, scattered writes over the last part of a checkpoint
    // interval. Keep dense loads on the packing path. Small trees and
    // large batches rarely have enough turns left to amortise the walk.
    fn prewrite(&mut self, plan: &Plan, durable: bool) -> Result<()> {
        let pages = plan.tree.dirty_count();
        if self.prewrite.is_none()
            && !self.exact
            && self.flight.is_none()
            && durable
            && self.skip_prewrite == 0
            && self.groups >= 16
            && (256..=4096).contains(&pages)
            && pages * 4 < self.anchor.live
            && self.dirty_cost(plan) >= self.horizon() / 4 * 3
        {
            self.prewrite = Some(Box::new(Prewrite::new(&plan.tree, self.groups)?));
        }
        // The cut drops any batch: the job has the map these writes need.
        if let Some(batch) = self.prewrite.as_mut() {
            self.arena
                .prewrite(self.device.as_ref(), self.log.slots(), batch)?;
        }
        Ok(())
    }

    /// Freeze the tree and start a checkpoint that later commits overlap.
    /// False when nothing was committed since the last checkpoint. Nothing
    /// is written here: [Self::runner] or [Self::advance] moves the job.
    ///
    /// The caller waits out every read that began before this call, and
    /// does so before it lets go of the writer position or makes another
    /// call here. The next checkpoint writes over the slots retired so far,
    /// and a blocking one can land this one and start at once.
    pub(crate) fn cut(&mut self, pager: &Pager) -> Result<bool> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        if self.private.strong_count() != 0 || self.flight.is_some() {
            return Err(Error::Busy);
        }
        if !self.exact {
            return Err(Error::Invalid("a cut needs exact checkpoints"));
        }
        if !self.pending() {
            return Ok(false);
        }
        self.start(pager).inspect_err(|_| self.stopped = true)?;
        Ok(true)
    }

    fn start(&mut self, pager: &Pager) -> Result<()> {
        let d = self.device.as_ref();
        // The witness is never behind a durable anchor, and the job leaves
        // the log alone. Confirm the tail before the new anchor exists.
        self.log.flush(d)?;
        // A second anchor left to a later barrier gets it here. From now
        // to the finish only the job asks for barriers on the data file.
        if self.exposed {
            d.sync_contents(FileId::Data)?;
            self.exposed = false;
        }
        let generation = self
            .anchor
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("checkpoint generations exhausted"))?;
        let frozen = self.current.clone();
        let live = frozen.cut()?;
        let before = self.retired.len();
        let base = self
            .anchor
            .live
            .checked_sub(before as u64)
            .ok_or(Error::Corrupt("more retirements than live slots"))?
            + frozen.dirty_count();
        // The cut is a position inside the current chain, and later frames
        // carry the chain on from there. They go to the start of the file
        // if enough of it was free before this cut. The new anchor names
        // the place where its successor goes, and so its chain is one run.
        if self.log.can_wrap(self.anchor.tip) {
            self.log.wrap(self.anchor.tip);
        }
        let anchor = Anchor {
            db: self.anchor.db,
            generation,
            tip: self.log.tip,
            live: base,
            root: None,
        };
        pager.retire(&self.retired);
        let retired = std::mem::take(&mut self.retired);
        let arena = std::mem::take(&mut self.arena);
        let job = Job::new(arena, frozen, retired, self.log.slots(), anchor);
        self.flight = Some(Flight {
            held: job.arena.bytes() + job.retired_bytes(),
            dirty: job.tree.dirty_count(),
            job: Arc::new(Shared::new(job)),
            before,
            base,
            peak: base,
            replaced: Vec::new(),
            blocks: 0,
            bytes: 0,
        });
        self.current = live;
        self.prewrite = None;
        self.groups = 0;
        Ok(())
    }

    pub(crate) fn in_flight(&self) -> bool {
        self.flight.is_some()
    }

    /// Whether a thread may run the job while commits write the log. A
    /// device that records one ordered trace takes calls from the writer
    /// alone, and then the writer takes the steps.
    pub(crate) fn concurrent(&self) -> bool {
        self.device.concurrent()
    }

    /// Whether the checkpoint in flight has taken its last step.
    #[cfg(test)]
    pub(crate) fn landed(&self) -> bool {
        let job = self.flight.as_ref().map(|flight| flight.job.peek());
        matches!(job, Some(Ok(Some(job))) if job.done())
    }

    /// For a thread that runs the checkpoint in flight to its end.
    pub(crate) fn runner(&self) -> Option<Runner> {
        self.flight.as_ref().map(|flight| Runner {
            job: flight.job.clone(),
            device: self.device.clone(),
            halt: self.halt.clone(),
        })
    }

    /// Run the next step of the checkpoint in flight on this thread, after
    /// any step that another thread is in. False once no step is left.
    pub(crate) fn advance(&mut self, pager: &Pager) -> Result<bool> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        let Some(flight) = &self.flight else {
            return Ok(false);
        };
        flight
            .job
            .hold()
            .and_then(|mut job| job.advance(self.device.as_ref(), pager, &self.halt))
            .map_err(|e| {
                self.stopped = true;
                self.halt.explain(e)
            })
    }

    /// Finish the checkpoint in flight if its last step is done. None when
    /// there is none or it is still running. This frees nothing: the caller
    /// drops what it gets after it has let go of the writer position.
    pub(crate) fn finish(&mut self) -> Result<Option<Finished>> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        let Some(flight) = &self.flight else {
            return Ok(None);
        };
        match flight.job.peek().inspect_err(|_| self.stopped = true)? {
            Some(job) if job.failed || job.done() => (),
            _ => return Ok(None),
        }
        self.complete()
            .inspect_err(|_| self.stopped = true)
            .map(Some)
    }

    /// Run whatever is left of the checkpoint in flight and finish it.
    pub(crate) fn land(&mut self, pager: &Pager) -> Result<Option<Finished>> {
        while self.advance(pager)? {}
        if self.flight.is_none() {
            return Ok(None);
        }
        // Wait for the job here. Its thread may hold it for a moment after
        // the last step, and a look that gave up would leave the flight in
        // place under a caller that believes it has landed.
        self.complete()
            .inspect_err(|_| self.stopped = true)
            .map(Some)
    }

    /// Move the books from the old anchor to the new one. Both anchors are
    /// durable, so everything counted from the old one is history.
    fn complete(&mut self) -> Result<Finished> {
        let Some(flight) = self.flight.take() else {
            return Err(Error::Corrupt("no checkpoint in flight"));
        };
        let mut job = flight.job.hold()?;
        if job.failed || !job.done() {
            return Err(self.halt.why());
        }
        if job.anchor.live != flight.base || job.arena.live != flight.base {
            return Err(Error::Corrupt("checkpoint wrote another number of pages"));
        }
        // Every frozen node now has the address its checkpoint gave it.
        // The live tree takes those in place of the nodes, and the nodes
        // that edits replaced give up their slots, as the same edits
        // replayed from the new anchor would retire them.
        let settled = self.current.settle()?;
        if settled.dirty_count() != self.current.fresh_count() {
            return Err(Error::Corrupt("settling changed the pages to write"));
        }
        let expected = self.retired.len() as u64 + flight.blocks;
        self.retired
            .try_reserve(flight.blocks as usize)
            .map_err(|_| {
                Error::Pressure(crate::Pressure::Retirements {
                    additional: flight.blocks as usize,
                })
            })?;
        for node in &flight.replaced {
            node.slots(&mut self.retired)?;
        }
        if self.retired.len() as u64 != expected {
            return Err(Error::Corrupt("replaced nodes sealed in another shape"));
        }
        self.arena = std::mem::take(&mut job.arena);
        self.anchor = job.anchor;
        self.log.unbind();
        self.peak = flight.peak;
        let frozen = std::mem::take(&mut job.tree);
        let live = std::mem::replace(&mut self.current, settled.clone());
        drop(job);
        Ok(Finished {
            tree: settled,
            spent: Spent::new(frozen, live, flight.replaced),
        })
    }

    /// The caller must publish the returned disk tree in place of all
    /// current references before allowing another storage operation.
    pub(crate) fn checkpoint(&mut self, pager: &Pager) -> Result<Tree> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        if self.private.strong_count() != 0 {
            return Err(Error::Busy);
        }
        // A checkpoint in flight lands first. Its leftovers are freed here:
        // this caller waits for page writes and barriers in any case.
        drop(self.land(pager)?);
        // One that landed may have left its anchor inside the file. Start
        // another chain even when nothing was committed since. Maintenance
        // and trimming need the log at its start.
        if self.reclaimable() {
            pager.retire(&self.retired);
            let sealed = if self.exact {
                self.checkpoint_exact(pager)
            } else {
                self.seal(&self.current.clone(), true, Some(pager))
            };
            self.current = sealed.inspect_err(|_| self.stopped = true)?;
        }
        Ok(self.current.clone())
    }

    /// Cut, seal the frozen tree and settle, without letting go of the
    /// caller's hold. No edit falls between the cut and the settling, so
    /// the settled tree must be the sealed root and nothing else.
    fn checkpoint_exact(&mut self, pager: &Pager) -> Result<Tree> {
        let frozen = self.current.clone();
        let live = frozen.cut()?;
        let sealed = self.seal(&frozen, true, Some(pager))?;
        let settled = live.settle()?;
        if settled.dirty_count() != 0 || settled.clean_root() != sealed.clean_root() {
            return Err(Error::Corrupt("settled tree differs from its checkpoint"));
        }
        Ok(settled)
    }

    fn seal(&mut self, tree: &Tree, reset: bool, seed: Option<&Pager>) -> Result<Tree> {
        let tip = if reset {
            Tip {
                seq: self.seq(),
                layout: self.layout(),
                offset: self.layout().start(),
                previous: fresh_id()?,
            }
        } else {
            self.log.tip
        };
        let generation = self
            .anchor
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("checkpoint generations exhausted"))?;
        let d = self.device.as_ref();
        let (began, dirty) = (d.clock(), tree.dirty_count());
        let mut batch = self.prewrite.take();
        self.groups = 0;
        let mode = match seed {
            Some(pager) if reset && self.exact => arena::Seal::Frozen(pager),
            Some(pager) if reset => arena::Seal::Checkpoint(pager, batch.as_deref_mut()),
            _ => arena::Seal::Replay,
        };
        let slots = self.log.slots();
        // A weak tail costs two log barriers. Neither depends on the pages,
        // which go to free slots that no anchor names, nor do the pages
        // depend on the log. Confirm the tail beside them where the device
        // takes calls from two threads. A device that records one ordered
        // trace confirms it below, at the point where the thread is joined.
        let overlap = reset && self.log.unconfirmed() && d.concurrent();
        let (pages, confirmed) = thread::scope(|scope| {
            let worker = overlap
                .then(|| thread::Builder::new().spawn_scoped(scope, || self.log.flush(d)))
                .and_then(io::Result::ok);
            let pages = (|| {
                let root = self.arena.seal(d, slots, tree, mode)?;
                // All allocations are complete. Both old anchors stay protected
                // on disk until the switch. A failed switch stops the publisher.
                self.arena.release(&self.retired)?;
                // All pages fit in the reservation already synced at growth or
                // open. Even conversion of unwritten extents must be durable
                // before the first anchor.
                d.sync_contents(FileId::Data)?;
                Ok::<_, Error>(root)
            })();
            let confirmed = worker.map(|w| w.join().unwrap_or_else(|e| resume_unwind(e)));
            (pages, confirmed)
        });
        let root = pages?;
        // That barrier also covered a second anchor left by the checkpoint
        // before this one.
        self.exposed = false;
        self.skip_prewrite = if batch.as_ref().is_some_and(|b| b.wasteful()) {
            4
        } else {
            self.skip_prewrite.saturating_sub(1)
        };
        // The witness is never behind a durable anchor. A cut between them
        // would leave a stale pair of anchors undetectable until the next
        // open, and a failed confirmation must not be followed by a switch.
        match confirmed {
            Some(done) => done?,
            None => self.log.flush(d)?,
        }
        let live = self.arena.live;
        let mut next = Anchor {
            db: self.anchor.db,
            generation,
            tip,
            live,
            root,
        };
        let index = if reset {
            arena::index::Index::prepare(self.limits.checks, &self.log, &mut next, &self.arena)?
        } else {
            None
        };
        // The first anchor needs its own barrier before the second is
        // touched, or one torn write could leave neither. From then on
        // the first alone names the new tree durably. The second needs a
        // barrier before the first is written again. It gets its own here,
        // which keeps a spare name for the tree should the first be lost
        // later. A deferring checkpoint leaves it to the page barrier of
        // the next seal, which always comes before that seal's anchors.
        let header = next.bytes();
        let switching = d.clock();
        assert!(
            !self.exposed,
            "an anchor would be rewritten while the other is unconfirmed"
        );
        d.write(FileId::Data, meta::header(0), &header)?;
        d.sync_contents(FileId::Data)?;
        d.write(FileId::Data, meta::header(1), &header)?;
        let barriers = if self.defer && seed.is_some() {
            self.exposed = true;
            1
        } else {
            d.sync_contents(FileId::Data)?;
            2
        };
        let done = d.clock();
        self.pace
            .observe(dirty, done - began, done - switching, barriers);
        if reset {
            d.release_log_cache();
            arena::index::Index::write(index, d)?;
        }
        self.retired = Vec::new();
        self.anchor = next;
        self.log.tip = next.tip;
        self.peak = live;
        Ok(Tree::from_disk(root))
    }
}

pub(crate) struct Prepared<'a> {
    storage: &'a mut Storage,
    encoded: Option<log::Encoded>,
    changes: &'a Changes,
    last: u64,
    spend: bool,
    bytes: u64,
    plan: Plan,
}

impl Prepared<'_> {
    pub(crate) fn dirty_bytes(&self) -> usize {
        self.storage.dirty_cost(&self.plan)
    }

    pub(crate) fn sync(&mut self) -> Result<()> {
        self.storage.sync()
    }

    pub(crate) fn commit(self, durable: bool) -> Result<(Tree, usize)> {
        let Self {
            storage,
            encoded,
            changes,
            last,
            spend,
            bytes,
            plan,
        } = self;
        let (mut slots, live) = storage.requirements(&plan)?;
        if live > storage.live() {
            // Keep space for a later copy of one route even if the host
            // cannot grow the file again. This is independent of replay.
            let extra = if spend {
                0
            } else {
                storage.reserve.data_bytes / BLOCK
            };
            slots = slots.max(live + plan.tree.height().max(extra));
        }
        let pressure = |additional| Error::Pressure(crate::Pressure::Retirements { additional });
        storage
            .retired
            .try_reserve(plan.retired.len())
            .map_err(|_| pressure(plan.retired.len()))?;
        if let Some(flight) = &mut storage.flight {
            flight
                .replaced
                .try_reserve(plan.replaced.len())
                .map_err(|_| pressure(plan.replaced.len()))?;
        }
        match storage.ensure(slots, bytes) {
            Ok(()) => (),
            Err(e @ Error::Pressure(_)) => return Err(e),
            Err(e) => {
                storage.stopped = true;
                return Err(e);
            }
        }
        // Only touch free, provisioned space. If this fails the caller's
        // log frame has not been written and its outcome is unambiguous.
        storage
            .prewrite(&plan, durable)
            .inspect_err(|_| storage.stopped = true)?;
        if let Err(e) = storage
            .log
            .append(storage.device.as_ref(), last, changes, durable, encoded)
        {
            storage.stopped = true;
            return Err(e);
        }
        storage.groups += 1;
        storage.peak = storage.peak.max(live);
        if let Some(flight) = &mut storage.flight {
            flight.peak = flight.peak.max(live);
            flight.blocks += plan.replaced.iter().map(Frozen::blocks).sum::<u64>();
            flight.bytes += plan.replaced.iter().map(Frozen::bytes).sum::<usize>();
            flight.replaced.extend(plan.replaced);
        }
        storage.retired.extend(plan.retired);
        storage.current = plan.tree;
        Ok((storage.current.clone(), plan.built))
    }
}
