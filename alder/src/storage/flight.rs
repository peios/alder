//! A checkpoint that runs beside commits.
//!
//! The cut freezes the tree under the writer position and starts a job. The
//! job writes the frozen tree and both anchors, one step at a time, on
//! whichever thread advances it. It never needs the writer position. The
//! finish, under the writer position again, settles the live tree and moves
//! the books from the old anchor to the new one.
//!
//! The new anchor names the log position of the cut, inside the chain that
//! the old anchor started. Commits after the cut extend that chain. A crash
//! before the new anchor is durable replays the whole chain from the old
//! one. A crash after it replays the rest of the chain from the new one.
//!
//! The space before the old anchor holds nothing that either crash needs.
//! Where there is enough of it, the cut sends the chain there, back to the
//! start of the file. Until the finish no frame may reach the old anchor.
//! Space is provisioned for both until the finish.
//!
//! Only the job touches the data file while it runs, with one exception.
//! A commit that must grow the data file does so between two steps, holding
//! the job. A storage error then reaches whichever of the two asked for a
//! barrier first, so either one failing stops both.
use super::arena::{self, Arena};
use super::meta::{self, Anchor, Record};
use crate::device::{Device, FileId};
use crate::halt::Halt;
use crate::pager::Pager;
use crate::tree::{Frozen, Tree};
use crate::{Error, Result};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::thread;

/// What the job does next. A commit may fall between any two.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Pages,
    DataBarrier,
    FirstAnchor,
    FirstBarrier,
    SecondAnchor,
    SecondBarrier,
    Done,
}

/// Everything the checkpoint needs away from the writer position. The
/// allocation map travels with it: commits allocate nothing, and the next
/// seal does not start before the finish.
pub(super) struct Job {
    step: Step,
    pub(super) arena: Arena,
    pub(super) tree: Tree,
    /// Slots retired before the cut. The caller of the cut has drained every
    /// reader that could still follow a link to one. They become free in the
    /// map at the page step, after every page of this checkpoint has its
    /// slot, and nothing allocates from the map again until the finish. By
    /// then no anchor names them.
    retired: Vec<u64>,
    slots: u64,
    pub(super) anchor: Anchor,
    /// No step runs after an error. A failed barrier is never retried.
    pub(super) failed: bool,
}

impl Job {
    pub(super) fn new(
        arena: Arena,
        tree: Tree,
        retired: Vec<u64>,
        slots: u64,
        anchor: Anchor,
    ) -> Self {
        Self {
            step: Step::Pages,
            arena,
            tree,
            retired,
            slots,
            anchor,
            failed: false,
        }
    }

    pub(super) fn done(&self) -> bool {
        self.step == Step::Done
    }

    /// Bytes of the list this job holds for the writer.
    pub(super) fn retired_bytes(&self) -> usize {
        8 * self.retired.capacity()
    }

    /// Run one step. False once nothing is left to do. An instance that has
    /// stopped leaves its files as they are, so no step runs after that.
    pub(super) fn advance(&mut self, d: &dyn Device, pager: &Pager, halt: &Halt) -> Result<bool> {
        if self.failed || halt.stopped() {
            return Err(Error::Stopped);
        }
        self.step = self.run(d, pager).inspect_err(|_| self.failed = true)?;
        Ok(!self.done())
    }

    fn run(&mut self, d: &dyn Device, pager: &Pager) -> Result<Step> {
        Ok(match self.step {
            Step::Pages => {
                let mode = arena::Seal::Frozen(pager);
                self.anchor.root = self.arena.seal(d, self.slots, &self.tree, mode)?;
                self.arena.release(&self.retired)?;
                self.anchor.live = self.arena.live;
                Step::DataBarrier
            }
            // The pages must be durable before an anchor names them.
            Step::DataBarrier => {
                d.sync_contents(FileId::Data)?;
                Step::FirstAnchor
            }
            Step::FirstAnchor => {
                d.write(FileId::Data, meta::header(0), &self.anchor.bytes())?;
                Step::FirstBarrier
            }
            // The second anchor is not touched while the first may be torn.
            Step::FirstBarrier => {
                d.sync_contents(FileId::Data)?;
                Step::SecondAnchor
            }
            Step::SecondAnchor => {
                d.write(FileId::Data, meta::header(1), &self.anchor.bytes())?;
                Step::SecondBarrier
            }
            // Slots retired before the cut may be written again only when
            // neither anchor can still name the old tree.
            Step::SecondBarrier => {
                d.sync_contents(FileId::Data)?;
                Step::Done
            }
            Step::Done => Step::Done,
        })
    }
}

/// The job, and how many holders of the writer position wait for it.
pub(super) struct Shared {
    job: Mutex<Job>,
    waiting: AtomicUsize,
}

impl Shared {
    pub(super) fn new(job: Job) -> Self {
        Self {
            job: Mutex::new(job),
            waiting: AtomicUsize::new(0),
        }
    }

    /// Take the job for one step, or for a barrier of the writer's own.
    /// The thread that runs the job lets a waiting writer in before its
    /// next step, so the wait is for the step in progress and no longer.
    pub(super) fn hold(&self) -> Result<MutexGuard<'_, Job>> {
        self.waiting.fetch_add(1, Relaxed);
        let job = self.job.lock();
        self.waiting.fetch_sub(1, Relaxed);
        // A step that panicked may have left an anchor half written.
        job.map_err(|_| Error::Stopped)
    }

    /// Take the job only if nobody has it. A poisoned job is an error.
    pub(super) fn peek(&self) -> Result<Option<MutexGuard<'_, Job>>> {
        match self.job.try_lock() {
            Ok(job) => Ok(Some(job)),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Poisoned(_)) => Err(Error::Stopped),
        }
    }
}

/// Runs a job to its end on a thread without the writer position.
pub(crate) struct Runner {
    pub(super) job: Arc<Shared>,
    pub(super) device: Arc<dyn Device>,
    pub(super) halt: Arc<Halt>,
}

impl Runner {
    /// A step that fails here has no caller to tell. It stops the instance,
    /// and the next call that this refuses learns the cause.
    pub(crate) fn run(&self, pager: &Pager) {
        loop {
            // The lock alone would let this thread take every step in a
            // row while a commit waits to grow the data file.
            while self.job.waiting.load(Relaxed) != 0 {
                thread::yield_now();
            }
            let Ok(mut job) = self.job.job.lock() else {
                return;
            };
            match job.advance(self.device.as_ref(), pager, &self.halt) {
                Ok(true) => (),
                Ok(false) => return,
                Err(e) => return self.halt.fail(e),
            }
        }
    }
}

/// The writer's side of a checkpoint in flight.
pub(super) struct Flight {
    pub(super) job: Arc<Shared>,
    /// How many slots were retired before the cut. Counted from the old
    /// anchor they are still retirements.
    pub(super) before: usize,
    /// Blocks the checkpoint writes for the frozen tree.
    pub(super) dirty: u64,
    /// Blocks live in the frozen tree, which the new anchor will count.
    pub(super) base: u64,
    /// The most blocks live at once since the cut. The finish makes it the
    /// peak, as recovery from the new anchor would count it.
    pub(super) peak: u64,
    /// Frozen nodes that edits replaced. Their slots are known at the finish.
    pub(super) replaced: Vec<Frozen>,
    /// Blocks the checkpoint writes for the replaced nodes.
    pub(super) blocks: u64,
    /// Bytes the replaced nodes still occupy, because the frozen tree holds
    /// them until the finish.
    pub(super) bytes: usize,
    /// Size of the allocation map and of the job's list while the job has
    /// them.
    pub(super) held: usize,
}

/// The outcome of a checkpoint that commits overlapped.
pub(crate) struct Finished {
    /// The tree that takes the next commit. The caller publishes it in
    /// place of the tree it had, which still holds frozen nodes in memory.
    pub(crate) tree: Tree,
    /// Free this away from the writer position.
    pub(crate) spent: Spent,
}

/// What a finished checkpoint leaves to be freed. Dropping it can take
/// milliseconds.
pub(crate) struct Spent {
    _trees: [Tree; 2],
    _replaced: Vec<Frozen>,
}

impl Spent {
    pub(super) fn new(frozen: Tree, live: Tree, replaced: Vec<Frozen>) -> Self {
        Self {
            _trees: [frozen, live],
            _replaced: replaced,
        }
    }
}
