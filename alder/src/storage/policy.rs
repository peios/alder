//! When to checkpoint, and which kind.
//!
//! The writer asks at the fixed moments of its turn, and only the answer
//! here makes it checkpoint. A checkpoint that someone asks for by name, or
//! that maintenance needs, doesn't come through here.
use super::{BLOCK, Storage};
use crate::format::Changes;
use crate::{Pressure, redo};

/// A point of the writer's turn at which a checkpoint may be wanted.
pub(crate) enum Moment<'a> {
    /// The turn begins. Nothing has been decided about its group.
    Turn,
    /// The group is decided and nothing of it is planned. An explicit use of
    /// the space reserve doesn't ask, so that it never waits for a checkpoint.
    Group { changes: &'a Changes, durable: bool },
    /// The group didn't fit. It has installed nothing.
    Refused(Pressure),
    /// It was refused, and still is after whatever [Self::Refused] asked for.
    RefusedAgain(Pressure),
}

/// What the writer does about a checkpoint before it goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Act {
    /// Freeze the tree and start a checkpoint that commits overlap.
    Cut,
    /// Wait for the checkpoint in flight, then decide the turn again.
    Land,
    /// Checkpoint while holding the writer position.
    Checkpoint,
}

impl Storage {
    pub(crate) fn wants(&self, at: Moment<'_>) -> Option<Act> {
        match at {
            Moment::Turn => self.cut_due().then_some(Act::Cut),
            Moment::Group { changes, durable } => {
                (self.overdue() || durable && self.recycles(changes)).then_some(Act::Checkpoint)
            }
            // The budget is paying for two trees: the one that takes commits
            // and the frozen one being written. Or the log has reached the
            // frames that are needed until that checkpoint is done.
            Moment::Refused(Pressure::Dirty { .. } | Pressure::LogFile { .. }) => {
                self.flight.is_some().then_some(Act::Land)
            }
            Moment::Refused(_) => None,
            Moment::RefusedAgain(reason) => {
                (reason.checkpoint_can_help() && self.reclaimable()).then_some(Act::Checkpoint)
            }
        }
    }

    /// Half the dirty budget is in use, or this checkpoint's share of the
    /// log, and no checkpoint is in flight. The other half of the budget
    /// takes the commits that overlap the next one.
    fn cut_due(&self) -> bool {
        self.overlap
            && self.flight.is_none()
            && self.pending()
            && self.private.strong_count() == 0
            && (self.current.memory() + self.ledger.dues().listed >= self.limits.dirty / 2
                || self.log_used() >= self.log_share()
                || self.fold())
    }

    /// The pause target asks for a checkpoint before the next group. A
    /// private tree forbids one, and then the dirty budget still bounds it.
    ///
    /// Commits do not wait for an overlapped checkpoint, so the target does
    /// not apply to one.
    fn overdue(&self) -> bool {
        !self.overlap
            && self.pending()
            && self.private.strong_count() == 0
            && self
                .pace
                .pages()
                .is_some_and(|pages| self.current.dirty_count() >= pages)
    }

    /// Reuse the existing log when a durable group would grow it. Beside
    /// overlapped checkpoints a cut does that, see [Self::cut_due].
    fn recycles(&self, changes: &Changes) -> bool {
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

    /// A blocking checkpoint would free something: dirty memory and
    /// retired slots where commits are pending, and the log wherever the
    /// anchor sits inside a chain.
    pub(super) fn reclaimable(&self) -> bool {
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

    /// How long the chain may get before a cut. The log holds the chains of
    /// two checkpoints before a cut can send it back to its start. A quarter
    /// of the limit stays for the commits that overlap a slow checkpoint.
    /// Eight dirty budgets are enough for both chains, because a page that
    /// was rewritten so often costs little to write once.
    fn log_share(&self) -> u64 {
        let room = self.limits.log - self.layout().start();
        (room / 8 * 3).min((self.limits.dirty as u64).saturating_mul(4))
    }

    /// Dirty bytes at which the next checkpoint is expected.
    pub(super) fn horizon(&self) -> usize {
        let paced = self.pace.pages().unwrap_or(u64::MAX).saturating_mul(BLOCK);
        self.limits
            .dirty
            .min(usize::try_from(paced).unwrap_or(usize::MAX))
    }
}
