//! Sizes checkpoints to a target pause from what earlier ones cost.
//!
//! A checkpoint of `n` pages takes about `fixed + n * page`. Dividing the
//! target by the whole cost per page of recent checkpoints converges on the
//! size whose pause equals the target, whatever the split, provided that the
//! target exceeds the fixed part. Otherwise each step would shrink the next
//! checkpoint and spend ever more of the time in barriers. So the aim is
//! never below a multiple of the fixed cost measured at the anchors.
//!
//! The target is a pacing rule only. It never changes the dirty budget, which
//! bounds every plan and every replay.
use std::time::Duration;

const SAMPLES: usize = 8;
/// Before the first measured checkpoint. About an NVMe drive's cost.
const PRIOR: u64 = 5_000;
/// A checkpoint this small says little about the cost of a page.
const MEASURABLE: u64 = 64;
/// Barriers that cost the same at any size: the pages' own, then the anchors'.
/// A weak log tail adds up to two more, which the multiple below absorbs.
const AIM: u64 = 3;

/// The median of the most recent samples resists one stalled barrier.
#[derive(Clone, Copy, Default)]
struct Recent {
    values: [u64; SAMPLES],
    len: usize,
    next: usize,
}

impl Recent {
    fn push(&mut self, value: u64) {
        self.values[self.next] = value;
        self.next = (self.next + 1) % SAMPLES;
        self.len = (self.len + 1).min(SAMPLES);
    }

    fn median(&self) -> Option<u64> {
        let mut sorted = self.values;
        let sorted = &mut sorted[..self.len];
        sorted.sort_unstable();
        sorted.get(self.len.checked_sub(1)? / 2).copied()
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Pace {
    target: Option<Duration>,
    /// Nanoseconds of a whole checkpoint per page it wrote.
    page: Recent,
    /// Nanoseconds a checkpoint spends in barriers at any size.
    fixed: Recent,
}

impl Pace {
    pub(super) fn set(&mut self, target: Option<Duration>) {
        self.target = target;
    }

    /// Record a finished checkpoint: the pages it wrote, the time from its
    /// first page to its last barrier, and of that the time for `barriers`
    /// anchor barriers.
    pub(super) fn observe(
        &mut self,
        pages: u64,
        total: Duration,
        anchors: Duration,
        barriers: u64,
    ) {
        let nanos = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        if let Some(each) = nanos(anchors).checked_div(barriers) {
            self.fixed.push(each.saturating_mul(barriers + 1));
        }
        if pages >= MEASURABLE {
            self.page.push(nanos(total) / pages);
        }
    }

    /// Dirty pages at which the next checkpoint is due, if a target is set.
    pub(super) fn pages(&self) -> Option<u64> {
        let target = u64::try_from(self.target?.as_nanos()).unwrap_or(u64::MAX);
        let floor = self.fixed.median().unwrap_or(0).saturating_mul(AIM);
        let page = self.page.median().unwrap_or(PRIOR).max(1);
        Some((target.max(floor) / page).max(MEASURABLE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);
    const US: Duration = Duration::from_micros(1);

    /// A device whose checkpoint of `n` pages takes `fixed + n * page`,
    /// of which two anchor barriers take two thirds of `fixed`.
    fn settle(pace: &mut Pace, fixed: Duration, page: Duration) -> (u64, Duration) {
        let mut pages = 0;
        for _ in 0..64 {
            pages = pace.pages().unwrap();
            let total = fixed + page * pages as u32;
            pace.observe(pages, total, fixed * 2 / 3, 2);
        }
        (pages, fixed + page * pages as u32)
    }

    fn with(target: Duration) -> Pace {
        let mut pace = Pace::default();
        pace.set(Some(target));
        pace
    }

    #[test]
    fn no_target_never_asks_for_a_checkpoint() {
        let mut pace = Pace::default();
        pace.observe(4096, 20 * MS, MS, 2);
        assert_eq!(pace.pages(), None);
    }

    #[test]
    fn the_first_checkpoint_uses_the_prior() {
        assert_eq!(with(10 * MS).pages(), Some(2000));
    }

    #[test]
    fn an_attainable_target_is_met() {
        for (fixed, page) in [(MS, 4 * US), (3 * MS, 20 * US), (MS / 10, US)] {
            let (pages, pause) = settle(&mut with(10 * MS), fixed, page);
            let error = pause.abs_diff(10 * MS);
            assert!(error < MS / 5, "{pages} pages pause for {pause:?}");
        }
    }

    #[test]
    fn slow_barriers_widen_the_checkpoint() {
        // Three barriers of 10 ms each exceed the target by themselves.
        let (pages, pause) = settle(&mut with(10 * MS), 30 * MS, 10 * US);
        assert!(
            pause.abs_diff(90 * MS) < MS,
            "{pages} pages pause for {pause:?}"
        );
        // The slower the barrier, the larger the checkpoint.
        let (slower, _) = settle(&mut with(10 * MS), 60 * MS, 10 * US);
        assert!(slower > pages);
    }

    #[test]
    fn unmeasured_barriers_do_not_collapse_the_size() {
        // A weak tail adds two log barriers that the anchors do not show.
        let mut pace = with(10 * MS);
        let mut pages = 0;
        for _ in 0..64 {
            pages = pace.pages().unwrap();
            let total = 50 * MS + 10 * US * pages as u32;
            pace.observe(pages, total, 20 * MS, 2);
        }
        assert!(pages >= 3000, "{pages}");
    }

    #[test]
    fn one_stalled_barrier_changes_little() {
        let mut pace = with(10 * MS);
        let (before, _) = settle(&mut pace, MS, 4 * US);
        pace.observe(before, 200 * MS, 150 * MS, 2);
        let after = pace.pages().unwrap();
        assert!(
            after.abs_diff(before) * 20 < before,
            "{before} then {after}"
        );
    }

    #[test]
    fn small_checkpoints_say_nothing_about_pages() {
        let mut pace = with(10 * MS);
        pace.observe(3, 5 * MS, MS / 100, 2);
        assert_eq!(pace.pages(), Some(2000));
    }

    #[test]
    fn a_free_device_never_divides_by_zero() {
        let mut pace = with(10 * MS);
        pace.observe(4096, Duration::ZERO, Duration::ZERO, 2);
        assert_eq!(pace.pages(), Some(10_000_000));
    }
}
