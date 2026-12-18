//! Read-only leases without an expiry can register under the publication
//! read guard, without allocating a map node or taking the registry mutex.
//! Writers and expiring leases use the same admission counter. Combining
//! the closed bit and count makes "no readers and none can start" a single
//! atomic decision, including a reader between reservation and slot install.
//!
//! A publisher inspects positions only with exclusive publication access.
//! No slot can be installed or reused then. A concurrent drop can at worst
//! retain extra history. Drops clear the slot before releasing admission.
use super::atomic::{
    AtomicU64, AtomicUsize,
    Ordering::{AcqRel, Acquire, Relaxed, Release},
};
use crate::{Error, Result};
use std::sync::{OnceLock, atomic::AtomicUsize as Hint};
use std::time::{Duration, Instant};

const CLOSED: usize = 1 << (usize::BITS - 1);
const EMPTY: u64 = u64::MAX;
const SLOTS: usize = 32;

#[repr(align(64))]
struct Slot {
    seq: AtomicU64,
    // Relative to Slots::epoch. Used only for diagnostics. Unregistering
    // clears seq and leaves this timestamp alone. A new registration
    // cannot reuse the slot while a statistics snapshot holds publication.
    started_ns: AtomicU64,
}

struct Slots {
    epoch: Instant,
    entries: Box<[Slot]>,
}

// Every short read changes this word twice. Isolate it from the slot
// directory and revocation floor, which all readers need to inspect.
#[repr(align(64))]
#[derive(Default)]
struct Admission {
    state: AtomicUsize,
}

#[derive(Default)]
pub(super) struct Readers {
    admission: Admission,
    floor: AtomicU64,
    slots: OnceLock<Slots>,
}

#[derive(Debug)]
pub(super) struct Token {
    slot: usize,
    seq: u64,
}

static NEXT: Hint = Hint::new(0);
thread_local! {
    // This is just a probe hint. The lease belongs to the transaction
    // and may be dropped by a different thread.
    static START: usize = NEXT.fetch_add(1, Relaxed) % SLOTS;
}

impl Readers {
    pub(super) fn reserve(&self, max: usize) -> Result<()> {
        self.admission
            .state
            .try_update(AcqRel, Acquire, |v| {
                (v < max.min(CLOSED - 1)).then(|| v + 1)
            })
            .map(|_| ())
            .map_err(|v| {
                if v & CLOSED != 0 {
                    Error::Busy
                } else {
                    Error::Pressure(crate::Pressure::Views {
                        limit: max.min(CLOSED - 1),
                    })
                }
            })
    }

    pub(super) fn release(&self) {
        let previous = self.admission.state.fetch_sub(1, Release);
        debug_assert!(previous & !CLOSED != 0);
    }

    pub(super) fn len(&self) -> usize {
        self.admission.state.load(Acquire) & !CLOSED
    }

    pub(super) fn close(&self) {
        self.admission.state.fetch_or(CLOSED, AcqRel);
    }

    pub(super) fn closed(&self) -> bool {
        self.admission.state.load(Acquire) & CLOSED != 0
    }

    pub(super) fn reopen(&self) {
        self.admission.state.fetch_and(!CLOSED, Release);
    }

    pub(super) fn register(&self, seq: u64, max: usize) -> Result<Option<Token>> {
        debug_assert!(!self.revoked(seq));
        let slots = self.slots.get_or_init(|| Slots {
            epoch: Instant::now(),
            entries: (0..SLOTS)
                .map(|_| Slot {
                    seq: AtomicU64::new(EMPTY),
                    started_ns: AtomicU64::new(0),
                })
                .collect(),
        });
        let start = START.with(|v| *v);
        self.reserve(max)?;
        for step in 0..4 {
            let i = (start + step) % SLOTS;
            let slot = &slots.entries[i];
            if slot
                .seq
                .compare_exchange(EMPTY, seq, AcqRel, Relaxed)
                .is_ok()
            {
                slot.started_ns
                    .store(slots.epoch.elapsed().as_nanos() as u64, Relaxed);
                return Ok(Some(Token { slot: i, seq }));
            }
        }
        self.release();
        Ok(None)
    }

    pub(super) fn unregister(&self, token: Token) {
        self.remove(&self.slots.get().unwrap().entries[token.slot], token.seq);
    }

    // A drop can race revocation, including long after a slot was reused.
    // Only the winner returns the credit. The publication guard prevents
    // any later registration at a revoked sequence, ruling out ABA.
    fn remove(&self, slot: &Slot, seq: u64) -> bool {
        if slot
            .seq
            .compare_exchange(seq, EMPTY, AcqRel, Acquire)
            .is_err()
        {
            return false;
        }
        self.release();
        true
    }

    #[inline]
    pub(super) fn revoked(&self, seq: u64) -> bool {
        seq < self.floor.load(Acquire)
    }

    /// Caller holds exclusive publication access. No slot can be installed
    /// until the new floor is visible to the next registration.
    pub(super) fn revoke_before(&self, seq: u64) -> usize {
        if seq <= self.floor.load(Relaxed) {
            return 0;
        }
        self.floor.store(seq, Release);
        let Some(slots) = self.slots.get() else {
            return 0;
        };
        slots
            .entries
            .iter()
            .filter(|slot| {
                let s = slot.seq.load(Acquire);
                s < seq && self.remove(slot, s)
            })
            .count()
    }

    pub(super) fn positions(&self) -> impl Iterator<Item = u64> + '_ {
        self.slots
            .get()
            .into_iter()
            .flat_map(|s| s.entries.iter())
            .map(|s| s.seq.load(Acquire))
            .filter(|s| *s != EMPTY)
    }

    /// Called under the exclusive publication guard, after registration.
    pub(super) fn earliest(&self) -> Option<(u64, Instant)> {
        let slots = self.slots.get()?;
        let (seq, start) = slots
            .entries
            .iter()
            .filter_map(|s| {
                let seq = s.seq.load(Acquire);
                (seq != EMPTY).then(|| (seq, s.started_ns.load(Relaxed)))
            })
            .min()?;
        Some((seq, slots.epoch + Duration::from_nanos(start)))
    }
}
