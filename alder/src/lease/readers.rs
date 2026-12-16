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

const CLOSED: usize = 1 << (usize::BITS - 1);
const EMPTY: u64 = u64::MAX;
const SLOTS: usize = 32;

#[repr(align(64))]
struct Slot(AtomicU64);

#[derive(Default)]
pub(super) struct Readers {
    admission: AtomicUsize,
    slots: OnceLock<Box<[Slot]>>,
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
            .fetch_update(AcqRel, Acquire, |v| {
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
        let previous = self.admission.fetch_sub(1, Release);
        debug_assert!(previous & !CLOSED != 0);
    }

    pub(super) fn len(&self) -> usize {
        self.admission.load(Acquire) & !CLOSED
    }

    pub(super) fn close(&self) {
        self.admission.fetch_or(CLOSED, AcqRel);
    }

    pub(super) fn reopen(&self) {
        self.admission.fetch_and(!CLOSED, Release);
    }

    pub(super) fn register(&self, seq: u64, max: usize) -> Result<Option<usize>> {
        let slots = self
            .slots
            .get_or_init(|| (0..SLOTS).map(|_| Slot(AtomicU64::new(EMPTY))).collect());
        let start = START.with(|v| *v);
        self.reserve(max)?;
        for step in 0..4 {
            let i = (start + step) % SLOTS;
            if slots[i]
                .0
                .compare_exchange(EMPTY, seq, AcqRel, Relaxed)
                .is_ok()
            {
                return Ok(Some(i));
            }
        }
        self.release();
        Ok(None)
    }

    pub(super) fn unregister(&self, slot: usize) {
        self.slots.get().unwrap()[slot].0.store(EMPTY, Release);
        self.release();
    }

    pub(super) fn positions(&self) -> impl Iterator<Item = u64> + '_ {
        self.slots
            .get()
            .into_iter()
            .flat_map(|s| s.iter())
            .map(|s| s.0.load(Acquire))
            .filter(|s| *s != EMPTY)
    }
}
