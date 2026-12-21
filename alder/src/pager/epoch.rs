//! A checkpointed root can be used directly until its physical slots
//! might be reused. The counter and the bank locks form one protocol.
//! The publisher has exclusive access to the writer position throughout.
use super::{AtomicU64, Relaxed, RwLock, RwLockReadGuard};

#[derive(Default)]
pub(super) struct Epoch(AtomicU64);

impl Epoch {
    pub(super) fn current(&self) -> u64 {
        self.0.load(Relaxed)
    }

    pub(super) fn pin<'a>(
        &self,
        stripe: &'a RwLock<()>,
        epoch: u64,
    ) -> Option<RwLockReadGuard<'a, ()>> {
        // A root that is already stale needs no pin. Refuse it without
        // touching the stripe: a drain may be queued there behind a slow
        // read, and new readers of that lock wait behind a queued writer.
        // Passing this check proves nothing. The one below decides.
        if epoch == u64::MAX || self.current() != epoch {
            return None;
        }
        // Either the drain waits for this pin, or the exclusive unlock
        // has made its earlier invalidation visible on this stripe.
        // Always take the pin *before* checking. Never wrap to an old ID.
        let guard = stripe.read().unwrap();
        (self.current() == epoch).then_some(guard)
    }

    pub(super) fn drain<'a>(
        &self,
        stripes: impl Iterator<Item = &'a RwLock<()>>,
        wait: bool,
    ) -> bool {
        let _ = self
            .0
            .fetch_update(Relaxed, Relaxed, |id| id.checked_add(1));
        for stripe in stripes {
            if wait {
                drop(stripe.write().unwrap());
            } else if stripe.try_write().is_err() {
                return false;
            }
        }
        true
    }
}
