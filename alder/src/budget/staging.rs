//! Staging charges and budget reductions both compete for the same
//! unclaimed bytes. The total budget changes under publication exclusion,
//! but private work can claim and refund credits on other threads.
//! The counter does not publish data, so its own modification order suffices.
use super::atomic::{AtomicUsize, Ordering::Relaxed};
use crate::{Error, Result};

pub(crate) struct Staging(AtomicUsize);

impl Staging {
    pub(crate) fn new(bytes: usize) -> Self {
        Self(AtomicUsize::new(bytes))
    }

    /// Call with the published limit under the publication guard.
    pub(crate) fn used(&self, limit: usize) -> usize {
        limit - self.0.load(Relaxed)
    }

    /// Replace an existing charge. A budget reduction calls this with
    /// the limits in reverse order, taking credits out of circulation.
    pub(crate) fn replace(&self, old: usize, new: usize) -> Result<()> {
        if new > old {
            let delta = new - old;
            self.0
                .try_update(Relaxed, Relaxed, |free| free.checked_sub(delta))
                .map_err(|available| {
                    Error::Pressure(crate::Pressure::Staging {
                        requested: delta,
                        available,
                    })
                })?;
        } else {
            self.refund(old - new);
        }
        Ok(())
    }

    pub(crate) fn refund(&self, bytes: usize) {
        if bytes != 0 {
            self.0.fetch_add(bytes, Relaxed);
        }
    }

    /// No fallible work can follow a successful resize until the new
    /// limit is installed. The caller serializes changes to the limit.
    pub(crate) fn resize(&self, old: usize, new: usize) -> Result<()> {
        self.replace(new, old)
    }

    /// Take whatever part of the requested reduction is free right now.
    /// As with resize, the caller serializes changes to the total limit.
    pub(crate) fn shrink_to(&self, old: usize, target: usize) -> usize {
        let wanted = old.saturating_sub(target);
        let free = self
            .0
            .try_update(Relaxed, Relaxed, |n| Some(n.saturating_sub(wanted)))
            .expect("partial shrink always has a result");
        old - wanted.min(free)
    }
}
