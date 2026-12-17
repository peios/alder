//! Read a few immutable tree pages on the submitting thread. The publisher
//! still validates the transaction and routes every edit from the current
//! root. Only a full block reference can reuse a frame, even after a split,
//! checkpoint, cache eviction, or slot reuse.
use super::{Block, Cached, Pager};
use crate::Result;
use std::borrow::Cow;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

const PER_WRITER: usize = 16;
pub(crate) const MAX_FRAMES: usize = 64;
type Frame = (Block, Arc<Cached>);

#[derive(Default)]
pub(crate) struct Prefetch {
    frames: Vec<Frame>,
    held: usize,
    pool: Option<Arc<AtomicUsize>>,
}

impl Prefetch {
    pub(crate) fn fetch(&mut self, pager: &Pager, at: Block) -> Result<Option<Arc<Cached>>> {
        if self
            .pool
            .as_ref()
            .is_some_and(|p| !Arc::ptr_eq(p, &pager.prefetches))
        {
            return Ok(None);
        }
        if let Some((_, page)) = self.frames.iter().find(|(b, _)| *b == at) {
            return Ok(Some(page.clone()));
        }
        if self.frames.len() == PER_WRITER
            || pager
                .prefetches
                .try_update(Relaxed, Relaxed, |n| (n < MAX_FRAMES).then_some(n + 1))
                .is_err()
        {
            return Ok(None);
        }
        // Count in-flight reads as well. A failed read or unwinding
        // caller returns all credits when it drops the request.
        self.pool.get_or_insert_with(|| pager.prefetches.clone());
        self.held += 1;
        let page = pager.fetch(at)?;
        self.frames.push((at, page.clone()));
        Ok(Some(page))
    }
}

impl Drop for Prefetch {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            self.frames.clear();
            pool.fetch_sub(self.held, Relaxed);
        }
    }
}

/// Group input. A single writer lends its array directly. Even with many
/// writers the combined list has at most MAX_FRAMES entries.
pub(crate) struct Input<'a> {
    pub(crate) help: Option<crate::commit::Assistance<'a>>,
    pub(crate) pager: &'a Pager,
    frames: Cow<'a, [Frame]>,
}

impl<'a> From<&'a Pager> for Input<'a> {
    fn from(pager: &'a Pager) -> Self {
        Self {
            pager,
            frames: Cow::Borrowed(&[]),
            help: None,
        }
    }
}

impl<'a> Input<'a> {
    pub(crate) fn group(pager: &'a Pager, sets: impl Iterator<Item = &'a Prefetch>) -> Self {
        let mut frames: Cow<'a, [Frame]> = Cow::Borrowed(&[]);
        for set in sets.filter(|p| !p.frames.is_empty()) {
            if !set
                .pool
                .as_ref()
                .is_some_and(|p| Arc::ptr_eq(p, &pager.prefetches))
            {
                continue;
            }
            if frames.is_empty() {
                frames = Cow::Borrowed(&set.frames);
            } else {
                frames.to_mut().extend_from_slice(&set.frames);
            }
        }
        Self {
            pager,
            frames,
            help: None,
        }
    }

    pub(crate) fn prefetched(&self) -> bool {
        !self.frames.is_empty()
    }

    pub(crate) fn fetch(&self, at: Block) -> Result<Arc<Cached>> {
        if let Some((_, page)) = self.frames.iter().find(|(b, _)| *b == at) {
            return Ok(page.clone());
        }
        self.pager.fetch(at)
    }
}
