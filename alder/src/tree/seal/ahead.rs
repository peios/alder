//! Cold checkpoint walks can wait on one scattered read at a time.
//! Suggest requests to the OS without loading anything into Alder's cache.
use super::{Block, Pager, View};
use std::ops::Range;
use std::time::{Duration, Instant};

#[cfg(all(test, target_os = "linux"))]
mod tests;

const SAMPLE: u8 = 32;

pub(super) enum Ahead {
    Off,
    Sample {
        start: Instant,
        region: Range<u64>,
        dense: bool,
        remaining: u8,
        previous: u64,
        jumps: u8,
    },
    Siblings(Range<u64>),
}

impl Ahead {
    pub(super) fn new(region: Range<u64>, live: u64) -> Self {
        let slots = region.end - region.start;
        if !cfg!(target_os = "linux") || live < 1024 || live > slots {
            return Self::Off;
        }
        Self::Sample {
            start: Instant::now(),
            dense: slots <= 32_768 && 3 * live >= 2 * slots,
            previous: region.start,
            region,
            remaining: SAMPLE,
            jumps: 0,
        }
    }

    pub(super) fn arrive(&mut self, src: &Pager, slot: u64) {
        let Self::Sample {
            start,
            region,
            dense,
            remaining,
            previous,
            jumps,
        } = self
        else {
            return;
        };
        if *remaining > 0 {
            *jumps += u8::from(*remaining < SAMPLE && previous.abs_diff(slot) > 1);
            *previous = slot;
            *remaining -= 1;
            return;
        }
        // Ignore fast starts and sequential layouts where the kernel
        // already sees the access pattern. Decide just once per open.
        *self = if !scattered_and_slow(*jumps, start.elapsed()) {
            Self::Off
        } else if *dense {
            // At most 128 MiB and no more than half as many free slots
            // as occupied ones, regardless of the file's high-water mark.
            src.read_ahead(region.clone());
            Self::Off
        } else {
            Self::Siblings(region.clone())
        };
    }

    pub(super) fn siblings(&self, src: &Pager, page: &View) {
        if let Self::Siblings(region) = self {
            for i in 0..page.len() {
                // Even a well-formed branch can point outside the arena.
                // Leave every error to the normal depth-first walk.
                if let Ok(child) = Block::decode(page.value(i))
                    && region.contains(&child.slot)
                {
                    src.read_ahead(child.slot..child.slot + 1);
                }
            }
        }
    }
}

fn scattered_and_slow(jumps: u8, elapsed: Duration) -> bool {
    jumps >= 12 && elapsed >= Duration::from_micros(320)
}
