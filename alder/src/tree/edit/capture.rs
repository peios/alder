//! Bounded old-value capture for callers that need snapshot history.
//! A change key is visited once at a terminal leaf. The edit slices are
//! borrowed from the original map, even after each suffix-tree descent.
use super::SEGMENT;
use crate::format::{Bytes, Changes};
use std::collections::btree_map::Keys;

pub(super) struct Capture<'a> {
    keys: Keys<'a, Bytes, Option<Bytes>>,
    values: Option<Changes>,
    left: usize,
}

impl<'a> Capture<'a> {
    pub(super) fn new(edits: &'a Changes, budget: usize) -> Self {
        // The final charge, including keys, is checked against History
        // before appending any redo. Do not allocate an oversized value
        // just to discover that the reservation cannot fit.
        let available =
            budget.checked_sub(edits.len().saturating_mul(crate::history::VERSION_COST));
        Self {
            keys: edits.keys(),
            values: available.map(|_| Changes::new()),
            left: available.unwrap_or(0),
        }
    }

    pub(super) fn charge(&mut self, len: usize) -> bool {
        if self.values.is_none() {
            return false;
        }
        let Some(left) = self.left.checked_sub(len) else {
            self.values = None;
            return false;
        };
        self.left = left;
        true
    }

    pub(super) fn inline(&mut self, key: &[u8], value: Option<&[u8]>) {
        if self.charge(value.map_or(0, <[u8]>::len)) {
            self.push(key, value.map(Bytes::from));
        }
    }

    pub(super) fn push(&mut self, tail: &[u8], value: Option<Bytes>) {
        let key = self.keys.next().expect("extra old value");
        // Identity also checks ordering across distinct long keys with
        // the same suffix, including an empty suffix at a page boundary.
        let start = key.len() - key.len() % SEGMENT;
        assert!(std::ptr::eq(&key[start..], tail), "old value out of order");
        self.values.as_mut().unwrap().insert(key.clone(), value);
    }

    pub(super) fn finish(self) -> Option<Changes> {
        let values = self.values?;
        assert_eq!(self.keys.len(), 0, "missing old value");
        Some(values)
    }
}
