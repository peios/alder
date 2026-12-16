//! Private row edits and observations. No database lock is held between
//! application calls. A staging charge lives through queuing and validation.
use crate::engine::Inner;
use crate::format::{Bytes, Changes, Id};
use crate::history::History;
use crate::range::Interval;
use crate::{Error, Result};
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::{Arc, Mutex, atomic::Ordering::Relaxed};

const ITEM: usize = 96;

#[derive(Default)]
struct Observations {
    points: BTreeSet<Bytes>,
    ranges: Vec<Interval>,
    bytes: usize,
}

/// Predicates are recorded through the shared read interface. Only writers
/// using serializable isolation need the lock, and only for their own reads.
pub(crate) struct Pending {
    db: Arc<Inner>,
    reads: Option<Mutex<Observations>>,
    pub(crate) changes: Changes,
    // A drop writes an entire key range, including gaps. Serializable
    // writers track it through the deletion scan. Snapshot writers do not.
    dropped: Vec<Id>,
    pub(crate) appends: Vec<(Id, Bytes)>,
    pub(crate) catalog_changed: bool,
    pub(crate) first_ordinal: u32,
    bytes: usize,
}

fn cost(key: &[u8], value: Option<&Bytes>) -> usize {
    ITEM + key.len() + value.map_or(0, |v| v.len())
}

fn span_cost(span: &Interval) -> usize {
    let bound = |b: &Bound<Bytes>| match b {
        Bound::Unbounded => 0,
        Bound::Included(k) | Bound::Excluded(k) => k.len() + 16,
    };
    ITEM + bound(&span.low) + bound(&span.high)
}

impl Pending {
    pub(crate) fn new(db: Arc<Inner>, track: bool) -> Self {
        Self {
            db,
            reads: track.then(Mutex::default),
            changes: Changes::new(),
            dropped: Vec::new(),
            appends: Vec::new(),
            catalog_changed: false,
            first_ordinal: 0,
            bytes: 0,
        }
    }

    pub(crate) fn count(&self) -> usize {
        self.changes.len() + self.appends.len()
    }

    fn observations(&self) -> usize {
        self.reads.as_ref().map_or(0, |r| r.lock().unwrap().bytes)
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes + self.observations()
    }

    fn reserve(&self, obs: usize, old: usize, new: usize) -> Result<()> {
        if new <= old {
            self.db.staging.fetch_sub(old - new, Relaxed);
            return Ok(());
        }
        let delta = new - old;
        if self.bytes.saturating_add(obs).saturating_add(delta) > self.db.options.transaction_bytes
        {
            return Err(Error::Limit("transaction bytes"));
        }
        let budget = self.db.options.staging_bytes;
        self.db
            .staging
            .fetch_update(Relaxed, Relaxed, |n| {
                n.checked_add(delta).filter(|&v| v <= budget)
            })
            .map_err(|_| Error::Pressure("total staging budget"))?;
        Ok(())
    }

    pub(crate) fn observe(&self, key: &Bytes) -> Result<()> {
        if let Some(reads) = &self.reads {
            let mut tracker = reads.lock().unwrap();
            if !tracker.points.contains(key) {
                let n = ITEM + key.len();
                self.reserve(tracker.bytes, 0, n)?;
                tracker.points.insert(key.clone());
                tracker.bytes += n;
            }
        }
        Ok(())
    }

    pub(crate) fn tracks(&self) -> bool {
        self.reads.is_some()
    }

    /// Extend rather than append as a cursor advances. The span must
    /// include every previously exposed row even if the cursor is leaked.
    pub(crate) fn observe_span(&self, token: &mut Option<usize>, range: Interval) -> Result<()> {
        if let Some(reads) = &self.reads {
            let mut tracker = reads.lock().unwrap();
            let prior = token.map_or(0, |i| span_cost(&tracker.ranges[i]));
            let next = span_cost(&range);
            self.reserve(tracker.bytes, prior, next)?;
            tracker.bytes = tracker.bytes - prior + next;
            if let Some(i) = *token {
                tracker.ranges[i] = range
            } else {
                *token = Some(tracker.ranges.len());
                tracker.ranges.push(range)
            }
        }
        Ok(())
    }

    /// Check against both released groups and earlier accepted proposals
    /// from the same publication. Never compare values to detect conflicts.
    pub(crate) fn conflict(&self, base: u64, h: &History, earlier: &Changes) -> bool {
        let hit = |k: &Bytes| earlier.contains_key(k) || h.before(base, k).is_some();
        if self.changes.keys().any(hit) {
            return true;
        }
        let overlaps = |span: &Interval| {
            !span.empty()
                && (h.touched(base, span)
                    || earlier.range::<[u8], _>(span.bounds()).next().is_some())
        };
        if let Some(reads) = &self.reads {
            let r = reads.lock().unwrap();
            r.points.iter().any(hit) || r.ranges.iter().any(overlaps)
        } else {
            self.dropped
                .iter()
                .any(|id| overlaps(&Interval::prefix(id)))
        }
    }

    pub(crate) fn drop_store(&mut self, changes: Changes, key: &Bytes, id: Id) -> Result<()> {
        // Only a generation from the original snapshot can be visible to
        // other writers. A create/drop loop costs at most one ID per catalog
        // key, covered by the catalog edit's own charge.
        let original = !self.tracks() && !self.changes.contains_key(key);
        self.apply(changes)?;
        if original {
            self.dropped.push(id);
        }
        self.catalog_changed = true;
        Ok(())
    }

    pub(crate) fn set(&mut self, key: Bytes, value: Option<Bytes>) -> Result<()> {
        let before = self.changes.get(&key);
        if before.is_none() && self.count() >= self.db.options.max_edits {
            return Err(Error::Limit("transaction edits"));
        }
        let prior = before.map_or(0, |v| cost(&key, v.as_ref()));
        let next = cost(&key, value.as_ref());
        self.reserve(self.observations(), prior, next)?;
        self.bytes = self.bytes - prior + next;
        self.changes.insert(key, value);
        Ok(())
    }

    /// Atomically stage a row and its index entries, or leave all unchanged.
    pub(crate) fn apply(&mut self, changes: Changes) -> Result<()> {
        let (mut prior, mut next, mut count) = (0, 0, self.count());
        for (k, v) in &changes {
            if let Some(old) = self.changes.get(k) {
                prior += cost(k, old.as_ref())
            } else {
                count += 1
            }
            next += cost(k, v.as_ref());
        }
        if count > self.db.options.max_edits {
            return Err(Error::Limit("transaction edits"));
        }
        self.reserve(self.observations(), prior, next)?;
        self.bytes = self.bytes - prior + next;
        self.changes.extend(changes);
        Ok(())
    }

    pub(crate) fn append(&mut self, id: Id, value: Bytes) -> Result<u32> {
        if self.count() >= self.db.options.max_edits {
            return Err(Error::Limit("transaction edits"));
        }
        let ordinal = self
            .first_ordinal
            .checked_add(self.appends.len() as u32)
            .filter(|&i| i < u32::MAX)
            .ok_or(Error::Limit("journal ordinals"))?;
        let n = ITEM + 28 + value.len();
        self.reserve(self.observations(), 0, n)?;
        self.bytes += n;
        self.appends.push((id, value));
        Ok(ordinal)
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.db.staging.fetch_sub(self.bytes(), Relaxed);
    }
}
