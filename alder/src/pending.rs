//! Private row edits and observations. No database lock is held between
//! application calls. A staging charge lives through queuing and validation.
use crate::engine::Inner;
use crate::format::{Bytes, Changes, Id};
use crate::history::History;
use crate::range::Interval;
use crate::{Error, Result};
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::{Arc, Mutex};

const ITEM: usize = 96;

#[cfg(test)]
mod independent;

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

/// Staging charge for one row edit.
pub(crate) fn cost(key: &[u8], value: Option<&[u8]>) -> usize {
    ITEM + key.len() + value.map_or(0, <[u8]>::len)
}

/// Staging credits for rows not yet merged into a transaction, such as a
/// batch under construction. The credits return on drop, including during
/// unwinding, unless [Pending::apply] transfers them.
pub(crate) struct Claim {
    db: Arc<Inner>,
    bytes: usize,
}

impl Claim {
    pub(crate) fn new(db: &Arc<Inner>) -> Self {
        Self {
            db: db.clone(),
            bytes: 0,
        }
    }

    pub(crate) fn grow(&mut self, n: usize) -> Result<()> {
        self.db.staging.replace(0, n)?;
        self.bytes += n;
        Ok(())
    }

    /// Return the credits of a row superseded within the same batch.
    pub(crate) fn shrink(&mut self, n: usize) {
        self.bytes -= n;
        self.db.staging.refund(n);
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.db.staging.refund(self.bytes);
    }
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

    /// In a group of these requests, any conflict with an accepted
    /// predecessor implies a duplicate write target. Journal appends
    /// generate additional targets when their stamps are assigned.
    pub(crate) fn writes_cover_reads(&self) -> bool {
        if self.catalog_changed || !self.dropped.is_empty() {
            return false;
        }
        let Some(reads) = &self.reads else {
            return true;
        };
        let r = reads.lock().unwrap();
        if !r.ranges.is_empty() || r.points.len() > self.changes.len() {
            return false;
        }
        // Both sets are ordered. Walk each at most once.
        let mut writes = self.changes.keys();
        r.points.iter().all(|k| writes.find(|p| *p >= k) == Some(k))
    }

    /// Point reads already brought their targets into the cache. A scan
    /// can cover arbitrarily many writes. Skip the hint for a writer with
    /// many scans rather than walking an unbounded list for each key.
    pub(crate) fn blind_keys<'a>(&'a self, cached: bool, mut visit: impl FnMut(&'a [u8])) {
        let observed = self
            .reads
            .as_ref()
            .filter(|_| cached)
            .map(|r| r.lock().unwrap());
        if observed.as_ref().is_some_and(|r| r.ranges.len() > 16) {
            return;
        }
        for key in self.changes.keys() {
            if observed.as_ref().is_none_or(|r| {
                !r.points.contains(key) && !r.ranges.iter().any(|s| !s.before(key) && !s.after(key))
            }) {
                visit(key);
            }
        }
    }

    /// Estimated payload if all edits pass validation. Journal keys already
    /// carry their full stamped length in the staging charge.
    pub(crate) fn log_body(&self) -> usize {
        self.bytes - (ITEM - crate::redo::RECORD) * self.count()
    }

    fn observations(&self) -> usize {
        self.reads.as_ref().map_or(0, |r| r.lock().unwrap().bytes)
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes + self.observations()
    }

    fn fits(&self, obs: usize, old: usize, new: usize) -> Result<()> {
        if new > old
            && self.bytes.saturating_add(obs).saturating_add(new - old)
                > self.db.options.transaction_bytes
        {
            return Err(Error::Limit("transaction bytes"));
        }
        Ok(())
    }

    /// Reserve growth before a swap. The caller refunds any shrinkage
    /// after it releases the old value.
    fn reserve(&self, obs: usize, old: usize, new: usize) -> Result<()> {
        self.fits(obs, old, new)?;
        self.db.staging.replace(0, new.saturating_sub(old))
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
            self.db.staging.refund(prior.saturating_sub(next));
        }
        Ok(())
    }

    /// Check against both released groups and earlier accepted proposals
    /// from the same publication. Never compare values to detect conflicts.
    #[cfg(test)]
    pub(crate) fn conflict(&self, base: u64, h: &History, earlier: &Changes) -> bool {
        self.filtered(base, h, earlier, |_| true)
    }

    pub(crate) fn filtered(
        &self,
        base: u64,
        h: &History,
        earlier: &Changes,
        maybe: impl Fn(&[u8]) -> bool,
    ) -> bool {
        let history = h.changed_since(base);
        if earlier.is_empty() && !history {
            return false;
        }
        let hit = |k: &Bytes| {
            maybe(k) && (earlier.contains_key(k) || (history && h.before(base, k).is_some()))
        };
        let overlaps = |span: &Interval| {
            !span.empty()
                && (h.touched(base, span)
                    || earlier.range::<[u8], _>(span.bounds()).next().is_some())
        };
        if let Some(reads) = &self.reads {
            let r = reads.lock().unwrap();
            // Both sets are ordered. A point also written has the same
            // conflict predicate, so visit the sorted union exactly once.
            let mut writes = self.changes.keys().peekable();
            for point in &r.points {
                while let Some(&key) = writes.peek() {
                    if key > point {
                        break;
                    }
                    writes.next();
                    if key == point {
                        break;
                    }
                    if hit(key) {
                        return true;
                    }
                }
                if hit(point) {
                    return true;
                }
            }
            writes.any(hit) || r.ranges.iter().any(overlaps)
        } else {
            self.changes.keys().any(hit)
                || self
                    .dropped
                    .iter()
                    .any(|id| overlaps(&Interval::prefix(id)))
        }
    }

    pub(crate) fn drop_store(
        &mut self,
        changes: Changes,
        claim: &mut Claim,
        key: &Bytes,
        id: Id,
    ) -> Result<()> {
        // Only a generation from the original snapshot can be visible to
        // other writers. A create/drop loop costs at most one ID per catalog
        // key, covered by the catalog edit's own charge.
        let original = !self.tracks() && !self.changes.contains_key(key);
        self.apply(changes, claim)?;
        if original {
            self.dropped.push(id);
        }
        self.catalog_changed = true;
        Ok(())
    }

    /// Stage one row, charging the net change before copying the value.
    /// The charge is recorded first, so [Drop] still balances it if the
    /// copy unwinds.
    pub(crate) fn set(&mut self, key: Bytes, value: Option<&[u8]>) -> Result<()> {
        let before = self.changes.get(&key);
        if before.is_none() && self.count() >= self.db.options.max_edits {
            return Err(Error::Limit("transaction edits"));
        }
        let prior = before.map_or(0, |v| cost(&key, v.as_deref()));
        let next = cost(&key, value);
        self.reserve(self.observations(), prior, next)?;
        // Keep the larger charge through the swap. On unwind the pending
        // transaction still owns all credits acquired up to that point.
        self.bytes += next.saturating_sub(prior);
        self.changes.insert(key, value.map(Arc::from));
        let released = prior.saturating_sub(next);
        self.bytes -= released;
        self.db.staging.refund(released);
        Ok(())
    }

    /// Atomically stage a row and its index entries, or leave all unchanged.
    /// The claim must cover the batch exactly. After a successful merge
    /// it owns the old rows' credits until drop. On failure it is untouched.
    pub(crate) fn apply(&mut self, changes: Changes, claim: &mut Claim) -> Result<()> {
        let (mut prior, mut next, mut count) = (0, 0, self.count());
        for (k, v) in &changes {
            if let Some(old) = self.changes.get(k) {
                prior += cost(k, old.as_deref())
            } else {
                count += 1
            }
            next += cost(k, v.as_deref());
        }
        if count > self.db.options.max_edits {
            return Err(Error::Limit("transaction edits"));
        }
        self.fits(self.observations(), prior, next)?;
        // The batch has already reserved every new row. Transfer those
        // credits directly, refunding the old ones only after the map has
        // released its references. No capacity check can fail in the swap.
        assert_eq!(claim.bytes, next);
        self.changes.extend(changes);
        self.bytes = self.bytes - prior + next;
        claim.bytes = prior;
        Ok(())
    }

    pub(crate) fn append(&mut self, id: Id, value: &[u8]) -> Result<u32> {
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
        self.appends.push((id, Arc::from(value)));
        Ok(ordinal)
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        // A large batch may take time to destroy. Other writers may
        // start allocating the instant the shared credits are returned.
        let charge = self.bytes();
        drop(self.reads.take());
        drop(std::mem::take(&mut self.changes));
        drop(std::mem::take(&mut self.appends));
        drop(std::mem::take(&mut self.dropped));
        self.db.staging.refund(charge);
    }
}
