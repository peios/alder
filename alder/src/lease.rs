//! Snapshot registration and the maintenance gate. Registration takes a
//! publication read guard before reserving a slot. This also protects the
//! handoff of a read to a physical pin and an owned set of history rows.
mod readers;
mod turn;
use self::readers::Readers;
use crate::engine::Inner;
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak, atomic};
use std::time::{Duration, Instant};

#[derive(Default, Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum Gate {
    #[default]
    Open,
    Building,
}

struct Entry {
    seq: u64,
    writer: bool,
    started: Instant,
    until: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct Registry {
    fast: Arc<Readers>,
    next: u64,
    leases: BTreeMap<u64, Entry>,
    positions: BTreeMap<u64, usize>,
    writers: usize,
    waiting: Weak<turn::Ticket>,
    exclusive: Option<u64>,
    gate: Gate,
    /// Views at this sequence or an earlier one read the tree from before a
    /// maintenance publication. Nothing in the current history is for them.
    former: Option<u64>,
}

impl Registry {
    pub(crate) fn registration(&self) -> Registration {
        Registration(self.fast.clone())
    }

    pub(crate) fn acquire(&mut self, db: &Arc<Inner>, seq: u64, writer: bool) -> Result<Lease> {
        self.expire();
        if writer && (self.gate != Gate::Open || self.exclusive_writer()) {
            return Err(Error::Busy);
        }
        self.register(db, seq, writer, None)
    }

    fn register(
        &mut self,
        db: &Arc<Inner>,
        seq: u64,
        writer: bool,
        exclusive: Option<Instant>,
    ) -> Result<Lease> {
        let started = Instant::now();
        let mut until = deadline(started, db.options.view_lifetime)?;
        if let Some(end) = exclusive {
            if started >= end {
                return Err(Error::Busy);
            }
            until = Some(until.map_or(end, |t| t.min(end)));
        }
        let id = self.next;
        let next = self
            .next
            .checked_add(1)
            .ok_or(Error::Limit("transaction registrations"))?;
        self.fast.reserve(db.options.max_views)?;
        if exclusive.is_some() {
            self.exclusive = Some(id);
        }
        self.next = next;
        self.leases.insert(
            id,
            Entry {
                seq,
                writer,
                started,
                until,
            },
        );
        *self.positions.entry(seq).or_default() += 1;
        self.writers += usize::from(writer);
        Ok(Lease {
            db: db.clone(),
            kind: Kind::Tracked(id),
            until,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.fast.len()
    }
    pub(crate) fn admission_closed(&self) -> bool {
        self.fast.closed()
    }
    pub(crate) fn writers(&self) -> usize {
        self.writers
    }
    pub(crate) fn earliest(&self) -> Option<crate::ViewInfo> {
        // The earliest sequence need not have been registered first. A
        // user can open a durable snapshot behind a recent weak commit.
        let tracked = self.positions.first_key_value().and_then(|(&seq, _)| {
            self.leases
                .values()
                .find(|e| e.seq == seq)
                .map(|e| (seq, e.started, e.writer, e.until))
        });
        let fast = self
            .fast
            .earliest()
            .map(|(seq, start)| (seq, start, false, None));
        let (sequence, start, writer, until) = tracked.into_iter().chain(fast).min()?;
        let now = Instant::now();
        Some(crate::ViewInfo {
            sequence,
            age: now.saturating_duration_since(start),
            writer,
            expires_in: until.map(|at| at.saturating_duration_since(now)),
        })
    }
    fn current(&self, seq: u64) -> bool {
        self.former.is_none_or(|former| seq > former)
    }
    /// The newest view that reads the current history.
    pub(crate) fn newest(&self) -> Option<u64> {
        self.positions
            .last_key_value()
            .map(|(&s, _)| s)
            .max(self.fast.positions().max())
            .filter(|&s| self.current(s))
    }
    pub(crate) fn newest_excluding<'a>(
        &self,
        jobs: impl Iterator<Item = &'a Lease> + Clone,
    ) -> Option<u64> {
        let slow = self.positions.iter().rev().find_map(|(&seq, &held)| {
            let ours = jobs
                .clone()
                .filter_map(|l| match l.kind {
                    Kind::Tracked(id) => self.leases.get(&id),
                    _ => None,
                })
                .filter(|e| e.seq == seq)
                .count();
            (held > ours).then_some(seq)
        });
        // Only read-only snapshots qualify for a fast slot.
        slow.max(self.fast.positions().max())
            .filter(|&s| self.current(s))
    }
    /// The oldest view that reads the current history.
    pub(crate) fn oldest(&self) -> Option<u64> {
        let tracked = self.positions.keys().copied().find(|&s| self.current(s));
        let fast = self.fast.positions().filter(|&s| self.current(s)).min();
        tracked.into_iter().chain(fast).min()
    }
    pub(crate) fn protected(&self) -> BTreeSet<u64> {
        self.positions
            .keys()
            .copied()
            .chain(self.fast.positions())
            .filter(|&s| self.current(s))
            .collect()
    }

    /// The same for the views that read the former tree and its history.
    pub(crate) fn protected_former(&self) -> BTreeSet<u64> {
        let all = self.positions.keys().copied().chain(self.fast.positions());
        all.filter(|&s| !self.current(s)).collect()
    }

    /// Maintenance has replaced the tree that views up to `seq` read.
    /// Caller holds exclusive publication access.
    pub(crate) fn enter_former(&mut self, seq: u64) {
        debug_assert!(self.former.is_none());
        self.former = Some(seq);
    }

    /// Forget that if no such view is left. Caller holds exclusive
    /// publication access, so none can appear.
    pub(crate) fn leave_former(&mut self) -> bool {
        let gone = self.former.is_none_or(|former| {
            let mut seqs = self.positions.keys().copied().chain(self.fast.positions());
            seqs.all(|seq| seq > former)
        });
        if gone {
            self.former = None;
        }
        gone
    }
    pub(crate) fn gate(&self) -> Gate {
        self.gate
    }

    pub(crate) fn expire(&mut self) {
        // The one exclusive writer can have a shorter deadline. All
        // other leases expire in registration order.
        if let Some(id) = self.exclusive
            && expired(self.leases[&id].until)
        {
            self.remove(id);
        }
        while let Some((&id, entry)) = self.leases.first_key_value() {
            if !expired(entry.until) {
                break;
            }
            self.remove(id);
        }
    }

    fn remove(&mut self, id: u64) {
        if let Some(entry) = self.leases.remove(&id) {
            let n = self.positions.get_mut(&entry.seq).unwrap();
            *n -= 1;
            if *n == 0 {
                self.positions.remove(&entry.seq);
            }
            self.writers -= usize::from(entry.writer);
            if self.exclusive == Some(id) {
                self.exclusive = None;
                // A commit after a reader drain owns this closure only
                // for the lifetime of the exclusive lease. Maintenance
                // cannot begin while that lease is active.
                debug_assert_eq!(self.gate, Gate::Open);
                if self.fast.closed() {
                    self.fast.reopen();
                }
            }
            if entry.writer
                && self.writers == 0
                && let Some(ticket) = self.waiting.upgrade()
            {
                ticket.ready.notify_one();
            }
            self.fast.release();
        }
    }

    pub(crate) fn begin(&mut self) -> Result<()> {
        self.expire();
        if self.gate != Gate::Open || self.writers != 0 || self.exclusive_writer() {
            return Err(Error::Busy);
        }
        self.gate = Gate::Building;
        Ok(())
    }

    pub(crate) fn finish(&mut self) {
        self.gate = Gate::Open;
    }
}

#[inline]
fn expired(at: Option<Instant>) -> bool {
    at.is_some_and(|t| Instant::now() >= t)
}
fn deadline(started: Instant, lifetime: Option<Duration>) -> Result<Option<Instant>> {
    lifetime
        .map(|d| {
            started
                .checked_add(d)
                .ok_or(Error::Invalid("view lifetime"))
        })
        .transpose()
}

pub(crate) struct Registration(Arc<Readers>);

enum Kind {
    Fast(readers::Token),
    Tracked(u64),
    Inactive,
}

/// Ownership follows a proposal into the commit queue, so validation can
/// still inspect the history corresponding to the writer's original view.
pub(crate) struct Lease {
    pub(crate) db: Arc<Inner>,
    kind: Kind,
    until: Option<Instant>,
}

impl Lease {
    /// Must be called while holding the publication read guard. Only a
    /// successful reservation is definitive on the fast path. An expired
    /// exclusive writer may still hold the last credit or the closed bit.
    /// The registry expires it before retrying the same admission check.
    pub(crate) fn acquire(db: &Arc<Inner>, seq: u64, writer: bool) -> Result<Self> {
        if !writer
            && db.options.view_lifetime.is_none()
            && let Ok(Some(slot)) = db.registration.0.register(seq, db.options.max_views)
        {
            return Ok(Self {
                db: db.clone(),
                kind: Kind::Fast(slot),
                until: None,
            });
        }
        db.registry.lock().unwrap().acquire(db, seq, writer)
    }

    pub(crate) fn private(db: Arc<Inner>) -> Self {
        Self {
            db,
            kind: Kind::Inactive,
            until: None,
        }
    }
    #[inline]
    pub(crate) fn check(&self, seq: u64) -> Result<()> {
        self.db.check()?;
        if expired(self.until) || self.db.registration.0.revoked(seq) {
            Err(Error::Expired)
        } else {
            Ok(())
        }
    }
    pub(crate) fn release(&mut self) {
        match std::mem::replace(&mut self.kind, Kind::Inactive) {
            Kind::Tracked(id) => self.db.registry.lock().unwrap().remove(id),
            Kind::Fast(slot) => self.db.registration.0.unregister(slot),
            Kind::Inactive => (),
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.release()
    }
}

impl crate::Database {
    /// Revoke ordinary read and write transactions whose snapshots precede
    /// `sequence`. Returns the number of newly revoked registrations.
    /// A transaction at the boundary remains valid. This is an explicit
    /// host decision and is never triggered by an ordinary write or resize.
    ///
    /// The boundary cannot exceed the durable sequence on disk, or the
    /// current sequence in memory. Call [Self::sync] first to include weak
    /// publications. During maintenance this can free the publication from
    /// a reader that keeps the tree from before an earlier one.
    ///
    /// Waits for the current publisher. An operation that has already
    /// captured its data can finish, but subsequent reads, cursor steps
    /// and commit validation return [Error::Expired]. Revocation reclaims
    /// history and admission slots. Private edits remain charged until
    /// their owners drop the transactions.
    pub fn revoke_before(&self, sequence: u64) -> Result<usize> {
        let db = &self.inner;
        let mut publisher = db.lock_writer()?;
        db.check()?;
        let mut view = db.visible.write().map_err(|_| Error::Stopped)?;
        let mut reg = db.registry.lock().map_err(|_| Error::Stopped)?;
        let limit = if db.persistent {
            view.durable
        } else {
            view.seq
        };
        if sequence > limit {
            return Err(Error::Invalid("revocation beyond readable boundary"));
        }
        reg.expire();
        let tracked: Vec<_> = reg
            .leases
            .iter()
            .filter_map(|(&id, e)| (e.seq < sequence).then_some(id))
            .collect();
        let count = reg.fast.revoke_before(sequence) + tracked.len();
        for id in tracked {
            reg.remove(id);
        }
        view.prune(&reg, db.persistent);
        drop(reg);
        drop(view);
        if let Some(storage) = publisher.as_mut() {
            db.free_former(storage, None);
        }
        Ok(count)
    }
}
