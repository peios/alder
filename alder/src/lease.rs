//! Snapshot registration and the maintenance gate. Registration takes a
//! publication read guard before locking this registry. Pruning, expiration
//! that permits reuse, and a root switch must also exclude in-flight reads.
use crate::engine::Inner;
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default, Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum Gate {
    #[default]
    Open,
    Building,
    Draining,
}

struct Entry {
    seq: u64,
    writer: bool,
    until: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct Registry {
    next: u64,
    leases: BTreeMap<u64, Entry>,
    positions: BTreeMap<u64, usize>,
    writers: usize,
    gate: Gate,
}

impl Registry {
    pub(crate) fn acquire(&mut self, db: &Arc<Inner>, seq: u64, writer: bool) -> Result<Lease> {
        if self.gate == Gate::Draining || (writer && self.gate != Gate::Open) {
            return Err(Error::Busy);
        }
        self.expire();
        if self.len() >= db.options.max_views {
            return Err(Error::Pressure("too many live transactions"));
        }
        let until = deadline(db.options.view_lifetime)?;
        let id = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or(Error::Limit("transaction registrations"))?;
        self.leases.insert(id, Entry { seq, writer, until });
        *self.positions.entry(seq).or_default() += 1;
        self.writers += usize::from(writer);
        Ok(Lease {
            db: db.clone(),
            id: Some(id),
            until,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.leases.len()
    }
    pub(crate) fn newest(&self) -> Option<u64> {
        self.positions.last_key_value().map(|(&s, _)| s)
    }
    pub(crate) fn newest_excluding<'a>(
        &self,
        jobs: impl Iterator<Item = &'a Lease> + Clone,
    ) -> Option<u64> {
        self.positions.iter().rev().find_map(|(&seq, &held)| {
            let ours = jobs
                .clone()
                .filter_map(|l| l.id.and_then(|id| self.leases.get(&id)))
                .filter(|e| e.seq == seq)
                .count();
            (held > ours).then_some(seq)
        })
    }
    pub(crate) fn oldest(&self) -> Option<u64> {
        self.positions.first_key_value().map(|(&s, _)| s)
    }
    pub(crate) fn protected(&self) -> BTreeSet<u64> {
        self.positions.keys().copied().collect()
    }
    pub(crate) fn gate(&self) -> Gate {
        self.gate
    }

    pub(crate) fn expire(&mut self) {
        // The lifetime is instance-wide and deadlines are allocated under
        // this lock, in registration order.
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
        }
    }

    pub(crate) fn begin(&mut self) -> Result<()> {
        self.expire();
        if self.gate != Gate::Open || self.writers != 0 {
            return Err(Error::Busy);
        }
        self.gate = Gate::Building;
        Ok(())
    }

    pub(crate) fn drain(&mut self) -> Result<()> {
        debug_assert_ne!(self.gate, Gate::Open);
        self.gate = Gate::Draining;
        self.expire();
        if self.len() != 0 {
            Err(Error::Busy)
        } else {
            Ok(())
        }
    }

    pub(crate) fn resume(&mut self) {
        debug_assert_ne!(self.gate, Gate::Open);
        self.gate = Gate::Building;
    }
    pub(crate) fn finish(&mut self) {
        self.gate = Gate::Open
    }
}

fn expired(at: Option<Instant>) -> bool {
    at.is_some_and(|t| Instant::now() >= t)
}
fn deadline(lifetime: Option<Duration>) -> Result<Option<Instant>> {
    lifetime
        .map(|d| {
            Instant::now()
                .checked_add(d)
                .ok_or(Error::Invalid("view lifetime"))
        })
        .transpose()
}

/// Ownership follows a proposal into the commit queue, so validation can
/// still inspect the history corresponding to the writer's original view.
pub(crate) struct Lease {
    pub(crate) db: Arc<Inner>,
    id: Option<u64>,
    until: Option<Instant>,
}

impl Lease {
    pub(crate) fn private(db: Arc<Inner>) -> Self {
        Self {
            db,
            id: None,
            until: None,
        }
    }
    pub(crate) fn check(&self) -> Result<()> {
        self.db.check()?;
        if expired(self.until) {
            Err(Error::Expired)
        } else {
            Ok(())
        }
    }
    pub(crate) fn release(&mut self) {
        if let Some(id) = self.id.take() {
            self.db.registry.lock().unwrap().remove(id);
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.release()
    }
}
