//! A host can reserve one bounded turn for a repeatedly conflicted writer.
//! A waiting ticket closes only writer *admission*. Earlier writers may
//! finish and neither admission nor publication waits on application code.
use super::{Gate, Registry};
use crate::write::{Ordinary, Transaction};
use crate::{Database, Error, Result, WriteTransaction};
use std::sync::{Arc, Condvar, TryLockError, Weak};
use std::time::{Duration, Instant};

pub(super) struct Ticket {
    deadline: Instant,
    pub(super) ready: Condvar,
}

impl Registry {
    pub(crate) fn exclusive_writer(&self) -> bool {
        self.exclusive.is_some()
            || self
                .waiting
                .upgrade()
                .is_some_and(|t| t.deadline > Instant::now())
    }
}

impl Database {
    /// Reserve one ordinary writer's turn until an absolute deadline.
    /// Use this after repeated conflicts when the work cannot use a shorter
    /// transaction. Start again with this transaction's fresh snapshot.
    ///
    /// While waiting, earlier writers can finish. New writers, including
    /// maintenance, receive [Error::Busy]. Readers can continue unless
    /// the holder calls [WriteTransaction::commit_after_readers]. Only one
    /// reservation is admitted at a time. Failure to acquire the turn by
    /// the deadline returns [Error::Busy]. Drop other write transactions
    /// before calling this method.
    ///
    /// After admission the earlier of the deadline and the configured
    /// view lifetime applies. Expiry before commit validation returns
    /// [Error::Expired]. The deadline does not cancel I/O or revoke a
    /// decision already in progress. Ordinary budgets, conflict checks
    /// and durability rules still apply.
    pub fn write_exclusive_until(&self, deadline: Instant) -> Result<WriteTransaction> {
        let db = &self.inner;
        db.check()?;
        let ticket = Arc::new(Ticket {
            deadline,
            ready: Condvar::new(),
        });
        {
            let mut reg = db.registry.lock().map_err(|_| Error::Stopped)?;
            reg.expire();
            if deadline <= Instant::now() || reg.gate != Gate::Open || reg.exclusive_writer() {
                return Err(Error::Busy);
            }
            // The registry retains no owner after a timeout or unwind.
            reg.waiting = Arc::downgrade(&ticket);
            while reg.writers > 0 {
                db.check()?;
                let now = Instant::now();
                if now >= deadline {
                    return Err(Error::Busy);
                }
                // No exclusive transaction exists, so timed registrations
                // expire in order. No timer thread is needed for expiry.
                let wake = reg
                    .leases
                    .first_key_value()
                    .and_then(|(_, entry)| entry.until)
                    .map_or(deadline, |expiry| expiry.min(deadline));
                (reg, _) = ticket
                    .ready
                    .wait_timeout(reg, wake.saturating_duration_since(now))
                    .map_err(|_| Error::Stopped)?;
                reg.expire();
            }
        }

        // An expired proposal can already be past validation. Also exclude
        // any such publisher until its root is visible. Never block in a
        // writer lock past the requested timeout.
        let mut delay = Duration::from_micros(25);
        let _writer = loop {
            db.check()?;
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Busy);
            }
            match db.writer.try_lock() {
                Ok(writer) => break writer,
                Err(TryLockError::Poisoned(_)) => return Err(Error::Stopped),
                Err(TryLockError::WouldBlock) => {
                    std::thread::sleep(delay.min(deadline - now));
                    delay = (delay * 2).min(Duration::from_millis(1));
                }
            }
        };
        let view = db.visible.read().map_err(|_| Error::Stopped)?;
        db.check()?;
        let mut reg = db.registry.lock().map_err(|_| Error::Stopped)?;
        reg.expire();
        if !reg.waiting.ptr_eq(&Arc::downgrade(&ticket))
            || reg.gate != Gate::Open
            || reg.writers != 0
        {
            return Err(Error::Busy);
        }
        reg.waiting = Weak::new();
        let lease = reg.register(db, view.seq, true, Some(deadline))?;
        drop(reg);
        Ok(Transaction {
            read: db.registered_view(&view, lease, true, false),
            mode: Ordinary,
        })
    }
}

impl Transaction<Ordinary> {
    /// Close admission to new snapshots, wait for existing readers and
    /// commit with the database's default durability. Use only with
    /// [Database::write_exclusive_until]. A normal transaction receives
    /// [Error::Invalid]. Ordinary [Self::commit] keeps readers admitted.
    ///
    /// This lets a large overwrite proceed when a continuous stream of
    /// short reads would otherwise exceed the history budget. During the
    /// wait new views receive [Error::Busy]. Release any readers held by
    /// the caller first. Existing views remain usable until dropped or
    /// expired. Missing the exclusive turn's deadline before validation
    /// returns [Error::Expired] and releases admission. The deadline
    /// cannot cancel a decision already in progress.
    pub fn commit_after_readers(self) -> Result<crate::Receipt> {
        self.check()?;
        let super::Kind::Tracked(id) = self.lease.kind else {
            return Err(Error::Invalid("exclusive writer required"));
        };
        let mut delay = Duration::from_micros(25);
        loop {
            let mut reg = self.lease.db.registry.lock().map_err(|_| Error::Stopped)?;
            reg.expire();
            self.check()?;
            if reg.exclusive != Some(id) {
                return Err(Error::Invalid("exclusive writer required"));
            }
            // Closing and counting include a fast reader between its
            // reservation and slot install. Removal of our lease always
            // reopens the counter, even on timeout or a failed commit.
            if !reg.admission_closed() {
                reg.fast.close();
            }
            if reg.len() == 1 {
                break;
            }
            drop(reg);
            let left = self
                .lease
                .until
                .unwrap()
                .saturating_duration_since(Instant::now());
            std::thread::sleep(delay.min(left));
            delay = (delay * 2).min(Duration::from_millis(1));
        }
        self.commit()
    }
}
