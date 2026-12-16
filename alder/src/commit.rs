//! Caller-led FIFO group commit. No worker, timer or sleep on the idle path.
//! Every ready writer is checked against the same public prefix and against
//! the *accepted* predecessors in its group. Only complete groups are visible.
use crate::engine::{Inner, Published};
use crate::format::{Changes, MAX_EDITS};
use crate::lease::{Gate, Registry};
use crate::pending::Pending;
use crate::storage::{COPY_BODY, Storage};
use crate::store::{Catalog, join};
use crate::tree::Tree;
use crate::{Durability, Error, ReadTransaction, Receipt, Result, Stamp};
use std::collections::VecDeque;
use std::io;
use std::sync::{
    Arc, Mutex,
    atomic::Ordering::Relaxed,
    mpsc::{SyncSender, sync_channel},
};

#[derive(Default)]
pub(crate) struct Queue(Mutex<Line>);

#[derive(Default)]
struct Line {
    active: bool,
    ready: VecDeque<(Request, SyncSender<Reply>)>,
    conflicts: u64,
    backoff: u8,
}

impl Line {
    /// On an uncontended queue the FIFO prefix that fits inside the log
    /// witness often completes in one barrier. Keep the larger group when
    /// two barriers can finish at least twice as much work. After conflicts
    /// the estimate overcounts accepted rows, so skip it for four groups.
    /// Validation, hard limits and the final choice of barriers are separate.
    fn limit(&mut self, first: &Request, max: usize, conflicts: u64) -> usize {
        if self.conflicts != conflicts {
            self.conflicts = conflicts;
            self.backoff = 4;
        }
        if self.backoff > 0 {
            self.backoff -= 1;
            return max;
        }
        if self.ready.is_empty() || max == 1 || first.spend || first.level != Durability::Durable {
            return max;
        }
        let candidates = self.ready.iter().take(max - 1).map(|(r, _)| {
            (!r.spend && r.level == Durability::Durable).then(|| r.pending().log_body())
        });
        one_barrier_prefix(first.pending().log_body(), candidates).unwrap_or(max)
    }
}

fn one_barrier_prefix(
    mut bytes: usize,
    rest: impl Iterator<Item = Option<usize>>,
) -> Option<usize> {
    if bytes > COPY_BODY {
        return None;
    }
    let mut fits = 1;
    for (i, next) in rest.enumerate() {
        bytes = bytes.saturating_add(next?);
        if bytes <= COPY_BODY {
            fits += 1;
        } else if i + 2 >= 2 * fits || bytes >= 2 * COPY_BODY {
            return None;
        }
    }
    Some(fits)
}

enum Reply {
    Lead(Box<Request>),
    Done(Result<Receipt>),
}

struct Request {
    tx: ReadTransaction,
    level: Durability,
    spend: bool,
    result: Option<Result<Receipt>>,
}

impl Request {
    fn pending(&self) -> &Pending {
        self.tx.pending.as_deref().unwrap()
    }
}

/// A panic in the publisher must not leave waiters sleeping in a queue
/// whose leader no longer exists. Disconnect them and stop this instance.
struct Turn<'a>(&'a Inner);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut q = self.0.queue.0.lock().unwrap_or_else(|e| e.into_inner());
        if std::thread::panicking() {
            self.0.stop();
            q.ready.clear();
        }
        while let Some((next, reply)) = q.ready.pop_front() {
            if reply.send(Reply::Lead(Box::new(next))).is_ok() {
                return;
            }
        }
        q.active = false;
        if q.ready.capacity() > 256 {
            q.ready.shrink_to_fit()
        }
    }
}

struct Group {
    end: u64,
    level: Durability,
    changes: Changes,
    catalog: Option<Arc<Catalog>>,
    accepted: u64,
}

pub(crate) fn extend(changes: &mut Changes, p: &Pending, sequence: u64) {
    changes.extend(p.changes.iter().map(|(k, v)| (k.clone(), v.clone())));
    for (i, (store, value)) in p.appends.iter().enumerate() {
        let stamp = Stamp {
            sequence,
            ordinal: p.first_ordinal + i as u32,
        };
        changes.insert(join(*store, &stamp.encode()), Some(value.clone()));
    }
}

impl Group {
    fn decide(view: &Published, jobs: &mut [Request]) -> Result<Self> {
        let mut g = Self {
            end: view.seq,
            level: Durability::Volatile,
            changes: Changes::new(),
            catalog: None,
            accepted: 0,
        };
        for job in jobs {
            job.result = None;
            if let Err(e) = job.tx.check() {
                job.result = Some(Err(e));
                continue;
            }
            let p = job.pending();
            // Store lifetime is a global barrier for this rare operation.
            if job.tx.catalog_epoch != view.catalog_epoch
                || g.catalog.is_some()
                || p.conflict(job.tx.seq, &view.history, &g.changes)
            {
                job.result = Some(Err(Error::Conflict));
                continue;
            }
            if g.end >= u64::MAX - 1 {
                return Err(Error::Limit("commit sequence"));
            }
            g.end += 1;
            extend(&mut g.changes, p, g.end);
            if p.catalog_changed {
                g.catalog = Some(job.tx.catalog.clone())
            }
            g.level = g.level.max(job.level);
            g.accepted += 1;
            job.result = Some(Ok(Receipt {
                instance: job.tx.lease.db.instance,
                sequence: g.end,
                appends: p.appends.len() as u32,
                durability: job.level,
            }));
        }
        Ok(g)
    }
}

impl Inner {
    pub(crate) fn submit(
        self: &Arc<Self>,
        tx: ReadTransaction,
        level: Durability,
        spend: bool,
    ) -> Result<Receipt> {
        let mut request = Request {
            tx,
            level,
            spend,
            result: None,
        };
        let mut q = self.queue.0.lock().unwrap();
        self.check()?;
        if q.active {
            let (send, recv) = sync_channel(1);
            q.ready.push_back((request, send));
            drop(q);
            match recv.recv() {
                Ok(Reply::Done(result)) => return result,
                Ok(Reply::Lead(next)) => request = *next,
                Err(_) => {
                    return Err(Error::Indeterminate(io::Error::other(
                        "publisher interrupted",
                    )));
                }
            }
        } else {
            q.active = true;
            drop(q);
        }
        let _turn = Turn(self);
        let mut bytes = request.pending().bytes();
        let mut count = request.pending().count();
        let mut jobs = vec![request];
        let mut waiting = Vec::new();
        {
            let mut line = self.queue.0.lock().unwrap();
            let limit = line.limit(
                &jobs[0],
                self.options.group_size,
                self.conflicts.load(Relaxed),
            );
            // Never charge an ordinary writer against an explicit allowance,
            // even when the two transactions arrive at the same time.
            while !jobs[0].spend && jobs.len() < limit {
                let Some((req, _)) = line.ready.front() else {
                    break;
                };
                if req.spend {
                    break;
                }
                bytes = bytes.saturating_add(req.pending().bytes());
                count += req.pending().count();
                if bytes > self.options.batch_bytes() || count > MAX_EDITS {
                    break;
                }
                let (req, reply) = line.ready.pop_front().unwrap();
                waiting.push(reply);
                jobs.push(req);
            }
        }
        {
            let mut writer = self.writer.lock().unwrap();
            self.process(&mut jobs, &mut writer);
        }
        let mut jobs = jobs.into_iter();
        let own = jobs.next().unwrap().result.unwrap();
        for (job, reply) in jobs.zip(waiting) {
            // A woken caller can immediately spend its staging allowance.
            drop(job.tx);
            let _ = reply.send(Reply::Done(job.result.unwrap()));
        }
        own
    }

    fn process(&self, jobs: &mut [Request], disk: &mut Option<Storage>) {
        let mut result = self.publish(jobs, disk);
        if matches!(
            result,
            Err(Error::Pressure(
                "dirty memory budget" | "log space" | "checkpoint space" | "storage is full"
            ))
        ) && let Some(storage) = disk.as_mut().filter(|d| d.pending() && !d.stopped())
        {
            // An unsuccessful admission has installed nothing. A checkpoint
            // can free capacity. Rebuild the entire decision on its new root.
            result = self
                .checkpoint(storage)
                .and_then(|_| self.publish(jobs, disk));
        }
        if matches!(result, Err(Error::Pressure(_) | Error::Limit(_)))
            && jobs.len() > 1
            && self.check().is_ok()
        {
            // Do not let a neighbour's size force an otherwise valid caller
            // to fail. Revalidate after publishing the first sub-group.
            let (a, b) = jobs.split_at_mut(jobs.len() / 2);
            self.process(a, disk);
            self.process(b, disk);
            return;
        }
        if let Err(e) = result {
            if disk.as_ref().is_some_and(Storage::stopped)
                || matches!(
                    e,
                    Error::Io(_) | Error::Indeterminate(_) | Error::Corrupt(_)
                )
            {
                self.stop();
            }
            for job in jobs.iter_mut().skip(1) {
                // No speculative conflicts or results can escape a failed group.
                job.result = Some(Err(match &e {
                    Error::Indeterminate(io) => {
                        Error::Indeterminate(io::Error::new(io.kind(), io.to_string()))
                    }
                    Error::Busy => Error::Busy,
                    _ => Error::Stopped,
                }));
            }
            jobs[0].result = Some(Err(e));
        }
        for job in jobs {
            job.tx.lease.release();
            if matches!(job.result, Some(Err(Error::Conflict))) {
                self.conflicts.fetch_add(1, Relaxed);
            }
        }
    }

    fn publish(&self, jobs: &mut [Request], disk: &mut Option<Storage>) -> Result<()> {
        self.check()?;
        let view = self.visible.read().unwrap();
        let mut group = Group::decide(&view, jobs)?;
        if group.accepted == 0 {
            return Ok(());
        }
        if self.registry.lock().unwrap().gate() != Gate::Open {
            return Err(Error::Busy);
        }
        let needs_sync = self.persistent && view.durable < view.seq;
        let dirty_budget = view.budget.dirty_bytes;
        let remaining = view
            .budget
            .history_bytes
            .saturating_sub(view.history.bytes());
        let tree = view.tree.clone();
        drop(view);

        // A reader can still register at the current release point during
        // I/O. Reserve its history while we visit the pages we are changing.
        let mut prepared = None;
        let mut memory = None;
        let before = if let Some(storage) = disk {
            let (plan, captured) = storage.prepare(
                &self.pager,
                &group.changes,
                group.end,
                jobs[0].spend,
                remaining,
            )?;
            prepared = Some(plan);
            captured.filter(|old| {
                let view = self.visible.read().unwrap();
                view.history.additional(Some(view.seq), old) <= remaining
            })
        } else {
            let plan = tree.edit_bounded(&self.pager, &group.changes, dirty_budget)?;
            if plan.tree.memory() > dirty_budget {
                return Err(Error::Pressure("memory database size"));
            }
            memory = Some(plan.tree);
            None
        };
        let mut guard = None;
        let ready = if let Some(before) = before {
            before
        } else {
            // On memory databases and when a full late-reader reservation
            // does not fit, briefly close admission and charge exact views.
            // An older durable boundary can itself be the only reason
            // history is full. Retire that obligation before pruning.
            // Hold the writer position across the flush, but let readers
            // register at either old boundary until admission closes.
            if needs_sync {
                prepared.as_mut().unwrap().sync()?;
            }
            let mut view = self.visible.write().unwrap();
            if needs_sync {
                view.advance();
            }
            let mut registry = self.registry.lock().unwrap();
            registry.expire();
            let newest = registry.newest_excluding(jobs.iter().map(|j| &j.tx.lease));
            drop(registry);
            if self.persistent {
                // Under pressure upgrade a weak group rather than retaining
                // an older durable stop solely for potential future readers.
                group.level = Durability::Durable;
            }
            let before = if let Some(before) = self.before(&view, &group.changes, newest)? {
                before
            } else {
                // Keep every still-active view while admission is fallible.
                // A split, pressure rejection or retry still needs its evidence.
                let reg = self.registry.lock().unwrap();
                view.prune(&reg, self.persistent);
                drop(reg);
                self.before(&view, &group.changes, newest)?
                    .ok_or(Error::Pressure("snapshot history"))?
            };
            guard = Some(view);
            before
        };
        let (next, built) = if let Some(plan) = prepared {
            plan.commit(group.level == Durability::Durable)?
        } else {
            (memory.expect("memory publication has a prepared tree"), 0)
        };
        let mut view = guard.unwrap_or_else(|| self.visible.write().unwrap());
        for job in jobs {
            job.tx.lease.release();
            if let Some(Ok(receipt)) = &mut job.result {
                receipt.durability = group.level;
            }
        }
        let mut registry = self.registry.lock().unwrap();
        registry.expire();
        let obsolete = self.install(&mut view, &registry, group, next, ready);
        let prior = view.charge(built);
        drop(registry);
        drop(view);
        drop(obsolete);
        if let Some(bank) = prior {
            self.pager.drain(bank);
        }
        Ok(())
    }

    fn before(
        &self,
        view: &Published,
        changes: &Changes,
        newest: Option<u64>,
    ) -> Result<Option<Changes>> {
        let mut before = Changes::new();
        let Some(s) = newest else {
            return Ok(Some(before));
        };
        let remaining = view
            .budget
            .history_bytes
            .saturating_sub(view.history.bytes());
        let mut n = 0usize;
        for key in changes.keys() {
            if s != view.seq && view.history.before(s, key).is_some() {
                continue;
            }
            let row = view.tree.get(&self.pager, key)?;
            n = n.saturating_add(64 + row.as_ref().map_or(0, Vec::len));
            if n > remaining {
                return Ok(None);
            }
            before.insert(key.clone(), row.map(Into::into));
        }
        if view.history.additional(newest, &before) > remaining {
            return Ok(None);
        }
        Ok(Some(before))
    }

    fn install(
        &self,
        state: &mut Published,
        reg: &Registry,
        g: Group,
        tree: Tree,
        before: Changes,
    ) -> Option<crate::history::History> {
        let durable = g.level == Durability::Durable;
        let mut newest = reg.newest();
        if self.persistent && !durable {
            newest = newest.max(Some(state.durable));
        }
        let obsolete = if newest.is_none() {
            Some(std::mem::take(&mut state.history))
        } else {
            // Steady traffic can keep a few snapshots open forever,
            // without any single snapshot actually being old. Retire
            // obsolete groups as we go, avoiding a full prune at the cap.
            if state.history.versions() >= 128 {
                let mut oldest = reg.oldest().unwrap_or(state.seq);
                if self.persistent && !durable {
                    oldest = oldest.min(state.durable);
                }
                state
                    .history
                    .reclaim(oldest, before.len().saturating_mul(2).clamp(16, 256));
            }
            state.history.publish(newest, g.end, before);
            None
        };
        state.tree = tree;
        state.seq = g.end;
        if let Some(catalog) = g.catalog {
            state.catalog = catalog;
            state.catalog_epoch = g.end;
        }
        if durable {
            state.advance();
        }
        self.groups.fetch_add(1, Relaxed);
        self.commits.fetch_add(g.accepted, Relaxed);
        obsolete
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimates_cover_edits_and_stamps_but_ignore_reads() -> Result<()> {
        let db = crate::Database::memory()?;
        let rows = db.create_store("data")?;
        let journal = db.create_journal("log")?;
        let request = |n: u8| -> Result<Request> {
            let mut tx = db.write()?;
            tx.get(&rows, vec![1; 4096])?;
            tx.put(&rows, [n], b"replaced")?;
            tx.put(&rows, [n], [3; COPY_BODY / 3])?;
            tx.remove(&rows, [n, 0])?;
            tx.append(&journal, [])?;
            Ok(Request {
                tx: tx.read,
                level: Durability::Durable,
                spend: false,
                result: None,
            })
        };
        let first = request(0)?;
        let mut changes = Changes::new();
        extend(&mut changes, first.pending(), 1);
        let (raw, _) = crate::redo::encode(1, 1, [0; 16], &changes)?;
        let actual = u64::from_le_bytes(raw[64..72].try_into().unwrap());
        assert_eq!(first.pending().log_body() as u64, actual);

        let mut line = Line::default();
        for i in 1..=2 {
            line.ready.push_back((request(i)?, sync_channel(1).0));
        }
        assert_eq!(line.limit(&first, 3, 0), 2);
        for _ in 0..4 {
            assert_eq!(line.limit(&first, 3, 1), 3);
        }
        assert_eq!(line.limit(&first, 3, 1), 2);
        line.ready[1].0.spend = true;
        assert_eq!(line.limit(&first, 3, 1), 3);
        line.ready[1].0.spend = false;
        line.ready[1].0.level = Durability::Process;
        assert_eq!(line.limit(&first, 3, 1), 3);
        Ok(())
    }

    #[test]
    fn prefer_a_large_enough_durable_prefix_without_reordering() {
        let fit = |first, rest: &[Option<usize>]| one_barrier_prefix(first, rest.iter().copied());
        assert_eq!(fit(COPY_BODY + 1, &[]), None);
        assert_eq!(fit(COPY_BODY, &[Some(0)]), Some(2));
        assert_eq!(fit(COPY_BODY, &[Some(1)]), None);
        assert_eq!(fit(COPY_BODY - 1, &[Some(1), Some(1)]), Some(2));
        assert_eq!(fit(COPY_BODY - 1, &[Some(1), Some(1), Some(0)]), None);
        assert_eq!(fit(COPY_BODY - 1, &[Some(1), Some(COPY_BODY)]), None);
        assert_eq!(fit(COPY_BODY - 1, &[Some(1), None]), None);
        assert_eq!(
            fit(1, &[Some(1), Some(1), Some(COPY_BODY), Some(1)]),
            Some(3)
        );
        assert_eq!(fit(1, &[Some(1), Some(usize::MAX)]), None);
    }
}
