//! Caller-led FIFO group commit. No worker, timer or sleep on the idle path.
//! Every ready writer is checked against the same public prefix and against
//! the *accepted* predecessors in its group. Only complete groups are visible.
use crate::engine::{Inner, Published};
use crate::format::{Changes, MAX_EDITS};
use crate::lease::{Gate, Registry};
use crate::pending::Pending;
use crate::storage::Storage;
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
            // Never charge an ordinary writer against an explicit allowance,
            // even when the two transactions arrive at the same time.
            while !jobs[0].spend && jobs.len() < self.options.group_size {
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
        let tree = view.tree.clone();
        // During file I/O, a late reader can still register at the current
        // release point. Provide for that newest possible reader in advance.
        let before = if disk.is_some() {
            self.before(&view, &group.changes, Some(view.seq))?
        } else {
            None
        };
        let needs_sync = self.persistent && view.durable < view.seq;
        let dirty_budget = view.budget.dirty_bytes;
        drop(view);
        // The publisher owns the only install position. A memory-only edit
        // is a private immutable tree until publication, so build it without
        // excluding readers. This also keeps failed plans out of their way.
        let prepared = if disk.is_none() {
            let plan = tree.edit_bounded(&self.pager, &group.changes, dirty_budget)?;
            if plan.tree.memory() > dirty_budget {
                return Err(Error::Pressure("memory database size"));
            }
            Some(plan.tree)
        } else {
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
                disk.as_mut().unwrap().sync()?;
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
        let next = if let Some(storage) = disk {
            storage.commit(
                &self.pager,
                &group.changes,
                group.end,
                group.level == Durability::Durable,
                jobs[0].spend,
            )?
        } else {
            prepared.expect("memory publication has a prepared tree")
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
        self.install(&mut view, &registry, group, next, ready);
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
    ) {
        let durable = g.level == Durability::Durable;
        let mut newest = reg.newest();
        if self.persistent && !durable {
            newest = newest.max(Some(state.durable));
        }
        if newest.is_none() {
            state.history.clear();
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
        }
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
    }
}
