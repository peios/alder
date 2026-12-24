//! Caller-led FIFO group commit. No worker, timer or sleep on the idle path.
//! Every ready writer is checked against the same public prefix and against
//! the *accepted* predecessors in its group. Only complete groups are visible.
use crate::engine::{Inner, Published, Replaced};
use crate::format::{Bytes, Changes, MAX_EDITS, Originals};
use crate::lease::{Gate, Registry};
use crate::pager::{Input, Prefetch};
use crate::pending::Pending;
#[cfg(test)]
use crate::storage::COPY_BODY;
use crate::storage::{Prepared, Storage};
use crate::store::{Catalog, join};
use crate::tree::{Buffers, Tree};
use crate::{Durability, Error, Pressure, ReadTransaction, Receipt, Result, Stamp};
use std::collections::VecDeque;
use std::io;
use std::sync::{
    Arc, Mutex,
    atomic::Ordering::Relaxed,
    mpsc::{SyncSender, sync_channel},
};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct Queue(Mutex<Line>);

impl Queue {
    /// Called under shared publication access when the publisher has
    /// closed admission. It cannot reopen admission before we enqueue.
    pub(crate) fn defer_view(
        &self,
        db: &Inner,
        writer: bool,
        durable: bool,
    ) -> Result<std::sync::mpsc::Receiver<Result<ReadTransaction>>> {
        let mut line = self.0.lock().map_err(|_| Error::Stopped)?;
        // A panicking publisher can disconnect the line while this
        // caller is waiting for it. Never enqueue after that disconnect.
        db.check()?;
        debug_assert!(line.active);
        let limit = db.options.max_views;
        if line.views.len() >= limit {
            return Err(Error::Pressure(Pressure::Views { limit }));
        }
        let (reply, rx) = sync_channel(1);
        line.views.push(Arrival {
            writer,
            durable,
            reply,
        });
        Ok(rx)
    }

    #[cfg(test)]
    pub(crate) fn waiting_views(&self) -> usize {
        self.0.lock().unwrap().views.len()
    }

    pub(crate) fn status(&self) -> (bool, usize, Option<Duration>) {
        let q = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let wait = q
            .ready
            .front()
            .and_then(|(r, _)| r.queued)
            .map(|t| t.elapsed());
        (q.active, q.ready.len(), wait)
    }
}

struct Arrival {
    writer: bool,
    durable: bool,
    reply: SyncSender<Result<ReadTransaction>>,
}

#[derive(Default)]
struct Line {
    active: bool,
    ready: VecDeque<(Request, SyncSender<Reply>)>,
    views: Vec<Arrival>,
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
        let budget = first
            .tx
            .lease
            .db
            .options
            .log_layout
            .unwrap_or_default()
            .copy_body();
        one_barrier_prefix(budget, first.pending().log_body(), candidates).unwrap_or(max)
    }
}

fn one_barrier_prefix(
    budget: usize,
    mut bytes: usize,
    rest: impl Iterator<Item = Option<usize>>,
) -> Option<usize> {
    if bytes > budget {
        return None;
    }
    let mut fits = 1;
    for (i, next) in rest.enumerate() {
        bytes = bytes.saturating_add(next?);
        if bytes <= budget {
            fits += 1;
        } else if i + 2 >= 2 * fits || bytes >= 2 * budget {
            return None;
        }
    }
    Some(fits)
}

enum Reply {
    Work(Box<dyn FnOnce(&crate::pager::Pager) + Send>),
    Lead(Box<Request>, Buffers),
    Done(Result<Receipt>),
}

/// Selected submitters have already transferred ownership of their
/// requests. They receive only independent read-only jobs and wait for
/// the leader to validate, log, install and deliver their actual result.
pub(crate) struct Assistance<'a> {
    changes: &'a Arc<Changes>,
    waiting: &'a [SyncSender<Reply>],
}

impl Assistance<'_> {
    /// Reserve the first few submitters for disjoint subtrees. A spare
    /// submitter can then prepare the log without queuing behind a page.
    pub(crate) fn tree_helpers(&self) -> usize {
        (self.changes.len() / 384).min(5).min(self.count())
    }
    pub(crate) fn count(&self) -> usize {
        self.waiting.len()
    }
    pub(crate) fn changes(&self) -> &Changes {
        self.changes
    }
    pub(crate) fn submit<T: Send + 'static>(
        &self,
        lane: usize,
        f: impl FnOnce(&crate::pager::Pager, &Changes) -> T + Send + 'static,
    ) -> std::sync::mpsc::Receiver<T> {
        let peer = &self.waiting[lane];
        let (tx, rx) = sync_channel(1);
        let edits = self.changes.clone();
        // On disconnect, dropping the work drops its reply channel. Join
        // handles this in exactly the same way as a panicking helper.
        let _ = peer.send(Reply::Work(Box::new(move |pager| {
            let result = f(pager, &edits);
            drop(edits);
            let _ = tx.send(result);
        })));
        rx
    }
}

struct Request {
    tx: ReadTransaction,
    prefetched: Prefetch,
    queued: Option<Instant>,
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
/// The last field holds what this turn's checkpoints replaced. It is freed
/// after the hand-over below, so the next leader never waits for it.
struct Turn<'a>(&'a Inner, Buffers, Vec<Replaced>);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut q = self.0.queue.0.lock().unwrap_or_else(|e| e.into_inner());
        if std::thread::panicking() {
            self.0.stop();
            q.ready.clear();
            q.views.clear();
        }
        while let Some((next, reply)) = q.ready.pop_front() {
            if reply
                .send(Reply::Lead(Box::new(next), std::mem::take(&mut self.1)))
                .is_ok()
            {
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
    extend_filtered(changes, p, sequence, None);
}

fn extend_filtered(changes: &mut Changes, p: &Pending, sequence: u64, mut seen: Option<&mut Seen>) {
    if let Some(f) = &mut seen {
        for k in p.changes.keys() {
            f.note(k);
        }
    }
    if changes.is_empty() && p.changes.len() > 8 {
        *changes = p.changes.clone();
    } else {
        changes.extend(p.changes.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    for (key, value) in appends(p, sequence) {
        if let Some(f) = &mut seen {
            f.note(&key)
        }
        changes.insert(key, value);
    }
}

fn appends(p: &Pending, sequence: u64) -> impl Iterator<Item = (Bytes, Option<Bytes>)> + '_ {
    p.appends
        .iter()
        .enumerate()
        .map(move |(i, (store, value))| {
            let stamp = Stamp {
                sequence,
                ordinal: p.first_ordinal + i as u32,
            };
            let key = join(*store, &stamp.encode());
            (key, Some(value.clone()))
        })
}

// A negative test only. Equal keys must select the same bit. A collision
// simply sends the key through the usual ordered lookups.
struct Seen([u64; 1024]);
impl Seen {
    // When probing a long history, ordered lookups cost less than building
    // a filter. If all writers began at the latest boundary, only proposals
    // earlier in this group can conflict.
    fn build(
        history: &crate::history::History,
        oldest: u64,
        count: usize,
        multiple: bool,
    ) -> Option<Box<Self>> {
        let past = history.changed_since(oldest);
        if (!past && !multiple) || (past && history.versions() > (count * 4).min(8192)) {
            return None;
        }
        let mut seen = Box::new(Self([0; 1024]));
        if past {
            for key in history.keys() {
                seen.note(key);
            }
        }
        Some(seen)
    }

    fn bit(key: &[u8]) -> (usize, u64) {
        let x = u64::from_be_bytes(*key.last_chunk().unwrap()).rotate_left(13)
            ^ u64::from_le_bytes(*key.first_chunk().unwrap())
            ^ (key.len() as u64);
        let n = (x.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 48) as usize;
        (n >> 6, 1 << (n & 63))
    }
    fn note(&mut self, key: &[u8]) {
        let (i, b) = Self::bit(key);
        self.0[i] |= b;
    }
    fn maybe(&self, key: &[u8]) -> bool {
        let (i, b) = Self::bit(key);
        self.0[i] & b != 0
    }
}

impl Group {
    fn decide(view: &Published, jobs: &mut [Request], try_batch: bool) -> Result<Self> {
        // Large, independent writers can build one ordered map together.
        // Bound the temporary key/value references and stay on the FIFO
        // path if provisional receipts could exhaust the sequence space.
        let count = jobs.iter().map(|j| j.pending().count()).sum::<usize>();
        let batch = try_batch
            && jobs.len() >= 3
            && u64::MAX - view.seq > jobs.len() as u64
            && (768..=16384).contains(&count)
            && jobs.iter().all(|j| j.pending().writes_cover_reads());
        Self::validate(view, jobs, count, batch)
    }

    fn validate(view: &Published, jobs: &mut [Request], total: usize, batch: bool) -> Result<Self> {
        let mut g = Self {
            end: view.seq,
            level: Durability::Volatile,
            changes: Changes::new(),
            catalog: None,
            accepted: 0,
        };
        let mut rows = Vec::with_capacity(if batch { total } else { 0 });
        let mut seen = if total >= 256 {
            let oldest = jobs.iter().map(|j| j.tx.seq).min().unwrap();
            Seen::build(&view.history, oldest, total, !batch && jobs.len() > 1)
        } else {
            None
        };
        let last = jobs.len() - 1;
        for (i, job) in jobs.iter_mut().enumerate() {
            job.result = None;
            if let Err(e) = job.tx.check() {
                job.result = Some(Err(e));
                continue;
            }
            let p = job.pending();
            // Store lifetime is a global barrier for this rare operation.
            if job.tx.catalog_epoch != view.catalog_epoch
                || g.catalog.is_some()
                || p.filtered(job.tx.seq, &view.history, &g.changes, |k| {
                    seen.as_ref().is_none_or(|s| s.maybe(k))
                })
            {
                job.result = Some(Err(Error::Conflict));
                continue;
            }
            if g.end >= u64::MAX - 1 {
                return Err(Error::Limit("commit sequence"));
            }
            g.end += 1;
            if batch {
                // Here g.changes stays empty. Each proposal still checks
                // expiry, store lifetime and the entire committed history.
                rows.extend(p.changes.iter().map(|(k, v)| (k.clone(), v.clone())));
                rows.extend(appends(p, g.end));
            } else {
                let record = if i == last { None } else { seen.as_deref_mut() };
                extend_filtered(&mut g.changes, p, g.end, record);
            }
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
        if batch {
            let n = rows.len();
            g.changes = rows.into_iter().collect();
            // Every point predicate is covered by an explicit write.
            // If the map retained every row, no earlier accepted job
            // changed a later predicate. Otherwise discard all decisions
            // and retry once with the exact FIFO prefix, before any I/O.
            if g.changes.len() != n {
                drop(g);
                return Self::validate(view, jobs, total, false);
            }
        }
        Ok(g)
    }
}

struct Publication<'a> {
    view: std::sync::RwLockWriteGuard<'a, Published>,
    tree: Tree,
    built: usize,
    before: Originals,
}

struct HistoryRequest {
    rows: Originals,
    // None when all values were already captured. Otherwise the budget
    // left for values after charging keys and version metadata.
    load_bytes: Option<usize>,
    limit: usize,
}

impl HistoryRequest {
    fn load(mut self, tree: &Tree, pager: &Input<'_>) -> Result<Originals> {
        if let Some(mut left) = self.load_bytes {
            for (k, value) in &mut self.rows {
                let old = tree.get_from(pager, k)?;
                let bytes = old.as_ref().map_or(0, Vec::len);
                left = left.checked_sub(bytes).ok_or_else(|| {
                    Error::Pressure(Pressure::History {
                        required: (self.limit - left).saturating_add(bytes),
                        limit: self.limit,
                    })
                })?;
                *value = old.map(Into::into);
            }
        }
        Ok(self.rows)
    }
}

impl Published {
    fn history_room(&self) -> usize {
        self.budget
            .history_bytes
            .saturating_sub(self.history.bytes())
    }

    fn fits_latest(&self, old: &Originals) -> bool {
        let room = self.history_room();
        crate::history::upper_bound(old) <= room || self.history.extra(Some(self.seq), old) <= room
    }

    /// Resolve which keys require history under the publication lock.
    /// Loading their values can then run without that lock.
    fn required(
        &self,
        newest: Option<u64>,
        edits: &Changes,
        captured: Option<Originals>,
    ) -> Result<HistoryRequest> {
        let Some(seq) = newest else {
            return Ok(HistoryRequest {
                rows: Originals::new(),
                load_bytes: None,
                limit: self.budget.history_bytes,
            });
        };
        let room = self.history_room();
        let history_pressure = |extra| {
            Error::Pressure(Pressure::History {
                required: self.history.bytes().saturating_add(extra),
                limit: self.budget.history_bytes,
            })
        };
        let missing = captured.is_none();
        let rows = if let Some(rows) = captured {
            rows
        } else {
            let mut rows = Originals::new();
            for k in edits.keys() {
                if seq != self.seq && self.history.before(seq, k).is_some() {
                    continue;
                }
                if rows.len() >= room / crate::history::VERSION_COST {
                    return Err(history_pressure(
                        (rows.len() + 1) * crate::history::VERSION_COST,
                    ));
                }
                rows.push((k.clone(), None));
            }
            rows
        };
        let extra = self.history.extra(newest, &rows);
        let left = room
            .checked_sub(extra)
            .ok_or_else(|| history_pressure(extra))?;
        Ok(HistoryRequest {
            rows,
            load_bytes: missing.then_some(left),
            limit: self.budget.history_bytes,
        })
    }
}

impl Inner {
    /// Keep likely misses off the serial queue. Probe only small writes,
    /// and never retain a physical root while waiting to publish.
    fn prefetch(&self, tx: &ReadTransaction) -> Result<Prefetch> {
        const MAX_EDITS: usize = 64;
        let mut saved = Prefetch::default();
        let p = tx.pending.as_deref().unwrap();
        if !self.persistent
            || p.catalog_changed
            || !(1..=MAX_EDITS).contains(&p.count())
            || self.pager.prefetch_full()
        {
            return Ok(saved);
        }
        let mut keys = [&[][..]; MAX_EDITS];
        let mut n = 0;
        p.blind_keys(self.pager.has_cache(), |k| {
            keys[n] = k;
            n += 1;
        });
        let keys = &keys[..n];
        if keys.is_empty() && p.appends.is_empty() {
            return Ok(saved);
        }
        let view = self.visible.read().map_err(|_| Error::Stopped)?;
        tx.check()?;
        if view.catalog_epoch != tx.catalog_epoch
            || (view.seq != tx.seq
                && keys
                    .iter()
                    .any(|k| view.history.before(tx.seq, k).is_some()))
        {
            return Ok(saved);
        }
        // Declared before the pin, so a replaced tree is freed after it.
        let tree = view.tree.clone();
        let _pin = self.pager.pin(view.bank);
        drop(view);
        for &key in keys {
            if !tree.prefetch(&self.pager, key, &mut saved)? {
                return Ok(saved);
            }
        }
        // Journal stamps are assigned only when the publisher accepts
        // the group. The right edge is a hint, never a proposed stamp.
        for (i, (id, _)) in p.appends.iter().take(16).enumerate() {
            if p.appends[..i].iter().any(|(prev, _)| prev == id) {
                continue;
            }
            let mut tail = [0xff; 28];
            tail[..16].copy_from_slice(id);
            if !tree.prefetch(&self.pager, &tail, &mut saved)? {
                break;
            }
        }
        Ok(saved)
    }

    pub(crate) fn submit(
        self: &Arc<Self>,
        tx: ReadTransaction,
        level: Durability,
        spend: bool,
    ) -> Result<Receipt> {
        let mut request = Request {
            prefetched: self.prefetch(&tx).inspect_err(|e| {
                if matches!(e, Error::Corrupt(_)) {
                    self.stop();
                }
            })?,
            tx,
            queued: None,
            level,
            spend,
            result: None,
        };
        let mut buffers = Buffers::default();
        let mut q = self.queue.0.lock().map_err(|_| Error::Stopped)?;
        self.check()?;
        if q.active {
            let (send, recv) = sync_channel(1);
            request.queued = Some(Instant::now());
            q.ready.push_back((request, send));
            drop(q);
            loop {
                match recv.recv() {
                    Ok(Reply::Done(result)) => return result,
                    Ok(Reply::Lead(next, spare)) => {
                        request = *next;
                        buffers = spare;
                        break;
                    }
                    Ok(Reply::Work(job)) => job(&self.pager),
                    Err(_) => {
                        return Err(Error::Indeterminate(io::Error::other(
                            "publisher interrupted",
                        )));
                    }
                }
            }
        } else {
            q.active = true;
            drop(q);
        }
        let mut turn = Turn(self, buffers, Vec::new());
        let mut bytes = request.pending().bytes();
        let mut count = request.pending().count();
        let mut jobs = vec![request];
        let mut waiting = Vec::new();
        let try_batch;
        {
            let mut line = self.queue.0.lock().unwrap();
            let conflicts = self.conflicts.load(Relaxed);
            // Avoid speculative work for the same four turns as limit().
            try_batch = line.backoff == 0 && line.conflicts == conflicts;
            let limit = line.limit(&jobs[0], self.options.group_size, conflicts);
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
        match self.lock_writer() {
            Ok(mut writer) => {
                let tended = writer.as_mut().map_or(Ok(()), |d| self.tend(d));
                match tended {
                    Ok(()) => {
                        self.process(&mut jobs, &mut writer, &mut turn.1, &waiting, try_batch)
                    }
                    // A step of the checkpoint in flight failed, or one
                    // that failed on its thread was found. The instance
                    // has stopped and this group has written nothing.
                    Err(e) => self.conclude(&mut jobs, &writer, Err(e)),
                }
                // Admission has reopened. Serve the finite set of callers
                // paused by this turn before the next publisher takes over.
                // Never hold the queue or require a receiver to be scheduled
                // while registering a view. Each channel has one free slot.
                let arrivals = std::mem::take(&mut self.queue.0.lock().unwrap().views);
                for a in arrivals {
                    let _ = a.reply.send(self.snapshot(a.writer, a.durable));
                }
                turn.2 = writer.release();
            }
            Err(_) => {
                for job in &mut jobs {
                    job.result = Some(Err(Error::Stopped));
                }
            }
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

    fn process(
        &self,
        jobs: &mut [Request],
        disk: &mut Option<Storage>,
        buffers: &mut Buffers,
        waiting: &[SyncSender<Reply>],
        try_batch: bool,
    ) {
        let mut result = self.publish(jobs, disk, buffers, waiting, try_batch);
        if matches!(
            result,
            Err(Error::Pressure(
                Pressure::Dirty { .. } | Pressure::LogFile { .. }
            ))
        ) && let Some(storage) = disk.as_mut().filter(|d| d.in_flight() && !d.stopped())
        {
            // The budget is paying for two trees: the one that takes
            // commits and the frozen one being written. Or the log has
            // reached the frames that are needed until that checkpoint is
            // done. Wait for it, which frees either, and cut again if what
            // was built meanwhile is itself half the budget.
            result = self
                .land(storage)
                .and_then(|_| self.tend(storage))
                .and_then(|_| self.publish(jobs, disk, buffers, waiting, try_batch));
        }
        if matches!(result, Err(Error::Pressure(reason)) if reason.checkpoint_can_help())
            && let Some(storage) = disk.as_mut().filter(|d| d.reclaimable() && !d.stopped())
        {
            // An unsuccessful admission has installed nothing. A checkpoint
            // can free capacity. Rebuild the entire decision on its new root.
            result = self
                .checkpoint(storage)
                .and_then(|_| self.publish(jobs, disk, buffers, waiting, try_batch));
        }
        if matches!(result, Err(Error::Pressure(_) | Error::Limit(_)))
            && jobs.len() > 1
            && self.check().is_ok()
        {
            // Do not let a neighbour's size force an otherwise valid caller
            // to fail. Revalidate after publishing the first sub-group.
            let (a, b) = jobs.split_at_mut(jobs.len() / 2);
            self.process(a, disk, buffers, waiting, false);
            self.process(b, disk, buffers, waiting, false);
            return;
        }
        self.conclude(jobs, disk, result);
    }

    /// Give every caller of a group its outcome and end its lease. After a
    /// failure only the first caller learns the cause.
    fn conclude(&self, jobs: &mut [Request], disk: &Option<Storage>, result: Result<()>) {
        if let Err(e) = result {
            // An unsuccessful attempt can still have provisioned space.
            if let Some(storage) = disk.as_ref().filter(|s| !s.stopped()) {
                self.visible.write().unwrap().refresh(storage);
            }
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

    fn publish(
        &self,
        jobs: &mut [Request],
        disk: &mut Option<Storage>,
        buffers: &mut Buffers,
        waiting: &[SyncSender<Reply>],
        try_batch: bool,
    ) -> Result<()> {
        let (view, mut group) = loop {
            self.check()?;
            let view = self.visible.read().unwrap();
            let group = Group::decide(&view, jobs, try_batch)?;
            if group.accepted == 0 {
                return Ok(());
            }
            if self.registry.lock().unwrap().gate() != Gate::Open {
                return Err(Error::Busy);
            }
            if !jobs[0].spend
                && let Some(storage) = disk.as_mut().filter(|s| s.due())
            {
                // The pause target wants the dirty pages written before
                // they take longer than it allows. Or, beside overlapped
                // checkpoints, the log has grown to its bound and only a
                // blocking one moves it back. Decide again afterwards.
                drop(view);
                drop(group);
                self.checkpoint(storage)?;
                continue;
            }
            if group.level == Durability::Durable
                && !jobs[0].spend
                && let Some(storage) = disk.as_mut().filter(|s| s.recycle(&group.changes))
            {
                drop(view);
                drop(group);
                self.checkpoint(storage)?;
                // A checkpoint clears pending() and may outlast a lease.
                continue;
            }
            break (view, group);
        };
        let tree = view.tree.clone();
        let dirty_budget = view.budget.dirty_bytes;
        buffers.limit(dirty_budget);
        let remaining = view.history_room();
        let sharing = view.budget.share_page_budget;
        let needs_sync = view.durable < view.seq;
        drop(view);

        let publication = if let Some(storage) = disk {
            let mut input = Input::group(
                &self.pager,
                jobs.iter()
                    .filter(|j| matches!(j.result, Some(Ok(_))))
                    .map(|j| &j.prefetched),
            );
            // A helper operates on the same immutable edits as the leader.
            // Keep groups borrowing prefetched frames on the local path.
            let shared = (group.changes.len() >= 512 && !waiting.is_empty() && !input.prefetched())
                .then(|| Arc::new(std::mem::take(&mut group.changes)));
            let changes = shared.as_deref().unwrap_or(&group.changes);
            input.help = shared
                .as_ref()
                .map(|changes| Assistance { changes, waiting });
            // A reader can register at the current release point during
            // I/O. Allow for that reader in the same pass as the edits.
            let (plan, captured) = storage.prepare(
                &input,
                changes,
                group.end,
                jobs[0].spend,
                remaining,
                buffers,
            )?;
            match captured {
                Some(before) if self.visible.read().unwrap().fits_latest(&before) => {
                    let (tree, built) =
                        self.commit_disk(plan, group.level == Durability::Durable, sharing)?;
                    Publication {
                        view: self.visible.write().unwrap(),
                        tree,
                        built,
                        before,
                    }
                }
                captured => {
                    // Without space for a late registration, admit this group
                    // only if the currently open views fit. A durable commit
                    // also releases history held solely for weak durability.
                    group.level = Durability::Durable;
                    self.publish_tight(plan, needs_sync, captured, changes, jobs, &input)?
                }
            }
        } else {
            let plan = tree.edit_bounded(&self.pager, &group.changes, dirty_budget)?;
            if plan.tree.memory() > dirty_budget {
                return Err(Error::Pressure(Pressure::Memory {
                    required: plan.tree.memory(),
                    limit: dirty_budget,
                }));
            }
            let mut view = self.visible.write().unwrap();
            let newest = self.newest_other(jobs);
            let load = |v: &Published| {
                v.required(newest, &group.changes, None)?
                    .load(&tree, &self.pager.as_ref().into())
            };
            let before = match load(&view) {
                Err(Error::Pressure(_)) => {
                    view.prune(&self.registry.lock().unwrap(), false);
                    load(&view)?
                }
                result => result?,
            };
            Publication {
                view,
                tree: plan.tree,
                built: 0,
                before,
            }
        };
        let Publication {
            mut view,
            tree: next,
            built,
            before: ready,
        } = publication;
        if let Some(storage) = disk {
            view.refresh(storage);
        }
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
        if view.budget.share_page_budget && self.persistent {
            self.pager.resize(view.cache_limit());
        }
        drop(view);
        drop(obsolete);
        if built >= 32 * 4096 && !self.queue.0.lock().unwrap().ready.is_empty() {
            buffers.collect(tree, dirty_budget);
        }
        if let Some(bank) = prior {
            self.pager.drain(bank);
        }
        Ok(())
    }

    fn newest_other(&self, jobs: &[Request]) -> Option<u64> {
        let mut registry = self.registry.lock().unwrap();
        registry.expire();
        registry.newest_excluding(jobs.iter().map(|j| &j.tx.lease))
    }

    fn commit_disk(
        &self,
        plan: Prepared<'_>,
        durable: bool,
        sharing: bool,
    ) -> Result<(Tree, usize)> {
        let used = sharing.then(|| plan.dirty_bytes());
        let published = plan.commit(durable)?;
        if let Some(used) = used {
            // A large write can take back thousands of cached pages. Let
            // readers continue to use the old tree while we evict them.
            // A concurrent trim may have disabled sharing during I/O.
            // Growth waits for publication, when the old charge is gone.
            let view = self.visible.read().unwrap();
            if view.budget.share_page_budget {
                let target = view.cache_limit_for(used);
                if target < view.cache_limit() {
                    self.pager.resize(target);
                }
            }
        }
        Ok(published)
    }

    fn publish_tight(
        &self,
        mut plan: Prepared<'_>,
        needs_sync: bool,
        captured: Option<Originals>,
        edits: &Changes,
        jobs: &[Request],
        input: &Input<'_>,
    ) -> Result<Publication<'_>> {
        // Release any history held only for the previous durable boundary.
        if needs_sync {
            plan.sync()?;
        }
        let mut view = self.visible.write().unwrap();
        if needs_sync {
            view.advance();
        }
        let newest = self.newest_other(jobs);
        if newest.is_some() {
            // A rejection or group split still needs conflict evidence
            // for every active transaction, including this group.
            view.prune(&self.registry.lock().unwrap(), true);
        }
        let request = view.required(newest, edits, captured)?;
        let tree = view.tree.clone();
        // Only new registrations have to wait. Existing snapshots keep
        // reading through both the old-value fetches and the log flush.
        view.admission_paused = true;
        let sharing = view.budget.share_page_budget;
        drop(view);
        let result = request.load(&tree, input).and_then(|before| {
            let (next, built) = self.commit_disk(plan, true, sharing)?;
            Ok((next, built, before))
        });
        let mut view = self.visible.write().unwrap();
        view.admission_paused = false;
        let (tree, built, before) = result?;
        Ok(Publication {
            view,
            tree,
            built,
            before,
        })
    }

    fn install(
        &self,
        state: &mut Published,
        reg: &Registry,
        g: Group,
        tree: Tree,
        before: Originals,
    ) -> Option<crate::history::History> {
        let durable = g.level == Durability::Durable;
        let mut newest = reg.newest();
        if self.persistent && !durable {
            newest = newest.max(Some(state.durable));
        }
        let obsolete = if newest.is_none() {
            Some(std::mem::take(&mut state.history))
        } else {
            let mut obsolete = None;
            // Steady traffic can keep a few snapshots open forever,
            // without any single snapshot actually being old. Retire
            // obsolete groups as we go, avoiding a full prune at the cap.
            if state.history.versions() >= 128 {
                let mut oldest = reg.oldest().unwrap_or(state.seq);
                if self.persistent && !durable {
                    oldest = oldest.min(state.durable);
                }
                // Detach only a fully obsolete table of comparable size to
                // this edit. A small write after a long read should not have
                // to destroy a whole budget of old versions before returning.
                let limit = before.len().saturating_mul(2).clamp(16, 8192);
                if state.history.versions() <= limit && !state.history.changed_since(oldest) {
                    obsolete = Some(std::mem::take(&mut state.history));
                } else {
                    // Overlapping readers can keep part of the table live
                    // indefinitely. Keep up with wide groups here too, with
                    // the same cap on work under the publication lock.
                    state.history.reclaim(oldest, limit);
                }
            }
            state.history.publish(newest, g.end, before);
            obsolete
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
pub(crate) mod teams;
#[cfg(test)]
mod together;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_protects_rows_before_drop() -> Result<()> {
        let db = crate::Database::memory()?;
        let store = db.create_store("data")?;
        let mut setup = db.write()?;
        for key in [b"a", b"c", b"e"] {
            setup.put(&store, key, b"value")?;
        }
        setup.commit()?;

        let tx = db.write()?;
        let history = crate::history::History::default();
        let conflicts = |key: &[u8]| {
            let earlier = Changes::from([(tx.checked_key(&store, key).unwrap(), None)]);
            let pending = tx.read.pending.as_deref().unwrap();
            pending.conflict(tx.seq, &history, &earlier)
        };
        // Safe callers can forget a cursor. Each next() must register the
        // observed span immediately, even if the destructor never runs.
        let mut cursor = tx.key_cursor(&store, crate::Scan::all().reverse())?;
        assert!(!conflicts(b"z"));
        assert_eq!(cursor.next().unwrap()?, b"e");
        assert!(conflicts(b"z") && conflicts(b"e"));
        assert!(!conflicts(b"d") && !conflicts(b"c"));
        assert_eq!(cursor.next().unwrap()?, b"c");
        assert!(conflicts(b"d") && conflicts(b"c"));
        assert!(!conflicts(b"a"));
        Ok(())
    }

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
                prefetched: Prefetch::default(),
                queued: None,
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
        let fit = |first, rest: &[Option<usize>]| {
            one_barrier_prefix(COPY_BODY, first, rest.iter().copied())
        };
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
