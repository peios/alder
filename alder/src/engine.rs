mod stats;
use crate::budget::Staging;
use crate::commit::Queue;
use crate::device::{Device, Files};
use crate::format::{Id, fresh_id};
use crate::halt::Halt;
use crate::history::History;
use crate::lease::{Gate, Lease, Registration, Registry};
use crate::pager::Pager;
use crate::pending::Pending;
use crate::storage::{Act, Finished, Moment, Private, Spent, Storage};
use crate::store::Catalog;
use crate::tree::Tree;
use crate::write::{Ordinary, Transaction};
use crate::{
    DatabaseId, Durability, Error, HeaderFlush, Isolation, Options, Position, ReadTransaction,
    Receipt, Result, SpaceReserve, Store, WriteTransaction,
};
use stats::DiskUsage;
pub use stats::{Stats, ViewInfo};
use std::ops::{Deref, DerefMut};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, RwLock, TryLockError, atomic::AtomicU64};
use std::thread::{self, JoinHandle};

/// An embedded database. Clones share the same coordinator, caches and file
/// locks. The last database handle, transaction or cursor releases ownership.
/// To strengthen weak commits before closing, call [Self::sync] explicitly.
#[derive(Clone)]
pub struct Database {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) id: Id,
    pub(crate) instance: Id,
    pub(crate) persistent: bool,
    pub(crate) options: Options,
    /// Shared with the thread that writes a checkpoint beside commits.
    pub(crate) pager: Arc<Pager>,
    pub(crate) visible: RwLock<Published>,
    pub(crate) registry: Mutex<Registry>,
    pub(crate) registration: Registration,
    writer: Mutex<Option<Storage>>,
    /// The thread writing the checkpoint in flight. Only the holder of the
    /// writer position starts or joins one, and closing joins the last, so
    /// that no write to either file outlives this value.
    runner: Mutex<Option<JoinHandle<()>>>,
    /// Filled only by the holder of the writer position, and emptied by
    /// the same holder after it has released that position.
    replaced: Mutex<Vec<Replaced>>,
    pub(crate) queue: Queue,
    // Reservations and budget changes both debit this single counter.
    pub(crate) staging: Staging,
    pub(crate) groups: AtomicU64,
    pub(crate) conflicts: AtomicU64,
    pub(crate) commits: AtomicU64,
    /// Shared with the storage and with the thread that writes a checkpoint.
    halt: Arc<Halt>,
}

/// What a checkpoint replaced in memory, and what one that commits
/// overlapped left behind. Freeing a large tree takes milliseconds, and no
/// other caller needs it done.
pub(crate) type Replaced = (Tree, Option<History>, Option<Spent>);

/// Exclusive use of the writer position. Releasing it frees whatever its
/// checkpoints replaced, once the next writer can start.
pub(crate) struct Writer<'a> {
    db: &'a Inner,
    guard: Option<MutexGuard<'a, Option<Storage>>>,
}

impl Writer<'_> {
    /// Give up the position now and leave the freeing to the caller, who
    /// may have others to answer first.
    pub(crate) fn release(mut self) -> Vec<Replaced> {
        drop(self.guard.take());
        self.db.take_replaced()
    }
}

impl Deref for Writer<'_> {
    type Target = Option<Storage>;

    fn deref(&self) -> &Self::Target {
        self.guard.as_ref().unwrap()
    }
}

impl DerefMut for Writer<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard.as_mut().unwrap()
    }
}

/// Closing lands a checkpoint in flight and confirms a second header copy
/// that the last checkpoint left to a later flush. A failure here loses
/// nothing: the log holds every commit, and one anchor is durable. A
/// stopped instance starts no further step, and neither does its thread.
/// Either way that thread has ended before this returns, so that whoever
/// opens the files next is alone with them.
impl Drop for Inner {
    fn drop(&mut self) {
        if !self.halt.stopped()
            && let Ok(disk) = self.writer.get_mut()
            && let Some(storage) = disk
        {
            let _ = storage.land(&self.pager);
            let _ = storage.settle();
        }
        let runner = self.runner.get_mut().unwrap_or_else(|e| e.into_inner());
        if let Some(thread) = runner.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Writer<'_> {
    fn drop(&mut self) {
        if self.guard.take().is_some() {
            // A panic in this turn has poisoned the position, and no later
            // call may be there to notice. The checkpoint thread must.
            if self.db.writer.is_poisoned() {
                self.db.stop();
            }
            drop(self.db.take_replaced());
        }
    }
}

/// Snapshot admission, physical pin acquisition and history share this barrier.
/// Lock order is writer -> visible -> registry. There are no database locks
/// across user code. The queue lock is innermost and is never held while
/// acquiring publication access, registering a view or doing I/O.
///
/// Keep the shared snapshot data off the line that readers modify as
/// they enter and leave the publication lock. This is per database.
#[repr(align(64))]
pub(crate) struct Published {
    disk: Option<Box<DiskUsage>>,
    pub(crate) bank: usize,
    pub(crate) admission_paused: bool,
    built: usize,
    pub(crate) budget: crate::MemoryBudget,
    pub(crate) tree: Tree,
    pub(crate) history: History,
    pub(crate) former: Option<Former>,
    pub(crate) seq: u64,
    pub(crate) durable: u64,
    pub(crate) catalog_epoch: u64,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) stable_catalog: Arc<Catalog>,
}

/// What views from before the last maintenance publication read. The tree
/// stays as it was then. The history of the changes before it only shrinks.
pub(crate) struct Former {
    pub(crate) seq: u64,
    pub(crate) tree: Tree,
    pub(crate) history: History,
}

impl Published {
    /// The tree and the overwritten values to read at `seq`. The sequence is
    /// the position of a registered view, or the current one.
    pub(crate) fn source(&self, seq: u64) -> (&Tree, Option<&History>) {
        let (end, tree, history) = match &self.former {
            Some(former) if seq <= former.seq => (former.seq, &former.tree, &former.history),
            _ => (self.seq, &self.tree, &self.history),
        };
        (tree, (seq != end).then_some(history))
    }

    pub(crate) fn history_bytes(&self) -> usize {
        let former = self.former.as_ref().map_or(0, |f| f.history.bytes());
        self.history.bytes() + former
    }

    /// A stalled I/O can retain an earlier immutable root until its call
    /// finishes. End a bank after one dirty budget of fresh allocations,
    /// even during repeated overwrites with no need to checkpoint. Thus
    /// overlapping roots cannot pin arbitrary amounts of obsolete data.
    pub(crate) fn charge(&mut self, bytes: usize) -> Option<usize> {
        self.built = self.built.saturating_add(bytes);
        (self.built >= self.budget.dirty_bytes).then(|| self.rotate())
    }

    fn rotate(&mut self) -> usize {
        self.built = 0;
        let prior = self.bank;
        self.bank ^= 1;
        prior
    }

    pub(crate) fn advance(&mut self) {
        self.durable = self.seq;
        self.stable_catalog = self.catalog.clone();
    }

    pub(crate) fn prune(&mut self, registry: &Registry, persistent: bool) {
        let mut protected = registry.protected();
        if persistent {
            protected.insert(self.durable);
        }
        self.history.prune(&protected);
        if let Some(former) = &mut self.former {
            former.history.prune(&registry.protected_former());
        }
    }
}

impl Inner {
    #[inline]
    pub(crate) fn check(&self) -> Result<()> {
        if self.writer.is_poisoned() {
            self.stop();
        }
        self.halt.check()
    }
    /// [Self::check] for a caller that passes no error on.
    #[inline]
    pub(crate) fn stopped(&self) -> bool {
        self.halt.stopped() || self.writer.is_poisoned()
    }
    pub(crate) fn stop(&self) {
        self.halt.stop()
    }

    pub(crate) fn lock_writer(&self) -> Result<Writer<'_>> {
        match self.writer.lock() {
            Ok(guard) => Ok(self.holding(guard)),
            Err(_) => {
                self.stop();
                Err(Error::Stopped)
            }
        }
    }

    /// [Error::Busy] while another caller holds the writer position.
    pub(crate) fn try_lock_writer(&self) -> Result<Writer<'_>> {
        match self.writer.try_lock() {
            Ok(guard) => Ok(self.holding(guard)),
            Err(TryLockError::WouldBlock) => Err(Error::Busy),
            Err(TryLockError::Poisoned(_)) => Err(Error::Stopped),
        }
    }

    fn holding<'a>(&'a self, guard: MutexGuard<'a, Option<Storage>>) -> Writer<'a> {
        Writer {
            db: self,
            guard: Some(guard),
        }
    }

    fn take_replaced(&self) -> Vec<Replaced> {
        std::mem::take(&mut *self.replaced.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// The storage as a panicked writer left it.
    #[cfg(test)]
    pub(crate) fn writer_even_if_poisoned(&self) -> MutexGuard<'_, Option<Storage>> {
        self.writer.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Replaced trees that no holder of the writer position has freed yet.
    #[cfg(test)]
    pub(crate) fn replaced(&self) -> usize {
        self.replaced.lock().unwrap().len()
    }
    pub(crate) fn durability(&self) -> Durability {
        if self.persistent {
            self.options.durability.unwrap_or(Durability::Durable)
        } else {
            Durability::Volatile
        }
    }

    /// Hold the writer position until the prior readers have drained. New
    /// readers may already use the new physical root during this wait.
    pub(crate) fn checkpoint(&self, storage: &mut Storage) -> Result<()> {
        // This lands a checkpoint in flight before it starts its own.
        let next = storage.checkpoint(&self.pager)?;
        self.reap(storage);
        self.publish_checkpoint(storage, next);
        Ok(())
    }

    /// Carry out what [Storage::wants].
    pub(crate) fn act(&self, storage: &mut Storage, act: Act) -> Result<()> {
        match act {
            Act::Cut => self.cut(storage),
            Act::Land => {
                self.land(storage)?;
                self.tend(storage)
            }
            Act::Checkpoint => self.checkpoint(storage),
        }
    }

    /// Look after the checkpoint that commits overlap, at the start of a
    /// writer's turn: finish one whose last step is done, and cut the next
    /// if it is time to. Neither waits for a write.
    pub(crate) fn tend(&self, storage: &mut Storage) -> Result<()> {
        if storage.in_flight() {
            // Without a thread the writer takes the steps, one each turn.
            if self.runner.lock().unwrap().is_none() {
                storage.advance(&self.pager)?;
            }
            if let Some(done) = storage.finish()? {
                self.settled(storage, done);
            }
        }
        self.free_former(storage, None);
        match storage.wants(Moment::Turn) {
            Some(act) => self.act(storage, act),
            None => Ok(()),
        }
    }

    fn cut(&self, storage: &mut Storage) -> Result<()> {
        if !storage.cut(&self.pager)? {
            return Ok(());
        }
        // The cut confirmed the log. It also decided which slots the
        // checkpoint after this one may write over, so every read that
        // began before it must end before another storage call.
        let mut view = self.visible.write().unwrap();
        view.refresh(storage);
        let prior = view.rotate();
        view.advance();
        drop(view);
        self.pager.drain(prior);
        if storage.concurrent()
            && let Some(job) = storage.runner()
        {
            let pager = self.pager.clone();
            let thread = thread::Builder::new()
                .name("alder-checkpoint".into())
                .spawn(move || job.run(&pager));
            // Where no thread can start, the writer takes the steps.
            *self.runner.lock().unwrap() = thread.ok();
        }
        Ok(())
    }

    /// Wait for the checkpoint in flight and finish it.
    pub(crate) fn land(&self, storage: &mut Storage) -> Result<()> {
        if let Some(done) = storage.land(&self.pager)? {
            self.settled(storage, done);
        }
        Ok(())
    }

    /// Free the tree before the last maintenance publication if no view
    /// reads it any more. Maintenance under way passes its private tree.
    pub(crate) fn free_former(&self, storage: &mut Storage, work: Option<&mut Private>) {
        if !storage.can_free_former(work.as_deref()) {
            return;
        }
        let mut view = self.visible.write().unwrap();
        let mut registry = self.registry.lock().unwrap();
        registry.expire();
        if !registry.leave_former() {
            return;
        }
        drop(registry);
        let former = view.former.take();
        let prior = view.rotate();
        drop(view);
        if let Some(former) = former {
            self.replaced
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((former.tree, Some(former.history), None));
        }
        // A read can outlive its view. Whatever began before the switch of
        // banks may still be inside one of those pages.
        self.pager.drain(prior);
        storage.free_former(work);
        self.visible.write().unwrap().refresh(storage);
    }

    /// The live tree has taken addresses in place of the frozen nodes.
    /// Readers switch to it so that the frozen tree can be freed. Both
    /// trees read the same rows and the same slots, so nobody is drained.
    fn settled(&self, storage: &Storage, done: Finished) {
        self.reap(storage);
        let mut view = self.visible.write().unwrap();
        let old = std::mem::replace(&mut view.tree, done.tree);
        view.refresh(storage);
        drop(view);
        self.replaced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((old, None, Some(done.spent)));
    }

    /// Join the thread of a checkpoint that is no longer in flight. Its
    /// last step is done, so this does not wait for a write.
    fn reap(&self, storage: &Storage) {
        if !storage.in_flight()
            && let Some(thread) = self.runner.lock().unwrap().take()
        {
            let _ = thread.join();
        }
    }

    /// A checkpoint that someone asked for by name. It never leaves the
    /// second header copy to a later flush.
    pub(crate) fn checkpoint_settled(&self, storage: &mut Storage) -> Result<()> {
        self.checkpoint(storage)?;
        storage.settle()
    }

    fn publish_checkpoint(&self, storage: &Storage, next: Tree) {
        let mut view = self.visible.write().unwrap();
        let old = std::mem::replace(&mut view.tree, next);
        view.refresh(storage);
        if view.budget.share_page_budget {
            self.pager.resize(view.cache_limit());
        }
        let prior = view.rotate();
        view.advance();
        let mut registry = self.registry.lock().unwrap();
        registry.expire();
        let history = (registry.len() == 0).then(|| std::mem::take(&mut view.history));
        drop(registry);
        drop(view);
        // Whoever holds the writer position frees these after releasing it.
        self.replaced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((old, history, None));
        self.pager.drain(prior);
    }

    pub(crate) fn snapshot(
        self: &Arc<Self>,
        writer: bool,
        durable: bool,
    ) -> Result<ReadTransaction> {
        if durable && !self.persistent {
            return Err(Error::MemoryOnly);
        }
        let view = self.visible.read().map_err(|_| Error::Stopped)?;
        self.check()?;
        if view.admission_paused {
            // A tight history reservation covers only pre-existing views.
            // This publisher will register us before handing off the queue.
            let rx = self.queue.defer_view(self, writer, durable)?;
            drop(view);
            return rx.recv().unwrap_or(Err(Error::Stopped));
        }
        let seq = if durable { view.durable } else { view.seq };
        let lease = Lease::acquire(self, seq, writer)?;
        Ok(self.registered_view(&view, lease, writer, durable))
    }

    pub(crate) fn registered_view(
        self: &Arc<Self>,
        view: &Published,
        lease: Lease,
        writer: bool,
        durable: bool,
    ) -> ReadTransaction {
        let (seq, catalog) = if durable {
            (view.durable, view.stable_catalog.clone())
        } else {
            (view.seq, view.catalog.clone())
        };
        let pending = writer.then(|| {
            Box::new(Pending::new(
                self.clone(),
                self.options.isolation == Isolation::Serializable,
            ))
        });
        ReadTransaction {
            disk: view
                .tree
                .clean_root()
                .filter(|_| seq == view.seq)
                .map(|root| (root, view.bank, self.pager.generation())),
            lease,
            seq,
            catalog,
            catalog_epoch: view.catalog_epoch,
            pending,
            stable: self.persistent && !writer && seq <= view.durable,
            private: None,
            closed: false,
        }
    }
}

impl Database {
    /// Create an empty, memory-only instance with default budgets.
    pub fn memory() -> Result<Self> {
        Options::default().memory()
    }
    /// Create a new directory and its two persistent files.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        Options::default().create(path)
    }
    /// Open an existing database, validate it and recover complete groups.
    /// This preserves its identity. For a rollback or independent copy use
    /// [Self::restore] before allowing writers or journal consumers.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Options::default().open(path)
    }

    pub(crate) fn start(options: Options, path: Option<(&Path, bool)>) -> Result<Self> {
        options.limits()?;
        match path {
            Some((path, true)) => Files::build(path, |device| {
                Self::from_device(options, Some((device, true)))
            }),
            Some((path, false)) => {
                let accept = options.accept_storage_failure;
                let device = Arc::new(Files::open(path, accept).map_err(Error::opening)?);
                Self::from_device(options, Some((device, false)))
            }
            None => Self::from_device(options, None),
        }
    }

    pub(crate) fn from_device(
        mut options: Options,
        backend: Option<(Arc<dyn Device>, bool)>,
    ) -> Result<Self> {
        let limits = options.limits()?;
        let instance = fresh_id()?;
        let (disk, pager, tree, seq, id) = if let Some((device, create)) = backend {
            let pager = Pager::new(Some(device.clone()), options.cache_bytes);
            let (mut storage, tree) = if create {
                (Storage::create(device, limits)?, Tree::default())
            } else {
                Storage::open(device, &pager, limits)?
            };
            storage.set_pause(options.checkpoint_pause);
            storage.set_deferred(options.header_flush == HeaderFlush::Deferred);
            options.log_layout = Some(storage.layout());
            let seq = storage.seq();
            let id = storage.id();
            (Some(storage), pager, tree, seq, id)
        } else {
            (None, Pager::new(None, 0), Tree::default(), 0, fresh_id()?)
        };
        let catalog = Catalog::load(&tree, &pager)?;
        let state = Published {
            disk: disk.as_ref().map(|d| Box::new(DiskUsage::sample(d))),
            bank: 0,
            admission_paused: false,
            built: 0,
            budget: options.memory_budget(),
            tree,
            history: History::default(),
            former: None,
            seq,
            durable: seq,
            catalog_epoch: seq,
            stable_catalog: catalog.clone(),
            catalog,
        };
        // Only lend dirty space after recovery has finished with it.
        if state.budget.share_page_budget {
            pager.resize(state.cache_limit());
        }
        let registry = Registry::default();
        Ok(Self {
            inner: Arc::new(Inner {
                id,
                instance,
                persistent: disk.is_some(),
                halt: disk.as_ref().map(Storage::halt).unwrap_or_default(),
                staging: Staging::new(options.staging_bytes),
                options,
                pager: Arc::new(pager),
                visible: RwLock::new(state),
                registration: registry.registration(),
                registry: Mutex::new(registry),
                writer: Mutex::new(disk),
                runner: Mutex::default(),
                replaced: Mutex::default(),
                queue: Queue::default(),
                groups: AtomicU64::new(0),
                conflicts: AtomicU64::new(0),
                commits: AtomicU64::new(0),
            }),
        })
    }

    /// This database's stable identity.
    pub fn id(&self) -> DatabaseId {
        self.inner.id
    }
    /// True when backed by files.
    pub fn is_persistent(&self) -> bool {
        self.inner.persistent
    }
    /// The conflict policy for this opening.
    pub fn isolation(&self) -> Isolation {
        self.inner.options.isolation
    }
    /// Open a snapshot of the latest complete publication.
    pub fn read(&self) -> Result<ReadTransaction> {
        self.inner.snapshot(false, false)
    }
    /// Open a consistent view of the latest offered durable boundary. This
    /// can be older than [Self::read] after a weak commit.
    pub fn read_durable(&self) -> Result<ReadTransaction> {
        self.inner.snapshot(false, true)
    }
    /// Begin an independent write transaction at the latest released view.
    pub fn write(&self) -> Result<WriteTransaction> {
        Ok(Transaction {
            read: self.inner.snapshot(true, false)?,
            mode: Ordinary,
        })
    }

    /// Look up a store in the current catalog.
    pub fn store(&self, name: &str) -> Result<Store> {
        self.read()?.store(name)
    }

    /// Create and commit a byte store in one step.
    pub fn create_store(&self, name: &str) -> Result<Store> {
        let mut tx = self.write()?;
        let store = tx.create_store(name)?;
        tx.commit()?;
        Ok(store)
    }
    /// Create and commit an append journal in one step.
    pub fn create_journal(&self, name: &str) -> Result<Store> {
        let mut tx = self.write()?;
        let store = tx.create_journal(name)?;
        tx.commit()?;
        Ok(store)
    }

    /// Make all earlier publications durable. Returns the complete boundary
    /// covered by this call, which can include more than the caller expected.
    pub fn sync(&self) -> Result<Position> {
        let db = &self.inner;
        let mut writer = db.lock_writer()?;
        db.check()?;
        let disk = writer.as_mut().ok_or(Error::MemoryOnly)?;
        disk.sync()?;
        let mut view = db.visible.write().unwrap();
        view.advance();
        let obsolete =
            (db.registry.lock().unwrap().len() == 0).then(|| std::mem::take(&mut view.history));
        let sequence = view.seq;
        drop(view);
        drop(obsolete);
        Ok(Position {
            database: db.id,
            sequence,
        })
    }

    /// Strengthen a receipt from this opening. A barrier can include later
    /// commits but can never name an intermediate transaction in a group.
    pub fn sync_through(&self, receipt: Receipt) -> Result<Position> {
        if self.inner.instance != receipt.instance {
            return Err(Error::StaleHandle);
        }
        self.sync()
    }

    /// Flush the log, seal dirty pages and make superseded blocks reusable.
    /// Adjacent dirty leaves may share fewer pages after the checkpoint.
    /// An ordinary durable commit does not need this extra work.
    pub fn checkpoint(&self) -> Result<()> {
        let db = &self.inner;
        let mut writer = db.lock_writer()?;
        db.check()?;
        if db.registry.lock().unwrap().gate() != Gate::Open {
            return Err(Error::Busy);
        }
        db.checkpoint_settled(writer.as_mut().ok_or(Error::MemoryOnly)?)
    }

    /// Unstable, and not part of the interface. Let commits overlap a
    /// checkpoint: freeze the tree when half the dirty budget is in use
    /// and write it on another thread while commits carry on. Such a
    /// checkpoint keeps every page as it stands in memory, without packing
    /// leaves or writing any early. The pause target does not apply to it.
    /// The log keeps the commits of two checkpoints, so its file grows
    /// larger than it does with checkpoints that block. Turning this off
    /// lets a checkpoint already in flight finish.
    #[doc(hidden)]
    pub fn overlapped_checkpoints(&self, on: bool) -> Result<()> {
        let db = &self.inner;
        let mut writer = db.lock_writer()?;
        db.check()?;
        writer.as_mut().ok_or(Error::MemoryOnly)?.set_overlap(on);
        Ok(())
    }

    /// Checkpoint, then return unused space at the ends of the data and
    /// log files to the filesystem. Returns the reduction in total file
    /// length in bytes. This keeps the database identity, positions and
    /// open views.
    ///
    /// Use after a burst of writes or a large deletion. This waits for
    /// earlier disk reads and blocks writers. The next writes may need to
    /// grow the files again. The current [SpaceReserve] is protected up to
    /// the space still available. A later open may need a full page walk.
    ///
    /// A live block near the end can prevent the data file from shrinking.
    /// See [Self::compact_files] to move blocks into holes or [Self::repack]
    /// to rebuild sparse pages. Returns [Error::Busy] during maintenance
    /// and [Error::MemoryOnly] without files.
    pub fn trim_files(&self) -> Result<u64> {
        self.shrink_files(false)
    }

    /// Checkpoint and move live blocks into holes near the start of
    /// the data file before [trimming both files](Self::trim_files).
    /// Returns the reduction in file lengths in bytes. This keeps the
    /// same sequence, journal positions and snapshots.
    ///
    /// Writers wait through up to three additional full tree walks and
    /// the copy. Readers can continue. The move uses existing holes and
    /// needs no file growth. If there is too little space for replacement
    /// pointers, only the free tails are trimmed. To combine sparse
    /// pages, use [Self::repack]. Returns [Error::Busy] during maintenance
    /// and [Error::MemoryOnly] without files. As with [Self::verify],
    /// an error checking the stored tree stops this instance.
    pub fn compact_files(&self) -> Result<u64> {
        self.shrink_files(true)
    }

    fn shrink_files(&self, compact: bool) -> Result<u64> {
        let db = &self.inner;
        let mut writer = db.lock_writer()?;
        db.check()?;
        if db.registry.lock().unwrap().gate() != Gate::Open {
            return Err(Error::Busy);
        }
        let storage = writer.as_mut().ok_or(Error::MemoryOnly)?;
        db.checkpoint_settled(storage)?;
        db.free_former(storage, None);
        if compact && let Some(tree) = storage.compact()? {
            db.publish_checkpoint(storage, tree);
        }
        let result = storage.trim_files();
        if !storage.stopped() {
            db.visible.write().unwrap().refresh(storage);
        }
        result
    }

    /// Verify the file headers, all live checkpoint pages, the allocation
    /// map and the active redo chain, bypassing Alder's page cache.
    ///
    /// Ordinary readers can continue. Writers wait while this call scans
    /// the database. It returns [Error::Busy] during maintenance and
    /// [Error::MemoryOnly] without files. A failed integrity or I/O check
    /// stops the instance. This check does not repair data, access unused
    /// file space, replay the log against the in-memory tree, force a
    /// checkpoint, or establish hardware durability.
    /// Application-level invariants such as secondary indexes are separate.
    pub fn verify(&self) -> Result<()> {
        let db = &self.inner;
        let mut writer = db.lock_writer()?;
        db.check()?;
        if db.registry.lock().unwrap().gate() != Gate::Open {
            return Err(Error::Busy);
        }
        let storage = writer.as_mut().ok_or(Error::MemoryOnly)?;
        // The headers change while a checkpoint is in flight. Wait for it.
        db.land(storage)?;
        storage.verify().inspect_err(|_| db.stop())
    }

    /// Provision spare file space for bounded cleanup or administration.
    ///
    /// On success the files have room for at least this much work after
    /// checkpointing the current tree. Ordinary growth and maintenance
    /// publication preserve that margin. A host can explicitly spend it via
    /// [WriteTransaction::commit_using_reserve]. Size the data allowance for
    /// the paths that must be rewritten, not merely the net change in rows.
    ///
    /// This is shared capacity, not a durable promise to a transaction.
    /// It cannot guarantee progress past a memory limit, a conflicting
    /// writer, a failing device or a filesystem that overcommits space.
    /// The policy lasts for this opening. Setting zero releases the policy
    /// without shrinking either file. Failure keeps the previous policy.
    pub fn set_space_reserve(&self, reserve: SpaceReserve) -> Result<()> {
        let db = &self.inner;
        let mut writer = db.lock_writer()?;
        db.check()?;
        let storage = writer.as_mut().ok_or(Error::MemoryOnly)?;
        // A checkpoint in flight can keep the log from using its free space.
        db.land(storage)?;
        let result = storage.set_reserve(reserve);
        if !storage.stopped() {
            db.visible.write().unwrap().refresh(storage);
        }
        result
    }

    /// Reclaim obsolete history, turn off page budget sharing and evict clean
    /// pages above the supplied target. Does not invalidate a view or
    /// implicitly checkpoint.
    pub fn trim(&self, cache_bytes: usize) -> Result<Stats> {
        self.resize_cache(cache_bytes);
        {
            let db = &self.inner;
            let mut state = db.visible.write().unwrap();
            db.check()?;
            let mut registry = db.registry.lock().unwrap();
            registry.expire();
            state.prune(&registry, db.persistent);
        }
        Ok(self.stats())
    }
}
