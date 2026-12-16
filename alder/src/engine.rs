use crate::budget::Staging;
use crate::commit::Queue;
use crate::device::{Device, Files};
use crate::format::{Id, fresh_id};
use crate::history::History;
use crate::lease::{Gate, Lease, Registration, Registry};
use crate::pager::Pager;
use crate::pending::Pending;
use crate::storage::Storage;
use crate::store::Catalog;
use crate::tree::Tree;
use crate::write::{Ordinary, Transaction};
use crate::{
    DatabaseId, Durability, Error, Isolation, Options, Position, ReadTransaction, Receipt, Result,
    SpaceReserve, Store, WriteTransaction,
};
use std::path::Path;
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{
        AtomicBool, AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
};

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
    pub(crate) pager: Pager,
    pub(crate) visible: RwLock<Published>,
    pub(crate) registry: Mutex<Registry>,
    pub(crate) registration: Registration,
    pub(crate) writer: Mutex<Option<Storage>>,
    pub(crate) queue: Queue,
    // Reservations and budget changes both debit this single counter.
    pub(crate) staging: Staging,
    pub(crate) groups: AtomicU64,
    pub(crate) conflicts: AtomicU64,
    pub(crate) commits: AtomicU64,
    stopped: AtomicBool,
}

/// Snapshot admission, physical pin acquisition and history share this barrier.
/// Lock order is writer -> visible -> registry. There are no database locks
/// across user code. The queue lock is only for electing and handing off.
pub(crate) struct Published {
    pub(crate) bank: usize,
    pub(crate) admission_paused: bool,
    built: usize,
    pub(crate) budget: crate::MemoryBudget,
    pub(crate) tree: Tree,
    pub(crate) history: History,
    pub(crate) seq: u64,
    pub(crate) durable: u64,
    pub(crate) catalog_epoch: u64,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) stable_catalog: Arc<Catalog>,
}

impl Published {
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
    }
}

impl Inner {
    pub(crate) fn check(&self) -> Result<()> {
        if self.stopped.load(Acquire) {
            Err(Error::Stopped)
        } else {
            Ok(())
        }
    }
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Release)
    }
    pub(crate) fn durability(&self) -> Durability {
        if self.persistent {
            self.options.durability
        } else {
            Durability::Volatile
        }
    }

    /// Hold the writer position until the prior readers have drained. New
    /// readers may already use the new physical root during this wait.
    pub(crate) fn checkpoint(&self, storage: &mut Storage) -> Result<()> {
        let next = storage.checkpoint().inspect_err(|_| self.stop())?;
        let mut view = self.visible.write().unwrap();
        let old = std::mem::replace(&mut view.tree, next);
        let prior = view.rotate();
        view.advance();
        let mut registry = self.registry.lock().unwrap();
        registry.expire();
        let history = (registry.len() == 0).then(|| std::mem::take(&mut view.history));
        drop(registry);
        drop(view);
        drop((old, history));
        self.pager.drain(prior);
        Ok(())
    }

    pub(crate) fn snapshot(
        self: &Arc<Self>,
        writer: bool,
        durable: bool,
    ) -> Result<ReadTransaction> {
        if durable && !self.persistent {
            return Err(Error::MemoryOnly);
        }
        let view = loop {
            let view = self.visible.read().unwrap();
            self.check()?;
            if !view.admission_paused {
                break view;
            }
            // A tight history reservation covers only pre-existing views.
            // Wait for its owning publisher without holding any other lock.
            drop(view);
            drop(self.writer.lock().map_err(|_| Error::Stopped)?);
        };
        let (seq, catalog) = if durable {
            (view.durable, view.stable_catalog.clone())
        } else {
            (view.seq, view.catalog.clone())
        };
        let lease = Lease::acquire(self, seq, writer)?;
        let pending = writer.then(|| {
            Box::new(Pending::new(
                self.clone(),
                self.options.isolation == Isolation::Serializable,
            ))
        });
        Ok(ReadTransaction {
            lease,
            seq,
            catalog,
            catalog_epoch: view.catalog_epoch,
            pending,
            stable: self.persistent && !writer && seq <= view.durable,
            private: None,
            closed: false,
        })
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
                let device = Arc::new(Files::open(path).map_err(Error::opening)?);
                Self::from_device(options, Some((device, false)))
            }
            None => Self::from_device(options, None),
        }
    }

    pub(crate) fn from_device(
        options: Options,
        backend: Option<(Arc<dyn Device>, bool)>,
    ) -> Result<Self> {
        let limits = options.limits()?;
        let instance = fresh_id()?;
        let (disk, pager, tree, seq, id) = if let Some((device, create)) = backend {
            let pager = Pager::new(Some(device.clone()), options.cache_bytes);
            let (storage, tree) = if create {
                (Storage::create(device, limits)?, Tree::default())
            } else {
                Storage::open(device, &pager, limits)?
            };
            let seq = storage.seq();
            let id = storage.id();
            (Some(storage), pager, tree, seq, id)
        } else {
            (None, Pager::new(None, 0), Tree::default(), 0, fresh_id()?)
        };
        let catalog = Catalog::load(&tree, &pager)?;
        let state = Published {
            bank: 0,
            admission_paused: false,
            built: 0,
            budget: options.memory_budget(),
            tree,
            history: History::default(),
            seq,
            durable: seq,
            catalog_epoch: seq,
            stable_catalog: catalog.clone(),
            catalog,
        };
        let registry = Registry::default();
        Ok(Self {
            inner: Arc::new(Inner {
                id,
                instance,
                persistent: disk.is_some(),
                staging: Staging::new(options.staging_bytes),
                options,
                pager,
                visible: RwLock::new(state),
                registration: registry.registration(),
                registry: Mutex::new(registry),
                writer: Mutex::new(disk),
                queue: Queue::default(),
                groups: AtomicU64::new(0),
                conflicts: AtomicU64::new(0),
                commits: AtomicU64::new(0),
                stopped: AtomicBool::new(false),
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
        let mut writer = db.writer.lock().unwrap();
        db.check()?;
        let disk = writer.as_mut().ok_or(Error::MemoryOnly)?;
        disk.sync().inspect_err(|_| db.stop())?;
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
    /// An ordinary durable commit does not need this extra work.
    pub fn checkpoint(&self) -> Result<()> {
        let db = &self.inner;
        let mut writer = db.writer.lock().unwrap();
        db.check()?;
        if db.registry.lock().unwrap().gate() != Gate::Open {
            return Err(Error::Busy);
        }
        db.checkpoint(writer.as_mut().ok_or(Error::MemoryOnly)?)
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
        let writer = db.writer.lock().unwrap();
        db.check()?;
        if db.registry.lock().unwrap().gate() != Gate::Open {
            return Err(Error::Busy);
        }
        let storage = writer.as_ref().ok_or(Error::MemoryOnly)?;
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
        let mut writer = db.writer.lock().unwrap();
        db.check()?;
        let storage = writer.as_mut().ok_or(Error::MemoryOnly)?;
        storage.set_reserve(reserve).inspect_err(|_| {
            if storage.stopped() {
                db.stop();
            }
        })
    }

    /// Reclaim obsolete history and evict clean pages above the supplied
    /// target. Does not invalidate a view or implicitly checkpoint.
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

    /// Inspect current resource use. May wait for the active publisher.
    pub fn stats(&self) -> Stats {
        let db = &self.inner;
        let writer = db.writer.lock().unwrap();
        let view = db.visible.read().unwrap();
        let mut reg = db.registry.lock().unwrap();
        reg.expire();
        let (cache_bytes, page_reads, cache_hits) = db.pager.stats();
        let disk = writer.as_ref();
        let (data_file_bytes, log_file_bytes) = disk.map_or((0, 0), Storage::file_sizes);
        Stats {
            used_checkpoint_map: disk.is_some_and(Storage::used_index),
            sequence: view.seq,
            durable_sequence: db.persistent.then_some(view.durable),
            checkpoint_sequence: disk.map(Storage::checkpoint_seq),
            active_views: reg.len(),
            oldest_view: reg.oldest(),
            history_bytes: view.history.bytes(),
            history_versions: view.history.versions(),
            budget: view.budget,
            staging_bytes: db.staging.used(view.budget.staging_bytes),
            dirty_bytes: view.tree.memory(),
            live_pages: disk.map_or_else(|| view.tree.dirty_count(), Storage::live),
            allocator_bytes: disk.map_or(0, Storage::overhead),
            cache_bytes,
            page_reads,
            cache_hits,
            data_file_bytes,
            log_file_bytes,
            space_reserve: disk.map_or_else(SpaceReserve::default, Storage::reserve),
            space_available: disk.map_or_else(SpaceReserve::default, Storage::available),
            log_used: disk.map_or(0, Storage::log_used),
            groups: db.groups.load(Relaxed),
            commits: db.commits.load(Relaxed),
            conflicts: db.conflicts.load(Relaxed),
            stopped: db.stopped.load(Acquire),
        }
    }
}

/// Per-opening activity and estimated charges. This is not an RSS measurement.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Stats {
    /// A saved allocation map replaced the full page walk at this open.
    pub used_checkpoint_map: bool,
    /// Current host targets. Charges exclude the OS and allocator.
    pub budget: crate::MemoryBudget,
    /// Last published sequence.
    pub sequence: u64,
    /// End of the latest durable view, if persistent.
    pub durable_sequence: Option<u64>,
    /// End of the latest complete checkpoint, if persistent.
    pub checkpoint_sequence: Option<u64>,
    /// Registered ordinary snapshots and proposals, excluding expired leases.
    pub active_views: usize,
    /// Earliest live transaction position.
    pub oldest_view: Option<u64>,
    /// Approximate retained before-values and index overhead.
    pub history_bytes: usize,
    /// Number of retained changes.
    pub history_versions: usize,
    /// Charged private transaction and observation bytes.
    pub staging_bytes: usize,
    /// Estimated current resident tree size excluding clean cache.
    pub dirty_bytes: usize,
    /// Number of blocks needed to seal the current tree, including already-clean pages.
    pub live_pages: u64,
    /// Approximate slot bitmap and retirement memory.
    pub allocator_bytes: usize,
    /// Estimated clean page cache bytes.
    pub cache_bytes: usize,
    /// Physical block read requests, including those during open.
    pub page_reads: u64,
    /// Hits on validated resident pages.
    pub cache_hits: u64,
    /// Provisioned bytes including the data headers.
    pub data_file_bytes: u64,
    /// Provisioned bytes including the log headers.
    pub log_file_bytes: u64,
    /// Working space protected by policy in this opening.
    pub space_reserve: SpaceReserve,
    /// Provisioned space after a checkpoint. Can fall below the requested
    /// reserve after an explicit commit using it. Excludes both file headers.
    pub space_available: SpaceReserve,
    /// Bytes of active redo frames.
    pub log_used: u64,
    /// Published ordinary commit groups in this opening.
    pub groups: u64,
    /// Published ordinary transactions in this opening.
    pub commits: u64,
    /// Transactions that failed conflict checks.
    pub conflicts: u64,
    /// This opening requires intervention before any further use.
    pub stopped: bool,
}
