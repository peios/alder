//! Deliberately copy results out of every engine. The query must
//! supply the same owned bytes to the same consumer in each case.
use crate::workload::Config;
use alder::{Database, Durability, Options, ReadTransaction, Scan, Store, WriteTransaction};
use fjall::{OptimisticTxDatabase as Fj, OptimisticTxKeyspace as Space, PersistMode, Readable};
use redb::{Database as Red, ReadableDatabase, ReadableTable, TableDefinition};
use std::path::Path;
use std::time::{Duration, Instant};

const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("directory");

pub trait Read {
    fn get(&self, key: &[u8]) -> Option<Vec<u8>>;
    fn scan(&self, start: &[u8], end: &[u8], rows: usize, keys: bool) -> Vec<alder::Row>;
}

pub trait Write {
    fn get(&self, key: &[u8]) -> Option<Vec<u8>>;
    fn put(&mut self, key: &[u8], value: &[u8]);
    fn remove(&mut self, key: &[u8]);
}

pub trait Engine: Sync {
    fn read<T>(&self, f: impl FnOnce(&dyn Read) -> T) -> T;
    /// False means the caller must repeat from a new snapshot.
    fn write(&self, durable: bool, f: impl FnOnce(&mut dyn Write)) -> bool;
    fn drain(&self, durable: bool, compact: bool);
}

pub enum Backend {
    Alder(Database, Store),
    Red(Box<Red>),
    Fjall(Fj, Space),
    #[cfg(feature = "wiredtiger")]
    WiredTiger(alder_wiredtiger::Database),
}

impl Backend {
    pub fn create(path: &Path, cfg: &Config) -> Self {
        Self::start(path, cfg, true)
    }

    pub fn reopen(self, path: &Path, cfg: &Config) -> (Self, Duration, Duration) {
        if cfg.engine == "memory" {
            return (self, Duration::ZERO, Duration::ZERO);
        }
        let start = Instant::now();
        drop(self);
        let close = start.elapsed();
        let start = Instant::now();
        let db = Self::start(path, cfg, false);
        (db, close, start.elapsed())
    }

    fn start(path: &Path, cfg: &Config, create: bool) -> Self {
        match cfg.engine.as_str() {
            "alder" | "alder-extended" | "memory" => {
                let mut options = Options::default();
                if cfg.engine == "alder-extended" {
                    options.log_layout = Some(alder::LogLayout::Extended);
                }
                if cfg.on_read {
                    options.page_checks = alder::PageChecks::OnRead;
                }
                options.cache_bytes = if create { cfg.cache } else { 0 };
                options.dirty_bytes = cfg.dirty;
                options.checkpoint_pause = cfg.pause;
                if cfg.defer {
                    options.header_flush = alder::HeaderFlush::Deferred;
                }
                options.share_page_budget = cfg.share;
                options.group_size = cfg.group;
                let db = if cfg.engine == "memory" {
                    options.memory()
                } else if create {
                    options.create(path)
                } else {
                    options.open(path)
                }
                .unwrap();
                if cfg.exact {
                    db.exact_checkpoints(true).unwrap();
                }
                if cfg.overlap {
                    db.overlapped_checkpoints(true).unwrap();
                }
                if !create {
                    let mut budget = db.memory_budget();
                    budget.cache_bytes = cfg.cache;
                    db.set_memory_budget(budget).unwrap();
                }
                let store = if create {
                    db.create_store("directory")
                } else {
                    db.store("directory")
                }
                .unwrap();
                Self::Alder(db, store)
            }
            "redb" | "redb-group" => {
                let mut options = Red::builder();
                // redb divides one target between reads and writes.
                options.set_cache_size(if cfg.aligned {
                    cfg.cache + cfg.dirty
                } else {
                    cfg.cache
                });
                let db = if create {
                    options.create(path)
                } else {
                    options.open(path)
                }
                .unwrap();
                Self::Red(Box::new(db))
            }
            "fjall" | "fjall-group" => {
                use fjall::config::{CompressionPolicy, PinningPolicy};
                let mut builder = Fj::builder(path).cache_size(cfg.cache as u64);
                let mut options = fjall::KeyspaceCreateOptions::default();
                if cfg.aligned {
                    builder = builder.journal_compression(fjall::CompressionType::None);
                    options = options
                        .max_memtable_size(cfg.dirty as u64)
                        .index_block_pinning_policy(PinningPolicy::disabled())
                        .filter_block_pinning_policy(PinningPolicy::disabled())
                        .index_block_compression_policy(CompressionPolicy::disabled())
                        .data_block_compression_policy(CompressionPolicy::disabled());
                }
                let db = builder.open().unwrap();
                let store = db.keyspace("directory", || options).unwrap();
                Self::Fjall(db, store)
            }
            #[cfg(feature = "wiredtiger")]
            "wiredtiger" | "wiredtiger-group" => {
                // WiredTiger shares one budget across clean and dirty data.
                let bytes = if cfg.aligned {
                    cfg.cache + cfg.dirty
                } else {
                    cfg.cache
                };
                Self::WiredTiger(alder_wiredtiger::Database::start(path, create, bytes))
            }
            _ => panic!("unknown or disabled engine {}", cfg.engine),
        }
    }

    pub fn stats(&self) -> Option<alder::Stats> {
        match self {
            Self::Alder(db, _) => Some(db.stats()),
            _ => None,
        }
    }
}

impl Engine for Backend {
    fn read<T>(&self, f: impl FnOnce(&dyn Read) -> T) -> T {
        match self {
            Self::Alder(db, s) => f(&(db.read().unwrap(), s)),
            Self::Red(db) => f(&db.begin_read().unwrap().open_table(TABLE).unwrap()),
            Self::Fjall(db, s) => f(&(db.read_tx(), s)),
            #[cfg(feature = "wiredtiger")]
            Self::WiredTiger(db) => db.read(|tx| f(tx)),
        }
    }

    fn write(&self, durable: bool, f: impl FnOnce(&mut dyn Write)) -> bool {
        match self {
            Self::Alder(db, s) => {
                let mut tx = db.write().unwrap();
                f(&mut (&mut tx, s));
                let level = if durable {
                    Durability::Durable
                } else {
                    Durability::Volatile
                };
                match tx.commit_with(level) {
                    Ok(_) => true,
                    Err(alder::Error::Conflict) => false,
                    Err(e) => panic!("unexpected transaction refusal {e:?}"),
                }
            }
            Self::Red(db) => {
                let mut tx = db.begin_write().unwrap();
                tx.set_durability(if durable {
                    redb::Durability::Immediate
                } else {
                    redb::Durability::None
                })
                .unwrap();
                f(&mut tx.open_table(TABLE).unwrap());
                tx.commit().unwrap();
                true
            }
            Self::Fjall(db, s) => {
                let mode = if durable {
                    PersistMode::SyncAll
                } else {
                    PersistMode::Buffer
                };
                let mut tx = db.write_tx().unwrap().durability(Some(mode));
                f(&mut (&mut tx, s));
                tx.commit().unwrap().is_ok()
            }
            #[cfg(feature = "wiredtiger")]
            Self::WiredTiger(db) => db.write(durable, |tx| f(tx)),
        }
    }

    fn drain(&self, durable: bool, compact: bool) {
        match self {
            Self::Alder(db, _) if db.is_persistent() => db.checkpoint().unwrap(),
            Self::Alder(..) => (),
            Self::Red(_) if durable => (),
            Self::Red(_) => assert!(self.write(true, |_| ())),
            Self::Fjall(db, s) => {
                s.as_ref().rotate_memtable().unwrap();
                // Wait for already sealed memtables as well as the one just
                // rotated. A zero sample need not mean no work can be queued.
                let start = Instant::now();
                while db.inner().outstanding_flushes() != 0
                    || s.as_ref().sealed_memtable_count() != 0
                    || db.inner().active_compactions() != 0
                {
                    assert!(start.elapsed() < Duration::from_secs(180), "drain stalled");
                    std::thread::sleep(Duration::from_micros(200));
                }
                if compact {
                    s.as_ref().major_compact().unwrap();
                }
                db.persist(PersistMode::SyncAll).unwrap();
            }
            #[cfg(feature = "wiredtiger")]
            Self::WiredTiger(db) => db.drain(durable, compact),
        }
    }
}

#[cfg(feature = "wiredtiger")]
impl Read for alder_wiredtiger::Read<'_> {
    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get(key)
    }
    fn scan(&self, start: &[u8], end: &[u8], rows: usize, keys: bool) -> Vec<alder::Row> {
        self.scan(start, end, rows, keys)
    }
}

#[cfg(feature = "wiredtiger")]
impl Write for alder_wiredtiger::Write<'_> {
    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get(key)
    }
    fn put(&mut self, key: &[u8], value: &[u8]) {
        self.put(key, value)
    }
    fn remove(&mut self, key: &[u8]) {
        self.remove(key)
    }
}

impl Read for (ReadTransaction, &Store) {
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        self.0.get(self.1, k).unwrap()
    }
    fn scan(&self, start: &[u8], end: &[u8], rows: usize, keys: bool) -> Vec<alder::Row> {
        let scan = Scan::range(start..end).limit(rows);
        if keys {
            self.0
                .key_cursor(self.1, scan)
                .unwrap()
                .map(|k| (k.unwrap(), Vec::new()))
                .collect()
        } else {
            self.0.scan(self.1, scan).unwrap()
        }
    }
}
impl Write for (&mut WriteTransaction, &Store) {
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        self.0.get(self.1, k).unwrap()
    }
    fn put(&mut self, k: &[u8], v: &[u8]) {
        self.0.put(self.1, k, v).unwrap()
    }
    fn remove(&mut self, k: &[u8]) {
        self.0.remove(self.1, k).unwrap()
    }
}

impl Read for redb::ReadOnlyTable<&[u8], &[u8]> {
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        ReadableTable::get(self, k)
            .unwrap()
            .map(|v| v.value().to_vec())
    }
    fn scan(&self, start: &[u8], end: &[u8], rows: usize, keys: bool) -> Vec<alder::Row> {
        self.range(start..end)
            .unwrap()
            .take(rows)
            .map(|entry| {
                let (k, v) = entry.unwrap();
                (
                    k.value().to_vec(),
                    if keys { Vec::new() } else { v.value().to_vec() },
                )
            })
            .collect()
    }
}
impl Write for redb::Table<'_, &'static [u8], &'static [u8]> {
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        ReadableTable::get(self, k)
            .unwrap()
            .map(|v| v.value().to_vec())
    }
    fn put(&mut self, k: &[u8], v: &[u8]) {
        self.insert(k, v).unwrap();
    }
    fn remove(&mut self, k: &[u8]) {
        self.remove(k).unwrap();
    }
}

impl Read for (fjall::Snapshot, &Space) {
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        self.0.get(self.1, k).unwrap().map(|v| v.to_vec())
    }
    fn scan(&self, start: &[u8], end: &[u8], rows: usize, keys: bool) -> Vec<alder::Row> {
        self.0
            .range(self.1, start..end)
            .take(rows)
            .map(|entry| {
                if keys {
                    return (entry.key().unwrap().to_vec(), Vec::new());
                }
                let (k, v) = entry.into_inner().unwrap();
                (k.to_vec(), v.to_vec())
            })
            .collect()
    }
}
impl Write for (&mut fjall::OptimisticWriteTx, &Space) {
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        self.0.get(self.1, k).unwrap().map(|v| v.to_vec())
    }
    fn put(&mut self, k: &[u8], v: &[u8]) {
        self.0.insert(self.1, k, v)
    }
    fn remove(&mut self, k: &[u8]) {
        self.0.remove(self.1, k)
    }
}
