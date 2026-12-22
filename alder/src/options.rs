use crate::format::{MAX_EDITS, MAX_GROUP};
use crate::storage::Limits;
use crate::{Database, Error, Result};
use std::path::Path;
use std::time::Duration;

/// Provisioned working space for a future write after checkpointing.
/// Both fields are byte counts, rounded up to whole 4096-byte blocks.
/// See [Database::set_space_reserve].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SpaceReserve {
    /// Data blocks for the new images of affected paths, including any
    /// splits and overflow values. This excludes the current live tree.
    pub data_bytes: u64,
    /// Space for a complete redo frame in an otherwise empty log.
    pub log_bytes: u64,
}

/// What a successful commit must have reached before it returns.
///
/// A stronger guarantee can cover weaker requests in the same group. A later
/// durable commit also covers earlier weak commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum Durability {
    /// Visible to callers. No survival guarantee. The only mode in memory.
    Volatile,
    /// Accepted by the host operating system. An ordinary process crash
    /// preserves it on a qualified host. A host crash may lose it.
    Process,
    /// Also covered by the storage barriers for the complete prefix.
    #[default]
    Durable,
}

/// Conflict policy for all writers in one open instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Isolation {
    /// Check all observed keys and intervals, including gaps, and write targets.
    /// Accepted transactions behave as if executed one at a time.
    #[default]
    Serializable,
    /// Only overlapping writes and catalog changes conflict. Two transactions
    /// may both act on stale facts when their writes are disjoint.
    Snapshot,
}

/// Policy for checking a checkpoint at restart. Both modes verify the
/// log and check every page loaded from storage against its checksum.
/// Use [Database::verify] to check an open database explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum PageChecks {
    /// Walk the complete checkpoint before allowing any writes.
    #[default]
    OnOpen,
    /// Save a disposable allocation map at checkpoints. On restart a
    /// matching map can replace the initial page walk. Damage in an
    /// untouched page can remain undetected until that page is read.
    /// Missing or stale maps fall back to the complete walk.
    OnRead,
}

/// Persistent log layout chosen at database creation. Both layouts
/// provide the same durability guarantees.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum LogLayout {
    /// A small durable group that fits in the 4 KiB header that confirms
    /// it can commit with one storage barrier.
    #[default]
    Compact,
    /// Keep a 64 KiB copy area beside each log header, inside
    /// [crate::FILE_HEADER_BYTES]. Padded frames up to 60 KiB can use a
    /// single barrier by writing them twice. Choose this when
    /// medium-sized durable commits are limited by flush latency and the
    /// extra write volume is acceptable.
    Extended,
}

/// Which copies of the data file's header an ordinary checkpoint flushes
/// before it lets writers continue. This is a choice for each opening
/// and changes nothing in the files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum HeaderFlush {
    /// Both copies, each with its own flush. Either copy alone can then
    /// open the database at any later time.
    #[default]
    Both,
    /// The first copy. The second is written and left to the next flush
    /// of the data file, which the next checkpoint performs before it
    /// touches either copy. This removes one flush from the time a
    /// checkpoint holds back writers, which matters where a flush takes
    /// milliseconds. Until that next flush, the first copy can be the
    /// only one that opens the database. If power fails in that time and
    /// the first copy is unreadable afterwards, opening fails with
    /// [Error::Corrupt] where it would otherwise have succeeded.
    /// [crate::Database::checkpoint], maintenance and closing flush both.
    Deferred,
}

/// Per-opening host controls. File and memory sizes are in bytes.
///
/// Memory budgets bound charged data structures. They exclude temporary
/// working space, allocator overhead and buffers returned to the application.
/// An in-memory database keeps its entire tree in the dirty budget.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Options {
    /// Set to require a specific file layout. The default, `None`, creates
    /// a compact log and accepts either layout on open. An explicit
    /// mismatch fails before recovery. Use [crate::ReadTransaction::backup_with]
    /// to change layouts by copying into a new database.
    pub log_layout: Option<LogLayout>,
    /// When to check the contents of persistent pages.
    pub page_checks: PageChecks,
    /// Capacity reserved for the clean page cache. Zero disables caching.
    /// Memory-only instances have no clean pages to charge.
    pub cache_bytes: usize,
    /// Allow the clean cache to use spare dirty budget on disk. Off by
    /// default. See [crate::MemoryBudget::share_page_budget].
    pub share_page_budget: bool,
    /// Budget for the current tree's resident dirty pages and retirement log.
    /// Each modified leaf counts as a full page, including unused space.
    /// On recovery a single group's plan can use up to another eighth of
    /// this amount for pages retired from an intermediate checkpoint.
    /// Decoding one redo frame (at most 64 MiB encoded) is separate.
    pub dirty_bytes: usize,
    /// Target for the time a checkpoint holds back writers. The default,
    /// `None`, checkpoints only when a budget or a file limit requires it.
    /// With a target, a checkpoint also starts once the dirty pages are
    /// estimated to take this long to write, judged from the checkpoints
    /// of this opening. `dirty_bytes` remains the upper bound. A shorter
    /// target means more checkpoints and more bytes written. The target is
    /// an aim for the usual checkpoint, not a limit on the slowest one,
    /// and Alder does not aim below three times what the barriers of a
    /// checkpoint cost on this storage. Requires files.
    pub checkpoint_pause: Option<Duration>,
    /// How an ordinary checkpoint flushes the two copies of the data
    /// file's header. Anything but the default requires files.
    pub header_flush: HeaderFlush,
    /// Budget for overwritten values needed by snapshots and conflict checks.
    pub history_bytes: usize,
    /// Combined charge for private transaction data and observations.
    pub staging_bytes: usize,
    /// Per-transaction charge for data and observations.
    pub transaction_bytes: usize,
    /// Maximum outstanding transactions, including queued writers.
    pub max_views: usize,
    /// Optional maximum lifetime of ordinary views. Expiration is cooperative.
    pub view_lifetime: Option<Duration>,
    /// Maximum edits and unresolved appends in one ordinary transaction.
    pub max_edits: usize,
    /// Upper bound on ready transactions sharing one publication.
    pub group_size: usize,
    /// Target staging charge per group. A single larger legal transaction can run alone.
    pub group_bytes: usize,
    /// Total data-file cap including [crate::FILE_HEADER_BYTES].
    pub data_file_bytes: u64,
    /// Total log-file cap including [crate::FILE_HEADER_BYTES].
    pub log_file_bytes: u64,
    /// Conflict policy. Keep the default when depending on predicate checks.
    pub isolation: Isolation,
    /// Default commit guarantee. With `None`, file-backed writes are
    /// [Durability::Durable] and memory-only writes are [Durability::Volatile].
    /// Memory-only databases reject an explicit persistence guarantee.
    pub durability: Option<Durability>,
    /// Open or restore files that an earlier opening left after a failed
    /// write or flush, without a restart of the host in between. The default
    /// refuses them with [Error::Unverified]. Set this only once the fault
    /// is resolved and the operating system no longer caches data of these
    /// files that it could not write.
    pub accept_storage_failure: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            log_layout: None,
            page_checks: PageChecks::OnOpen,
            cache_bytes: 64 << 20,
            share_page_budget: false,
            dirty_bytes: 64 << 20,
            checkpoint_pause: None,
            header_flush: HeaderFlush::Both,
            history_bytes: 32 << 20,
            staging_bytes: 128 << 20,
            transaction_bytes: 64 << 20,
            max_views: 8192,
            view_lifetime: None,
            max_edits: MAX_EDITS,
            group_size: 128,
            group_bytes: 4 << 20,
            data_file_bytes: (i64::MAX as u64) & !4095,
            log_file_bytes: 256 << 20,
            isolation: Isolation::Serializable,
            durability: None,
            accept_storage_failure: false,
        }
    }
}

impl Options {
    /// Start an empty memory-only database. Explicit process or durable
    /// commits, custom file limits and deferred page checks require files.
    pub fn memory(&self) -> Result<Database> {
        let defaults = Self::default();
        if matches!(
            self.durability,
            Some(Durability::Process | Durability::Durable)
        ) || self.log_layout.is_some()
            || self.data_file_bytes != defaults.data_file_bytes
            || self.log_file_bytes != defaults.log_file_bytes
            || self.page_checks != defaults.page_checks
            || self.checkpoint_pause.is_some()
            || self.header_flush != defaults.header_flush
        {
            return Err(Error::MemoryOnly);
        }
        Database::start(self.clone(), None)
    }

    /// Create a database in a new directory. The parent must already exist.
    pub fn create(&self, path: impl AsRef<Path>) -> Result<Database> {
        Database::start(self.clone(), Some((path.as_ref(), true)))
    }

    /// Open an existing database exclusively. This includes crash recovery.
    pub fn open(&self, path: impl AsRef<Path>) -> Result<Database> {
        Database::start(self.clone(), Some((path.as_ref(), false)))
    }

    pub(crate) fn limits(&self) -> Result<Limits> {
        if self.max_views == 0
            || self.group_size == 0
            || self.group_bytes == 0
            || self.max_edits == 0
            || self.max_edits > MAX_EDITS
            || self.staging_bytes == 0
            || self.transaction_bytes == 0
            || self.dirty_bytes == 0
        {
            return Err(Error::Invalid("invalid transaction or memory limits"));
        }
        if self.checkpoint_pause.is_some_and(|target| target.is_zero()) {
            return Err(Error::Invalid("zero checkpoint pause"));
        }
        let limits = Limits {
            layout: self.log_layout,
            data: self.data_file_bytes,
            log: self.log_file_bytes,
            dirty: self.dirty_bytes,
            checks: self.page_checks,
        };
        limits.validate()?;
        Ok(limits)
    }

    pub(crate) fn batch_bytes(&self) -> usize {
        self.group_bytes.min(MAX_GROUP)
    }
}
