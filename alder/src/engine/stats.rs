//! Statistics sample the published disk accounting rather than joining the
//! writer queue or waiting for I/O. Refresh the sample at each root switch,
//! space policy change and maintenance allocation.
use super::{Database, Gate, Published, SpaceReserve, Storage};
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

#[derive(Clone, Copy, Default)]
pub(super) struct DiskUsage {
    used_index: bool,
    checkpoint: Option<u64>,
    live: u64,
    held: u64,
    overhead: usize,
    retired: usize,
    /// Nodes that commits replaced and a checkpoint in flight still holds.
    kept: usize,
    data_len: u64,
    log_len: u64,
    reserve: SpaceReserve,
    available: SpaceReserve,
    log_used: u64,
}

impl DiskUsage {
    pub(super) fn sample(disk: &Storage) -> Self {
        let (data_len, log_len) = disk.file_sizes();
        Self {
            used_index: disk.used_index(),
            checkpoint: Some(disk.checkpoint_seq()),
            live: disk.live(),
            held: disk.held_pages(),
            overhead: disk.overhead(),
            retired: disk.retirement_bytes(),
            kept: disk.kept_bytes(),
            data_len,
            log_len,
            reserve: disk.reserve(),
            available: disk.available(),
            log_used: disk.log_used(),
        }
    }
}

impl Published {
    /// Nodes in memory that the dirty budget pays for.
    fn dirty_bytes(&self) -> usize {
        let kept = self.disk.as_ref().map_or(0, |disk| disk.kept);
        self.tree.memory().saturating_add(kept)
    }

    pub(crate) fn cache_limit(&self) -> usize {
        let Some(disk) = &self.disk else { return 0 };
        self.cache_limit_for(self.dirty_bytes().saturating_add(disk.retired))
    }

    pub(crate) fn cache_limit_for(&self, used: usize) -> usize {
        let base = self.budget.cache_bytes;
        if !self.budget.share_page_budget || base == 0 {
            return base;
        }
        let size = self.budget.dirty_bytes;
        // Round down the loan so small changes needn't resize every shard.
        // A clean tree can lend the full budget even on very small hosts.
        let step = (size / 32).clamp(64 << 10, 512 << 10);
        let spare = if used == 0 {
            size
        } else {
            size.saturating_sub(used) / step * step
        };
        base.saturating_add(spare)
    }

    pub(crate) fn refresh(&mut self, storage: &Storage) {
        *self.disk.as_deref_mut().unwrap() = DiskUsage::sample(storage);
    }
}

impl Database {
    /// Inspect published resource use without waiting for the writer's
    /// disk operations. File and page counts reflect the last published
    /// sample. Cache, queue and registration counters can move independently.
    /// Brief synchronization with in-memory publication is still required.
    pub fn stats(&self) -> Stats {
        let db = &self.inner;
        let (publishing, queued_writers, oldest_queued_for) = db.queue.status();
        // Exclude new registrations while inspecting slot timestamps.
        // A concurrent release can only make the sample briefly stale.
        let view = db.visible.write().unwrap_or_else(|e| e.into_inner());
        // Sample all shards under one set of limits even during publication.
        let (cache_bytes, page_reads, cache_hits) = db.pager.stats();
        let mut reg = db.registry.lock().unwrap_or_else(|e| e.into_inner());
        reg.expire();
        let oldest_lease = reg.earliest();
        let disk = view.disk.as_deref().copied().unwrap_or_default();
        Stats {
            used_checkpoint_map: disk.used_index,
            sequence: view.seq,
            durable_sequence: db.persistent.then_some(view.durable),
            checkpoint_sequence: disk.checkpoint,
            log_layout: db.options.log_layout,
            active_views: reg.len(),
            oldest_view: oldest_lease.map(|l| l.sequence),
            oldest_lease,
            active_writers: reg.writers(),
            exclusive_writer: reg.exclusive_writer(),
            publishing,
            queued_writers,
            oldest_queued_for,
            maintenance: reg.gate() != Gate::Open,
            admission_paused: view.admission_paused || reg.admission_closed(),
            history_bytes: view.history_bytes(),
            history_versions: view.history.versions()
                + view.former.as_ref().map_or(0, |f| f.history.versions()),
            budget: view.budget,
            catalog_bytes: view.catalog.bytes(),
            staging_bytes: db.staging.used(view.budget.staging_bytes),
            dirty_bytes: view.dirty_bytes(),
            retirement_bytes: disk.retired,
            cache_limit: view.cache_limit(),
            live_pages: if db.persistent {
                disk.live
            } else {
                view.tree.dirty_count()
            },
            held_pages: disk.held,
            allocator_bytes: disk.overhead,
            cache_bytes,
            prefetch_pages: db.pager.prefetch_count(),
            page_reads,
            cache_hits,
            data_file_bytes: disk.data_len,
            log_file_bytes: disk.log_len,
            space_reserve: disk.reserve,
            space_available: disk.available,
            log_used: disk.log_used,
            groups: db.groups.load(Relaxed),
            commits: db.commits.load(Relaxed),
            conflicts: db.conflicts.load(Relaxed),
            stopped: db.stopped(),
        }
    }
}

/// One ordinary snapshot or proposal, sampled by [Database::stats].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ViewInfo {
    /// Committed position seen by the transaction.
    pub sequence: u64,
    /// Time since registration at this opening.
    pub age: Duration,
    /// True for a write transaction, including one awaiting publication.
    pub writer: bool,
    /// Time left before the configured lifetime elapses, if any.
    pub expires_in: Option<Duration>,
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
    /// Actual log layout, or None for a memory-only database.
    pub log_layout: Option<crate::LogLayout>,
    /// Registered ordinary snapshots and proposals, excluding expired leases.
    pub active_views: usize,
    /// Earliest live transaction position.
    pub oldest_view: Option<u64>,
    /// Longest-held lease at the earliest active sequence. A later
    /// registration can choose an earlier durable sequence.
    pub oldest_lease: Option<ViewInfo>,
    /// Active ordinary write transactions, included in active_views.
    pub active_writers: usize,
    /// A writer is waiting for or holding an exclusive turn. This blocks
    /// new ordinary writers. Readers can continue unless the holder
    /// explicitly drains them at commit.
    pub exclusive_writer: bool,
    /// A caller is leading an ordinary commit group.
    pub publishing: bool,
    /// Writers waiting to join a group, excluding the group being processed.
    pub queued_writers: usize,
    /// Time the first queued writer has waited to join a group.
    pub oldest_queued_for: Option<Duration>,
    /// A maintenance writer has reserved exclusive access to writes.
    pub maintenance: bool,
    /// History pressure or an explicit reader drain has closed read
    /// admission.
    pub admission_paused: bool,
    /// Approximate retained before-values and index overhead.
    pub history_bytes: usize,
    /// Number of retained changes.
    pub history_versions: usize,
    /// Current store catalog estimate, outside the four adjustable budgets.
    /// Excludes vector slack, private edits and older snapshots' catalogs.
    pub catalog_bytes: usize,
    /// Charged private transaction and observation bytes.
    pub staging_bytes: usize,
    /// Current tree charge excluding the clean cache. A modified leaf
    /// counts as a full page even when its allocation is smaller. Includes
    /// replaced nodes that a checkpoint beside commits still holds.
    pub dirty_bytes: usize,
    /// Additional dirty budget charged to retired page numbers. Their
    /// allocated storage is already included in [Self::allocator_bytes].
    pub retirement_bytes: usize,
    /// Blocks in the current tree, including clean pages. A checkpoint
    /// can combine neighbouring dirty leaves and reduce this count.
    pub live_pages: u64,
    /// Blocks kept only for views from before the last maintenance
    /// publication. The first writer to run after those views have gone
    /// frees them.
    pub held_pages: u64,
    /// Approximate slot bitmap, retirement and early page write bookkeeping.
    pub allocator_bytes: usize,
    /// Current clean page capacity before rounding down to whole frames.
    /// Includes any loan from the dirty budget. Zero in memory.
    pub cache_limit: usize,
    /// Estimated clean page cache bytes.
    pub cache_bytes: usize,
    /// Tree pages being fetched or retained by submitting writers. At most
    /// 64 per database, including any references shared with the cache.
    pub prefetch_pages: usize,
    /// Physical block read requests, including those during open.
    pub page_reads: u64,
    /// Hits on resident pages, including those retained from checkpoints.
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
