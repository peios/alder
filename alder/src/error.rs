use std::io;

/// The result of an Alder operation.
pub type Result<T> = std::result::Result<T, Error>;

/// The resource that prevented an operation. Match variants when deciding
/// how to relieve pressure. Amounts refer to the failed reservation. Other
/// transactions can claim or return resources before the caller retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Pressure {
    /// Too many live transactions.
    #[error("too many live transactions (limit {limit})")]
    Views {
        /// Maximum simultaneous views.
        limit: usize,
    },
    /// A transaction or budget change could not reserve more staging space.
    #[error("total staging budget (requested {requested} bytes, {available} available)")]
    Staging {
        /// Additional bytes requested by this step.
        requested: usize,
        /// Unclaimed bytes at the failed reservation.
        available: usize,
    },
    /// Retaining the required older versions would exceed the history budget.
    #[error("snapshot history (requires at least {required} bytes, limit {limit})")]
    History {
        /// Lower bound in bytes, including existing charges.
        required: usize,
        /// Effective limit in bytes.
        limit: usize,
    },
    /// The in-memory database would exceed its tree budget.
    #[error("memory database size (requires at least {required} bytes, limit {limit})")]
    Memory {
        /// Lower bound in bytes, including existing charges.
        required: usize,
        /// Effective limit in bytes.
        limit: usize,
    },
    /// The next allocation would exceed the tree construction allowance.
    #[error("tree planning memory (requested {requested} bytes, {available} available)")]
    Planning {
        /// Additional bytes requested by this step.
        requested: usize,
        /// Unclaimed bytes at the failed reservation.
        available: usize,
    },
    /// The new tree and retirement list would exceed the dirty budget.
    #[error("dirty memory budget (requires at least {required} bytes, limit {limit})")]
    Dirty {
        /// Lower bound in bytes, including existing charges.
        required: usize,
        /// Effective limit in bytes.
        limit: usize,
    },
    /// The private tree would exceed its maintenance allowance.
    #[error("maintenance scratch space (requires at least {required} bytes, limit {limit})")]
    Scratch {
        /// Lower bound in bytes, including existing charges.
        required: u64,
        /// Effective limit in bytes.
        limit: u64,
    },
    /// Required data pages would exceed the effective file size limit.
    #[error("checkpoint space (requires at least {required} bytes, limit {limit})")]
    DataFile {
        /// Lower bound in bytes, including existing charges.
        required: u64,
        /// Effective limit in bytes.
        limit: u64,
    },
    /// The next frame would exceed the log size limit.
    #[error("log space (requires at least {required} bytes, limit {limit})")]
    LogFile {
        /// Lower bound in bytes, including existing charges.
        required: u64,
        /// Effective limit in bytes.
        limit: u64,
    },
    /// The filesystem or quota refused an allocation.
    #[error("storage is full")]
    StorageFull,
    /// The allocator could not extend the retired page list.
    #[error("retired slots (requested {additional} more slots)")]
    Retirements {
        /// Number of new page identifiers to record.
        additional: usize,
    },
}

impl Pressure {
    /// Retry once after a checkpoint, only if there is data to fold.
    pub(crate) fn checkpoint_can_help(self) -> bool {
        matches!(
            self,
            Self::Dirty { .. } | Self::DataFile { .. } | Self::LogFile { .. } | Self::StorageFull
        )
    }
}

/// An operation failed. Check [`Error::Indeterminate`] before retrying a write.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A concurrent commit invalidated this transaction. Start again from a fresh view.
    #[error("transaction conflicted with a committed change")]
    Conflict,
    /// An API precondition was not met.
    #[error("invalid argument: {0}")]
    Invalid(&'static str),
    /// A database with this path or a store with this name already exists.
    #[error("already exists")]
    AlreadyExists,
    /// The requested store was absent at this transaction's position.
    #[error("store does not exist")]
    NotFound,
    /// A handle is from another database, opening, or generation of a store.
    #[error("foreign or stale handle")]
    StaleHandle,
    /// A managed store cannot be written through an ordinary handle.
    #[error("store is managed by another interface")]
    Managed,
    /// Another instance owns the files or a conflicting maintenance or
    /// transaction lease must finish first.
    #[error("database is busy")]
    Busy,
    /// A configured or format limit prevents this operation.
    #[error("limit exceeded: {0}")]
    Limit(&'static str),
    /// At least this many dirty bytes are needed to replay a single group.
    /// If planning stopped early, this is a lower bound. Retry with the
    /// original writer's budget or increase geometrically. Later groups
    /// may also require more.
    #[error("recovery needs at least {required} bytes of dirty tree memory")]
    RecoveryBudget {
        /// Lower bound for the dirty memory budget needed for replay.
        required: usize,
    },
    /// A smaller transaction, releasing an old snapshot, or increasing a budget may help.
    #[error("resource pressure: {0}")]
    Pressure(Pressure),
    /// The snapshot reached its deadline or the host revoked its sequence.
    #[error("transaction snapshot expired")]
    Expired,
    /// A persistent operation was requested from an in-memory database.
    #[error("operation requires persistent storage")]
    MemoryOnly,
    /// A newer or unknown persistent format was found.
    #[error("unsupported Alder format")]
    UnsupportedFormat,
    /// Persistent data failed an integrity check.
    #[error("database integrity error: {0}")]
    Corrupt(&'static str),
    /// An earlier error stopped this instance. Verify storage before attempting recovery.
    #[error("database stopped after a storage failure")]
    Stopped,
    /// An earlier opening stopped after a failed write or flush, and the host has not
    /// restarted since. The operating system can still hold file data that never reached
    /// storage, and recovery would read it as if it had. Restart the host. Or resolve the
    /// fault, discard that cached data, and open with
    /// [`crate::Options::accept_storage_failure`].
    #[error("database stopped after a storage failure and has not been verified since")]
    Unverified,
    /// No success or rollback can be promised. Check the recovered state using an
    /// application-level request identifier before repeating a non-idempotent operation.
    #[error("commit outcome is unknown: {0}")]
    Indeterminate(#[source] io::Error),
    /// An operating system operation failed.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl Error {
    pub(crate) fn opening(e: io::Error) -> Self {
        if e.get_ref()
            .is_some_and(|inner| inner.is::<crate::device::Unverified>())
        {
            return Self::Unverified;
        }
        match e.kind() {
            io::ErrorKind::WouldBlock => Self::Busy,
            io::ErrorKind::AlreadyExists => Self::AlreadyExists,
            _ => Self::Io(e),
        }
    }

    /// Whether the transaction can be retried from a new snapshot after contention.
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict)
    }
}
