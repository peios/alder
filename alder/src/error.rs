use std::io;

/// The result of an Alder operation.
pub type Result<T> = std::result::Result<T, Error>;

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
    Pressure(&'static str),
    /// The host's snapshot lifetime was exceeded.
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
