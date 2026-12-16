/// Result of a record or index operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Record, index and storage failures. A failed edit preserves previous
/// writes in the same transaction. Reads can still contribute to conflicts.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The underlying storage or transaction failed.
    #[error(transparent)]
    Storage(#[from] alder::Error),
    /// A typed tuple key could not be decoded.
    #[error(transparent)]
    Key(#[from] crate::KeyError),
    /// The collection belongs to another mapping.
    #[error("incompatible collection format")]
    WrongFormat,
    /// Invalid declaration or an extractor result inconsistent with it.
    #[error("invalid record definition: {0}")]
    Definition(&'static str),
    /// Application encoding or decoding failed.
    #[error("record codec failed: {0}")]
    Codec(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Bytes could not be decoded as the declared type.
    #[error("malformed data: {0}")]
    Malformed(&'static str),
    /// The requested index is not in the declaration.
    #[error("unknown index: {0}")]
    UnknownIndex(String),
    /// A unique key belongs to more than one record.
    #[error("unique index {0} already contains this key")]
    Unique(&'static str),
    /// A primary key appeared more than once in the input to one edit batch.
    #[error("repeated primary key in record batch")]
    DuplicatePrimary,
    /// A stored index disagrees with the records it describes.
    #[error("inconsistent index {0}")]
    Inconsistent(&'static str),
    /// A key, record or operation exceeds a declared bound.
    #[error("record limit exceeded: {0}")]
    Limit(&'static str),
    /// The query cannot use this operation.
    #[error("invalid query: {0}")]
    Query(&'static str),
}

impl Error {
    /// Wrap an application codec error, for example with `map_err(Error::codec)`.
    pub fn codec(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Codec(Box::new(error))
    }
}
