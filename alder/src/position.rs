use crate::format::Id;
use crate::{Durability, Error, Result};

/// Stable identity of one persistent database, or one in-memory instance.
pub type DatabaseId = [u8; 16];

/// A durable, complete publication boundary. Compare positions only within
/// one database. A logical restore starts a new identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Position {
    pub(crate) database: DatabaseId,
    pub(crate) sequence: u64,
}

impl Position {
    /// Identity that issued this position.
    pub fn database(self) -> DatabaseId {
        self.database
    }
    /// Last included local transaction.
    pub fn sequence(self) -> u64 {
        self.sequence
    }

    /// First possible journal key after the entire snapshot. Use as an
    /// inclusive lower bound, after checking the database and retention policy.
    pub fn after(self) -> [u8; 8] {
        (self.sequence + 1).to_be_bytes()
    }

    /// Stable encoding for use as an application checkpoint.
    pub fn encode(self) -> [u8; 24] {
        let mut raw = [0; 24];
        raw[..16].copy_from_slice(&self.database);
        raw[16..].copy_from_slice(&self.sequence.to_be_bytes());
        raw
    }

    /// Parse a saved position. The application must still check its source
    /// and whether the required range of history is retained.
    pub fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 24 {
            return Err(Error::Invalid("position length"));
        }
        let database = raw[..16].try_into().unwrap();
        let sequence = u64::from_be_bytes(raw[16..].try_into().unwrap());
        if database == [0; 16] || sequence == u64::MAX {
            return Err(Error::Invalid("position"));
        }
        Ok(Self { database, sequence })
    }
}

/// Key of one append. The byte order is also the commit order.
/// A stamp from a weak commit can be reused after a host crash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Stamp {
    pub(crate) sequence: u64,
    pub(crate) ordinal: u32,
}

impl Stamp {
    /// The sequence assigned at publication.
    pub fn sequence(self) -> u64 {
        self.sequence
    }
    /// Zero-based order among all appends in the transaction.
    pub fn ordinal(self) -> u32 {
        self.ordinal
    }
    /// The exact 12-byte journal key.
    pub fn encode(self) -> [u8; 12] {
        let mut raw = [0; 12];
        raw[..8].copy_from_slice(&self.sequence.to_be_bytes());
        raw[8..].copy_from_slice(&self.ordinal.to_be_bytes());
        raw
    }
    /// Parse a journal key.
    pub fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 12 {
            return Err(Error::Invalid("journal key length"));
        }
        let sequence = u64::from_be_bytes(raw[..8].try_into().unwrap());
        let ordinal = u32::from_be_bytes(raw[8..].try_into().unwrap());
        if sequence == 0 || sequence == u64::MAX {
            return Err(Error::Invalid("journal key"));
        }
        Ok(Self { sequence, ordinal })
    }
}

/// Proof of publication for a caller in one opening of the database.
/// This can identify a transaction inside a group. It is never a promise
/// that a snapshot can be opened in the middle of that group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Receipt {
    pub(crate) instance: Id,
    pub(crate) sequence: u64,
    pub(crate) appends: u32,
    pub(crate) durability: Durability,
}

impl Receipt {
    /// Sequence of the transaction in local commit order.
    pub fn sequence(self) -> u64 {
        self.sequence
    }
    /// Guarantee met when this receipt was returned.
    pub fn durability(self) -> Durability {
        self.durability
    }
    /// Resolve an ordinal returned by an append in this transaction.
    pub fn stamp(self, ordinal: u32) -> Option<Stamp> {
        (ordinal < self.appends).then_some(Stamp {
            sequence: self.sequence,
            ordinal,
        })
    }
}
