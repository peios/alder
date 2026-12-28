//! Alder, embedded transactional storage for ordered byte keys.
//!
//! This crate is under active development. Do not use it for irreplaceable data.

#![deny(unsafe_code)]

mod backup;
mod budget;
#[cfg(test)]
mod campaign;
#[cfg(test)]
mod checkpoint_cache;
mod commit;
mod device;
mod engine;
mod error;
#[cfg(test)]
mod fault;
mod format;
#[cfg(test)]
mod former_tests;
mod halt;
mod history;
mod lease;
mod maintenance;
mod merge;
mod options;
#[cfg(test)]
mod overlapped;
mod page;
mod pager;
mod pending;
mod position;
#[cfg(test)]
mod public_faults;
mod range;
mod read;
#[cfg(test)]
mod read_progress;
mod redo;
#[cfg(test)]
mod reserve_tests;
mod storage;
mod store;
mod tree;
mod write;

pub use budget::MemoryBudget;
pub use engine::{Database, Stats, ViewInfo};
pub use error::{Error, Pressure, Result};
pub use maintenance::{Maintenance, MaintenanceOptions};
pub use options::{
    Durability, HeaderFlush, Isolation, LogLayout, Options, PageChecks, SpaceReserve,
};
pub use position::{DatabaseId, Position, Receipt, Stamp};
pub use range::Scan;
pub use read::{BatchLimits, Cursor, KeyCursor, ReadTransaction, Row};
pub use store::{Store, StoreKind};
pub use write::{Transaction, WriteTransaction};

/// Maximum length of an application key, excluding the internal store identity.
/// An unusually deep combination of nested prefixes and wide keys can
/// still hit the tree's independent limit of 128 physical levels.
pub const MAX_KEY_SIZE: usize = format::INTERNAL_KEY - 16;
/// Bytes at the start of each database file that hold the two copies of its
/// header. [Options::data_file_bytes] and [Options::log_file_bytes] include
/// them.
pub const FILE_HEADER_BYTES: u64 = storage::DATA_START;
const _: () = assert!(storage::DATA_START == storage::LOG_START);
/// Maximum length of a value, subject to transaction and memory budgets.
pub const MAX_VALUE_SIZE: usize = format::MAX_VALUE;
