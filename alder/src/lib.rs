//! Alder, embedded transactional storage for ordered byte keys.
//!
//! This crate is under active development. Do not use it for irreplaceable data.

#![deny(unsafe_code)]

mod device;
mod error;
#[cfg(test)]
mod fault;
mod format;
mod history;
mod page;
mod pager;
mod range;
mod redo;
mod storage;
mod tree;

pub use error::{Error, Result};
pub use range::Scan;

/// Maximum length of an application key, excluding the internal store identity.
pub const MAX_KEY_SIZE: usize = format::INTERNAL_KEY - 16;
/// Maximum length of a value, subject to transaction and memory budgets.
pub const MAX_VALUE_SIZE: usize = format::MAX_VALUE;
