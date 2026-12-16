//! Each key starts with a 16-bit, big-endian index number. Zero is the
//! primary index. The maximum number is reserved as an upper scan bound.
//! A unique secondary stores its primary key in the value. A non-unique
//! secondary appends it to the key, naturally ordering equal-key results.
use crate::{Entries, Error, Record, Result, Scan};
use alder::{MAX_KEY_SIZE, MAX_VALUE_SIZE};
use std::collections::BTreeSet;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

/// A named secondary ordering. A scalar index emits one key per record.
/// A multi-valued index can also skip records or include projected data.
pub struct Index<R> {
    pub(crate) name: &'static str,
    pub(crate) extractor: Extract<R>,
    unique: bool,
    width: Option<u16>,
}

pub(crate) enum Extract<R> {
    Scalar(fn(&R) -> Vec<u8>),
    Many(fn(&R, &mut Entries<'_>) -> Result<()>),
}

impl<R> Index<R> {
    /// Index one byte key per record. Several records may share that key.
    pub const fn new(name: &'static str, key: fn(&R) -> Vec<u8>) -> Self {
        Self {
            name,
            extractor: Extract::Scalar(key),
            unique: false,
            width: None,
        }
    }

    /// Emit zero or more keys with optional projection bytes. See [Entries].
    pub const fn many(name: &'static str, keys: fn(&R, &mut Entries<'_>) -> Result<()>) -> Self {
        Self {
            name,
            extractor: Extract::Many(keys),
            unique: false,
            width: None,
        }
    }

    /// Reject keys already claimed by another primary record.
    #[must_use]
    pub const fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    /// Require exactly this many key bytes. This also avoids escaping and
    /// terminating the key in a non-unique index. A UUID uses 16 bytes.
    #[must_use]
    pub const fn fixed(mut self, width: u16) -> Self {
        self.width = Some(width);
        self
    }

    pub(crate) fn path(&self, position: usize) -> Path {
        Path {
            name: self.name,
            id: (position + 1) as u16,
            unique: self.unique,
            width: self.width.map(usize::from),
        }
    }
}

// One atomic catalog edit establishes both the store and its format. The
// application owns the semantic version. Function addresses are not stable.
pub(crate) fn owner<R: Record>() -> Result<String> {
    let mut digest = blake3::Hasher::new();
    if R::FORMAT.is_empty() || R::FORMAT.len() > 512 || R::INDEXES.len() >= u16::MAX as usize {
        return Err(Error::Definition("format identifier or index count"));
    }
    let mut names = BTreeSet::new();
    for idx in R::INDEXES {
        if idx.name.is_empty() || idx.name.len() > 1024 || !names.insert(idx.name) {
            return Err(Error::Definition("empty, long or repeated index name"));
        }
        if idx.width.is_some_and(|n| usize::from(n) > MAX_KEY_SIZE - 2) {
            return Err(Error::Definition("index key width"));
        }
        digest.update(&(idx.name.len() as u16).to_be_bytes());
        digest.update(idx.name.as_bytes());
        digest.update(&[
            idx.unique as u8,
            matches!(idx.extractor, Extract::Many(_)) as u8,
        ]);
        digest.update(&idx.width.unwrap_or(u16::MAX).to_be_bytes());
    }
    Ok(format!(
        "alderec/1/{}/{}",
        R::FORMAT,
        digest.finalize().to_hex()
    ))
}

pub(crate) fn primary(key: &[u8]) -> Result<Vec<u8>> {
    if key.len() > MAX_KEY_SIZE - 2 {
        return Err(Error::Limit("primary key"));
    }
    Ok([&[0, 0], key].concat())
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Path {
    pub(crate) name: &'static str,
    pub(crate) id: u16,
    pub(crate) unique: bool,
    pub(crate) width: Option<usize>,
}

pub(crate) const PRIMARY: Path = Path {
    name: "primary",
    id: 0,
    unique: true,
    width: None,
};

impl Path {
    /// Include enough of an oversized probe to compare it to any storable
    /// key, without expanding an arbitrarily large search bound.
    fn key(self, value: &[u8]) -> Vec<u8> {
        let value = &value[..value.len().min(MAX_KEY_SIZE - 1)];
        let mut key = Vec::with_capacity(value.len() + 4);
        key.extend(self.id.to_be_bytes());
        if !self.unique && self.width.is_none() {
            // The delimiter sorts before every extension, including zero.
            for &b in value {
                key.push(b);
                if b == 0 {
                    key.push(255);
                }
            }
            key.extend([0, 0]);
        } else {
            key.extend(value);
        }
        key
    }

    pub(crate) fn encode(
        self,
        primary: &[u8],
        value: &[u8],
        projection: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>)> {
        if self.width.is_some_and(|w| w != value.len()) {
            return Err(Error::Definition("index key has the wrong width"));
        }
        let mut key = self.key(value);
        if key.len() > MAX_KEY_SIZE {
            return Err(Error::Limit("encoded index key"));
        }
        if self.unique {
            if projection.len() > MAX_VALUE_SIZE - 2 - primary.len() {
                return Err(Error::Limit("unique projection"));
            }
            let mut body = Vec::with_capacity(2 + primary.len() + projection.len());
            body.extend((primary.len() as u16).to_be_bytes());
            body.extend(primary);
            body.extend(projection);
            Ok((key, body))
        } else {
            if primary.len() > MAX_KEY_SIZE - key.len() || projection.len() > MAX_VALUE_SIZE {
                return Err(Error::Limit("index entry"));
            }
            key.extend(primary);
            Ok((key, projection.to_vec()))
        }
    }

    /// Map bounds on a *logical* key to every row with that key. An
    /// excluded lower bound skips the entire equal group. A bound on part
    /// of a fixed key sorts before every full key with that prefix.
    fn bound(self, b: Bound<&[u8]>, lower: bool) -> Bound<Vec<u8>> {
        let v = match b {
            Unbounded if lower => return Included(self.id.to_be_bytes().to_vec()),
            Unbounded => return Excluded((self.id + 1).to_be_bytes().to_vec()),
            Included(v) | Excluded(v) => v,
        };
        let mut after = matches!(b, Excluded(_)) == lower;
        let probe = if let Some(w) = self.width.filter(|_| !self.unique) {
            if v.len() != w {
                after = v.len() > w;
            }
            &v[..w.min(v.len())]
        } else {
            v
        };
        let mut key = self.key(probe);
        if key.len() > MAX_KEY_SIZE {
            // A stored key can equal the truncated prefix but cannot
            // extend it. The original bound falls just after that prefix
            // for both inclusive and exclusive comparisons.
            key.truncate(MAX_KEY_SIZE);
            return if lower { Excluded(key) } else { Included(key) };
        }
        if self.unique {
            return b.map(|_| key);
        }
        if after {
            // There is always a successor because the index number cannot be 65535.
            while key.last() == Some(&255) {
                key.pop();
            }
            *key.last_mut().unwrap() += 1;
        }
        if lower { Included(key) } else { Excluded(key) }
    }

    pub(crate) fn scan(self, requested: &Scan) -> Scan {
        let (start, end) = requested.bounds();
        let mut scan = Scan::from_bounds(self.bound(start, true), self.bound(end, false));
        if requested.is_reversed() {
            scan = scan.reverse()
        }
        if let Some(n) = requested.row_limit() {
            scan = scan.limit(n)
        }
        scan
    }

    /// Split a non-unique key in place and return the primary key.
    pub(crate) fn split(self, key: &mut Vec<u8>) -> Result<Vec<u8>> {
        let bad = || Error::Inconsistent(self.name);
        if let Some(width) = self.width {
            if key.len() < width {
                return Err(bad());
            }
            return Ok(key.split_off(width));
        }
        let mut at = 0;
        let mut len = 0;
        loop {
            let byte = *key.get(at).ok_or_else(bad)?;
            at += 1;
            if byte == 0 {
                let next = *key.get(at).ok_or_else(bad)?;
                at += 1;
                match next {
                    0 => break,
                    255 => (),
                    _ => return Err(bad()),
                }
            }
            key[len] = byte;
            len += 1;
        }
        let primary = key.split_off(at);
        key.truncate(len);
        Ok(primary)
    }
}
