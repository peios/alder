use crate::format::Bytes;
use crate::{Error, MAX_KEY_SIZE, Result};
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

/// An ordered range of keys, optionally reversed or limited.
///
/// A prefix contains the prefix itself. A limit of zero reads no keys.
#[derive(Clone, Debug, Default)]
pub struct Scan {
    pub(crate) interval: Interval,
    pub(crate) reversed: bool,
    pub(crate) limit: Option<usize>,
}

impl Scan {
    /// All the keys in the store, in increasing byte order.
    pub fn all() -> Self {
        Self::default()
    }

    /// A single key. Unlike a prefix, this excludes all extensions of the key.
    pub fn exact(key: impl AsRef<[u8]>) -> Self {
        let key: Bytes = Arc::from(key.as_ref());
        Self {
            interval: Interval {
                low: Bound::Included(key.clone()),
                high: Bound::Included(key),
            },
            ..Self::default()
        }
    }

    /// Lower and upper key bounds independent of traversal direction.
    /// A prefix is represented by its equivalent half-open interval.
    pub fn bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        (
            self.interval.low.as_ref().map(AsRef::as_ref),
            self.interval.high.as_ref().map(AsRef::as_ref),
        )
    }

    /// Whether traversal begins at the upper bound.
    pub fn is_reversed(&self) -> bool {
        self.reversed
    }

    /// Maximum rows requested, if limited.
    pub fn row_limit(&self) -> Option<usize> {
        self.limit
    }

    /// Any bounded or half-bounded range. For example, `Scan::range("b".."d")`.
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(range: R) -> Self {
        Self::from_bounds(range.start_bound(), range.end_bound())
    }

    /// Choose inclusive or exclusive endpoints explicitly. Useful for
    /// continuing after the last key returned by a previous scan.
    ///
    /// ```
    /// use alder::Scan;
    /// use std::ops::Bound::{Excluded, Unbounded};
    /// let last: &[u8] = b"london";
    /// let rest = Scan::from_bounds(Excluded(last), Unbounded);
    /// assert_eq!(rest.bounds(), (Excluded(last), Unbounded));
    /// ```
    pub fn from_bounds<K: AsRef<[u8]>>(low: Bound<K>, high: Bound<K>) -> Self {
        let copy = |bound: Bound<K>| bound.map(|k| Bytes::from(k.as_ref()));
        Self {
            interval: Interval {
                low: copy(low),
                high: copy(high),
            },
            ..Self::default()
        }
    }

    /// Select all keys beginning with the supplied bytes.
    pub fn prefix(prefix: impl AsRef<[u8]>) -> Self {
        Self {
            interval: Interval::prefix(prefix.as_ref()),
            ..Self::default()
        }
    }

    /// Toggle iteration direction. Range endpoints keep their meaning.
    #[must_use]
    pub fn reverse(mut self) -> Self {
        self.reversed = !self.reversed;
        self
    }

    /// Stop after returning `limit` rows.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub(crate) fn internal(&self, store: &[u8]) -> Result<Interval> {
        for b in [&self.interval.low, &self.interval.high] {
            if let Bound::Included(k) | Bound::Excluded(k) = b
                && k.len() > MAX_KEY_SIZE
            {
                return Err(Error::Limit("key size"));
            }
        }
        let add = |s: &[u8]| {
            let mut buf = [0; 128];
            if let Some(k) = buf.get_mut(..store.len() + s.len()) {
                k[..store.len()].copy_from_slice(store);
                k[store.len()..].copy_from_slice(s);
                Arc::from(&*k)
            } else {
                Arc::from([store, s].concat())
            }
        };
        let (low, high) = self.bounds();
        Ok(Interval {
            low: match low {
                Bound::Unbounded => Bound::Included(Arc::from(store)),
                b => b.map(add),
            },
            high: match high {
                Bound::Unbounded => Interval::prefix_end(store),
                b => b.map(add),
            },
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Interval {
    pub(crate) low: Bound<Bytes>,
    pub(crate) high: Bound<Bytes>,
}

impl Default for Interval {
    fn default() -> Self {
        Self {
            low: Bound::Unbounded,
            high: Bound::Unbounded,
        }
    }
}

impl Interval {
    fn prefix_end(prefix: &[u8]) -> Bound<Bytes> {
        let mut high = Bound::Unbounded;
        if let Some(i) = prefix.iter().rposition(|&c| c != 255) {
            let mut end = prefix[..=i].to_vec();
            end[i] += 1;
            high = Bound::Excluded(end.into());
        }
        high
    }

    pub(crate) fn prefix(prefix: &[u8]) -> Self {
        Self {
            low: Bound::Included(Arc::from(prefix)),
            high: Self::prefix_end(prefix),
        }
    }

    pub(crate) fn bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        (
            self.low.as_ref().map(AsRef::as_ref),
            self.high.as_ref().map(AsRef::as_ref),
        )
    }

    pub(crate) fn empty(&self) -> bool {
        use Bound::*;
        match self.bounds() {
            (Unbounded, _) | (_, Unbounded) => false,
            (Included(a), Included(b)) => a > b,
            (Included(a) | Excluded(a), Included(b) | Excluded(b)) => a >= b,
        }
    }

    pub(crate) fn before(&self, key: &[u8]) -> bool {
        match self.bounds().0 {
            Bound::Unbounded => false,
            Bound::Included(x) => key < x,
            Bound::Excluded(x) => key <= x,
        }
    }

    pub(crate) fn after(&self, key: &[u8]) -> bool {
        match self.bounds().1 {
            Bound::Unbounded => false,
            Bound::Included(x) => key > x,
            Bound::Excluded(x) => key >= x,
        }
    }

    pub(crate) fn advance(&mut self, last: Bytes, reverse: bool) {
        if reverse {
            self.high = Bound::Excluded(last)
        } else {
            self.low = Bound::Excluded(last)
        }
    }

    pub(crate) fn through(&self, last: Bytes, reverse: bool) -> Self {
        let mut clipped = self.clone();
        if reverse {
            clipped.low = Bound::Included(last)
        } else {
            clipped.high = Bound::Included(last)
        }
        clipped
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prefix_matches_bytes() {
        for p in [&[][..], b"a", b"a\xff", b"\xff\xff", b"\0"] {
            let view = Scan::prefix(p).internal(b"db").unwrap();
            for s in [
                &[][..],
                b"a",
                b"a\xff",
                b"a\xff\xff",
                b"b",
                b"\0",
                b"\xff\xff\xff",
            ] {
                let key = [b"db".as_slice(), s].concat();
                assert_eq!(!view.before(&key) && !view.after(&key), s.starts_with(p));
            }
            assert!(view.before(b"da\xff") && view.after(b"dc"));
        }
    }
}
