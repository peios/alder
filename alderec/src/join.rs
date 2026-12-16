//! Local equality joins. Both inputs always execute on a single transaction.
//! No database lock is held during a callback.
use crate::{Error, IndexCursor, IndexEntry, Query, Record, Result, Scan};
use alder::ReadTransaction;
use std::cmp::Ordering;
use std::ops::Bound::{Excluded, Included, Unbounded};

fn precedes(a: &[u8], b: &[u8], reverse: bool) -> bool {
    a.cmp(b)
        == if reverse {
            Ordering::Greater
        } else {
            Ordering::Less
        }
}

impl<R: Record> Query<'_, R> {
    fn same_direction<S>(&self, other: &Query<'_, S>) -> Result<bool> {
        if self.scan.is_reversed() != other.scan.is_reversed() {
            return Err(Error::Query("ordered inputs must have the same direction"));
        }
        Ok(self.scan.is_reversed())
    }

    /// Stream each left entry whose index key occurs on the right, once.
    /// Both queries must run in the same direction. Duplicate right keys
    /// require no extra storage. Both limits apply before the join.
    pub fn matching<'t, S: Record>(
        &self,
        tx: &'t ReadTransaction,
        right: &Query<'_, S>,
    ) -> Result<Matches<'t>> {
        self.membership(tx, right, true)
    }

    /// As [Self::matching], keeping left entries whose key is absent instead.
    pub fn without<'t, S: Record>(
        &self,
        tx: &'t ReadTransaction,
        right: &Query<'_, S>,
    ) -> Result<Matches<'t>> {
        self.membership(tx, right, false)
    }

    fn membership<'t, S: Record>(
        &self,
        tx: &'t ReadTransaction,
        right: &Query<'_, S>,
        present: bool,
    ) -> Result<Matches<'t>> {
        Ok(Matches {
            reverse: self.same_direction(right)?,
            left: self.entries(tx)?,
            right: right.keys(tx)?,
            next: None,
            present,
            done: false,
        })
    }

    /// Visit all pairs with equal index keys in left order, then right order.
    /// Good for two broad scans in the same direction. Both input limits
    /// apply before the join. At most one group of matching right entries
    /// is buffered. The charge includes entry data and a per-entry allowance,
    /// excluding the two cursors and current rows.
    ///
    /// On an error the visitor may already have seen earlier pairs. A
    /// visitor must not assume successful completion until this call returns.
    pub fn merge_join<S: Record>(
        &self,
        tx: &ReadTransaction,
        right: &Query<'_, S>,
        group_bytes: usize,
        mut visit: impl FnMut(&IndexEntry, &IndexEntry) -> Result<()>,
    ) -> Result<u64> {
        let reverse = self.same_direction(right)?;
        let mut right = right.entries(tx)?;
        let mut next = None::<IndexEntry>;
        let mut group = Vec::<IndexEntry>::new();
        let mut total = 0u64;
        for left in self.entries(tx)? {
            let left = left?;
            if group.first().is_none_or(|e| e.key != left.key) {
                group.clear();
                let mut remaining = group_bytes;
                loop {
                    if next.is_none() {
                        next = right.next().transpose()?;
                    }
                    let Some(candidate) = next.as_ref() else {
                        break;
                    };
                    if precedes(&left.key, &candidate.key, reverse) {
                        break;
                    }
                    let entry = next.take().unwrap();
                    if entry.key == left.key {
                        remaining = remaining
                            .checked_sub(entry.charge())
                            .ok_or(Error::Limit("right join group"))?;
                        group.push(entry);
                    }
                }
            }
            if group.is_empty() && next.is_none() {
                break;
            }
            for matched in &group {
                visit(&left, matched)?;
                total = total
                    .checked_add(1)
                    .ok_or(Error::Limit("join result count"))?;
            }
        }
        Ok(total)
    }

    /// Probe the right index separately for each left key. Useful for a
    /// small left input or very large duplicate groups. No group buffer is
    /// needed. Right bounds and direction are honoured. A global right limit
    /// would require scanning unrelated keys and is rejected.
    pub fn lookup_join<S: Record>(
        &self,
        tx: &ReadTransaction,
        right: &Query<'_, S>,
        mut visit: impl FnMut(&IndexEntry, &IndexEntry) -> Result<()>,
    ) -> Result<u64> {
        if right.scan.row_limit().is_some() {
            return Err(Error::Query("right-hand limit requires an ordered merge"));
        }
        // Validate even if the left stream turns out to be empty.
        drop(right.entries(tx)?);
        let (lower, upper) = right.scan.bounds();
        let mut total = 0u64;
        for left in self.entries(tx)? {
            let left = left?;
            let key = left.key.as_slice();
            let low = match lower {
                Included(b) => key >= b,
                Excluded(b) => key > b,
                Unbounded => true,
            };
            let high = match upper {
                Included(b) => key <= b,
                Excluded(b) => key < b,
                Unbounded => true,
            };
            if !low || !high {
                continue;
            }
            let mut probe = Scan::exact(key);
            if right.scan.is_reversed() {
                probe = probe.reverse();
            }
            for matched in right.clone().select(probe).entries(tx)? {
                visit(&left, &matched?)?;
                total = total
                    .checked_add(1)
                    .ok_or(Error::Limit("join result count"))?;
            }
        }
        Ok(total)
    }
}

/// A streaming membership or exclusion test. The right side contributes
/// only the presence of a key.
pub struct Matches<'t> {
    left: IndexCursor<'t>,
    right: IndexCursor<'t>,
    next: Option<IndexEntry>,
    reverse: bool,
    present: bool,
    done: bool,
}

impl Matches<'_> {
    fn advance(&mut self) -> Result<Option<IndexEntry>> {
        for left in &mut self.left {
            let left = left?;
            loop {
                if self.next.is_none() {
                    self.next = self.right.next().transpose()?;
                }
                match &self.next {
                    Some(e) if precedes(&e.key, &left.key, self.reverse) => self.next = None,
                    None if self.present => return Ok(None),
                    _ => break,
                }
            }
            if self
                .next
                .as_ref()
                .is_some_and(|entry| entry.key == left.key)
                == self.present
            {
                return Ok(Some(left));
            }
        }
        Ok(None)
    }
}

impl Iterator for Matches<'_> {
    type Item = Result<IndexEntry>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let result = self.advance();
        self.done = !matches!(result, Ok(Some(_)));
        result.transpose()
    }
}

impl std::iter::FusedIterator for Matches<'_> {}
