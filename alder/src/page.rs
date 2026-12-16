//! Canonical immutable 4 KiB slotted pages.
//!
//! A page holds up to a few hundred entries in strictly ascending key order.
//! Leaf and branch pages share one layout. In a leaf, an entry's overflow flag
//! means that its value is an opaque descriptor of a value stored elsewhere.
//! In a branch, keys are the minimum keys of children, values are opaque child
//! descriptors and the overflow flag is always clear.
//!
//! The page carries no digest: the reference that names a page authenticates
//! its bytes. The decoder instead accepts exactly one byte image for each
//! sequence of entries, so equal contents always produce equal bytes.
//!
//! # Format, version 1
//!
//! All integers are little-endian.
//!
//! | Offset          | Size       | Field                                          |
//! |-----------------|------------|------------------------------------------------|
//! | 0               | 4          | magic `ALDP`                                   |
//! | 4               | 1          | format version, `1`                            |
//! | 5               | 1          | kind: `0` leaf, `1` branch                     |
//! | 6               | 2          | entry count `n`                                |
//! | 8               | 2          | shared prefix length `p`                       |
//! | 10              | `4n`       | slots                                          |
//! | `10 + 4n`       | `p`        | shared prefix                                  |
//! | `10 + 4n + p`   | variable   | records: suffix then value, in slot order      |
//! | end of records  | remainder  | zero padding up to 4096                        |
//!
//! Each slot holds two cumulative end offsets, measured from the start of the
//! page: `key_end: u16`, where the entry's key suffix ends, and `val_end: u16`,
//! where its value ends. Bit 15 of `val_end` is the overflow flag. Entry `i`
//! starts where entry `i - 1`'s value ends, or after the prefix for entry 0.
//! Records therefore cannot overlap or leave gaps.
//!
//! The decoder accepts a page only if all of the following hold:
//!
//! * magic and version match and the kind is `0` or `1`;
//! * the header, slots and prefix fit in the page;
//! * for every slot, bits 13 to 15 of `key_end` and bits 13 and 14 of
//!   `val_end` are clear, and `start <= key_end <= val_end <= 4096`;
//! * no branch slot has the overflow flag set;
//! * every byte after the last record is zero;
//! * full keys (prefix followed by suffix) are strictly ascending;
//! * the prefix is the longest common prefix of all keys: it is empty when the
//!   page is empty, it is the whole key when there is one entry, and the first
//!   and last suffixes do not begin with the same byte when there are more.
//!
//! The per-entry overhead is four slot bytes; the prefix is stored once.

use std::cmp::Ordering;
use std::fmt;

/// Size of every page in bytes.
pub(crate) const SIZE: usize = 4096;

const MAGIC: [u8; 4] = *b"ALDP";
const VERSION: u8 = 1;
const HEADER: usize = 10;
const SLOT: usize = 4;
const OVERFLOW: u16 = 0x8000;
/// Bits that may be set in an offset; `SIZE` itself needs bit 12.
const OFFSET_MASK: u16 = 0x1fff;

const KIND_LEAF: u8 = 0;
const KIND_BRANCH: u8 = 1;

/// Whether a page holds tree leaves or routing entries.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Leaf,
    Branch,
}

/// One entry to store in a page.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Entry<'a> {
    pub(crate) key: &'a [u8],
    pub(crate) value: &'a [u8],
    /// In a leaf, the value is an overflow descriptor. Always clear in a branch.
    pub(crate) overflow: bool,
}

/// One entry whose key is split across two borrowed slices (`key_head` then
/// `key_tail`), allowing repacking directly from an existing page without
/// materialising full keys.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct SplitEntry<'a> {
    pub(crate) key_head: &'a [u8],
    pub(crate) key_tail: &'a [u8],
    pub(crate) value: &'a [u8],
    /// In a leaf, the value is an overflow descriptor. Always clear in a branch.
    pub(crate) overflow: bool,
}

impl SplitEntry<'_> {
    fn key_len(&self) -> Option<usize> {
        self.key_head.len().checked_add(self.key_tail.len())
    }
}

/// A validated, canonical, immutable page image.
#[derive(Clone)]
pub(crate) struct Page {
    bytes: [u8; SIZE],
}

impl fmt::Debug for Page {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Page")
            .field("kind", &self.kind())
            .field("len", &self.len())
            .field("prefix_len", &self.prefix_len())
            .field("used", &self.used())
            .finish()
    }
}

/// Length of the longest common prefix of `a` and `b`.
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

fn cmp_parts<'a, 'b>(
    mut a1: &'a [u8],
    mut a2: &'a [u8],
    mut b1: &'b [u8],
    mut b2: &'b [u8],
) -> Ordering {
    if a2.is_empty() && b2.is_empty() {
        return a1.cmp(b1);
    }
    if a1.len() == b1.len() && std::ptr::eq(a1.as_ptr(), b1.as_ptr()) {
        return a2.cmp(b2);
    }
    loop {
        if a1.is_empty() {
            if a2.is_empty() {
                return if b1.is_empty() && b2.is_empty() {
                    Ordering::Equal
                } else {
                    Ordering::Less
                };
            }
            a1 = a2;
            a2 = &[];
        }
        if b1.is_empty() {
            if b2.is_empty() {
                return Ordering::Greater;
            }
            b1 = b2;
            b2 = &[];
        }
        let n = a1.len().min(b1.len());
        match a1[..n].cmp(&b1[..n]) {
            Ordering::Equal => {
                a1 = &a1[n..];
                b1 = &b1[n..];
            }
            ord => return ord,
        }
    }
}

fn common_prefix_parts<'a, 'b>(
    mut a1: &'a [u8],
    mut a2: &'a [u8],
    mut b1: &'b [u8],
    mut b2: &'b [u8],
) -> usize {
    if a2.is_empty() && b2.is_empty() {
        return common_prefix(a1, b1);
    }
    if a1.len() == b1.len() && std::ptr::eq(a1.as_ptr(), b1.as_ptr()) {
        return a1.len() + common_prefix(a2, b2);
    }
    let mut matched = 0;
    loop {
        if a1.is_empty() {
            if a2.is_empty() {
                return matched;
            }
            a1 = a2;
            a2 = &[];
        }
        if b1.is_empty() {
            if b2.is_empty() {
                return matched;
            }
            b1 = b2;
            b2 = &[];
        }
        let n = a1.len().min(b1.len());
        let eq = common_prefix(&a1[..n], &b1[..n]);
        matched += eq;
        if eq < n {
            return matched;
        }
        a1 = &a1[n..];
        b1 = &b1[n..];
    }
}

fn copy_parts_prefix(head: &[u8], tail: &[u8], len: usize, dst: &mut [u8]) {
    let from_head = len.min(head.len());
    dst[..from_head].copy_from_slice(&head[..from_head]);
    let from_tail = len - from_head;
    if from_tail > 0 {
        dst[from_head..].copy_from_slice(&tail[..from_tail]);
    }
}

fn copy_parts_from(head: &[u8], tail: &[u8], start: usize, dst: &mut [u8]) {
    if start < head.len() {
        let head_rest = &head[start..];
        dst[..head_rest.len()].copy_from_slice(head_rest);
        dst[head_rest.len()..].copy_from_slice(tail);
    } else {
        dst.copy_from_slice(&tail[start - head.len()..]);
    }
}

/// Number of bytes a page holding `entries` would use, or `None` if they do
/// not fit. Does not require `entries` to be sorted and never panics.
fn encoded_len(entries: &[Entry<'_>]) -> Option<usize> {
    let prefix = match entries {
        [] => 0,
        [only] => only.key.len(),
        [first, .., last] => common_prefix(first.key, last.key),
    };
    let mut total = HEADER.checked_add(prefix)?;
    if total > SIZE {
        return None;
    }
    for entry in entries {
        // Unsorted input may have a key shorter than the prefix.
        let suffix = entry.key.len().saturating_sub(prefix);
        total = total
            .checked_add(SLOT)?
            .checked_add(suffix)?
            .checked_add(entry.value.len())?;
        if total > SIZE {
            return None;
        }
    }
    Some(total)
}

fn encoded_len_split(entries: &[SplitEntry<'_>]) -> Option<usize> {
    let prefix = match entries {
        [] => 0,
        [only] => only.key_len()?,
        [first, .., last] => {
            common_prefix_parts(first.key_head, first.key_tail, last.key_head, last.key_tail)
        }
    };
    let mut total = HEADER.checked_add(prefix)?;
    if total > SIZE {
        return None;
    }
    for entry in entries {
        let suffix = entry.key_len()?.saturating_sub(prefix);
        total = total
            .checked_add(SLOT)?
            .checked_add(suffix)?
            .checked_add(entry.value.len())?;
        if total > SIZE {
            return None;
        }
    }
    Some(total)
}

fn read_u16(bytes: &[u8; SIZE], at: usize) -> u16 {
    u16::from_le_bytes([bytes[at], bytes[at + 1]])
}

fn write_u16(bytes: &mut [u8; SIZE], at: usize, value: u16) {
    bytes[at..at + 2].copy_from_slice(&value.to_le_bytes());
}

fn shift_slot(
    dst: &mut [u8; SIZE],
    src: &[u8; SIZE],
    dst_index: usize,
    src_index: usize,
    delta: isize,
) {
    let src_slot = HEADER + SLOT * src_index;
    let dst_slot = HEADER + SLOT * dst_index;
    let key_end = read_u16(src, src_slot);
    let raw_val = read_u16(src, src_slot + 2);
    let flag = raw_val & OVERFLOW;
    let val_end = raw_val & OFFSET_MASK;
    write_u16(dst, dst_slot, key_end.wrapping_add_signed(delta as i16));
    write_u16(
        dst,
        dst_slot + 2,
        val_end.wrapping_add_signed(delta as i16) | flag,
    );
}

impl Page {
    /// Whether `entries` fit in one page. Agrees with [`Page::pack`] for every
    /// valid (strictly ascending, correctly flagged) input.
    pub(crate) fn fits(entries: &[Entry<'_>]) -> bool {
        encoded_len(entries).is_some()
    }

    /// Whether `entries` with split keys fit in one page. Agrees with
    /// [`Page::fits`] and [`Page::pack_split`] for every valid input.
    pub(crate) fn fits_split(entries: &[SplitEntry<'_>]) -> bool {
        encoded_len_split(entries).is_some()
    }

    /// Encodes `entries` with split keys as a canonical page. Produces the
    /// exact same bytes as [`Page::pack`] on concatenated keys.
    pub(crate) fn pack_split(kind: Kind, entries: &[SplitEntry<'_>]) -> Option<Page> {
        encoded_len_split(entries)?;
        if entries.windows(2).any(|w| {
            cmp_parts(w[0].key_head, w[0].key_tail, w[1].key_head, w[1].key_tail) != Ordering::Less
        }) {
            return None;
        }
        if kind == Kind::Branch && entries.iter().any(|e| e.overflow) {
            return None;
        }
        let prefix_len = match entries {
            [] => 0,
            [only] => only.key_len()?,
            [first, .., last] => {
                common_prefix_parts(first.key_head, first.key_tail, last.key_head, last.key_tail)
            }
        };

        let mut bytes = [0u8; SIZE];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4] = VERSION;
        bytes[5] = match kind {
            Kind::Leaf => KIND_LEAF,
            Kind::Branch => KIND_BRANCH,
        };
        write_u16(&mut bytes, 6, entries.len() as u16);
        write_u16(&mut bytes, 8, prefix_len as u16);
        let mut at = HEADER + SLOT * entries.len();
        if let Some(first) = entries.first() {
            copy_parts_prefix(
                first.key_head,
                first.key_tail,
                prefix_len,
                &mut bytes[at..at + prefix_len],
            );
            at += prefix_len;
        }
        for (i, entry) in entries.iter().enumerate() {
            let suffix_len = entry.key_len()? - prefix_len;
            copy_parts_from(
                entry.key_head,
                entry.key_tail,
                prefix_len,
                &mut bytes[at..at + suffix_len],
            );
            at += suffix_len;
            let key_end = at as u16;
            bytes[at..at + entry.value.len()].copy_from_slice(entry.value);
            at += entry.value.len();
            let flag = if entry.overflow { OVERFLOW } else { 0 };
            let slot = HEADER + SLOT * i;
            write_u16(&mut bytes, slot, key_end);
            write_u16(&mut bytes, slot + 2, at as u16 | flag);
        }
        Some(Page { bytes })
    }

    /// Encodes `entries` as a page. Returns `None` if they do not fit, are not
    /// in strictly ascending key order, or if a branch entry has the overflow
    /// flag set.
    pub(crate) fn pack(kind: Kind, entries: &[Entry<'_>]) -> Option<Page> {
        encoded_len(entries)?;
        if entries.windows(2).any(|w| w[0].key >= w[1].key) {
            return None;
        }
        if kind == Kind::Branch && entries.iter().any(|e| e.overflow) {
            return None;
        }
        let prefix = match entries {
            [] => &[][..],
            [only] => only.key,
            [first, .., last] => &first.key[..common_prefix(first.key, last.key)],
        };

        let mut bytes = [0u8; SIZE];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4] = VERSION;
        bytes[5] = match kind {
            Kind::Leaf => KIND_LEAF,
            Kind::Branch => KIND_BRANCH,
        };
        // Both fit in u16: the encoded length is at most SIZE.
        write_u16(&mut bytes, 6, entries.len() as u16);
        write_u16(&mut bytes, 8, prefix.len() as u16);
        let mut at = HEADER + SLOT * entries.len();
        bytes[at..at + prefix.len()].copy_from_slice(prefix);
        at += prefix.len();
        for (i, entry) in entries.iter().enumerate() {
            let suffix = &entry.key[prefix.len()..];
            bytes[at..at + suffix.len()].copy_from_slice(suffix);
            at += suffix.len();
            let key_end = at as u16;
            bytes[at..at + entry.value.len()].copy_from_slice(entry.value);
            at += entry.value.len();
            let flag = if entry.overflow { OVERFLOW } else { 0 };
            let slot = HEADER + SLOT * i;
            write_u16(&mut bytes, slot, key_end);
            write_u16(&mut bytes, slot + 2, at as u16 | flag);
        }
        Some(Page { bytes })
    }

    /// Validates `bytes` as a canonical page. Never panics.
    pub(crate) fn parse(bytes: [u8; SIZE]) -> Option<Page> {
        if bytes[..4] != MAGIC || bytes[4] != VERSION {
            return None;
        }
        let kind = match bytes[5] {
            KIND_LEAF => Kind::Leaf,
            KIND_BRANCH => Kind::Branch,
            _ => return None,
        };
        let count = usize::from(read_u16(&bytes, 6));
        let prefix_len = usize::from(read_u16(&bytes, 8));
        let slots_end = HEADER + SLOT * count;
        let records = slots_end + prefix_len;
        if records > SIZE {
            return None;
        }
        if count == 0 && prefix_len != 0 {
            return None;
        }

        let mut start = records;
        // Range of the previous entry's suffix.
        let mut previous: Option<(usize, usize)> = None;
        let mut first_suffix = (records, records);
        for i in 0..count {
            let slot = HEADER + SLOT * i;
            let key_end = read_u16(&bytes, slot);
            let val_end = read_u16(&bytes, slot + 2);
            if key_end & !OFFSET_MASK != 0 || val_end & !(OFFSET_MASK | OVERFLOW) != 0 {
                return None;
            }
            if kind == Kind::Branch && val_end & OVERFLOW != 0 {
                return None;
            }
            let key_end = usize::from(key_end);
            let val_end = usize::from(val_end & OFFSET_MASK);
            if !(start <= key_end && key_end <= val_end && val_end <= SIZE) {
                return None;
            }
            // Keys share the prefix, so suffix order is key order.
            let suffix = (start, key_end);
            if let Some((ps, pe)) = previous {
                if bytes[ps..pe] >= bytes[suffix.0..suffix.1] {
                    return None;
                }
            } else {
                first_suffix = suffix;
            }
            previous = Some(suffix);
            start = val_end;
        }
        if bytes[start..].iter().any(|&b| b != 0) {
            return None;
        }
        // The prefix must be the longest common prefix of all keys.
        match (count, previous) {
            (1, Some((s, e))) if s != e => return None,
            (2.., Some((ls, le))) => {
                let (fs, fe) = first_suffix;
                // Strict order guarantees the last suffix is non-empty.
                if fs != fe && le > ls && bytes[fs] == bytes[ls] {
                    return None;
                }
            }
            _ => {}
        }
        Some(Page { bytes })
    }

    /// The canonical page image.
    pub(crate) fn bytes(&self) -> &[u8; SIZE] {
        &self.bytes
    }

    pub(crate) fn kind(&self) -> Kind {
        if self.bytes[5] == KIND_BRANCH {
            Kind::Branch
        } else {
            Kind::Leaf
        }
    }

    pub(crate) fn len(&self) -> usize {
        usize::from(read_u16(&self.bytes, 6))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn prefix_len(&self) -> usize {
        usize::from(read_u16(&self.bytes, 8))
    }

    fn records_start(&self) -> usize {
        HEADER + SLOT * self.len() + self.prefix_len()
    }

    fn prefix(&self) -> &[u8] {
        let start = HEADER + SLOT * self.len();
        &self.bytes[start..start + self.prefix_len()]
    }

    /// Bytes used by the header, slots, prefix and records.
    fn used(&self) -> usize {
        match self.len() {
            0 => HEADER,
            n => self.val_end(n - 1),
        }
    }

    fn key_end(&self, index: usize) -> usize {
        usize::from(read_u16(&self.bytes, HEADER + SLOT * index))
    }

    fn val_end(&self, index: usize) -> usize {
        usize::from(read_u16(&self.bytes, HEADER + SLOT * index + 2) & OFFSET_MASK)
    }

    fn entry_start(&self, index: usize) -> usize {
        if index == 0 {
            self.records_start()
        } else {
            self.val_end(index - 1)
        }
    }

    fn check(&self, index: usize) {
        assert!(
            index < self.len(),
            "page index {index} out of range for {} entries",
            self.len()
        );
    }

    /// The key suffix of entry `index`, after the shared prefix.
    fn suffix(&self, index: usize) -> &[u8] {
        &self.bytes[self.entry_start(index)..self.key_end(index)]
    }

    /// The full key of entry `index`. Panics if `index` is out of range.
    pub(crate) fn key(&self, index: usize) -> Vec<u8> {
        let mut out = Vec::new();
        self.key_into(index, &mut out);
        out
    }

    /// Replaces the contents of `out` with the full key of entry `index`.
    /// Panics if `index` is out of range.
    pub(crate) fn key_into(&self, index: usize, out: &mut Vec<u8>) {
        self.check(index);
        let prefix = self.prefix();
        let suffix = self.suffix(index);
        out.clear();
        out.reserve(prefix.len() + suffix.len());
        out.extend_from_slice(prefix);
        out.extend_from_slice(suffix);
    }

    /// The value of entry `index`. Panics if `index` is out of range.
    pub(crate) fn value(&self, index: usize) -> &[u8] {
        self.check(index);
        &self.bytes[self.key_end(index)..self.val_end(index)]
    }

    /// Whether the value of entry `index` is an overflow descriptor. Always
    /// false in a branch. Panics if `index` is out of range.
    pub(crate) fn overflow(&self, index: usize) -> bool {
        self.check(index);
        read_u16(&self.bytes, HEADER + SLOT * index + 2) & OVERFLOW != 0
    }

    /// Compares the key of entry `index` with `key`, as
    /// `self.key(index).cmp(key)` would. Panics if `index` is out of range.
    pub(crate) fn compare(&self, index: usize, key: &[u8]) -> Ordering {
        self.check(index);
        let prefix = self.prefix();
        let split = prefix.len().min(key.len());
        match prefix.cmp(&key[..split]) {
            Ordering::Equal => self.suffix(index).cmp(&key[split..]),
            other => other,
        }
    }

    /// The key of entry `index` as its shared prefix and per-entry suffix.
    /// Panics if `index` is out of range.
    pub(crate) fn key_parts(&self, index: usize) -> (&[u8], &[u8]) {
        self.check(index);
        (self.prefix(), self.suffix(index))
    }

    /// Whether every entry has a non-overflow value and a key strictly shorter
    /// than `key_limit`.
    pub(crate) fn all_short_inline(&self, key_limit: usize) -> bool {
        let len = self.len();
        let prefix_len = self.prefix_len();
        if prefix_len >= key_limit {
            return len == 0;
        }
        let max_suffix = key_limit - prefix_len;
        let mut start = HEADER + SLOT * len + prefix_len;
        for i in 0..len {
            let slot = HEADER + SLOT * i;
            let key_end = usize::from(read_u16(&self.bytes, slot));
            let raw_val = read_u16(&self.bytes, slot + 2);
            if raw_val & OVERFLOW != 0 || key_end - start >= max_suffix {
                return false;
            }
            start = usize::from(raw_val & OFFSET_MASK);
        }
        true
    }

    /// Returns a canonical copy of this page with entry `index`'s value and
    /// overflow flag replaced, or `None` if it does not fit or is invalid.
    pub(crate) fn replace_value(&self, index: usize, value: &[u8], overflow: bool) -> Option<Page> {
        let len = self.len();
        if index >= len || (self.kind() == Kind::Branch && overflow) {
            return None;
        }
        let val_start = self.key_end(index);
        let val_end = self.val_end(index);
        let old_len = val_end - val_start;
        let used = self.used();
        let new_used = (used - old_len).checked_add(value.len())?;
        if new_used > SIZE {
            return None;
        }
        let flag = if overflow { OVERFLOW } else { 0 };
        let mut bytes = self.bytes;
        let new_val_end = val_start + value.len();
        if value.len() != old_len {
            bytes.copy_within(val_end..used, new_val_end);
            if new_used < used {
                bytes[new_used..used].fill(0);
            }
            let delta = value.len() as isize - old_len as isize;
            for j in (index + 1)..len {
                shift_slot(&mut bytes, &self.bytes, j, j, delta);
            }
        }
        bytes[val_start..new_val_end].copy_from_slice(value);
        write_u16(
            &mut bytes,
            HEADER + SLOT * index + 2,
            new_val_end as u16 | flag,
        );
        Some(Page { bytes })
    }

    /// Returns a canonical copy of this page with `(key, value, overflow)`
    /// inserted at `index` when the shared prefix stays unchanged and the new
    /// page fits. Returns `None` whenever a full repack or split is required.
    pub(crate) fn insert_with_same_prefix(
        &self,
        index: usize,
        key: &[u8],
        value: &[u8],
        overflow: bool,
    ) -> Option<Page> {
        let len = self.len();
        if len == 0 || index > len || (self.kind() == Kind::Branch && overflow) {
            return None;
        }
        let prefix = self.prefix();
        if !key.starts_with(prefix) {
            return None;
        }
        let suffix = &key[prefix.len()..];
        if index > 0 && self.suffix(index - 1) >= suffix {
            return None;
        }
        if index < len && suffix >= self.suffix(index) {
            return None;
        }
        let entry_bytes = suffix.len().checked_add(value.len())?;
        let used = self.used();
        let new_used = used.checked_add(SLOT)?.checked_add(entry_bytes)?;
        if new_used > SIZE {
            return None;
        }
        let old_prefix_start = HEADER + SLOT * len;
        let old_insert_at = if index == len {
            used
        } else {
            self.entry_start(index)
        };
        let new_prefix_start = old_prefix_start + SLOT;
        let new_insert_at = old_insert_at + SLOT;
        let new_key_end = new_insert_at + suffix.len();
        let new_val_end = new_key_end + value.len();

        let mut bytes = [0u8; SIZE];
        bytes[..6].copy_from_slice(&self.bytes[..6]);
        write_u16(&mut bytes, 6, (len + 1) as u16);
        write_u16(&mut bytes, 8, prefix.len() as u16);
        for j in 0..index {
            shift_slot(&mut bytes, &self.bytes, j, j, SLOT as isize);
        }
        let flag = if overflow { OVERFLOW } else { 0 };
        let slot = HEADER + SLOT * index;
        write_u16(&mut bytes, slot, new_key_end as u16);
        write_u16(&mut bytes, slot + 2, new_val_end as u16 | flag);
        let tail_delta = (SLOT + entry_bytes) as isize;
        for j in index..len {
            shift_slot(&mut bytes, &self.bytes, j + 1, j, tail_delta);
        }
        bytes[new_prefix_start..new_insert_at]
            .copy_from_slice(&self.bytes[old_prefix_start..old_insert_at]);
        bytes[new_insert_at..new_key_end].copy_from_slice(suffix);
        bytes[new_key_end..new_val_end].copy_from_slice(value);
        bytes[new_val_end..new_used].copy_from_slice(&self.bytes[old_insert_at..used]);
        Some(Page { bytes })
    }

    /// Returns a canonical copy of this page with entry `index` removed when
    /// the shared prefix stays unchanged (requires at least 3 entries).
    /// Returns `None` whenever a full repack is required.
    pub(crate) fn delete_with_same_prefix(&self, index: usize) -> Option<Page> {
        let len = self.len();
        if len < 3 || index >= len {
            return None;
        }
        let first = usize::from(index == 0);
        let last = if index == len - 1 { len - 2 } else { len - 1 };
        if self.suffix(first).first() == self.suffix(last).first() {
            return None;
        }
        let old_prefix_start = HEADER + SLOT * len;
        let new_prefix_start = old_prefix_start - SLOT;
        let del_start = self.entry_start(index);
        let del_end = self.val_end(index);
        let del_bytes = del_end - del_start;
        let used = self.used();
        let new_del_start = del_start - SLOT;
        let new_used = used - SLOT - del_bytes;

        let mut bytes = [0u8; SIZE];
        bytes[..6].copy_from_slice(&self.bytes[..6]);
        write_u16(&mut bytes, 6, (len - 1) as u16);
        write_u16(&mut bytes, 8, self.prefix_len() as u16);
        for j in 0..index {
            shift_slot(&mut bytes, &self.bytes, j, j, -(SLOT as isize));
        }
        let tail_delta = -((SLOT + del_bytes) as isize);
        for j in (index + 1)..len {
            shift_slot(&mut bytes, &self.bytes, j - 1, j, tail_delta);
        }
        bytes[new_prefix_start..new_del_start]
            .copy_from_slice(&self.bytes[old_prefix_start..del_start]);
        bytes[new_del_start..new_used].copy_from_slice(&self.bytes[del_end..used]);
        Some(Page { bytes })
    }

    /// Binary searches for `key`, like [`slice::binary_search`]: `Ok` with the
    /// index of an equal key, or `Err` with the index at which `key` would be
    /// inserted to keep the page sorted.
    pub(crate) fn search(&self, key: &[u8]) -> Result<usize, usize> {
        let len = self.len();
        if len == 0 {
            return Err(0);
        }
        let prefix = self.prefix();
        let split = prefix.len().min(key.len());
        match prefix.cmp(&key[..split]) {
            Ordering::Greater => return Err(0),
            Ordering::Less => return Err(len),
            Ordering::Equal => {}
        }
        let rest = &key[split..];
        let mut low = 0;
        let mut high = len;
        while low < high {
            let mid = low + (high - low) / 2;
            match self.suffix(mid).cmp(rest) {
                Ordering::Less => low = mid + 1,
                Ordering::Greater => high = mid,
                Ordering::Equal => return Ok(mid),
            }
        }
        Err(low)
    }
}

#[cfg(test)]
mod edit_tests;

#[cfg(test)]
mod tests {
    use super::*;

    type Owned = (Vec<u8>, Vec<u8>, bool);

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn bytes(&mut self, max: usize, alphabet: &[u8]) -> Vec<u8> {
            let len = self.below(max + 1);
            (0..len)
                .map(|_| alphabet[self.below(alphabet.len())])
                .collect()
        }
    }

    fn entries(owned: &[Owned]) -> Vec<Entry<'_>> {
        owned
            .iter()
            .map(|(k, v, o)| Entry {
                key: k,
                value: v,
                overflow: *o,
            })
            .collect()
    }

    fn decode(page: &Page) -> Vec<Owned> {
        (0..page.len())
            .map(|i| (page.key(i), page.value(i).to_vec(), page.overflow(i)))
            .collect()
    }

    /// Accepted bytes must be exactly what `pack` would produce.
    fn check_canonical(bytes: [u8; SIZE]) -> bool {
        match Page::parse(bytes) {
            None => false,
            Some(page) => {
                let owned = decode(&page);
                let repacked = Page::pack(page.kind(), &entries(&owned))
                    .expect("an accepted page must repack");
                assert_eq!(repacked.bytes(), &bytes, "accepted non-canonical page");
                true
            }
        }
    }

    fn random_entries(rng: &mut Rng, kind: Kind, alphabet: &[u8], target: usize) -> Vec<Owned> {
        let mut owned: Vec<Owned> = (0..target)
            .map(|_| {
                let overflow = kind == Kind::Leaf && rng.below(4) == 0;
                (rng.bytes(12, alphabet), rng.bytes(8, alphabet), overflow)
            })
            .collect();
        owned.sort_by(|a, b| a.0.cmp(&b.0));
        owned.dedup_by(|a, b| a.0 == b.0);
        while !Page::fits(&entries(&owned)) {
            owned.pop();
        }
        owned
    }

    fn sample_pages() -> Vec<Page> {
        let mut pages = vec![
            Page::pack(Kind::Leaf, &[]).unwrap(),
            Page::pack(Kind::Branch, &[]).unwrap(),
        ];
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for (kind, alphabet) in [
            (Kind::Leaf, &b"ab"[..]),
            (Kind::Branch, &b"\x00\xff"[..]),
            (Kind::Leaf, &b"abcdefgh\x00\xff"[..]),
        ] {
            for target in [1, 2, 5, 40] {
                let owned = random_entries(&mut rng, kind, alphabet, target);
                pages.push(Page::pack(kind, &entries(&owned)).unwrap());
            }
        }
        pages
    }

    fn e<'a>(key: &'a [u8], value: &'a [u8]) -> Entry<'a> {
        Entry {
            key,
            value,
            overflow: false,
        }
    }

    #[test]
    fn empty_pages() {
        for kind in [Kind::Leaf, Kind::Branch] {
            let page = Page::pack(kind, &[]).unwrap();
            assert_eq!(page.kind(), kind);
            assert!(page.is_empty());
            assert_eq!(page.search(b""), Err(0));
            assert_eq!(page.search(b"\xff"), Err(0));
            assert!(page.bytes()[HEADER..].iter().all(|&b| b == 0));
            assert!(check_canonical(*page.bytes()));
        }
        assert!(Page::fits(&[]));
    }

    #[test]
    fn round_trip_edge_keys_and_values() {
        let long = vec![0xffu8; 100];
        let input = [
            e(b"", b""),
            e(b"\x00", b""),
            e(b"\x00\x00", b"v"),
            Entry {
                key: b"\x7f",
                value: b"",
                overflow: true,
            },
            e(b"\xff", b"\x00\x00"),
            e(&long, &long),
        ];
        let page = Page::pack(Kind::Leaf, &input).unwrap();
        assert_eq!(page.len(), input.len());
        for (i, entry) in input.iter().enumerate() {
            assert_eq!(page.key(i), entry.key);
            assert_eq!(page.value(i), entry.value);
            assert_eq!(page.overflow(i), entry.overflow);
            assert_eq!(page.search(entry.key), Ok(i));
            assert_eq!(page.compare(i, entry.key), Ordering::Equal);
        }
        assert_eq!(page.search(b"\xff\x00"), Err(5));
        assert_eq!(page.search(&[0xff; 101]), Err(6));
        assert!(check_canonical(*page.bytes()));
    }

    #[test]
    fn shared_prefix_is_maximal() {
        let page = Page::pack(Kind::Leaf, &[e(b"abcx", b"1"), e(b"abcy", b"2")]).unwrap();
        assert_eq!(page.prefix(), b"abc");
        assert_eq!(page.used(), HEADER + 2 * SLOT + 3 + 4);
        let single = Page::pack(Kind::Branch, &[e(b"whole", b"c")]).unwrap();
        assert_eq!(single.prefix(), b"whole");
        assert_eq!(single.key(0), b"whole");
        assert_eq!(single.search(b"whol"), Err(0));
        assert_eq!(single.search(b"wholf"), Err(1));
        assert_eq!(single.search(b"wholea"), Err(1));
        assert_eq!(single.compare(0, b"whol"), Ordering::Greater);
        assert_eq!(single.compare(0, b"wholea"), Ordering::Less);
        assert_eq!(single.compare(0, b"x"), Ordering::Less);
        // A key equal to the prefix forces an empty first suffix.
        let page = Page::pack(Kind::Leaf, &[e(b"ab", b""), e(b"abc", b"")]).unwrap();
        assert_eq!(page.prefix(), b"ab");
        assert_eq!(page.search(b"a"), Err(0));
        assert_eq!(page.search(b"ab\x00"), Err(1));
    }

    #[test]
    fn pack_rejects_invalid_input() {
        assert!(Page::pack(Kind::Leaf, &[e(b"b", b""), e(b"a", b"")]).is_none());
        assert!(Page::pack(Kind::Leaf, &[e(b"a", b""), e(b"a", b"")]).is_none());
        let flagged = Entry {
            key: b"a",
            value: b"d",
            overflow: true,
        };
        assert!(Page::pack(Kind::Branch, &[flagged]).is_none());
        assert!(Page::pack(Kind::Leaf, &[flagged]).is_some());
        let huge = vec![0u8; SIZE];
        assert!(Page::pack(Kind::Leaf, &[e(&huge, b"")]).is_none());
        // fits may see unsorted input; it must not panic.
        let unsorted = [e(b"abcdef", b""), e(b"a", b""), e(b"abcdeg", b"")];
        assert!(Page::fits(&unsorted));
        assert!(Page::pack(Kind::Leaf, &unsorted).is_none());
    }

    #[test]
    fn exact_capacity_boundary() {
        // One entry: header + slot + key + value = SIZE.
        let room = SIZE - HEADER - SLOT;
        let key = vec![7u8; 10];
        let value = vec![9u8; room - key.len()];
        let full = [e(&key, &value)];
        assert!(Page::fits(&full));
        let page = Page::pack(Kind::Leaf, &full).unwrap();
        assert_eq!(page.used(), SIZE);
        assert_eq!(page.value(0), &value[..]);
        assert!(check_canonical(*page.bytes()));
        let over = vec![9u8; room - key.len() + 1];
        assert!(!Page::fits(&[e(&key, &over)]));
        assert!(Page::pack(Kind::Leaf, &[e(&key, &over)]).is_none());

        // Many minimal entries: an empty key then one-byte keys.
        let keys: Vec<[u8; 1]> = (0..=255u8).map(|b| [b]).collect();
        let mut many = vec![e(b"", b"")];
        many.extend(keys.iter().map(|k| e(k, b"")));
        let page = Page::pack(Kind::Leaf, &many).unwrap();
        assert_eq!(page.used(), HEADER + SLOT * 257 + 256);
        assert!(check_canonical(*page.bytes()));
    }

    #[test]
    fn fits_agrees_with_pack() {
        let mut rng = Rng(12345);
        for round in 0..2000 {
            let kind = if round % 3 == 0 {
                Kind::Branch
            } else {
                Kind::Leaf
            };
            let count = rng.below(400);
            let mut owned: Vec<Owned> = (0..count)
                .map(|_| {
                    let value = vec![0xa5; rng.below(30)];
                    (
                        rng.bytes(20, b"ab\xff"),
                        value,
                        kind == Kind::Leaf && rng.below(2) == 0,
                    )
                })
                .collect();
            owned.sort_by(|a, b| a.0.cmp(&b.0));
            owned.dedup_by(|a, b| a.0 == b.0);
            let list = entries(&owned);
            let packed = Page::pack(kind, &list);
            assert_eq!(Page::fits(&list), packed.is_some());
            if let Some(page) = packed {
                assert!(check_canonical(*page.bytes()));
                assert_eq!(decode(&page), owned);
                assert_eq!(Some(page.used()), encoded_len(&list));
            }
        }
    }

    #[test]
    fn model_search_and_compare() {
        let mut rng = Rng(0xdead_beef);
        for round in 0..300 {
            let alphabet: &[u8] = match round % 3 {
                0 => b"\x00\xff",
                1 => b"abc",
                _ => b"\x00\x01\x7f\x80\xfe\xff",
            };
            let shared = rng.bytes(4, alphabet);
            let target = rng.below(120) + 1;
            let mut owned = random_entries(&mut rng, Kind::Leaf, alphabet, target);
            for item in &mut owned {
                let mut key = shared.clone();
                key.extend_from_slice(&item.0);
                item.0 = key;
            }
            let page = Page::pack(Kind::Leaf, &entries(&owned)).unwrap();
            assert!(check_canonical(*page.bytes()));
            let keys: Vec<&[u8]> = owned.iter().map(|o| o.0.as_slice()).collect();
            let mut buffer = vec![1, 2, 3];
            for (i, item) in owned.iter().enumerate() {
                page.key_into(i, &mut buffer);
                assert_eq!(buffer, item.0);
                assert_eq!(page.value(i), &item.1[..]);
                assert_eq!(page.overflow(i), item.2);
            }
            for _ in 0..200 {
                let probe = if rng.below(2) == 0 {
                    let mut p = keys[rng.below(keys.len())].to_vec();
                    match rng.below(3) {
                        0 => {
                            p.truncate(rng.below(p.len() + 1));
                        }
                        1 => p.push(alphabet[rng.below(alphabet.len())]),
                        _ => {}
                    }
                    p
                } else {
                    rng.bytes(8, alphabet)
                };
                assert_eq!(page.search(&probe), keys.binary_search(&probe.as_slice()));
                let i = rng.below(keys.len());
                assert_eq!(page.compare(i, &probe), keys[i].cmp(probe.as_slice()));
            }
        }
    }

    #[test]
    fn pack_is_deterministic_and_canonical() {
        for page in sample_pages() {
            let owned = decode(&page);
            let again = Page::pack(page.kind(), &entries(&owned)).unwrap();
            assert_eq!(again.bytes(), page.bytes());
            assert!(check_canonical(*page.bytes()));
        }
    }

    #[test]
    #[should_panic(expected = "out of range")]
    fn out_of_range_index_panics() {
        let page = Page::pack(Kind::Leaf, &[e(b"a", b"")]).unwrap();
        page.value(1);
    }

    /// Builds raw bytes for adversarial cases.
    fn raw(kind: u8, count: u16, prefix: &[u8], slots: &[(u16, u16)], body: &[u8]) -> [u8; SIZE] {
        let mut bytes = [0u8; SIZE];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4] = VERSION;
        bytes[5] = kind;
        write_u16(&mut bytes, 6, count);
        write_u16(&mut bytes, 8, prefix.len() as u16);
        let mut at = HEADER;
        for &(k, v) in slots {
            write_u16(&mut bytes, at, k);
            write_u16(&mut bytes, at + 2, v);
            at += SLOT;
        }
        bytes[at..at + prefix.len()].copy_from_slice(prefix);
        at += prefix.len();
        bytes[at..at + body.len()].copy_from_slice(body);
        bytes
    }

    #[test]
    fn rejects_malformed_pages() {
        // Two entries, records start at 10 + 8 = 18: suffix "a", value "1",
        // suffix "b", value "2".
        let good = raw(0, 2, b"", &[(19, 20), (21, 22)], b"a1b2");
        assert!(check_canonical(good));

        let mut bad = good;
        bad[0] = b'X';
        assert!(Page::parse(bad).is_none(), "magic");
        let mut bad = good;
        bad[4] = 2;
        assert!(Page::parse(bad).is_none(), "version");
        let mut bad = good;
        bad[5] = 2;
        assert!(Page::parse(bad).is_none(), "kind");
        let mut bad = good;
        bad[SIZE - 1] = 1;
        assert!(Page::parse(bad).is_none(), "trailing padding");
        let mut bad = good;
        bad[22] = 1;
        assert!(Page::parse(bad).is_none(), "padding after records");

        let cases: [(&str, [u8; SIZE]); 14] = [
            ("order", raw(0, 2, b"", &[(19, 20), (21, 22)], b"b1a2")),
            ("duplicate", raw(0, 2, b"", &[(19, 20), (21, 22)], b"a1a2")),
            (
                "key before start",
                raw(0, 2, b"", &[(17, 20), (21, 22)], b"a1b2"),
            ),
            (
                "key after value",
                raw(0, 2, b"", &[(21, 20), (21, 22)], b"a1b2"),
            ),
            ("overlap", raw(0, 2, b"", &[(19, 20), (19, 22)], b"a1b2")),
            ("value past end", raw(0, 1, b"", &[(14, 4097)], b"")),
            (
                "reserved key bits",
                raw(0, 1, b"", &[(14 | 0x2000, 15)], b"1"),
            ),
            (
                "reserved value bits",
                raw(0, 1, b"", &[(14, 15 | 0x4000)], b"1"),
            ),
            (
                "branch overflow",
                raw(1, 1, b"", &[(14, 15 | 0x8000)], b"1"),
            ),
            (
                "non-maximal prefix, one entry",
                raw(0, 1, b"", &[(15, 15)], b"a"),
            ),
            (
                "non-maximal prefix, two entries",
                raw(0, 2, b"", &[(20, 20), (22, 22)], b"aaab"),
            ),
            ("prefix on empty page", raw(0, 0, b"a", &[], b"")),
            ("count past page", raw(0, 1100, b"", &[], b"")),
            ("prefix past page", {
                let mut b = raw(0, 0, b"", &[], b"");
                write_u16(&mut b, 8, 5000);
                b
            }),
        ];
        for (name, bytes) in cases {
            assert!(Page::parse(bytes).is_none(), "{name}");
        }
        // The flagged leaf twin of the branch case is valid.
        assert!(check_canonical(raw(0, 1, b"", &[(14, 15 | 0x8000)], b"1")));
    }

    #[test]
    fn bit_flips_never_yield_non_canonical_pages() {
        for page in sample_pages() {
            let used = page.used();
            // Every bit of the used region plus a margin of padding.
            for at in 0..(used + 16).min(SIZE) {
                for bit in 0..8 {
                    let mut bytes = *page.bytes();
                    bytes[at] ^= 1 << bit;
                    check_canonical(bytes);
                }
            }
        }
    }

    #[test]
    fn random_bodies_never_panic() {
        let mut rng = Rng(0x0123_4567_89ab_cdef);
        let mut accepted = 0;
        for round in 0..200_000 {
            let mut bytes = [0u8; SIZE];
            bytes[..4].copy_from_slice(&MAGIC);
            bytes[4] = VERSION;
            bytes[5] = (round % 2) as u8;
            let count = rng.below(4) as u16;
            write_u16(&mut bytes, 6, count);
            write_u16(&mut bytes, 8, rng.below(3) as u16);
            let records = HEADER + SLOT * usize::from(count) + 2;
            // Plausible offsets so some pages pass the structural checks.
            let mut at = HEADER;
            for _ in 0..count {
                let mut k = (records + rng.below(6)) as u16;
                if rng.below(16) == 0 {
                    k |= 0x2000;
                }
                let mut v = (records + rng.below(8)) as u16;
                if rng.below(4) == 0 {
                    v |= 0x8000;
                }
                write_u16(&mut bytes, at, k);
                write_u16(&mut bytes, at + 2, v);
                at += SLOT;
            }
            for b in &mut bytes[at..at + 10] {
                *b = b"ab\x00"[rng.below(3)];
            }
            if check_canonical(bytes) {
                accepted += 1;
            }
        }
        assert!(accepted > 0, "fuzzer never produced a valid page");
    }
}
