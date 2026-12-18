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

mod edit;
#[cfg(test)]
mod reference;
#[cfg(test)]
pub(crate) use reference::Entry;

use std::cmp::Ordering;
use std::fmt;

/// Size of every page in bytes.
pub(crate) const SIZE: usize = 4096;
/// Smallest allocation for a resident page, including all of its slots.
pub(crate) const ALLOCATION_UNIT: usize = 128;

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

/// A validated, canonical page. New pages carry the entire disk image.
/// Immutable cache entries can omit a suffix of the checked zero padding.
#[derive(Clone)]
pub(crate) struct Page<B: ?Sized = [u8; SIZE]> {
    bytes: B,
}

/// The same slots and records, whether or not the padding is resident.
pub(crate) type View = Page<[u8]>;

impl std::ops::Deref for Page {
    type Target = View;
    fn deref(&self) -> &View {
        self
    }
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

fn read_u16(bytes: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([bytes[at], bytes[at + 1]])
}

fn write_u16(bytes: &mut [u8; SIZE], at: usize, value: u16) {
    bytes[at..at + 2].copy_from_slice(&value.to_le_bytes());
}

impl Page {
    /// Whether `entries` with split keys fit in one page. Agrees with
    /// [Page::pack_split] for every valid input.
    pub(crate) fn fits_split(entries: &[SplitEntry<'_>]) -> bool {
        encoded_len_split(entries).is_some()
    }

    /// The encoded size of [Page::pack_split], if `entries` fit.
    pub(crate) fn split_len(entries: &[SplitEntry<'_>]) -> Option<usize> {
        encoded_len_split(entries)
    }

    /// Encodes `entries` with split keys as a canonical page. Produces the
    /// same bytes are produced regardless of how each key is divided.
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

    /// Validates `bytes` as a canonical page. Never panics.
    #[cfg(test)]
    pub(crate) fn parse(bytes: [u8; SIZE]) -> Option<Page> {
        Self::validate(&bytes)?;
        Some(Self { bytes })
    }

    // Keep the full-page staging buffer out of recursive tree walks.
    #[inline(never)]
    pub(crate) fn load<E>(
        read: impl FnOnce(&mut [u8; SIZE]) -> Result<(), E>,
    ) -> Result<Option<Box<View>>, E> {
        let mut frame = Self { bytes: [0; SIZE] };
        read(&mut frame.bytes)?;
        Ok(Self::validate(&frame.bytes).map(|_| frame.compact()))
    }

    fn validate(bytes: &[u8; SIZE]) -> Option<()> {
        if bytes[..4] != MAGIC || bytes[4] != VERSION {
            return None;
        }
        let kind = match bytes[5] {
            KIND_LEAF => Kind::Leaf,
            KIND_BRANCH => Kind::Branch,
            _ => return None,
        };
        let count = usize::from(read_u16(bytes, 6));
        let prefix_len = usize::from(read_u16(bytes, 8));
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
            let key_end = read_u16(bytes, slot);
            let val_end = read_u16(bytes, slot + 2);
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
        if bytes[start..] != [0; SIZE][start..] {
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
        Some(())
    }

    /// The canonical page image.
    pub(crate) fn bytes(&self) -> &[u8; SIZE] {
        &self.bytes
    }

    /// Edit a fixed-width value in an owned copy, preserving every slot.
    pub(crate) fn value_mut(&mut self, index: usize) -> &mut [u8] {
        let range = self.key_end(index)..self.val_end(index);
        &mut self.bytes[range]
    }
}

/// Takes ownership of a rounded page prefix. The holder can place it at the
/// end of a larger unsized allocation instead of boxing it separately.
pub(crate) trait Holder {
    type Output: ?Sized;
    fn hold<const N: usize>(self, page: Page<[u8; N]>) -> Box<Self::Output>;
}

struct Alone;

impl Holder for Alone {
    type Output = View;
    fn hold<const N: usize>(self, page: Page<[u8; N]>) -> Box<View> {
        Box::new(page)
    }
}

impl View {
    /// Recreate the checked full image before changing any field or slot.
    pub(crate) fn expand(&self) -> Page {
        let mut bytes = [0; SIZE];
        bytes[..self.bytes.len()].copy_from_slice(&self.bytes);
        Page { bytes }
    }

    /// The used bytes rounded up to the allocation unit. For a compact
    /// view this is exactly its resident length.
    pub(crate) fn allocation(&self) -> usize {
        self.used().next_multiple_of(ALLOCATION_UNIT)
    }

    /// Only the allocation is rounded. Even on a miss, validate the entire
    /// block (including its padding) before constructing a shorter view.
    pub(crate) fn compact(&self) -> Box<View> {
        self.compact_into(Alone)
    }

    /// Copy the rounded prefix into an allocation built by `holder`.
    pub(crate) fn compact_into<H: Holder>(&self, holder: H) -> Box<H::Output> {
        // One frame per size, so only the selected temporary is ever on
        // the stack, even without optimisation, and never in the caller's.
        #[inline(never)]
        fn first<const N: usize, H: Holder>(bytes: &[u8], holder: H) -> Box<H::Output> {
            holder.hold(Page::<[u8; N]> {
                bytes: *bytes.first_chunk().unwrap(),
            })
        }
        // Coerce a fixed array to the slice-backed View. The original page
        // stays where it is and only the rounded prefix is allocated.
        macro_rules! sizes {
            ($($n:literal),+ $(,)?) => {
                match self.allocation() {
                    $($n => first::<$n, H>(&self.bytes, holder),)+
                    _ => unreachable!("invalid page allocation"),
                }
            };
        }
        sizes!(
            128, 256, 384, 512, 640, 768, 896, 1024, 1152, 1280, 1408, 1536, 1664, 1792, 1920,
            2048, 2176, 2304, 2432, 2560, 2688, 2816, 2944, 3072, 3200, 3328, 3456, 3584, 3712,
            3840, 3968, 4096,
        )
    }

    /// Replace a compact image in place when `page` needs exactly the same
    /// allocation. Returns false, leaving `self` unchanged, otherwise.
    pub(crate) fn overwrite(&mut self, page: &View) -> bool {
        let n = self.bytes.len();
        if n != page.allocation() {
            return false;
        }
        self.bytes.copy_from_slice(&page.bytes[..n]);
        true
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
    pub(crate) fn used(&self) -> usize {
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

    /// Borrow a whole record, with the common prefix kept separate.
    pub(crate) fn entry(&self, index: usize) -> SplitEntry<'_> {
        self.check(index);
        let split = self.key_end(index);
        let end = read_u16(&self.bytes, HEADER + SLOT * index + 2);
        SplitEntry {
            key_head: self.prefix(),
            key_tail: &self.bytes[self.entry_start(index)..split],
            value: &self.bytes[split..usize::from(end & OFFSET_MASK)],
            overflow: end & OVERFLOW != 0,
        }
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
mod tests;
