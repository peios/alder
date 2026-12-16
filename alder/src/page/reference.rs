//! Deliberately simple independent encoder for checking production output.
use super::*;

/// One entry to store in a page.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Entry<'a> {
    pub(crate) key: &'a [u8],
    pub(crate) value: &'a [u8],
    /// In a leaf, the value is an overflow descriptor. Always clear in a branch.
    pub(crate) overflow: bool,
}

/// Number of bytes a page holding `entries` would use, or `None` if they do
/// not fit. Does not require `entries` to be sorted and never panics.
pub(super) fn encoded_len(entries: &[Entry<'_>]) -> Option<usize> {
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

impl Page {
    /// Whether `entries` fit in one page. Agrees with [`Page::pack`] for every
    /// valid (strictly ascending, correctly flagged) input.
    pub(crate) fn fits(entries: &[Entry<'_>]) -> bool {
        encoded_len(entries).is_some()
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
}
