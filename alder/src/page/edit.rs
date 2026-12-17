//! Updates which preserve the existing shared prefix.
use super::*;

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
    /// Keep unchanged records in contiguous runs. The caller supplies strictly
    /// sorted, short inline edits and gets each previous slot or insertion
    /// point back for snapshot history. Ignore positions on a refusal.
    pub(crate) fn batch<'a>(
        &self,
        edits: impl ExactSizeIterator<Item = (&'a [u8], Option<&'a [u8]>)> + Clone,
        positions: &mut [Result<usize, usize>],
    ) -> Option<Page> {
        assert_eq!(edits.len(), positions.len());
        let mut len = self.len();
        let mut used = self.used();
        let prefix = self.prefix();
        let mut replace = true;
        for ((key, value), pos) in edits.clone().zip(positions.iter_mut()) {
            let tail = key.strip_prefix(prefix)?;
            *pos = self.search(key);
            if let Ok(i) = *pos {
                let old = self.value(i).len();
                len -= 1;
                used -= SLOT + tail.len() + old;
                replace &= value.is_some_and(|v| v.len() == old);
            } else {
                replace &= value.is_none();
            }
            if let Some(v) = value {
                len += 1;
                used += SLOT + tail.len() + v.len();
            }
        }
        if len < 2 || used > SIZE {
            return None;
        }
        if replace {
            let mut page = self.clone();
            for ((_, val), &pos) in edits.zip(positions.iter()) {
                if let (Ok(i), Some(v)) = (pos, val) {
                    page.bytes[self.key_end(i)..self.val_end(i)].copy_from_slice(v);
                }
            }
            return Some(page);
        }
        let mut bytes = [0; SIZE];
        bytes[..HEADER].copy_from_slice(&self.bytes[..HEADER]);
        write_u16(&mut bytes, 6, len as u16);
        let mut end = HEADER + SLOT * len + prefix.len();
        bytes[end - prefix.len()..end].copy_from_slice(prefix);
        let (mut src, mut dst) = (0, 0);
        for ((key, val), &pos) in edits.zip(positions.iter()) {
            let slot = pos.unwrap_or_else(|i| i);
            self.copy_range(&mut bytes, &mut end, &mut dst, src..slot);
            src = slot + usize::from(pos.is_ok());
            if let Some(v) = val {
                let tail = &key[prefix.len()..];
                let k = end + tail.len();
                bytes[end..k].copy_from_slice(tail);
                end = k + v.len();
                bytes[k..end].copy_from_slice(v);
                write_u16(&mut bytes, HEADER + dst * SLOT, k as u16);
                write_u16(&mut bytes, HEADER + dst * SLOT + 2, end as u16);
                dst += 1;
            }
        }
        self.copy_range(&mut bytes, &mut end, &mut dst, src..self.len());
        debug_assert_eq!((dst, end), (len, used));
        let page = Page { bytes };
        (page.suffix(0).first() != page.suffix(len - 1).first()).then_some(page)
    }

    fn copy_range(
        &self,
        bytes: &mut [u8; SIZE],
        end: &mut usize,
        dst: &mut usize,
        slots: std::ops::Range<usize>,
    ) {
        if slots.is_empty() {
            return;
        }
        let start = self.entry_start(slots.start);
        let records = &self.bytes[start..self.entry_start(slots.end)];
        let shift = *end as isize - start as isize;
        bytes[*end..*end + records.len()].copy_from_slice(records);
        *end += records.len();
        for i in slots {
            shift_slot(bytes, &self.bytes, *dst, i, shift);
            *dst += 1;
        }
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
}
