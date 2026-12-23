//! A leaf with a large value stores a length and a pointer to an immutable chain.
//! Only the in-memory form may use slot zero with a local array index.
use crate::format::{Block, Bytes, MAX_VALUE};
use crate::page::SIZE;
use crate::pager::{Pager, Sink};
use crate::{Error, Result};

pub(super) const DESCRIPTOR: usize = 8 + Block::WIDTH;
const PAYLOAD: usize = SIZE - Block::WIDTH;

#[derive(Clone, Copy, Debug)]
pub(super) struct Blob {
    len: usize,
    first: Block,
}

impl Blob {
    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        let len = length(raw)?;
        let first = Block::decode(&raw[8..])?;
        Ok(Self { len, first })
    }

    pub(super) fn encode(self) -> [u8; DESCRIPTOR] {
        let mut raw = [0; DESCRIPTOR];
        raw[..8].copy_from_slice(&(self.len as u64).to_le_bytes());
        raw[8..].copy_from_slice(&self.first.encode());
        raw
    }

    pub(super) fn len(self) -> usize {
        self.len
    }

    pub(super) fn read(self, src: &Pager, out: &mut Vec<u8>) -> Result<()> {
        out.reserve(self.len);
        if self.len <= PAYLOAD {
            let block = src.value(self.first)?;
            let (next, data) = block.split_at(Block::WIDTH);
            check_end(next, &data[self.len..])?;
            out.extend_from_slice(&data[..self.len]);
            return Ok(());
        }
        self.walk(src, |_| Ok(()), |bytes| out.extend_from_slice(bytes))
    }

    pub(super) fn visit(self, src: &Pager, visit: impl FnMut(Block) -> Result<()>) -> Result<()> {
        self.walk(src, visit, |_| {})
    }

    /// The last block beyond the cutoff and all its predecessors have to
    /// move. Remember only the addresses of one value, never the payload.
    #[inline(never)]
    pub(super) fn relocate(
        self,
        src: &Pager,
        sink: &mut impl Sink,
        end: u64,
    ) -> Result<Option<Self>> {
        let mut path = Vec::with_capacity(blocks(self.len) as usize);
        let mut count = 0;
        self.visit(src, |at| {
            path.push(at);
            if at.slot >= end {
                count = path.len();
            }
            Ok(())
        })?;
        let mut next: Option<Block> = None;
        for &at in path[..count].iter().rev() {
            let mut bytes = src.load(at)?;
            if let Some(new) = next {
                bytes[..Block::WIDTH].copy_from_slice(&new.encode());
            }
            next = Some(sink.put(&bytes)?);
        }
        Ok(next.map(|first| Self { first, ..self }))
    }

    pub(super) fn visit_read(
        self,
        src: &Pager,
        visit: impl FnMut(Block) -> Result<()>,
    ) -> Result<Bytes> {
        if self.len <= PAYLOAD {
            let mut single = None;
            self.walk(src, visit, |bytes| single = Some(Bytes::from(bytes)))?;
            return Ok(single.expect("blob has non-zero length"));
        }
        let mut out = Vec::new();
        self.walk(src, visit, |bytes| {
            if out.is_empty() {
                out.reserve_exact(self.len);
            }
            out.extend_from_slice(bytes);
        })?;
        Ok(Bytes::from(out))
    }

    fn walk(
        self,
        src: &Pager,
        mut visit: impl FnMut(Block) -> Result<()>,
        mut emit: impl FnMut(&[u8]),
    ) -> Result<()> {
        let mut at = self.first;
        let mut left = self.len;
        loop {
            if at.height != 0 {
                return Err(Error::Corrupt("invalid blob pointer"));
            }
            visit(at)?;
            let block = src.load(at)?;
            let (next, data) = block.split_at(Block::WIDTH);
            let take = left.min(PAYLOAD);
            emit(&data[..take]);
            left -= take;
            if left == 0 {
                return check_end(next, &data[take..]);
            }
            at = Block::decode(next)?;
        }
    }

    /// Append the slot of every block written to `slots`, when given.
    pub(super) fn write(
        bytes: &[u8],
        sink: &mut impl Sink,
        mut slots: Option<&mut Vec<u64>>,
    ) -> Result<Self> {
        debug_assert!(!bytes.is_empty());
        let mut next = None;
        for chunk in bytes.chunks(PAYLOAD).rev() {
            let mut block = [0; SIZE];
            if let Some(ptr) = next {
                block[..Block::WIDTH].copy_from_slice(&Block::encode(ptr));
            }
            block[Block::WIDTH..Block::WIDTH + chunk.len()].copy_from_slice(chunk);
            let at = sink.put(&block)?;
            if let Some(list) = slots.as_deref_mut() {
                list.push(at.slot);
            }
            next = Some(at);
        }
        Ok(Self {
            len: bytes.len(),
            first: next.unwrap(),
        })
    }
}

fn check_end(next: &[u8], padding: &[u8]) -> Result<()> {
    const ZERO: [u8; SIZE] = [0; SIZE];
    if next != &ZERO[..Block::WIDTH] || padding != &ZERO[..padding.len()] {
        return Err(Error::Corrupt("invalid blob terminator"));
    }
    Ok(())
}

pub(super) fn blocks(len: usize) -> u64 {
    len.div_ceil(PAYLOAD) as u64
}

fn length(raw: &[u8]) -> Result<usize> {
    if raw.len() != DESCRIPTOR {
        return Err(Error::Corrupt("invalid blob descriptor"));
    }
    let len = u64::from_le_bytes(raw[..8].try_into().unwrap());
    if !(1..=MAX_VALUE as u64).contains(&len) {
        return Err(Error::Corrupt("invalid blob length"));
    }
    Ok(len as usize)
}

pub(super) fn pending(len: usize, index: usize) -> [u8; DESCRIPTOR] {
    let mut raw = [0; DESCRIPTOR];
    raw[..8].copy_from_slice(&(len as u64).to_le_bytes());
    raw[16..24].copy_from_slice(&(index as u64).to_le_bytes());
    raw
}

pub(super) fn resident<'a>(raw: &[u8], values: &'a [Bytes]) -> Result<Option<&'a Bytes>> {
    let len = length(raw)?;
    if raw[8..16] != [0; 8] {
        return Ok(None);
    }
    let n = u64::from_le_bytes(raw[16..24].try_into().unwrap());
    let entry = usize::try_from(n)
        .ok()
        .and_then(|i| values.get(i))
        .filter(|v| v.len() == len)
        .ok_or(Error::Corrupt("unresolved blob reference"))?;
    Ok(Some(entry))
}
