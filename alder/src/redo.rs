//! Redo frames: one whole commit group per frame.
//!
//! A frame records the final edits of a group of transactions with sequences
//! `first..=last`. Transaction boundaries, intermediate states and stamped
//! placeholders are not recorded: every key is already resolved and each key
//! appears once with its final value. Recovery applies a frame entirely or not
//! at all.
//!
//! Frames form a chain. Each names the seal of its predecessor, or for the
//! first frame after an anchor, a random seed held by that anchor. Each also
//! carries a fresh random nonce, so rewriting a lost group with equal contents
//! still produces a different seal and a stale copy cannot be mistaken for it.
//!
//! # Format, version 1
//!
//! All integers are little-endian. A frame is a whole number of 4096-byte
//! blocks, at most [`MAX_GROUP`] bytes.
//!
//! | Offset | Size | Field                                              |
//! |--------|------|----------------------------------------------------|
//! | 0      | 4    | magic `ALDR`                                       |
//! | 4      | 4    | format version, [`FORMAT`]                         |
//! | 8      | 4    | header size, `96`                                  |
//! | 12     | 4    | edit count `n`                                     |
//! | 16     | 8    | first sequence                                     |
//! | 24     | 8    | last sequence, inclusive                           |
//! | 32     | 16   | previous seal                                      |
//! | 48     | 16   | nonce                                              |
//! | 64     | 8    | body length `b`                                    |
//! | 72     | 8    | frame length                                       |
//! | 80     | 16   | header checksum: `hash` of bytes `0..80`           |
//! | 96     | `b`  | body: `n` edit records                             |
//! | `96+b` | pad  | zero padding                                       |
//! | end-16 | 16   | seal: `hash` of every preceding byte of the frame  |
//!
//! An edit record is `key_len: u32`, `tag: u8` (`0` tombstone, `1` value),
//! `value_len: u32`, then the key and the value. A tombstone has a value length
//! of zero; a present empty value has tag `1` and length zero. Keys begin with
//! the 16-byte store identity, are `16..=INTERNAL_KEY` bytes long and appear in
//! strictly ascending unsigned byte order.
//!
//! The frame length is exactly `96 + b + 16` rounded up to a whole block, so
//! each sequence of edits has one encoding apart from the nonce.
//!
//! Every version keeps the magic, the version and the header size at offsets
//! 0, 4 and 8, the first sequence and previous seal at offsets 16 and 32, and
//! the header checksum in the last 16 bytes of the header, covering all
//! header bytes before it. Every header is 64 to 4096 bytes, so it lies within
//! the first block. A reader can
//! therefore tell a linked frame of a newer version from a stale or torn one.
//!
//! # Classification
//!
//! The header checksum is independent of the seal, so the frame length can be
//! trusted before anything of that length is allocated or read.
//!
//! * A short block or frame, a wrong magic, an implausible header size, a
//!   checksum or seal mismatch, or a previous seal other than the expected one
//!   is not a frame of this chain position: `Ok(None)`. This covers unwritten
//!   space, torn writes, stale frames from an earlier pass over the log and
//!   frames from an earlier epoch.
//! * A linked frame with intact header of a newer version:
//!   [`Error::UnsupportedFormat`].
//! * A linked frame whose checksums hold but whose contents break a rule
//!   above: [`Error::Corrupt`]. Such a frame was written by a faulty writer or
//!   forged, and recovery must not guess.

use crate::format::{
    BLOCK_SIZE, Changes, FORMAT, INTERNAL_KEY, Id, MAX_EDITS, MAX_GROUP, MAX_VALUE, fresh_id, hash,
};
use crate::{Error, Result};
use std::sync::Arc;

const MAGIC: [u8; 4] = *b"ALDR";
pub(crate) const HEADER: usize = 96;
const CHECKSUM_AT: usize = HEADER - 16;
const SEAL: usize = 16;
/// Smallest header size any version may declare: the stable fields and checksum.
const MIN_HEADER: usize = 64;
/// Fixed part of an edit record: key length, tag and value length.
pub(crate) const RECORD: usize = 9;
/// Smallest possible edit record, with a bare store identity and no value.
const MIN_RECORD: usize = RECORD + KEY_PREFIX;
/// Length of the store identity that begins every key.
const KEY_PREFIX: usize = 16;
const TOMBSTONE: u8 = 0;
const PRESENT: u8 = 1;

const _: () = {
    assert!(MAX_GROUP.is_multiple_of(BLOCK_SIZE));
    assert!(HEADER + SEAL <= BLOCK_SIZE);
    assert!(MAX_EDITS <= u32::MAX as usize);
    assert!(INTERNAL_KEY >= KEY_PREFIX && INTERNAL_KEY <= u32::MAX as usize);
    assert!(MAX_VALUE <= u32::MAX as usize);
};

/// The padded length of the frame that [`encode`] would produce for `changes`.
pub(crate) fn encoded_len(changes: &Changes) -> Result<usize> {
    if changes.len() > MAX_EDITS {
        return Err(Error::Limit("too many edits in one commit group"));
    }
    let mut len = HEADER + SEAL;
    for (key, value) in changes {
        if key.len() < KEY_PREFIX {
            return Err(Error::Invalid("redo key lacks a store identity"));
        }
        if key.len() > INTERNAL_KEY {
            return Err(Error::Limit("key too long"));
        }
        let value_len = value.as_ref().map_or(0, |v| v.len());
        if value_len > MAX_VALUE {
            return Err(Error::Limit("value too large"));
        }
        // Each term is bounded far below usize::MAX, and the running total is
        // checked against MAX_GROUP before the next is added.
        len += RECORD + key.len() + value_len;
        if len > MAX_GROUP {
            return Err(Error::Limit("commit group too large"));
        }
    }
    let padded = len.next_multiple_of(BLOCK_SIZE);
    if padded > MAX_GROUP {
        return Err(Error::Limit("commit group too large"));
    }
    Ok(padded)
}

/// Encode the group `first..=last` following the frame or anchor seed
/// `previous`. Returns the padded frame and its seal, which the next frame
/// names as its predecessor.
pub(crate) fn encode(
    first: u64,
    last: u64,
    previous: Id,
    changes: &Changes,
) -> Result<(Vec<u8>, Id)> {
    encode_with_nonce(first, last, previous, fresh_id()?, changes)
}

fn encode_with_nonce(
    first: u64,
    last: u64,
    previous: Id,
    nonce: Id,
    changes: &Changes,
) -> Result<(Vec<u8>, Id)> {
    if first > last {
        return Err(Error::Invalid("redo group ends before it starts"));
    }
    if last == u64::MAX {
        return Err(Error::Limit("sequence numbers exhausted"));
    }
    let frame_len = encoded_len(changes)?;
    let body_len = frame_len - HEADER - SEAL;
    let mut frame = Vec::with_capacity(frame_len);
    frame.extend_from_slice(&MAGIC);
    frame.extend_from_slice(&FORMAT.to_le_bytes());
    frame.extend_from_slice(&(HEADER as u32).to_le_bytes());
    frame.extend_from_slice(&(changes.len() as u32).to_le_bytes());
    frame.extend_from_slice(&first.to_le_bytes());
    frame.extend_from_slice(&last.to_le_bytes());
    frame.extend_from_slice(&previous);
    frame.extend_from_slice(&nonce);
    // Placeholder for the body length, filled in below.
    frame.extend_from_slice(&0u64.to_le_bytes());
    frame.extend_from_slice(&(frame_len as u64).to_le_bytes());
    debug_assert_eq!(frame.len(), CHECKSUM_AT);
    frame.extend_from_slice(&[0; 16]);
    for (key, value) in changes {
        let (tag, bytes): (u8, &[u8]) = match value {
            None => (TOMBSTONE, &[]),
            Some(v) => (PRESENT, v),
        };
        frame.extend_from_slice(&(key.len() as u32).to_le_bytes());
        frame.push(tag);
        frame.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        frame.extend_from_slice(key);
        frame.extend_from_slice(bytes);
    }
    let body = frame.len() - HEADER;
    debug_assert!(body <= body_len);
    frame[64..72].copy_from_slice(&(body as u64).to_le_bytes());
    let checksum = hash(&frame[..CHECKSUM_AT]);
    frame[CHECKSUM_AT..HEADER].copy_from_slice(&checksum);
    frame.resize(frame_len - SEAL, 0);
    let seal = hash(&frame);
    frame.extend_from_slice(&seal);
    debug_assert_eq!(frame.len(), frame_len);
    Ok((frame, seal))
}

/// Inspect the first block of a candidate frame. Returns the length of the
/// whole frame if this is the group starting at `expected_first` after
/// `previous`. The length is at most [`MAX_GROUP`].
pub(crate) fn header_len(block: &[u8], expected_first: u64, previous: Id) -> Result<Option<usize>> {
    Ok(parse_header(block, expected_first, previous)?.map(|h| h.frame_len))
}

/// Decode the frame at the start of `raw`, which must hold at least the
/// length [`header_len`] reported; later bytes are ignored. Returns the last
/// sequence, the frame's seal and the final edits.
pub(crate) fn decode(
    raw: &[u8],
    expected_first: u64,
    previous: Id,
) -> Result<Option<(u64, Id, Changes)>> {
    let Some(header) = parse_header(raw, expected_first, previous)? else {
        return Ok(None);
    };
    let Some(frame) = raw.get(..header.frame_len) else {
        return Ok(None);
    };
    let (sealed, seal) = frame.split_at(header.frame_len - SEAL);
    if hash(sealed) != *seal {
        return Ok(None);
    }
    // parse_header established HEADER + body_len + SEAL <= frame_len.
    let (body, padding) = sealed[HEADER..].split_at(header.body_len);
    if padding.iter().any(|&b| b != 0) {
        return Err(Error::Corrupt("nonzero redo frame padding"));
    }
    let mut reader = Reader(body);
    let mut changes = Changes::new();
    let mut prior: Option<&[u8]> = None;
    for _ in 0..header.count {
        let key_len = reader.len()?;
        let tag = reader.byte()?;
        let value_len = reader.len()?;
        if !(KEY_PREFIX..=INTERNAL_KEY).contains(&key_len) {
            return Err(Error::Corrupt("bad redo key length"));
        }
        if value_len > MAX_VALUE {
            return Err(Error::Corrupt("bad redo value length"));
        }
        let key = reader.take(key_len)?;
        let value = match tag {
            TOMBSTONE if value_len == 0 => None,
            TOMBSTONE => return Err(Error::Corrupt("redo tombstone carries a value")),
            PRESENT => Some(Arc::from(reader.take(value_len)?)),
            _ => return Err(Error::Corrupt("bad redo edit tag")),
        };
        if prior.is_some_and(|p| p >= key) {
            return Err(Error::Corrupt("redo keys out of order"));
        }
        prior = Some(key);
        changes.insert(Arc::from(key), value);
    }
    if !reader.0.is_empty() {
        return Err(Error::Corrupt("redo body length disagrees with its edits"));
    }
    Ok(Some((header.last, *seal.first_chunk().unwrap(), changes)))
}

struct Header {
    count: usize,
    last: u64,
    body_len: usize,
    frame_len: usize,
}

fn parse_header(block: &[u8], expected_first: u64, previous: Id) -> Result<Option<Header>> {
    let Some(block) = block.first_chunk::<BLOCK_SIZE>() else {
        return Ok(None);
    };
    if block[..4] != MAGIC {
        return Ok(None);
    }
    let size = u32_at(block, 8) as usize;
    if !(MIN_HEADER..=BLOCK_SIZE).contains(&size)
        || hash(&block[..size - 16]) != block[size - 16..size]
    {
        return Ok(None);
    }
    if block[32..48] != previous {
        return Ok(None);
    }
    let version = u32_at(block, 4);
    if version > FORMAT {
        return Err(Error::UnsupportedFormat);
    }
    if version != FORMAT {
        return Err(Error::Corrupt("unknown redo frame version"));
    }
    if size != HEADER {
        return Err(Error::Corrupt("bad redo header size"));
    }
    if u64_at(block, 16) != expected_first {
        return Err(Error::Corrupt("redo frame out of sequence"));
    }
    let last = u64_at(block, 24);
    if last < expected_first || last == u64::MAX {
        return Err(Error::Corrupt("bad redo sequence range"));
    }
    let count = u32_at(block, 12) as usize;
    if count > MAX_EDITS {
        return Err(Error::Corrupt("too many redo edits"));
    }
    let (Ok(body_len), Ok(frame_len)) = (
        usize::try_from(u64_at(block, 64)),
        usize::try_from(u64_at(block, 72)),
    ) else {
        return Err(Error::Corrupt("bad redo frame length"));
    };
    if frame_len > MAX_GROUP
        || body_len > MAX_GROUP
        || frame_len != (HEADER + body_len + SEAL).next_multiple_of(BLOCK_SIZE)
    {
        return Err(Error::Corrupt("bad redo frame length"));
    }
    if count * MIN_RECORD > body_len {
        return Err(Error::Corrupt("redo body too short for its edits"));
    }
    Ok(Some(Header {
        count,
        last,
        body_len,
        frame_len,
    }))
}

fn u32_at(block: &[u8; BLOCK_SIZE], at: usize) -> u32 {
    u32::from_le_bytes(*block[at..].first_chunk().unwrap())
}

fn u64_at(block: &[u8; BLOCK_SIZE], at: usize) -> u64 {
    u64::from_le_bytes(*block[at..].first_chunk().unwrap())
}

/// A bounds-checked cursor over sealed body bytes. Running out is corruption,
/// because the seal already proved these are the bytes that were written.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let Some((head, rest)) = self.0.split_at_checked(n) else {
            return Err(Error::Corrupt("redo edit overruns its body"));
        };
        self.0 = rest;
        Ok(head)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn len(&mut self) -> Result<usize> {
        let raw = self.take(4)?;
        Ok(u32::from_le_bytes(raw.try_into().unwrap()) as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::Bytes;

    const SEED: Id = [0x5e; 16];
    const NONCE: Id = [0xa7; 16];

    /// Recompute checksums on most inputs so mutations reach record parsing.
    /// Every successful decode must be an exact image of the returned edits.
    #[test]
    #[ignore = "seeded redo frame mutations for the endurance kit"]
    fn seeded_redo() {
        let mut rng = crate::campaign::Rng::from_env();
        let mut accepted = 0;
        for _ in 0..64 {
            let mut changes = Changes::new();
            for id in 0..=rng.below(32) {
                let k = key(id as u8, &vec![rng.next() as u8; rng.below(128)]);
                let v = match rng.below(5) {
                    0 => None,
                    1 => Some(bytes(&[])),
                    _ => Some(bytes(&vec![rng.next() as u8; rng.below(256)])),
                };
                changes.insert(k, v);
            }
            let (base, _) = encode_with_nonce(5, 7, SEED, NONCE, &changes).unwrap();
            let used = HEADER + u64::from_le_bytes(base[64..72].try_into().unwrap()) as usize;
            for i in 0..128 {
                let mut raw = base.clone();
                let size = match i % 4 {
                    0 => CHECKSUM_AT,
                    1 => raw.len(),
                    _ => used,
                };
                rng.mutate(&mut raw[..size]);
                if i % 5 != 0 {
                    let h = hash(&raw[..CHECKSUM_AT]);
                    raw[CHECKSUM_AT..HEADER].copy_from_slice(&h);
                    let (frame, seal) = raw.split_at_mut(base.len() - SEAL);
                    seal.copy_from_slice(&hash(frame));
                }
                if i % 11 == 0 {
                    raw.truncate(rng.below(raw.len()));
                }
                if let Ok(Some((last, digest, edits))) = decode(&raw, 5, SEED) {
                    let nonce = raw[48..64].try_into().unwrap();
                    let (exact, seal) = encode_with_nonce(5, last, SEED, nonce, &edits).unwrap();
                    assert_eq!(seal, digest);
                    assert!(raw.starts_with(&exact));
                    accepted += 1;
                }
            }
        }
        eprintln!("{accepted} of 8192 mutated frames were valid");
    }

    fn bytes(b: &[u8]) -> Bytes {
        Arc::from(b)
    }

    fn key(store: u8, rest: &[u8]) -> Bytes {
        let mut k = vec![store; KEY_PREFIX];
        k.extend_from_slice(rest);
        bytes(&k)
    }

    fn sample() -> Changes {
        let mut c = Changes::new();
        c.insert(key(1, b"alpha"), Some(bytes(b"one")));
        c.insert(key(1, b"beta"), None);
        c.insert(key(1, b"gamma"), Some(bytes(b"")));
        c.insert(key(2, b""), Some(bytes(&[0xff; 300])));
        c
    }

    fn corrupt(r: Result<impl std::fmt::Debug>) -> &'static str {
        match r {
            Err(Error::Corrupt(why)) => why,
            other => panic!("expected Corrupt, got {other:?}"),
        }
    }

    /// Build a frame from raw parts and give it valid checksums, so that
    /// semantic faults can be tested behind intact integrity checks.
    struct Raw {
        version: u32,
        size: u32,
        count: u32,
        first: u64,
        last: u64,
        previous: Id,
        body: Vec<u8>,
        body_len: Option<u64>,
        frame_len: Option<u64>,
        padding: u8,
    }

    impl Raw {
        fn new(first: u64, last: u64, body: Vec<u8>, count: u32) -> Self {
            Raw {
                version: FORMAT,
                size: HEADER as u32,
                count,
                first,
                last,
                previous: SEED,
                body,
                body_len: None,
                frame_len: None,
                padding: 0,
            }
        }

        fn build(&self) -> Vec<u8> {
            let natural = (HEADER + self.body.len() + SEAL).next_multiple_of(BLOCK_SIZE);
            let frame_len = self.frame_len.map_or(natural, |l| l as usize);
            let mut f = Vec::new();
            f.extend_from_slice(&MAGIC);
            f.extend_from_slice(&self.version.to_le_bytes());
            f.extend_from_slice(&self.size.to_le_bytes());
            f.extend_from_slice(&self.count.to_le_bytes());
            f.extend_from_slice(&self.first.to_le_bytes());
            f.extend_from_slice(&self.last.to_le_bytes());
            f.extend_from_slice(&self.previous);
            f.extend_from_slice(&NONCE);
            f.extend_from_slice(
                &self
                    .body_len
                    .unwrap_or(self.body.len() as u64)
                    .to_le_bytes(),
            );
            f.extend_from_slice(&(frame_len as u64).to_le_bytes());
            let size = self.size as usize;
            f.resize(size.max(HEADER), 0);
            let sum = hash(&f[..size - 16]);
            f[size - 16..size].copy_from_slice(&sum);
            f.extend_from_slice(&self.body);
            // Physically build at most the legal maximum; an oversized claim
            // only needs to be present in the header.
            let physical = if frame_len <= MAX_GROUP {
                frame_len
            } else {
                natural
            };
            let end = physical.max(f.len() + SEAL).max(BLOCK_SIZE);
            f.resize(end - SEAL, self.padding);
            let seal = hash(&f);
            f.extend_from_slice(&seal);
            f
        }
    }

    fn record(key: &[u8], tag: u8, value: &[u8]) -> Vec<u8> {
        let mut r = Vec::new();
        r.extend_from_slice(&(key.len() as u32).to_le_bytes());
        r.push(tag);
        r.extend_from_slice(&(value.len() as u32).to_le_bytes());
        r.extend_from_slice(key);
        r.extend_from_slice(value);
        r
    }

    #[test]
    fn round_trip_preserves_edits_and_tombstones() {
        let changes = sample();
        let (frame, seal) = encode(10, 12, SEED, &changes).unwrap();
        assert_eq!(frame.len(), encoded_len(&changes).unwrap());
        assert_eq!(frame.len() % BLOCK_SIZE, 0);
        assert_eq!(header_len(&frame, 10, SEED).unwrap(), Some(frame.len()));
        let (last, digest, decoded) = decode(&frame, 10, SEED).unwrap().unwrap();
        assert_eq!((last, digest), (12, seal));
        assert_eq!(decoded, changes);
        assert_eq!(decoded[&key(1, b"beta")], None);
        assert_eq!(decoded[&key(1, b"gamma")].as_deref(), Some(&b""[..]));
    }

    #[test]
    fn handcrafted_builder_matches_encoder() {
        let changes = sample();
        let body: Vec<u8> = changes
            .iter()
            .flat_map(|(k, v)| match v {
                None => record(k, TOMBSTONE, b""),
                Some(v) => record(k, PRESENT, v),
            })
            .collect();
        let raw = Raw::new(3, 4, body, changes.len() as u32).build();
        let (frame, _) = encode_with_nonce(3, 4, SEED, NONCE, &changes).unwrap();
        assert_eq!(raw, frame);
    }

    #[test]
    fn empty_group_and_single_sequence() {
        let empty = Changes::new();
        assert_eq!(encoded_len(&empty).unwrap(), BLOCK_SIZE);
        let (frame, seal) = encode(7, 7, SEED, &empty).unwrap();
        assert_eq!(frame.len(), BLOCK_SIZE);
        assert_eq!(
            decode(&frame, 7, SEED).unwrap(),
            Some((7, seal, Changes::new()))
        );
        let (frame, _) = encode(0, 0, SEED, &empty).unwrap();
        assert!(decode(&frame, 0, SEED).unwrap().is_some());
    }

    #[test]
    fn padding_fills_exactly_to_block_boundaries() {
        // A single record whose size makes the frame exactly one block, then
        // one byte more.
        let fit = BLOCK_SIZE - HEADER - SEAL - RECORD - KEY_PREFIX;
        for (len, blocks) in [(fit, 1), (fit + 1, 2)] {
            let mut c = Changes::new();
            c.insert(key(9, b""), Some(bytes(&vec![7; len])));
            assert_eq!(encoded_len(&c).unwrap(), blocks * BLOCK_SIZE);
            let (frame, _) = encode(1, 1, SEED, &c).unwrap();
            assert_eq!(decode(&frame, 1, SEED).unwrap().unwrap().2, c);
        }
    }

    #[test]
    fn digest_chain_links_frames() {
        let mut groups = Vec::new();
        let (mut first, mut previous) = (1u64, SEED);
        for (i, len) in [1usize, 3, 2].into_iter().enumerate() {
            let mut c = Changes::new();
            c.insert(key(i as u8, b"k"), Some(bytes(&[i as u8])));
            let last = first + len as u64 - 1;
            let (frame, seal) = encode(first, last, previous, &c).unwrap();
            groups.push((frame, first, previous));
            first = last + 1;
            previous = seal;
        }
        // Recover the chain as a reader would.
        let (mut first, mut previous) = (1u64, SEED);
        for (frame, f, p) in &groups {
            assert_eq!((*f, *p), (first, previous));
            let len = header_len(&frame[..BLOCK_SIZE], first, previous)
                .unwrap()
                .unwrap();
            let (last, seal, _) = decode(&frame[..len], first, previous).unwrap().unwrap();
            first = last + 1;
            previous = seal;
        }
        assert_eq!(first, 7);
        // Replaying an earlier frame at a later position is stale.
        let (g1, _, _) = &groups[0];
        assert_eq!(header_len(g1, 2, groups[1].2).unwrap(), None);
        assert_eq!(decode(g1, 2, groups[1].2).unwrap(), None);
        assert_eq!(decode(g1, first, previous).unwrap(), None);
        // A later frame against an earlier predecessor is not linked either.
        assert_eq!(decode(&groups[2].0, 1, SEED).unwrap(), None);
    }

    #[test]
    fn fresh_nonce_changes_digest_of_equal_contents() {
        let c = sample();
        let (a, da) = encode(5, 5, SEED, &c).unwrap();
        let (b, db) = encode(5, 5, SEED, &c).unwrap();
        assert_ne!(da, db);
        assert_ne!(a, b);
        // Each successor names exactly one of them.
        let (next, _) = encode(6, 6, db, &Changes::new()).unwrap();
        assert_eq!(decode(&next, 6, da).unwrap(), None);
        assert!(decode(&next, 6, db).unwrap().is_some());
    }

    #[test]
    fn stale_and_old_epoch_frames_are_absent() {
        let (frame, seal) = encode(4, 6, SEED, &sample()).unwrap();
        // Another epoch's seed or another predecessor.
        assert_eq!(header_len(&frame, 4, [0x11; 16]).unwrap(), None);
        assert_eq!(decode(&frame, 4, seal).unwrap(), None);
        // A linked predecessor with a different first sequence is a faulty chain.
        assert_eq!(
            corrupt(header_len(&frame, 5, SEED)),
            "redo frame out of sequence"
        );
        assert_eq!(
            corrupt(decode(&frame, 3, SEED)),
            "redo frame out of sequence"
        );
    }

    #[test]
    fn unwritten_and_short_input_is_absent() {
        assert_eq!(header_len(&[0; BLOCK_SIZE], 0, [0; 16]).unwrap(), None);
        assert_eq!(decode(&[0; 2 * BLOCK_SIZE], 0, [0; 16]).unwrap(), None);
        assert_eq!(
            header_len(&[0xff; BLOCK_SIZE], 0, [0xff; 16]).unwrap(),
            None
        );
        assert_eq!(header_len(&[], 1, SEED).unwrap(), None);
        let (frame, _) = encode(1, 1, SEED, &sample()).unwrap();
        assert_eq!(header_len(&frame[..BLOCK_SIZE - 1], 1, SEED).unwrap(), None);
    }

    #[test]
    fn every_truncation_is_absent() {
        let mut c = sample();
        c.insert(key(3, b"big"), Some(bytes(&[0x42; 5000])));
        let (frame, _) = encode(1, 1, SEED, &c).unwrap();
        assert_eq!(frame.len(), 2 * BLOCK_SIZE);
        for cut in 0..frame.len() {
            assert_eq!(decode(&frame[..cut], 1, SEED).unwrap(), None, "cut {cut}");
        }
        // Trailing bytes beyond the frame are ignored.
        let mut longer = frame.clone();
        longer.extend_from_slice(&[0x99; BLOCK_SIZE]);
        assert_eq!(decode(&longer, 1, SEED).unwrap().unwrap().2, c);
    }

    #[test]
    fn torn_tail_with_stale_block_is_absent() {
        let mut c = sample();
        c.insert(key(3, b"big"), Some(bytes(&[0x42; 5000])));
        let (new, _) = encode(1, 1, SEED, &c).unwrap();
        let (old, _) = encode(1, 1, SEED, &c).unwrap();
        // New header block, old second block, as after a torn write.
        let mut torn = new[..BLOCK_SIZE].to_vec();
        torn.extend_from_slice(&old[BLOCK_SIZE..]);
        assert_eq!(header_len(&torn, 1, SEED).unwrap(), Some(2 * BLOCK_SIZE));
        assert_eq!(decode(&torn, 1, SEED).unwrap(), None);
        // A torn sector inside the header block.
        let mut torn = old[..512].to_vec();
        torn.extend_from_slice(&new[512..]);
        assert_eq!(decode(&torn, 1, SEED).unwrap(), None);
    }

    #[test]
    fn every_single_byte_flip_is_detected() {
        let (frame, _) = encode(8, 9, SEED, &sample()).unwrap();
        for i in 0..frame.len() {
            for bit in [0x01u8, 0x80] {
                let mut f = frame.clone();
                f[i] ^= bit;
                // An intact header with a flipped body or padding is torn; a
                // flipped header fails its checksum. Never accepted, never an
                // error, never a panic.
                assert_eq!(decode(&f, 8, SEED).unwrap(), None, "byte {i}");
                let h = header_len(&f, 8, SEED).unwrap();
                assert!(h.is_none() || i >= HEADER, "byte {i}");
            }
        }
    }

    #[test]
    fn random_garbage_never_panics_or_succeeds() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let (frame, _) = encode(1, 2, SEED, &sample()).unwrap();
        for _ in 0..2000 {
            let mut f = frame.clone();
            for _ in 0..1 + next() % 8 {
                let at = (next() as usize) % f.len();
                f[at] = next() as u8;
            }
            if f == frame {
                continue;
            }
            assert_eq!(decode(&f, 1, SEED).unwrap(), None);
            let mut g = vec![0u8; BLOCK_SIZE];
            g.iter_mut().for_each(|b| *b = next() as u8);
            g[..4].copy_from_slice(&MAGIC);
            assert_eq!(decode(&g, 1, SEED).unwrap(), None);
        }
    }

    #[test]
    fn future_version_is_unsupported_when_linked() {
        let mut raw = Raw::new(1, 1, Vec::new(), 0);
        raw.version = FORMAT + 1;
        // A newer version may have a different header size.
        raw.size = 128;
        let f = raw.build();
        assert!(matches!(
            header_len(&f, 1, SEED),
            Err(Error::UnsupportedFormat)
        ));
        assert!(matches!(decode(&f, 1, SEED), Err(Error::UnsupportedFormat)));
        // Unlinked, it is merely stale.
        assert_eq!(header_len(&f, 1, [3; 16]).unwrap(), None);
        // Torn, it is absent.
        let mut torn = f.clone();
        torn[100] ^= 1;
        assert_eq!(header_len(&torn, 1, SEED).unwrap(), None);
        raw.version = 0;
        raw.size = HEADER as u32;
        assert_eq!(
            corrupt(decode(&raw.build(), 1, SEED)),
            "unknown redo frame version"
        );
    }

    #[test]
    fn implausible_header_size_is_absent() {
        for size in [
            0,
            16,
            MIN_HEADER as u32 - 1,
            BLOCK_SIZE as u32 + 1,
            u32::MAX,
        ] {
            let mut f = Raw::new(1, 1, Vec::new(), 0).build();
            f[8..12].copy_from_slice(&size.to_le_bytes());
            assert_eq!(header_len(&f, 1, SEED).unwrap(), None, "size {size}");
        }
        let mut raw = Raw::new(1, 1, Vec::new(), 0);
        raw.size = 112;
        assert_eq!(
            corrupt(header_len(&raw.build(), 1, SEED)),
            "bad redo header size"
        );
    }

    #[test]
    fn checksummed_header_faults_are_corrupt() {
        let k = key(1, b"x");
        let body = record(&k, PRESENT, b"v");
        let bad = |edit: &dyn Fn(&mut Raw)| {
            let mut raw = Raw::new(5, 6, body.clone(), 1);
            edit(&mut raw);
            let f = raw.build();
            let h = corrupt(header_len(&f[..BLOCK_SIZE], 5, SEED));
            assert_eq!(corrupt(decode(&f, 5, SEED)), h);
            h
        };
        assert_eq!(bad(&|r| r.last = 4), "bad redo sequence range");
        assert_eq!(bad(&|r| r.last = u64::MAX), "bad redo sequence range");
        assert_eq!(
            bad(&|r| r.count = MAX_EDITS as u32 + 1),
            "too many redo edits"
        );
        assert_eq!(bad(&|r| r.count = u32::MAX), "too many redo edits");
        assert_eq!(bad(&|r| r.count = 2), "redo body too short for its edits");
        assert_eq!(
            bad(&|r| r.body_len = Some(u64::MAX)),
            "bad redo frame length"
        );
        assert_eq!(
            bad(&|r| r.body_len = Some(MAX_GROUP as u64)),
            "bad redo frame length"
        );
        assert_eq!(
            bad(&|r| r.frame_len = Some(2 * BLOCK_SIZE as u64)),
            "bad redo frame length"
        );
        assert_eq!(
            bad(&|r| r.frame_len = Some(BLOCK_SIZE as u64 + 1)),
            "bad redo frame length"
        );
        assert_eq!(bad(&|r| r.frame_len = Some(0)), "bad redo frame length");
        assert_eq!(
            bad(&|r| r.frame_len = Some(MAX_GROUP as u64 + BLOCK_SIZE as u64)),
            "bad redo frame length"
        );
        assert_eq!(
            bad(&|r| r.frame_len = Some(u64::MAX)),
            "bad redo frame length"
        );
    }

    #[test]
    fn header_claiming_maximum_frame_is_bounded() {
        // A linked header can claim the largest legal frame; the caller then
        // reads that much. Anything larger is refused before allocation.
        let mut raw = Raw::new(1, 1, Vec::new(), 0);
        raw.body_len = Some((MAX_GROUP - HEADER - SEAL) as u64);
        raw.frame_len = Some(MAX_GROUP as u64);
        let f = raw.build();
        assert_eq!(
            header_len(&f[..BLOCK_SIZE], 1, SEED).unwrap(),
            Some(MAX_GROUP)
        );
        // The block alone is a truncated frame.
        assert_eq!(decode(&f[..BLOCK_SIZE], 1, SEED).unwrap(), None);
    }

    #[test]
    fn checksummed_body_faults_are_corrupt() {
        let a = key(1, b"a");
        let b = key(1, b"b");
        let bad = |body: Vec<u8>, count: u32| {
            corrupt(decode(&Raw::new(1, 1, body, count).build(), 1, SEED))
        };
        let cat = |parts: &[Vec<u8>]| parts.concat();

        let pa = record(&a, PRESENT, b"1");
        let pb = record(&b, PRESENT, b"2");
        assert_eq!(
            bad(cat(&[pb.clone(), pa.clone()]), 2),
            "redo keys out of order"
        );
        assert_eq!(
            bad(cat(&[pa.clone(), pa.clone()]), 2),
            "redo keys out of order"
        );
        assert_eq!(
            bad(record(&a[..15], PRESENT, b""), 1),
            "redo body too short for its edits"
        );
        assert_eq!(
            bad(cat(&[record(&a[..15], PRESENT, b""), vec![0; 10]]), 1),
            "bad redo key length"
        );
        let long = vec![1u8; INTERNAL_KEY + 1];
        assert_eq!(bad(record(&long, PRESENT, b""), 1), "bad redo key length");
        assert_eq!(bad(record(&a, 2, b""), 1), "bad redo edit tag");
        assert_eq!(
            bad(record(&a, TOMBSTONE, b"x"), 1),
            "redo tombstone carries a value"
        );
        // Edits that do not consume the body exactly.
        assert_eq!(
            bad(cat(&[pa.clone(), vec![0; 30]]), 1),
            "redo body length disagrees with its edits"
        );
        assert_eq!(
            bad(cat(&[pa.clone(), pb.clone()]), 1),
            "redo body length disagrees with its edits"
        );
        // Declared lengths overrunning the body.
        let mut over = pa.clone();
        over[5..9].copy_from_slice(&1000u32.to_le_bytes());
        assert_eq!(bad(over, 1), "redo edit overruns its body");
        let mut over = cat(&[pa.clone(), vec![0; 20]]);
        over[0..4].copy_from_slice(&40u32.to_le_bytes());
        assert_eq!(bad(over, 1), "redo edit overruns its body");
        let mut huge = pa.clone();
        huge[5..9].copy_from_slice(&(MAX_VALUE as u32 + 1).to_le_bytes());
        assert_eq!(bad(huge, 1), "bad redo value length");
        let mut huge = pa.clone();
        huge[0..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(bad(huge, 1), "bad redo key length");
        // Nonzero padding behind a valid seal.
        let mut raw = Raw::new(1, 1, pa.clone(), 1);
        raw.padding = 1;
        assert_eq!(
            corrupt(decode(&raw.build(), 1, SEED)),
            "nonzero redo frame padding"
        );
        // A key of exactly INTERNAL_KEY bytes is legal.
        let max = vec![1u8; INTERNAL_KEY];
        let ok = decode(
            &Raw::new(1, 1, record(&max, TOMBSTONE, b""), 1).build(),
            1,
            SEED,
        );
        assert_eq!(ok.unwrap().unwrap().2[&bytes(&max)], None);
    }

    #[test]
    fn encoder_limits() {
        let one = |k: Bytes, v: Option<Bytes>| Changes::from([(k, v)]);
        assert!(matches!(
            encoded_len(&one(bytes(&[1; 15]), None)),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            encoded_len(&one(bytes(&[]), None)),
            Err(Error::Invalid(_))
        ));
        assert!(encoded_len(&one(bytes(&[1; KEY_PREFIX]), None)).is_ok());
        assert!(encoded_len(&one(bytes(&vec![1; INTERNAL_KEY]), None)).is_ok());
        assert!(matches!(
            encoded_len(&one(bytes(&vec![1; INTERNAL_KEY + 1]), None)),
            Err(Error::Limit("key too long"))
        ));
        let max_value = bytes(&vec![0; MAX_VALUE]);
        let (frame, _) = encode(1, 1, SEED, &one(key(1, b""), Some(max_value.clone()))).unwrap();
        assert_eq!(decode(&frame, 1, SEED).unwrap().unwrap().2.len(), 1);
        assert!(matches!(
            encoded_len(&one(key(1, b""), Some(bytes(&vec![0; MAX_VALUE + 1])))),
            Err(Error::Limit("value too large"))
        ));
        // Many maximum values share one allocation but overflow the group.
        let many: Changes = (0..MAX_GROUP / MAX_VALUE)
            .map(|i| (key(1, &[i as u8]), Some(max_value.clone())))
            .collect();
        assert!(matches!(
            encoded_len(&many),
            Err(Error::Limit("commit group too large"))
        ));
        // Exactly MAX_GROUP is accepted.
        let full = MAX_GROUP / MAX_VALUE - 1;
        let rest =
            MAX_GROUP - HEADER - SEAL - (full + 1) * (RECORD + KEY_PREFIX + 1) - full * MAX_VALUE;
        assert!(rest <= MAX_VALUE);
        let mut exact: Changes = (0..full)
            .map(|i| (key(1, &[i as u8]), Some(max_value.clone())))
            .collect();
        exact.insert(key(1, &[0xff]), Some(bytes(&vec![0; rest])));
        assert_eq!(encoded_len(&exact).unwrap(), MAX_GROUP);
        let (frame, _) = encode(1, 1, SEED, &exact).unwrap();
        assert_eq!(frame.len(), MAX_GROUP);
        assert_eq!(decode(&frame, 1, SEED).unwrap().unwrap().2, exact);
        exact.insert(key(1, &[0xff]), Some(bytes(&vec![0; rest + 1])));
        assert!(matches!(
            encoded_len(&exact),
            Err(Error::Limit("commit group too large"))
        ));
        // Edit count.
        let at_max: Changes = (0..MAX_EDITS as u32)
            .map(|i| (key(0, &i.to_be_bytes()), None))
            .collect();
        let len = encoded_len(&at_max).unwrap();
        let (frame, _) = encode(1, 1, SEED, &at_max).unwrap();
        assert_eq!(frame.len(), len);
        assert_eq!(decode(&frame, 1, SEED).unwrap().unwrap().2.len(), MAX_EDITS);
        let mut over = at_max;
        over.insert(key(1, b""), None);
        assert!(matches!(
            encoded_len(&over),
            Err(Error::Limit("too many edits in one commit group"))
        ));
        // Sequences.
        let empty = Changes::new();
        assert!(matches!(encode(2, 1, SEED, &empty), Err(Error::Invalid(_))));
        assert!(matches!(
            encode(1, u64::MAX, SEED, &empty),
            Err(Error::Limit(_))
        ));
        assert!(encode(u64::MAX - 1, u64::MAX - 1, SEED, &empty).is_ok());
    }
}
