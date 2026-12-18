use super::*;
use crate::device::{Device, FileId};
use crate::format::{Changes, hash};
use crate::page::SIZE;
use crate::pager::Sink;
use crate::tree::Tree;
use crate::{Error, Result};
use std::io;
use std::sync::{Arc, Mutex};

#[test]
fn skip_small_fast_and_sequential_walks() {
    assert!(matches!(Ahead::new(2..1025, 1023), Ahead::Off));
    assert!(matches!(Ahead::new(2..1026, u64::MAX), Ahead::Off));
    assert!(!scattered_and_slow(31, Duration::from_micros(200)));
    assert!(!scattered_and_slow(3, Duration::from_millis(100)));
    assert!(scattered_and_slow(27, Duration::from_millis(1)));
    assert!(matches!(
        Ahead::new(2..32_770, 32_768),
        Ahead::Sample { dense: true, .. }
    ));
    assert!(matches!(
        Ahead::new(2..32_771, 32_769),
        Ahead::Sample { dense: false, .. }
    ));
}

// Store the same tree in physical order or interleave the two halves of
// the file. Mark the first read slow so a busy builder cannot make this
// test flaky. Every hint is recorded and otherwise ignored.
struct Cold {
    pages: Vec<[u8; SIZE]>,
    scattered: bool,
    n: usize,
    reads: Mutex<Vec<u64>>,
    hints: Mutex<Vec<(u64, usize)>>,
    damage: Option<u64>,
}

impl Sink for Cold {
    fn put(&mut self, bytes: &[u8; SIZE]) -> Result<Block> {
        let i = self.n;
        self.n += 1;
        let slot = if self.scattered {
            i / 2 + (i % 2) * self.pages.len().div_ceil(2)
        } else {
            i
        };
        self.pages[slot] = *bytes;
        Ok(Block {
            slot: slot as u64 + 2,
            height: 0,
            digest: hash(bytes),
        })
    }
}

impl Device for Cold {
    fn read(&self, file: FileId, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!(file, FileId::Data);
        let slot = offset / SIZE as u64;
        let mut reads = self.reads.lock().unwrap();
        if reads.is_empty() {
            std::thread::sleep(Duration::from_millis(1));
        }
        reads.push(slot);
        buf.copy_from_slice(&self.pages[slot as usize - 2]);
        if self.damage == Some(slot) {
            buf[4] ^= 1;
        }
        Ok(())
    }

    fn read_ahead(&self, offset: u64, len: usize) {
        assert!(offset.is_multiple_of(SIZE as u64) && len.is_multiple_of(SIZE));
        assert!((SIZE..=128 * 1024).contains(&len));
        self.hints
            .lock()
            .unwrap()
            .push((offset / SIZE as u64, len / SIZE));
    }

    fn len(&self, _: FileId) -> io::Result<u64> {
        unreachable!()
    }
    fn write(&self, _: FileId, _: u64, _: &[u8]) -> io::Result<()> {
        unreachable!()
    }
    fn grow(&self, _: FileId, _: u64) -> io::Result<()> {
        unreachable!()
    }
    fn recover_length(&self, _: FileId, _: u64) -> io::Result<()> {
        unreachable!()
    }
    fn sync(&self, _: FileId) -> io::Result<()> {
        unreachable!()
    }
}

#[test]
fn hints_never_change_the_walk_or_hide_damage() -> Result<()> {
    let rows: Changes = (0..5000u32)
        .map(|i| (i.to_be_bytes().into(), Some([i as u8; 910].into())))
        .collect();
    let dirty = Tree::default().edit(&Pager::new(None, 0), &rows)?.tree;
    let live = dirty.dirty_count();
    assert!(live > 1024);
    for scattered in [false, true] {
        let mut disk = Cold {
            pages: vec![[0; SIZE]; live as usize],
            scattered,
            n: 0,
            reads: Mutex::default(),
            hints: Mutex::default(),
            damage: None,
        };
        let tree = Tree::from_disk(dirty.seal(&mut disk)?);
        let mut disk = Arc::new(disk);
        let mut expected = Vec::new();
        tree.inventory(&Pager::new(Some(disk.clone()), 0), |b| {
            expected.push(b.slot);
            Ok(())
        })?;
        assert_eq!(expected.len(), live as usize);
        assert!(disk.hints.lock().unwrap().is_empty());
        assert_eq!(*disk.reads.lock().unwrap(), expected);
        for slots in [live, 2 * live] {
            disk.reads.lock().unwrap().clear();
            let mut actual = Vec::new();
            let walk = |pages: &Arc<Cold>, order: &mut Vec<u64>| {
                tree.inventory_on_open(
                    &Pager::new(Some(pages.clone()), 0),
                    2..2 + slots,
                    live,
                    |b| {
                        order.push(b.slot);
                        Ok(())
                    },
                )
            };
            walk(&disk, &mut actual)?;
            assert_eq!(actual, expected);
            assert_eq!(*disk.reads.lock().unwrap(), expected);
            let hints = std::mem::take(&mut *disk.hints.lock().unwrap());
            if !scattered {
                assert!(hints.is_empty());
                continue;
            }
            let addresses: Vec<_> = hints
                .iter()
                .flat_map(|&(pos, n)| pos..pos + n as u64)
                .collect();
            if slots == live {
                assert_eq!(addresses, (2..live + 2).collect::<Vec<_>>());
            } else {
                assert!(addresses.len() > 500);
                assert!(hints.iter().all(|&(_, n)| n == 1));
                assert!(addresses.iter().all(|&s| (2..2 + live).contains(&s)));
            }
            // Damage a block whose prefetch was requested. The exact
            // same read must fail even if advice was accepted.
            let slot = expected[33..]
                .iter()
                .rev()
                .find(|s| addresses.contains(s))
                .unwrap();
            Arc::get_mut(&mut disk).unwrap().damage = Some(*slot);
            disk.reads.lock().unwrap().clear();
            assert!(matches!(
                walk(&disk, &mut Vec::new()),
                Err(Error::Corrupt("block checksum mismatch"))
            ));
            assert_eq!(disk.reads.lock().unwrap().last(), Some(slot));
            assert!(
                disk.hints
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|&(start, n)| (start..start + n as u64).contains(slot))
            );
            Arc::get_mut(&mut disk).unwrap().damage = None;
            disk.hints.lock().unwrap().clear();
        }
    }
    Ok(())
}
