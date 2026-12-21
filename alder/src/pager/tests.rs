use super::*;
use crate::fault::{FaultDevice, Image};
use crate::page::{ALLOCATION_UNIT, Entry, Kind};
use std::sync::Barrier;
use std::thread;

#[test]
fn slot_recycling_and_resizing_preserve_the_clock_index_and_hint_lifetime() {
    let pager = Pager::new(None, 0);
    let mut clock = Clock::default();
    let mut seed = 0x587c_f56f_a121_6dcbu64;
    let mut last = None::<(Block, Arc<Cached>)>;
    for i in 0..20_000 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let at = Block {
            slot: seed % 23,
            height: 1 + (seed / 23 % 4) as u8,
            digest: [i as u8; 16],
        };
        match seed / 100 % 8 {
            0 => clock.resize((seed / 1000 % 21) as usize),
            1 => clock.retire(at.slot),
            2 => {
                let id = Block { height: 0, ..at };
                let make = || super::Entry::Value {
                    bytes: Arc::new([i as u8; SIZE]),
                    credit: CREDIT,
                };
                let kept = clock.install(id, make());
                assert!(clock.get(at).is_none());
                assert_eq!(clock.value(id).is_some(), kept);
                assert_eq!(clock.install(id, make()), clock.capacity != 0);
                assert_eq!(clock.value(id).is_some(), clock.capacity != 0);
            }
            _ => {
                let value = [i as u8; SIZE - 20];
                let page = Page::pack(
                    Kind::Leaf,
                    &[Entry {
                        key: b"a",
                        value: &value[..seed as usize % value.len()],
                        overflow: false,
                    }],
                )
                .unwrap();
                let make = || pager.frame(page.compact());
                if i % 2 == 0 {
                    let cost = page.allocation() + OVERHEAD;
                    let other: usize = clock
                        .pages
                        .iter()
                        .filter(|(id, _)| id.slot != at.slot)
                        .map(|(_, e)| e.cost())
                        .sum();
                    let fits = other + cost <= clock.capacity * FRAME_COST;
                    clock.offer(at, cost, make);
                    assert_eq!(clock.get(at).is_some(), fits);
                } else {
                    let kept = clock.install(at, super::Entry::Page(make()));
                    assert_eq!(clock.get(at).is_some(), kept);
                    assert_eq!(
                        clock.install(at, super::Entry::Page(make())),
                        clock.capacity > 0
                    );
                    assert_eq!(clock.get(at).is_some(), clock.capacity > 0);
                }
                if let Some(frame) = clock.get(at) {
                    last = Some((at, frame));
                }
                let stale = Block {
                    height: at.height + 1,
                    ..at
                };
                assert!(clock.get(stale).is_none());
            }
        }
        assert_eq!(
            clock.used,
            clock.pages.iter().map(|(_, e)| e.cost()).sum::<usize>()
        );
        assert!(clock.used <= clock.capacity * FRAME_COST);
        assert_eq!(clock.pages.len(), clock.index.len());
        assert!(clock.hand < clock.pages.len().max(1));
        for (index, (id, _)) in clock.pages.iter().enumerate() {
            assert_eq!(clock.index[&id.slot], index);
        }
        if let Some((id, frame)) = &last {
            let present = clock
                .get(*id)
                .is_some_and(|active| Arc::ptr_eq(&active, frame));
            assert_eq!(frame.resident.load(Relaxed), present);
        }
    }
}

fn write(device: &FaultDevice, slot: u64, value: u8) -> Block {
    write_bytes(device, slot, &[value])
}

fn write_bytes(device: &FaultDevice, slot: u64, value: &[u8]) -> Block {
    let page = Page::pack(
        Kind::Branch,
        &[Entry {
            key: b"prefix",
            value,
            overflow: false,
        }],
    )
    .unwrap();
    device.grow(FileId::Data, (slot + 1) * SIZE as u64).unwrap();
    device
        .write(FileId::Data, slot * SIZE as u64, page.bytes())
        .unwrap();
    Block {
        slot,
        height: 2,
        digest: hash(page.bytes()),
    }
}

#[test]
fn shards_allocate_only_on_use_and_release_state_on_trim() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let budget = SHARDS * FRAME_COST;
    let pager = Pager::new(Some(device.clone()), budget);
    let active = || {
        pager
            .shards
            .iter()
            .filter(|s| s.cache.lock().unwrap().active.is_some())
            .count()
    };
    assert_eq!(active(), 0);
    let at = write(&device, 1, 12);
    let held = pager.fetch(at).unwrap();
    assert_eq!(active(), 1);
    assert!(pager.stats().0 < FRAME_COST);
    pager.resize(0);
    assert_eq!(active(), 0);
    assert_eq!(pager.stats().0, 0);
    assert!(!held.resident.load(Relaxed));
    assert_eq!(held.value(0), [12]);
    // An old hint must not repopulate a disabled shard.
    assert!(!Arc::ptr_eq(&held, &pager.fetch(at).unwrap()));
    assert_eq!(active(), 0);
    pager.resize(budget);
    assert_eq!(active(), 0);
    let fresh = pager.fetch(at).unwrap();
    assert_eq!(active(), 1);
    assert!(Arc::ptr_eq(&fresh, &pager.fetch(at).unwrap()));
    assert_eq!(pager.stats().1, 3);
}

#[test]
fn prefetched_pages_are_scoped_to_the_pager_and_complete_pointer() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let pager = Pager::new(Some(device.clone()), 0);
    let mut pages = Prefetch::default();
    let original = write(&device, 2, 42);
    pages.fetch(&pager, original).unwrap().unwrap();
    let replacement = write(&device, 2, 24);
    let input = Input::group(&pager, [&pages].into_iter());
    assert_eq!(input.fetch(original).unwrap().value(0), [42]);
    assert_eq!(input.fetch(replacement).unwrap().value(0), [24]);
    let raw = Block {
        height: 0,
        ..original
    };
    assert!(matches!(input.fetch(raw), Err(Error::Corrupt(_))));
    drop(input);

    let other = Pager::new(Some(device), 0);
    assert!(pages.fetch(&other, original).unwrap().is_none());
    let unrelated = Input::group(&other, [&pages].into_iter());
    assert!(matches!(unrelated.fetch(original), Err(Error::Corrupt(_))));
    drop(unrelated);
    drop(pages);
    assert_eq!(pager.prefetch_count(), 0);
    assert_eq!(other.prefetch_count(), 0);
}

#[test]
fn bounded_prefetch_resumes_as_soon_as_a_request_leaves() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let pager = Pager::new(Some(device.clone()), 0);
    let blocks: Vec<_> = (2..19).map(|i| write(&device, i, i as u8)).collect();
    let mut writers: [Prefetch; 4] = Default::default();
    for writer in &mut writers {
        for &at in &blocks[..16] {
            assert!(writer.fetch(&pager, at).unwrap().is_some());
        }
        assert!(writer.fetch(&pager, blocks[16]).unwrap().is_none());
    }
    assert_eq!(pager.prefetch_count(), 64);
    let mut next = Prefetch::default();
    assert!(next.fetch(&pager, blocks[16]).unwrap().is_none());
    writers[0] = Prefetch::default();
    assert_eq!(pager.prefetch_count(), 48);
    assert!(next.fetch(&pager, blocks[16]).unwrap().is_some());
    let wrong = Block {
        digest: [0; 16],
        ..blocks[0]
    };
    assert!(matches!(next.fetch(&pager, wrong), Err(Error::Corrupt(_))));
    drop((writers, next));
    assert_eq!(pager.prefetch_count(), 0);
}

#[test]
fn hint_is_scoped_to_full_reference_and_open_device() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let pager = Pager::new(Some(device.clone()), FRAME_COST * SHARDS * 2);
    let a = write(&device, 2, 42);
    let _ = pager.fetch(a).unwrap();
    let old = pager.fetch(a).unwrap();
    assert_eq!(pager.fetch(a).unwrap().value(0), [42]);
    assert_eq!(pager.stats(), (ALLOCATION_UNIT + OVERHEAD, 1, 2));
    let other = Pager::new(Some(device.clone()), FRAME_COST * SHARDS);
    let b = write(&device, a.slot, 24);
    // A second open must never borrow cached evidence from the first.
    assert!(matches!(other.fetch(a), Err(Error::Corrupt(_))));
    assert_eq!(pager.fetch(b).unwrap().value(0), [24]);
    assert_eq!(old.value(0), [42]);
    // A live frame may outlast an eviction. The hint may not bypass it.
    pager.resize(0);
    assert!(matches!(pager.fetch(a), Err(Error::Corrupt(_))));
    assert_eq!(pager.stats(), (0, 3, 2));
    assert_eq!(old.value(0), [42]);
}

#[test]
fn one_block_value_shares_budget_but_never_page_type_or_old_slot_bytes() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let pager = Pager::new(Some(device.clone()), FRAME_COST * SHARDS);
    let a = write(&device, 2, 10);
    let blob = Block { height: 0, ..a };
    assert!(matches!(pager.value(a), Err(Error::Corrupt(_))));
    assert!(matches!(pager.fetch(blob), Err(Error::Corrupt(_))));
    let old = pager.value(blob).unwrap();
    assert!(Arc::ptr_eq(&old, &pager.value(blob).unwrap()));
    assert_eq!(pager.stats(), (FRAME_COST, 1, 1));
    assert_eq!(pager.fetch(a).unwrap().value(0), [10]);
    assert_eq!(pager.stats(), (ALLOCATION_UNIT + OVERHEAD, 2, 1));
    let b = write(&device, 2, 11);
    let new = Block { height: 0, ..b };
    assert_ne!(*old, *pager.value(new).unwrap());
    assert_eq!(pager.stats(), (FRAME_COST, 3, 1));
    pager.resize(0);
    assert!(matches!(pager.value(blob), Err(Error::Corrupt(_))));
    assert_eq!(pager.stats(), (0, 4, 1));
}

#[test]
fn parked_thread_does_not_pin_page_bytes() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let pager = Pager::new(Some(device.clone()), FRAME_COST * SHARDS);
    let at = write(&device, 2, 42);
    let ready = Barrier::new(2);
    let parked = Barrier::new(2);
    let first = Arc::downgrade(&pager.fetch(at).unwrap());
    let still_alive = thread::scope(|s| {
        s.spawn(|| {
            let result = pager.fetch(at).map(|_| ());
            ready.wait();
            parked.wait();
            result.unwrap();
            assert_eq!(pager.fetch(at).unwrap().value(0), [42]);
        });
        ready.wait();
        pager.resize(0);
        let alive = first.upgrade().is_some();
        parked.wait();
        alive
    });
    assert!(!still_alive);
    assert_eq!(pager.stats(), (0, 2, 1));
}

#[test]
fn two_half_frame_charges_share_one_shard_until_trim() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    // These pages each use just under 1,920 bytes. Rounding either up to
    // 2 KiB would force one out after the per-entry overhead is counted.
    let first = write_bytes(&device, 2, &[1; 1890]);
    let second = write_bytes(&device, 2 + SHARDS as u64, &[2; 1890]);
    let pager = Pager::new(Some(device), FRAME_COST * SHARDS);
    for _ in 0..4 {
        assert_eq!(pager.fetch(first).unwrap().value(0), [1; 1890]);
        assert_eq!(pager.fetch(second).unwrap().value(0), [2; 1890]);
    }
    assert_eq!(pager.stats(), (FRAME_COST, 2, 6));
    pager.resize(0);
    assert_eq!(pager.stats(), (0, 2, 6));
    assert_eq!(pager.fetch(first).unwrap().value(0), [1; 1890]);
    assert_eq!(pager.stats(), (0, 3, 6));
}

#[test]
fn second_chance_eviction_obeys_its_capacity() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let at: Vec<_> = (0..6u8)
        .map(|i| write_bytes(&device, 2 + u64::from(i) * SHARDS as u64, &[i; 4000]))
        .collect();
    let pager = Pager::new(Some(device), FRAME_COST * SHARDS * 4);
    for block in &at[..4] {
        pager.fetch(*block).unwrap();
        pager.fetch(*block).unwrap();
    }
    pager.fetch(at[4]).unwrap();
    assert_eq!(pager.stats(), (FRAME_COST * 4, 5, 4));
    pager.resize(FRAME_COST * SHARDS);
    for block in &at {
        pager.fetch(*block).unwrap();
        assert_eq!(pager.stats().0, FRAME_COST);
    }
}

#[test]
fn returning_miss_can_displace_hot_entries_without_bypassing_validation() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let pager = Pager::new(Some(device.clone()), FRAME_COST * SHARDS);
    let small: Vec<_> = (0..5u8)
        .map(|i| write(&device, 2 + u64::from(i) * SHARDS as u64, i))
        .collect();
    let big = write_bytes(&device, 2 + 5 * SHARDS as u64, &[99; 4000]);
    for block in &small {
        pager.fetch(*block).unwrap();
        pager.fetch(*block).unwrap();
    }
    let before = pager.stats();
    assert_eq!(before, (5 * (ALLOCATION_UNIT + OVERHEAD), 5, 5));
    let bypass = pager.fetch(big).unwrap();
    assert!(!bypass.resident.load(Relaxed));
    assert_eq!(pager.stats(), (before.0, 6, 5));
    let admitted = pager.fetch(big).unwrap();
    assert!(admitted.resident.load(Relaxed));
    assert!(Arc::ptr_eq(&admitted, &pager.fetch(big).unwrap()));
    assert_eq!(pager.stats(), (FRAME_COST, 7, 6));
    // A matching hint tag cannot certify either the bytes or the slot.
    let mut damaged = big;
    damaged.digest[15] ^= 1;
    assert!(matches!(pager.fetch(damaged), Err(Error::Corrupt(_))));
    assert_eq!(pager.stats(), (FRAME_COST, 8, 6));
    pager.resize(0);
    assert!(!admitted.resident.load(Relaxed));
    assert_eq!(pager.stats().0, 0);
}

/// On Linux a new reader of a lock waits behind a queued writer. A drain
/// queues as a writer behind any read still in flight. A reader that
/// brought a stale root to the same stripe then waited for a read it had
/// no part in, although it could never use the pin.
#[test]
#[cfg(target_os = "linux")]
fn a_stale_root_does_not_wait_behind_a_drain() {
    use std::sync::mpsc::channel;
    use std::time::Duration;

    let epoch = epoch::Epoch::default();
    let stripe = RwLock::new(());
    let root = epoch.current();
    let in_flight = epoch.pin(&stripe, root).unwrap();
    thread::scope(|s| {
        let drain = s.spawn(|| epoch.drain(std::iter::once(&stripe), true));
        while epoch.current() == root {
            thread::yield_now();
        }
        // Let the drain reach the stripe. The result is the same if it
        // has not: only a missing early check can then pass by luck.
        thread::sleep(Duration::from_millis(50));
        let (answer, answered) = channel();
        let (epoch, stripe) = (&epoch, &stripe);
        s.spawn(move || answer.send(epoch.pin(stripe, root).is_none()));
        let refused = answered.recv_timeout(Duration::from_secs(5));
        drop(in_flight);
        assert_eq!(refused, Ok(true), "the reader waited for the drain");
        assert!(drain.join().unwrap());
        assert!(epoch.pin(stripe, epoch.current()).is_some());
    });
}
