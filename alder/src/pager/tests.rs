use super::*;
use crate::fault::{FaultDevice, Image};
use crate::page::{Entry, Kind};
use std::sync::Barrier;
use std::thread;

#[test]
fn slot_recycling_and_resizing_preserve_the_clock_index_and_hint_lifetime() {
    let pager = Pager::new(None, 0);
    let page = Page::pack(Kind::Leaf, &[]).unwrap();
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
                clock.install(
                    id,
                    super::Entry::Value {
                        bytes: Arc::new([i as u8; SIZE]),
                        recent: true,
                    },
                );
                assert!(clock.get(at).is_none());
                assert_eq!(clock.value(id).is_some(), clock.capacity != 0);
            }
            _ => {
                let fits = clock.index.contains_key(&at.slot) || clock.pages.len() < clock.capacity;
                if i % 2 == 0 {
                    clock.offer(at, || pager.frame(page.clone()));
                    assert_eq!(clock.get(at).is_some(), fits);
                } else {
                    clock.install(at, super::Entry::Page(pager.frame(page.clone())));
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
        assert!(clock.pages.len() <= clock.capacity);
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
    let page = Page::pack(
        Kind::Branch,
        &[Entry {
            key: b"prefix",
            value: &[value],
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
fn hint_is_scoped_to_full_reference_and_open_device() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let pager = Pager::new(Some(device.clone()), FRAME_COST * SHARDS * 2);
    let a = write(&device, 2, 42);
    let _ = pager.fetch(a).unwrap();
    let old = pager.fetch(a).unwrap();
    assert_eq!(pager.fetch(a).unwrap().value(0), [42]);
    assert_eq!(pager.stats(), (FRAME_COST, 1, 2));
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
    assert_eq!(pager.stats(), (FRAME_COST, 2, 1));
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
fn second_chance_eviction_obeys_its_capacity() {
    let device = Arc::new(FaultDevice::new(Image::empty()));
    let at: Vec<_> = (0..6u8)
        .map(|i| write(&device, 2 + u64::from(i) * SHARDS as u64, i))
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
