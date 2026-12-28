//! Views from before a maintenance publication, and the tree that is kept
//! for them. Without a page cache every read checks its pages against their
//! digests, so a block that was written over too early can't pass unseen.
use crate::campaign::Rng;
use crate::device::{
    Device,
    FileId::{Data, Log},
};
use crate::fault::{FaultDevice, Image, Survivors};
use crate::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const PAGE: u64 = 4096;
const KEYS: usize = 300;

/// For each key the length of its value and the byte that fills it.
type Model = BTreeMap<u32, (usize, u8)>;

fn options() -> Options {
    Options {
        cache_bytes: 0,
        dirty_bytes: 256 << 10,
        ..Options::default()
    }
}

fn disk(options: &Options) -> (Database, FaultDevice) {
    let device = FaultDevice::new(Image::empty());
    let backend = Some((Arc::new(device.clone()) as _, true));
    let db = Database::from_device(options.clone(), backend).unwrap();
    (db, device)
}

fn expect(view: &ReadTransaction, store: &Store, model: &Model, what: &str) {
    let rows = view
        .scan(store, Scan::all())
        .unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(rows.len(), model.len(), "{what}");
    for ((key, value), (id, (len, byte))) in rows.iter().zip(model) {
        assert_eq!(key[..], id.to_be_bytes(), "{what}");
        assert!(
            value.len() == *len && value.iter().all(|b| b == byte),
            "{what}: key {id}"
        );
    }
}

/// Change a few rows, or many of them.
fn change<M>(tx: &mut Transaction<M>, store: &Store, model: &mut Model, rng: &mut Rng, n: usize) {
    for _ in 0..n {
        let id = rng.below(KEYS) as u32;
        if rng.below(5) == 0 {
            tx.remove(store, id.to_be_bytes()).unwrap();
            model.remove(&id);
            continue;
        }
        let len = [30, 700, 2600, 9000][rng.below(4)];
        let byte = rng.below(250) as u8;
        tx.put(store, id.to_be_bytes(), vec![byte; len]).unwrap();
        model.insert(id, (len, byte));
    }
}

/// Everything a database offers, in a random order, with views that stay
/// open across any number of publications.
fn run(seed: u64, overlap: bool) -> [usize; 5] {
    let mut rng = Rng::new(seed);
    let options = Options {
        cache_bytes: [0, 64 << 10][rng.below(2)],
        log_file_bytes: storage::LOG_START + [256 << 10, 4 << 20][rng.below(2)],
        header_flush: [HeaderFlush::Both, HeaderFlush::Deferred][rng.below(2)],
        page_checks: [PageChecks::OnOpen, PageChecks::OnRead][rng.below(2)],
        ..options()
    };
    let (db, device) = disk(&options);
    let store = db.create_store("rows").unwrap();
    db.overlapped_checkpoints(overlap).unwrap();
    let mut model = Model::new();
    let mut views: Vec<(ReadTransaction, Model)> = vec![];
    // The last sequence before the last publication.
    let mut boundary = None;
    let mut reserve = SpaceReserve::default();
    let [mut published, mut busy, mut kept, mut freed, mut flights] = [0; 5];
    for step in 0..260 {
        let what = format!("seed {seed} overlap {overlap} step {step}");
        let waiting = |views: &[(ReadTransaction, Model)], boundary: Option<u64>| {
            boundary.is_some_and(|b| views.iter().any(|(view, _)| view.sequence() <= b))
        };
        match rng.below(100) {
            0..45 => {
                let mut tx = db.write().unwrap();
                let n = 1 + rng.below(12);
                change(&mut tx, &store, &mut model, &mut rng, n);
                tx.commit().unwrap_or_else(|e| panic!("{what}: {e}"));
                // This was a writer's turn.
                let writer = db.inner.lock_writer().unwrap();
                let storage = writer.as_ref().unwrap();
                flights += usize::from(storage.in_flight());
                assert!(
                    !storage.holds_former() || storage.in_flight() || waiting(&views, boundary),
                    "{what}: kept for nobody"
                );
            }
            45..60 if views.len() < 5 => views.push((db.read().unwrap(), model.clone())),
            45..68 => {
                if !views.is_empty() {
                    drop(views.swap_remove(rng.below(views.len())));
                }
            }
            68..84 => {
                let limits = MaintenanceOptions::default();
                let mut tx = if rng.below(3) == 0 {
                    db.repack(limits)
                } else {
                    db.maintenance(limits)
                }
                .unwrap_or_else(|e| panic!("{what}: {e}"));
                let mut next = model.clone();
                for _ in 0..1 + rng.below(3) {
                    let n = 1 + rng.below(30);
                    change(&mut tx, &store, &mut next, &mut rng, n);
                    tx.stage().unwrap_or_else(|e| panic!("{what}: {e}"));
                    // A view can go at any point of the staging, and with
                    // it the tree that staging has avoided so far.
                    if !views.is_empty() && rng.below(3) == 0 {
                        drop(views.swap_remove(rng.below(views.len())));
                    }
                }
                expect(&tx, &store, &next, &what);
                if waiting(&views, boundary) {
                    let at = device.position();
                    assert!(matches!(tx.publish(), Err(Error::Busy)), "{what}");
                    assert_eq!(device.position(), at, "{what}: a refusal wrote");
                    expect(&tx, &store, &next, &what);
                    busy += 1;
                    match rng.below(3) {
                        0 => continue,
                        1 => {
                            let through = boundary.unwrap();
                            db.revoke_before(through + 1).unwrap();
                            views.retain(|(view, _)| view.sequence() > through);
                        }
                        _ => views.retain(|(view, _)| Some(view.sequence()) > boundary),
                    }
                }
                let before = db.stats().sequence;
                tx.publish().unwrap_or_else(|e| panic!("{what}: {e}"));
                boundary = Some(before);
                model = next;
                published += 1;
                kept += usize::from(waiting(&views, boundary));
                assert!(waiting(&views, boundary) || db.stats().held_pages == 0);
            }
            84..88 => db.checkpoint().unwrap_or_else(|e| panic!("{what}: {e}")),
            88..90 => drop(db.trim_files().unwrap_or_else(|e| panic!("{what}: {e}"))),
            90..92 => drop(db.compact_files().unwrap_or_else(|e| panic!("{what}: {e}"))),
            92..94 => db.verify().unwrap_or_else(|e| panic!("{what}: {e}")),
            94..96 => {
                let limit = db.stats().durable_sequence.unwrap();
                let through = limit - rng.below(3.min(limit as usize)) as u64;
                let old = views.iter().filter(|(v, _)| v.sequence() < through);
                let old = old.count();
                assert_eq!(db.revoke_before(through).unwrap(), old, "{what}");
                views.retain(|(view, _)| view.sequence() >= through);
            }
            96..98 => {
                reserve = SpaceReserve {
                    data_bytes: rng.below(60) as u64 * PAGE,
                    log_bytes: 0,
                };
                db.set_space_reserve(reserve).unwrap();
            }
            _ => {
                let survivors = [
                    Survivors::Nothing,
                    Survivors::Everything,
                    Survivors::Newest,
                    Survivors::Sectors(seed + step),
                    Survivors::Torn(seed + step),
                ][rng.below(5)];
                let image = device.image().after_power_loss(survivors);
                let device = Arc::new(FaultDevice::new(image));
                let again = Database::from_device(options.clone(), Some((device, false)))
                    .unwrap_or_else(|e| panic!("{what}: {e}"));
                again.verify().unwrap_or_else(|e| panic!("{what}: {e}"));
                assert_eq!(again.stats().held_pages, 0);
                let view = again.read().unwrap();
                expect(&view, &view.store("rows").unwrap(), &model, &what);
            }
        }
        let before = db.stats().held_pages;
        {
            let writer = db.inner.lock_writer().unwrap();
            writer.as_ref().unwrap().check_held(&what);
        }
        let stats = db.stats();
        assert!(!stats.stopped, "{what}");
        let used = stats.live_pages + stats.held_pages;
        assert!(stats.data_file_bytes >= storage::DATA_START + used * PAGE);
        let spare = stats.space_available.data_bytes;
        assert!(spare >= reserve.data_bytes, "{what}: {spare} left");
        freed += usize::from(before != 0 && !waiting(&views, boundary));
        expect(&db.read().unwrap(), &store, &model, &what);
        // Whatever wrote over a block has left it so.
        if step % 5 == 0 {
            for (view, model) in &views {
                expect(view, &store, model, &what);
            }
        }
    }
    for (view, model) in &views {
        expect(view, &store, model, "at the end");
    }
    drop(views);
    db.trim_files().unwrap();
    assert_eq!(db.stats().held_pages, 0);
    db.verify().unwrap();
    [published, busy, kept, freed, flights]
}

#[test]
fn views_read_on_whatever_follows_a_publication() {
    let flights = runs(false);
    assert_eq!(flights, 0);
}

#[test]
fn views_read_on_beside_overlapped_checkpoints() {
    let flights = runs(true);
    assert!(flights > 20);
}

fn runs(overlap: bool) -> usize {
    let mut totals = [0; 5];
    for seed in 0..6 {
        for (total, n) in totals.iter_mut().zip(run(seed, overlap)) {
            *total += n;
        }
    }
    eprintln!("published, busy, kept, freed, flights: {totals:?}");
    let [published, busy, kept, freed, flights] = totals;
    assert!(published > 150 && busy > 30 && kept > 50 && freed > 10);
    flights
}

/// Rows of one leaf each.
fn filled(options: &Options, rows: u32) -> (Database, FaultDevice, Store) {
    let (db, device) = disk(options);
    let store = db.create_store("rows").unwrap();
    for range in (0..rows).collect::<Vec<_>>().chunks(20) {
        let mut tx = db.write().unwrap();
        for id in range {
            tx.put(&store, id.to_be_bytes(), [1; 2600]).unwrap();
        }
        tx.commit().unwrap();
    }
    db.checkpoint().unwrap();
    (db, device, store)
}

fn replace(db: &Database, store: &Store, rows: u32, byte: u8) -> Maintenance {
    let mut tx = db.maintenance(MaintenanceOptions::default()).unwrap();
    for id in 0..rows {
        tx.put(store, id.to_be_bytes(), [byte; 2600]).unwrap();
    }
    tx
}

fn all(rows: u32, byte: u8) -> Model {
    (0..rows).map(|id| (id, (2600, byte))).collect()
}

/// The space of the kept tree counts against every limit, and comes back
/// at the first turn after its last reader.
#[test]
fn a_full_file_refuses_changes_until_the_old_readers_have_gone() {
    let (db, device, store) = filled(&options(), 40);
    let old = db.read().unwrap();
    replace(&db, &store, 40, 2).publish().unwrap();
    let stats = db.stats();
    assert!(stats.held_pages >= 40, "{stats:?}");
    let left = stats.space_available.data_bytes / PAGE;
    let slots = (stats.data_file_bytes - storage::DATA_START) / PAGE;
    assert_eq!(left, slots - stats.live_pages - stats.held_pages);
    device.set_capacity(device.len(Data).unwrap() + device.len(Log).unwrap());

    // Each round makes every leaf dirty again.
    let write = |byte: u8| {
        let mut tx = db.write().unwrap();
        for id in 0..40u32 {
            tx.put(&store, id.to_be_bytes(), vec![byte; 2600]).unwrap();
        }
        tx.commit()
    };
    let refused = (3..8).position(|byte| match write(byte) {
        Ok(_) => false,
        Err(Error::Pressure(_)) => true,
        Err(e) => panic!("{e}"),
    });
    let last = 2 + refused.expect("both trees and any number of changes fit") as u8;
    expect(&old, &store, &all(40, 1), "the old view");
    expect(&db.read().unwrap(), &store, &all(40, last), "a new view");
    assert!(db.stats().held_pages >= 40);
    drop(old);
    for byte in 10..20 {
        write(byte).unwrap();
    }
    assert_eq!(db.stats().held_pages, 0);
    expect(&db.read().unwrap(), &store, &all(40, 19), "at the end");
    db.verify().unwrap();
}

/// The publication itself can meet a device that is full, with both trees
/// on it, and tries again when there is room.
#[test]
fn a_full_device_keeps_the_staged_work_beside_an_old_reader() {
    let (db, device, store) = filled(&options(), 20);
    let mut tx = replace(&db, &store, 60, 2);
    tx.stage().unwrap();
    device.set_capacity(device.len(Data).unwrap() + device.len(Log).unwrap());
    let old = db.read().unwrap();
    let mut capacity = device.len(Data).unwrap() + device.len(Log).unwrap();
    let mut refused = 0;
    while let Err(e) = tx.publish() {
        assert!(matches!(e, Error::Pressure(_)), "{e}");
        expect(&tx, &store, &all(60, 2), "staged");
        expect(&db.read().unwrap(), &store, &all(20, 1), "committed");
        capacity += PAGE;
        refused += 1;
        assert!(refused < 1000);
        device.set_capacity(capacity);
    }
    drop(tx);
    device.set_capacity(u64::MAX);
    expect(&old, &store, &all(20, 1), "the old view");
    expect(&db.read().unwrap(), &store, &all(60, 2), "a new view");
    let mut tx = db.write().unwrap();
    tx.put(&store, 7u32.to_be_bytes(), [9; 100]).unwrap();
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    expect(&old, &store, &all(20, 1), "the old view");
}

/// A lifetime ends the wait without anybody's help.
#[test]
fn an_expired_view_gives_up_the_kept_tree() {
    let options = Options {
        view_lifetime: Some(Duration::from_millis(200)),
        ..options()
    };
    let (db, _, store) = filled(&options, 30);
    let old = db.read().unwrap();
    replace(&db, &store, 30, 2).publish().unwrap();
    expect(&old, &store, &all(30, 1), "the old view");
    assert!(db.stats().held_pages > 0);
    std::thread::sleep(Duration::from_millis(250));
    replace(&db, &store, 30, 3).publish().unwrap();
    assert_eq!(db.stats().held_pages, 0);
    let row = old.get(&store, 1u32.to_be_bytes());
    assert!(matches!(row, Err(Error::Expired)));
    expect(&db.read().unwrap(), &store, &all(30, 3), "a new view");
}

/// Files shrink beside an old reader, but never into what it reads.
#[test]
fn trimming_and_compacting_leave_the_kept_tree_alone() {
    let (db, _, store) = filled(&options(), 60);
    let mut tx = db.maintenance(MaintenanceOptions::default()).unwrap();
    for id in 4..60u32 {
        tx.remove(&store, id.to_be_bytes()).unwrap();
    }
    let old = db.read().unwrap();
    tx.publish().unwrap();
    drop(tx);
    db.trim_files().unwrap();
    let beside = db.stats();
    assert!(beside.held_pages > 50);
    db.compact_files().unwrap();
    assert_eq!(db.stats().data_file_bytes, beside.data_file_bytes);
    expect(&old, &store, &all(60, 1), "the old view");
    drop(old);
    db.compact_files().unwrap();
    let after = db.stats();
    assert_eq!(after.held_pages, 0);
    assert!(after.data_file_bytes < beside.data_file_bytes);
    expect(&db.read().unwrap(), &store, &all(4, 1), "the rest");
}

/// The kept tree is no part of a reserve, neither when the host asks for
/// one nor when the files are trimmed down to it.
#[test]
fn a_reserve_is_provided_beside_the_kept_tree() {
    let (db, _, store) = filled(&options(), 40);
    let old = db.read().unwrap();
    replace(&db, &store, 40, 2).publish().unwrap();
    let held = db.stats().held_pages;
    assert!(held >= 40);
    let reserve = SpaceReserve {
        data_bytes: db.stats().space_available.data_bytes + 10 * PAGE,
        log_bytes: 0,
    };
    db.set_space_reserve(reserve).unwrap();
    assert!(db.stats().space_available.data_bytes >= reserve.data_bytes);
    for _ in 0..2 {
        db.trim_files().unwrap();
        assert!(db.stats().space_available.data_bytes >= reserve.data_bytes);
    }
    assert_eq!(db.stats().held_pages, held);
    expect(&old, &store, &all(40, 1), "the old view");
}

/// Neither the publication nor the commits after it make the tree larger
/// here. They still take up space, since the blocks they replace stay in
/// use, and may not take it from the reserve.
#[test]
fn a_reserve_survives_changes_that_only_replace_shared_blocks() {
    let (db, device, store) = filled(&options(), 60);
    let reserve = SpaceReserve {
        data_bytes: 100 * PAGE,
        log_bytes: 0,
    };
    db.set_space_reserve(reserve).unwrap();
    let kept = |what: &str| {
        let left = db.stats().space_available.data_bytes;
        assert!(left >= reserve.data_bytes, "{what}: {left} left");
    };
    let old = db.read().unwrap();
    replace(&db, &store, 60, 1).publish().unwrap();
    kept("a whole new tree");
    drop(old);

    let old = db.read().unwrap();
    replace(&db, &store, 2, 2).publish().unwrap();
    kept("a small publication");
    let write = |id: u32| {
        let mut tx = db.write().unwrap();
        for id in id..id + 6 {
            tx.put(&store, id.to_be_bytes(), [3; 2600]).unwrap();
        }
        tx.commit()
    };
    for id in [6, 12, 18] {
        let held = db.stats().held_pages;
        write(id).unwrap();
        // They count at once, not only from the next checkpoint on.
        assert!(db.stats().held_pages >= held + 6);
        kept("a commit");
        db.checkpoint().unwrap();
        kept("a checkpoint");
    }
    // All that is left is reserved, and the device has no more.
    let rest = db.stats().space_available;
    db.set_space_reserve(rest).unwrap();
    device.set_capacity(device.len(Data).unwrap() + device.len(Log).unwrap());
    assert!(matches!(write(24), Err(Error::Pressure(_))));
    db.checkpoint().unwrap();
    assert!(db.stats().space_available.data_bytes >= rest.data_bytes);
    expect(&old, &store, &all(60, 1), "the old view");
}

/// Overwritten values that no old view reads don't stay charged to the
/// budget, neither at the publication nor as those views go one by one.
#[test]
fn the_history_of_a_kept_tree_shrinks_with_its_readers() {
    let (db, _, store) = filled(&options(), 10);
    let write = |byte: u8| {
        let mut tx = db.write().unwrap();
        for id in 0..10u32 {
            tx.put(&store, id.to_be_bytes(), vec![byte; 2600]).unwrap();
        }
        tx.commit().unwrap();
    };
    let first = db.read().unwrap();
    write(2);
    let second = db.read().unwrap();
    write(3);
    let third = db.read().unwrap();
    assert!(db.stats().history_versions >= 20);
    drop(first);
    replace(&db, &store, 10, 4).publish().unwrap();
    assert_eq!(db.stats().history_versions, 10);
    expect(&second, &store, &all(10, 2), "the second view");
    expect(&third, &store, &all(10, 3), "the third view");
    drop(second);
    db.trim(0).unwrap();
    assert_eq!(db.stats().history_versions, 0);
    expect(&third, &store, &all(10, 3), "the third view");
}

/// A checkpoint in flight has the allocation map, and with it the only
/// list of blocks that the next allocations avoid. The kept tree stays
/// until that map is back.
#[test]
fn the_kept_tree_outlasts_a_checkpoint_in_flight() {
    let (db, _, store) = filled(&options(), 60);
    db.overlapped_checkpoints(true).unwrap();
    for revoke in [false, true] {
        let old = db.read().unwrap();
        replace(&db, &store, 60, 2).publish().unwrap();
        let flies = || {
            let writer = db.inner.lock_writer().unwrap();
            let storage = writer.as_ref().unwrap();
            storage.check_held("beside a flight");
            (storage.in_flight(), storage.holds_former())
        };
        let write = |rows: std::ops::Range<u32>| {
            let mut tx = db.write().unwrap();
            for id in rows {
                tx.put(&store, id.to_be_bytes(), [3; 900]).unwrap();
            }
            tx.commit_with(Durability::Process).unwrap();
        };
        // The first is over half the budget, so the second begins with a cut.
        // It leaves the full pages of the first alone and fits beside them.
        write(1000..1150);
        write(59..60);
        if revoke {
            assert_eq!(db.revoke_before(old.sequence() + 1).unwrap(), 1);
        } else {
            drop(old);
            write(59..60);
        }
        assert_eq!(flies(), (true, true));
        // Each turn takes one step of the checkpoint.
        for _ in 0..12 {
            write(59..60);
        }
        assert!(!flies().1, "the tree was never given up");
        db.checkpoint().unwrap();
        flies();
        db.verify().unwrap();
    }
}

/// Staging begins with the kept tree still in the way. Once that has gone,
/// the file has just enough room for the rest of the work, in its blocks.
#[test]
fn staging_takes_over_the_blocks_of_a_kept_tree() {
    for revoke in [false, true] {
        let options = Options {
            data_file_bytes: storage::DATA_START + 92 * PAGE,
            ..options()
        };
        let (db, _, store) = filled(&options, 40);
        let old = db.read().unwrap();
        replace(&db, &store, 40, 2).publish().unwrap();
        let stats = db.stats();
        assert!(stats.live_pages + stats.held_pages > 80);
        let mut tx = db.maintenance(MaintenanceOptions::default()).unwrap();
        tx.put(&store, 0u32.to_be_bytes(), [3; 2600]).unwrap();
        tx.stage().unwrap();
        for id in 1..40u32 {
            tx.put(&store, id.to_be_bytes(), [3; 2600]).unwrap();
        }
        assert!(matches!(tx.stage(), Err(Error::Pressure(_))));
        expect(&old, &store, &all(40, 1), "the old view");
        if revoke {
            assert_eq!(db.revoke_before(old.sequence() + 1).unwrap(), 1);
        } else {
            drop(old);
        }
        tx.stage().unwrap();
        tx.publish().unwrap();
        assert_eq!(db.stats().held_pages, 0);
        expect(&db.read().unwrap(), &store, &all(40, 3), "a new view");
        db.verify().unwrap();
    }
}
