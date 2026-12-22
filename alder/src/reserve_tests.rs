//! A journalled cleanup may change more pages than an ordinary one-row
//! delete, and can even grow the database. The host decides its allowance.
use crate::device::{
    Device,
    FileId::{Data, Log},
};
use crate::fault::{FaultDevice, Image, Survivors};
use crate::*;
use std::sync::Arc;

const PAGE: u64 = 4096;
/// Both copies of a file's header, before its first page or frame.
const HEADERS: u64 = crate::storage::DATA_START;
/// The first allocation of either file.
const SMALL: u64 = HEADERS + 2 * PAGE;

fn disk(options: &Options) -> (Database, FaultDevice) {
    let device = FaultDevice::new(Image::empty());
    let db =
        Database::from_device(options.clone(), Some((Arc::new(device.clone()), true))).unwrap();
    (db, device)
}

#[test]
fn a_two_commit_database_recovers_in_its_initial_allocation() -> Result<()> {
    let options = Options::default();
    let (db, device) = disk(&options);
    let store = db.create_store("s")?;
    let mut write = db.write()?;
    for i in 0..8 {
        write.put(&store, [i], [i; 64])?;
    }
    write.commit()?;
    assert_eq!((device.len(Data)?, device.len(Log)?), (SMALL, SMALL));
    let image = device.image().after_power_loss(Survivors::Nothing);
    drop(db);

    // Opening, reusing the log and replacing the sole leaf fit even
    // if the host has no additional space to offer.
    let device = FaultDevice::new(image);
    device.set_capacity(2 * SMALL);
    let db = Database::from_device(options, Some((Arc::new(device.clone()), false)))?;
    let store = db.store("s")?;
    for i in 0..8 {
        assert_eq!(db.read()?.get(&store, [i])?, Some(vec![i; 64]));
    }
    let mut write = db.write()?;
    write.put(&store, [1], b"again")?;
    write.commit()?;
    db.checkpoint()?;
    db.verify()?;
    assert_eq!((device.len(Data)?, device.len(Log)?), (SMALL, SMALL));

    device.set_capacity(u64::MAX);
    let mut write = db.write()?;
    write.put(&store, [8], [8; 4600])?;
    write.commit()?;
    assert_eq!(device.len(Data)?, HEADERS + 8 * PAGE);
    db.checkpoint()?;
    db.verify()
}

#[test]
fn log_recycling_is_bounded_and_skips_weak_or_reserve_writes() -> Result<()> {
    use Durability::{Durable, Process};
    // Each 4 KiB value needs two overflow blocks. The `None` case uses
    // the explicit reserve.
    for (keys, groups, level, recycle) in [
        (36u64, 160, Some(Durable), true),
        (36, 160, Some(Process), false),
        (36, 160, None, false),
        (60, 160, Some(Durable), false),  // over a third of the log
        (130, 420, Some(Durable), false), // over 256 dirty blocks
    ] {
        let (db, _device) = disk(&Options::default());
        let store = db.create_store("s")?;
        db.checkpoint()?;
        db.set_space_reserve(SpaceReserve {
            log_bytes: (groups * 2 + 1) * PAGE,
            ..Default::default()
        })?;
        let length = db.stats().log_file_bytes;
        for i in 0..groups {
            let mut w = db.write()?;
            w.put(&store, [(i % keys) as u8], vec![i as u8; PAGE as usize])?;
            w.commit_with(Process)?;
        }
        let full = db.stats();
        assert_eq!(full.checkpoint_sequence, Some(1));
        assert_eq!(full.log_used, groups * 2 * PAGE);
        assert_eq!(full.log_file_bytes, length);
        let mut w = db.write()?;
        w.put(&store, [0], vec![9; PAGE as usize])?;
        if let Some(level) = level {
            w.commit_with(level)?;
        } else {
            w.commit_using_reserve()?;
        }
        let after = db.stats();
        assert_eq!(after.log_file_bytes == length, recycle);
        assert_eq!(after.checkpoint_sequence == Some(full.sequence), recycle);
        db.verify()?;
    }
    Ok(())
}

#[test]
fn three_stores_and_journal_can_use_an_explicit_margin_on_full_storage() {
    let options = Options::default();
    let (db, device) = disk(&options);
    let mut setup = db.write().unwrap();
    let stores = ["groups", "members", "reverse"].map(|name| setup.create_store(name).unwrap());
    let journal = setup.create_journal("changes").unwrap();
    for store in &stores {
        for i in 0..80u8 {
            setup.put(store, [i], [i; 700]).unwrap();
        }
    }
    setup.commit().unwrap();
    db.checkpoint().unwrap();
    // Fill the remaining capacity with an explicit margin and then forbid
    // any further allocation. Each ordinary growth attempt must refuse.
    db.set_space_reserve(SpaceReserve {
        data_bytes: 20 * PAGE,
        log_bytes: 4 * PAGE,
    })
    .unwrap();
    let all = db.stats().space_available;
    db.set_space_reserve(all).unwrap();
    let bytes = device.len(Data).unwrap() + device.len(Log).unwrap();
    device.set_capacity(bytes);
    let before = db.read_durable().unwrap();
    let delete = || {
        let mut tx = db.write().unwrap();
        for store in &stores {
            tx.remove(store, [31]).unwrap();
        }
        tx.append(&journal, [42; 7000]).unwrap();
        tx
    };
    assert!(matches!(delete().commit(), Err(Error::Pressure(_))));
    assert_eq!(db.stats().sequence, before.sequence());
    let change = delete().commit_using_reserve().unwrap();
    assert_eq!(change.durability(), Durability::Durable);
    assert!(db.stats().space_available.data_bytes < all.data_bytes);
    assert_eq!(db.stats().space_reserve, all);
    for store in &stores {
        assert!(before.contains_key(store, [31]).unwrap());
        assert!(!db.read().unwrap().contains_key(store, [31]).unwrap());
    }
    assert!(before.scan(&journal, Scan::all()).unwrap().is_empty());
    let after = FaultDevice::new(device.image().after_power_loss(Survivors::Nothing));
    after.set_capacity(bytes);
    let reopened = Database::from_device(options, Some((Arc::new(after), false))).unwrap();
    assert_eq!(reopened.stats().space_reserve, SpaceReserve::default());
    let view = reopened.read_durable().unwrap();
    for old in &stores {
        let store = view.store(old.name()).unwrap();
        assert!(!view.contains_key(&store, [31]).unwrap());
        assert_eq!(view.keys(&store, Scan::all()).unwrap().len(), 79);
    }
    let journal = view.store("changes").unwrap();
    let rows = view.scan(&journal, Scan::all()).unwrap();
    assert_eq!(
        rows,
        vec![(change.stamp(0).unwrap().encode().to_vec(), vec![42; 7000])]
    );
}

#[test]
fn reserve_is_explicit_rounds_up_and_is_not_revoked_by_a_failed_change() {
    let (db, device) = disk(&Options::default());
    assert!(matches!(
        db.write().unwrap().commit_using_reserve(),
        Err(Error::Invalid(_))
    ));
    db.set_space_reserve(SpaceReserve {
        data_bytes: 1,
        log_bytes: 4097,
    })
    .unwrap();
    let target = SpaceReserve {
        data_bytes: PAGE,
        log_bytes: 2 * PAGE,
    };
    let stats = db.stats();
    assert_eq!(stats.space_reserve, target);
    assert!(stats.space_available.data_bytes >= target.data_bytes);
    assert!(stats.space_available.log_bytes >= target.log_bytes);
    device.set_capacity(stats.data_file_bytes + stats.log_file_bytes);
    assert!(matches!(
        db.set_space_reserve(SpaceReserve {
            data_bytes: 100 * PAGE,
            log_bytes: 0
        }),
        Err(Error::Pressure(_))
    ));
    assert_eq!(db.stats().space_reserve, target);
    assert!(matches!(
        db.set_space_reserve(SpaceReserve {
            data_bytes: u64::MAX,
            log_bytes: 0
        }),
        Err(Error::Limit(_))
    ));
    let m = db.maintenance(MaintenanceOptions::default()).unwrap();
    assert!(matches!(
        db.set_space_reserve(SpaceReserve::default()),
        Err(Error::Busy)
    ));
    drop(m);
    db.set_space_reserve(SpaceReserve::default()).unwrap();
    assert_eq!(db.stats().space_reserve, SpaceReserve::default());
    assert_eq!(db.stats().space_available, stats.space_available);
    let memory = Database::memory().unwrap();
    assert!(matches!(
        memory.set_space_reserve(target),
        Err(Error::MemoryOnly)
    ));
    assert!(matches!(
        memory.write().unwrap().commit_using_reserve(),
        Err(Error::MemoryOnly)
    ));
}

#[test]
fn private_publication_must_preserve_reserved_room_too() {
    let (db, device) = disk(&Options::default());
    let store = db.create_store("s").unwrap();
    db.checkpoint().unwrap();
    // Staging needs one leaf and two blob pages before publication.
    db.set_space_reserve(SpaceReserve {
        data_bytes: 3 * PAGE,
        log_bytes: 0,
    })
    .unwrap();
    let target = db.stats().space_available;
    db.set_space_reserve(target).unwrap();
    device.set_capacity(device.len(Data).unwrap() + device.len(Log).unwrap());
    let mut work = db.maintenance(MaintenanceOptions::default()).unwrap();
    work.put(&store, "data", [0; 5000]).unwrap();
    work.stage().unwrap();
    assert!(matches!(work.try_publish(), Err(Error::Pressure(_))));
    work.resume_reads().unwrap();
    assert!(!db.read().unwrap().contains_key(&store, "data").unwrap());
    device.set_capacity(u64::MAX);
    work.try_publish().unwrap();
    assert!(db.stats().space_available.data_bytes >= target.data_bytes);
}
