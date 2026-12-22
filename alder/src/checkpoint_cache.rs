//! Checkpoint cache seeding. Counts are device calls and cache hits from
//! `stats()`. No assertion relies on timing or OS cache behavior.
//! Writes use the public API. A fault device supplies the damaged block.

use crate::device::{Device, FileId};
use crate::fault::{Call, Fault, FaultDevice, Image};
use crate::{Database, Error, Options, Stats, Store};
use std::sync::Arc;

/// Matches the pager's per-frame charge.
const FRAME: usize = 4096 + 256;
const HOT: u32 = 300;

fn key(i: u32) -> [u8; 4] {
    i.to_be_bytes()
}

fn open(frames: usize) -> (Database, Arc<FaultDevice>, Store) {
    let dev = Arc::new(FaultDevice::new(Image::empty()));
    let options = Options {
        cache_bytes: frames * FRAME,
        ..Options::default()
    };
    let db = Database::from_device(options, Some((dev.clone() as Arc<dyn Device>, true))).unwrap();
    let store = db.create_store("s").unwrap();
    (db, dev, store)
}

fn fill(db: &Database, s: &Store, keys: impl Iterator<Item = u32>, version: u8) {
    let mut tx = db.write().unwrap();
    for i in keys {
        tx.put(s, key(i), [version; 200]).unwrap();
    }
    tx.commit().unwrap();
}

/// Reads and hits for one pass over the hot set, which must hold `version`.
fn pass(db: &Database, s: &Store, version: u8) -> (u64, u64) {
    pass_over(db, s, HOT, version)
}

fn pass_over(db: &Database, s: &Store, hot: u32, version: u8) -> (u64, u64) {
    let before = db.stats();
    let read = db.read().unwrap();
    for i in 0..hot {
        assert_eq!(read.get(s, key(i)).unwrap().unwrap(), [version; 200]);
    }
    drop(read);
    let after = db.stats();
    (
        after.page_reads - before.page_reads,
        after.cache_hits - before.cache_hits,
    )
}

fn report(label: &str, cold: (u64, u64), warm: (u64, u64), stats: &Stats) {
    eprintln!(
        "{label}: first pass reads={} hits={}, second pass reads={} hits={}, cache frames={}",
        cold.0,
        cold.1,
        warm.0,
        warm.1,
        stats.cache_bytes / FRAME
    );
}

/// F5: overwrite a warm hot set, then read it straight after the checkpoint.
#[test]
fn hot_set_stays_warm_across_its_checkpoint() {
    let (db, _, s) = open(256);
    fill(&db, &s, 0..2000, 1);
    db.checkpoint().unwrap();
    pass(&db, &s, 1);
    fill(&db, &s, 0..HOT, 2);
    let reads = db.stats().page_reads;
    db.checkpoint().unwrap();
    assert_eq!(db.stats().page_reads, reads, "sealing reads nothing");
    let cold = pass(&db, &s, 2);
    let warm = pass(&db, &s, 2);
    report("hot set", cold, warm, &db.stats());
    assert_eq!(warm.0, 0);
    assert!(db.stats().cache_bytes <= 256 * FRAME);
    // Without seeding the first pass costs 23 reads.
    assert_eq!(cold.0, 0, "the sealed paths are already cached");
}

/// A checkpoint whose pages are not read again must not displace a warm
/// set: neither one larger than the cache, nor a smaller one into a full
/// cache. The last figure is the cost without seeding. A plain install
/// costs 66 in the second case, and with no size gate 22 in the first.
#[test]
fn write_only_checkpoint_does_not_sweep_the_hot_set() {
    for (frames, hot, bulk, unseeded) in [
        (64, HOT, 4000, 4),
        (64, 1000, 400, 25),
        (64, 1000, 8000, 25),
    ] {
        let (db, _, s) = open(frames);
        fill(&db, &s, 0..hot, 1);
        db.checkpoint().unwrap();
        pass_over(&db, &s, hot, 1);
        pass_over(&db, &s, hot, 1);
        // All outside the hot range.
        fill(&db, &s, 100_000..100_000 + bulk, 3);
        db.checkpoint().unwrap();
        let cold = pass_over(&db, &s, hot, 1);
        let warm = pass_over(&db, &s, hot, 1);
        report(&format!("write-only {hot}+{bulk}"), cold, warm, &db.stats());
        assert!(db.stats().cache_bytes <= frames * FRAME);
        assert!(cold.0 <= unseeded, "hot set swept: {cold:?}");
    }
}

/// Repeatedly overwrite a hot set that fits in the cache, with the
/// superseded versions still resident. Without seeding: 23 reads a cycle.
#[test]
fn repeated_hot_checkpoints_stay_warmer() {
    let (db, _, s) = open(64);
    fill(&db, &s, 0..20_000, 1);
    db.checkpoint().unwrap();
    let mut reads = Vec::new();
    for version in 2..8 {
        fill(&db, &s, 0..HOT, version);
        db.checkpoint().unwrap();
        reads.push(pass(&db, &s, version).0);
    }
    eprintln!("hot cycles: reads {reads:?}");
    assert!(reads.iter().sum::<u64>() <= 6 * 23 / 2, "{reads:?}");
}

#[test]
fn zero_and_tiny_caches_stay_within_their_limit() {
    for frames in [0, 1, 5] {
        let (db, _, s) = open(frames);
        fill(&db, &s, 0..2000, 1);
        db.checkpoint().unwrap();
        pass(&db, &s, 1);
        fill(&db, &s, 0..HOT, 2);
        db.checkpoint().unwrap();
        pass(&db, &s, 2);
        assert!(db.stats().cache_bytes <= frames * FRAME, "{frames} frames");
        if frames == 0 {
            assert_eq!(db.stats().cache_hits, 0);
        }
    }
}

/// A seeded page is not read back. Damage stays hidden from a warm read
/// until eviction, but `verify` and any later physical read still see it.
#[test]
fn warm_seed_does_not_hide_damage_from_verify_or_a_cold_read() {
    let (db, dev, s) = open(256);
    fill(&db, &s, 0..HOT, 1);
    db.checkpoint().unwrap();
    let block = (db.stats().data_file_bytes / 4096 - 1) * 4096;
    // Damage every written data block. The last root write is among them.
    for at in (crate::storage::DATA_START..=block).step_by(4096) {
        let mut bytes = [0; 4096];
        dev.read(FileId::Data, at, &mut bytes).unwrap();
        bytes[100] ^= 1;
        dev.write(FileId::Data, at, &bytes).unwrap();
    }
    let read = db.read().unwrap();
    let warm = read.get(&s, key(0));
    drop(read);
    // Without seeding this read fails as corrupt.
    assert_eq!(warm.unwrap().unwrap(), [1; 200]);
    assert!(matches!(db.verify(), Err(Error::Corrupt(_))));
    assert!(db.stats().stopped);
}

#[test]
fn trimmed_seed_reads_the_device_again() {
    let (db, dev, s) = open(256);
    fill(&db, &s, 0..HOT, 1);
    db.checkpoint().unwrap();
    let end = db.stats().data_file_bytes;
    for at in (crate::storage::DATA_START..end).step_by(4096) {
        let mut bytes = [0; 4096];
        dev.read(FileId::Data, at, &mut bytes).unwrap();
        bytes[100] ^= 1;
        dev.write(FileId::Data, at, &bytes).unwrap();
    }
    db.trim(0).unwrap();
    let read = db.read().unwrap();
    assert!(matches!(read.get(&s, key(0)), Err(Error::Corrupt(_))));
}

/// Blocks reused by later checkpoints: an old view must still read the old
/// value and the newest view the newest, whatever the cache holds.
#[test]
fn reused_slots_never_return_another_version() {
    let (db, _, s) = open(64);
    fill(&db, &s, 0..HOT, 1);
    db.checkpoint().unwrap();
    let old = db.read().unwrap();
    for version in 2..6 {
        fill(&db, &s, 0..HOT, version);
        db.checkpoint().unwrap();
        pass(&db, &s, version);
    }
    for i in 0..HOT {
        assert_eq!(old.get(&s, key(i)).unwrap().unwrap(), [1; 200]);
    }
    drop(old);
    for version in 6..9 {
        fill(&db, &s, 0..HOT, version);
        db.checkpoint().unwrap();
    }
    db.trim(0).unwrap();
    db.trim(64 * FRAME).unwrap();
    pass(&db, &s, 8);
    assert!(db.verify().is_ok());
}

/// Overflow values are written by the checkpoint but are never seeded.
#[test]
fn checkpoint_does_not_seed_overflow_values() {
    let (db, _, s) = open(256);
    let mut tx = db.write().unwrap();
    tx.put(&s, b"big", [7; 20_000]).unwrap();
    tx.put(&s, b"one", [8; 3000]).unwrap();
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    let frames = db.stats().cache_bytes / FRAME;
    let before = db.stats().page_reads;
    let read = db.read().unwrap();
    assert_eq!(read.get(&s, b"big").unwrap().unwrap(), [7; 20_000]);
    assert_eq!(read.get(&s, b"one").unwrap().unwrap(), [8; 3000]);
    assert!(db.stats().page_reads - before >= 5, "value blocks are read");
    assert!(frames <= 2, "only tree pages were seeded: {frames}");
}

/// Reopening and recovery start cold: nothing is seeded outside an
/// ordinary checkpoint, and a reopened cache only holds what open read.
#[test]
fn reopen_does_not_inherit_seeds() {
    let dev = Arc::new(FaultDevice::new(Image::empty()));
    let options = Options {
        cache_bytes: 256 * FRAME,
        ..Options::default()
    };
    let db = Database::from_device(
        options.clone(),
        Some((dev.clone() as Arc<dyn Device>, true)),
    )
    .unwrap();
    let s = db.create_store("s").unwrap();
    fill(&db, &s, 0..HOT, 1);
    db.checkpoint().unwrap();
    fill(&db, &s, 0..HOT, 2);
    db.sync().unwrap();
    drop(db);
    let db = Database::from_device(options, Some((dev as Arc<dyn Device>, false))).unwrap();
    let stats = db.stats();
    assert!(stats.cache_bytes / FRAME <= stats.page_reads as usize);
    let s = db.store("s").unwrap();
    pass(&db, &s, 2);
}

/// A checkpoint that fails after seeding some pages stops the instance.
/// Its pages are unreachable: no published root refers to them.
#[test]
fn failed_checkpoint_publishes_nothing_it_seeded() {
    for fault in [
        Fault::on(Call::Write).file(FileId::Data).after(3),
        Fault::on(Call::Sync).file(FileId::Data),
    ] {
        let (db, dev, s) = open(64);
        fill(&db, &s, 0..HOT, 1);
        db.checkpoint().unwrap();
        let old = db.read().unwrap();
        fill(&db, &s, 0..HOT, 2);
        dev.inject(fault);
        assert!(db.checkpoint().is_err());
        assert!(db.stats().stopped);
        assert!(db.stats().cache_bytes <= 64 * FRAME);
        for i in 0..HOT {
            match old.get(&s, key(i)) {
                Ok(v) => assert_eq!(v.unwrap(), [1; 200]),
                Err(e) => assert!(matches!(e, Error::Stopped), "{e:?}"),
            }
        }
        assert!(matches!(db.read().map(drop), Err(Error::Stopped)));
    }
}

/// Freeing a replaced tree takes milliseconds for a large checkpoint. Each
/// way of holding the writer position must leave that until the position
/// is free again, and none may leave the tree behind.
#[test]
fn a_replaced_tree_is_freed_only_after_the_writer_position_and_never_kept() {
    let dev = Arc::new(FaultDevice::new(Image::empty()));
    let options = Options {
        dirty_bytes: 1 << 20,
        ..Options::default()
    };
    let db = Database::from_device(options, Some((dev as Arc<dyn Device>, true))).unwrap();
    let s = db.create_store("s").unwrap();
    let inner = &db.inner;

    fill(&db, &s, 0..HOT, 1);
    let mut writer = inner.lock_writer().unwrap();
    inner.checkpoint(writer.as_mut().unwrap()).unwrap();
    assert_eq!(inner.replaced(), 1, "freed under the writer position");
    drop(writer);
    assert_eq!(inner.replaced(), 0);

    // A commit leader answers its group before it frees anything.
    fill(&db, &s, 0..HOT, 2);
    let mut writer = inner.lock_writer().unwrap();
    inner.checkpoint(writer.as_mut().unwrap()).unwrap();
    let replaced = writer.release();
    assert_eq!((replaced.len(), inner.replaced()), (1, 0));
    drop(inner.try_lock_writer().unwrap());
    drop(replaced);

    fill(&db, &s, 0..HOT, 3);
    db.checkpoint().unwrap();
    assert_eq!(inner.replaced(), 0);

    // Maintenance takes the position without waiting and checkpoints first.
    fill(&db, &s, 0..HOT, 4);
    let before = db.stats().checkpoint_sequence;
    drop(
        db.maintenance(crate::MaintenanceOptions::default())
            .unwrap(),
    );
    assert_ne!(db.stats().checkpoint_sequence, before);
    assert_eq!(inner.replaced(), 0);

    // Checkpoints forced by a full dirty budget, inside ordinary commits.
    let before = db.stats().checkpoint_sequence;
    let mut forced = 0;
    for round in 0..64u32 {
        let seen = db.stats().checkpoint_sequence;
        fill(&db, &s, round * 1000..round * 1000 + 400, 5);
        forced += u32::from(db.stats().checkpoint_sequence != seen);
        assert_eq!(inner.replaced(), 0);
    }
    assert!(forced >= 2, "{forced} checkpoints since {before:?}");
    pass(&db, &s, 5);
}
