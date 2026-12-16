//! Check both restart policies through the public API and the real file layer.
use alder::{Database, Durability, Error, Options, PageChecks};
use std::fs;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

fn quick() -> Options {
    let mut options = Options::default();
    options.page_checks = PageChecks::OnRead;
    options
}

fn seeded(path: &Path) {
    let db = quick().create(path).unwrap();
    let s = db.create_store("documents").unwrap();
    let mut tx = db.write().unwrap();
    // Keep this payload outside the catalog and routing pages read on open.
    tx.put(&s, 32u32.to_be_bytes(), [32; 4072]).unwrap();
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    db.verify().unwrap();
}

#[test]
fn reads_can_continue_during_an_integrity_check() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let p = dir.path().join("check");
    assert_eq!(Options::default().page_checks, PageChecks::OnOpen);
    assert!(matches!(
        Database::memory().unwrap().verify(),
        Err(Error::MemoryOnly)
    ));
    let db = quick().create(&p).unwrap();
    assert!(!db.stats().used_checkpoint_map);
    let store = db.create_store("store").unwrap();
    let reader = db.read().unwrap();
    let mut tx = db.write().unwrap();
    tx.put(&store, b"one", [7; 128]).unwrap();
    tx.commit_with(Durability::Process).unwrap();
    let before = db.stats();
    db.verify().unwrap();
    assert_eq!(before.durable_sequence, db.stats().durable_sequence);
    assert_eq!(before.checkpoint_sequence, db.stats().checkpoint_sequence);
    assert!(reader.get(&store, b"one").unwrap().is_none());
    let work = db.maintenance(Default::default()).unwrap();
    assert!(matches!(db.verify(), Err(Error::Busy)));
    assert!(reader.get(&store, b"one").unwrap().is_none());
    drop(work);
    db.verify().unwrap();
}

#[test]
fn can_change_policy_on_every_open() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let p = dir.path().join("alternate");
    let db = Database::create(&p).unwrap();
    let store = db.create_store("store").unwrap();
    let mut tx = db.write().unwrap();
    for k in 0..9000u32 {
        tx.put(&store, k.to_be_bytes(), [4u8; 64]).unwrap();
    }
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    drop(db);
    for (checks, hit) in [
        (PageChecks::OnRead, false),
        (PageChecks::OnRead, true),
        (PageChecks::OnOpen, false),
        (PageChecks::OnRead, false),
    ] {
        let mut opts = Options::default();
        opts.page_checks = checks;
        let db = opts.open(&p).unwrap();
        assert_eq!(db.stats().used_checkpoint_map, hit);
        db.verify().unwrap();
        let s = db.store("store").unwrap();
        let mut tx = db.write().unwrap();
        tx.put(&s, b"more", b"work").unwrap();
        tx.commit().unwrap();
        db.checkpoint().unwrap();
        db.verify().unwrap();
    }
}

// Deliberately bypass the engine to simulate a device returning damaged bytes.
fn damage(path: &Path, byte: u8) {
    let data = fs::read(path).unwrap();
    let offset = data
        .chunks_exact(4096)
        .position(|chunk| chunk[512..1024].iter().all(|&b| b == byte))
        .unwrap();
    let mut f = fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start((offset * 4096 + 777) as u64))
        .unwrap();
    f.write_all(&[byte ^ 0xab]).unwrap();
    f.sync_all().unwrap();
}

#[test]
fn deferred_corruption_stops_the_database_on_first_access() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let p = dir.path().join("late");
    seeded(&p);
    damage(&p.join("data.alder"), 32);
    assert!(matches!(Database::open(&p), Err(Error::Corrupt(_))));
    let db = quick().open(&p).unwrap();
    assert!(db.stats().used_checkpoint_map);
    let store = db.store("documents").unwrap();
    let snapshot = db.read().unwrap();
    assert!(matches!(
        snapshot.get(&store, 32u32.to_be_bytes()),
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(
        snapshot.get(&store, 2u32.to_be_bytes()),
        Err(Error::Stopped)
    ));
    assert!(matches!(db.write(), Err(Error::Stopped)));
}

#[test]
fn corruption_shared_with_a_private_tree_stops_both_views() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    for stage in [false, true] {
        let p = dir.path().join(if stage { "stage" } else { "read" });
        seeded(&p);
        damage(&p.join("data.alder"), 32);
        let db = quick().open(&p).unwrap();
        assert!(db.stats().used_checkpoint_map);
        let reader = db.read().unwrap();
        let store = reader.store("documents").unwrap();
        let key = 32u32.to_be_bytes();
        let mut work = db.maintenance(Default::default()).unwrap();
        if stage {
            work.remove(&store, key).unwrap();
            assert!(matches!(work.stage(), Err(Error::Corrupt(_))));
        } else {
            assert!(matches!(work.get(&store, key), Err(Error::Corrupt(_))));
        }
        assert!(matches!(reader.get(&store, b"other"), Err(Error::Stopped)));
        assert!(matches!(work.try_publish(), Err(Error::Stopped)));
        drop(work);
        assert!(matches!(db.write(), Err(Error::Stopped)));
    }
}

#[test]
fn verification_ignores_page_cache_and_does_not_repair() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let p = dir.path().join("corrupt");
    let db = quick().create(&p).unwrap();
    let store = db.create_store("docs").unwrap();
    let mut tx = db.write().unwrap();
    tx.put(&store, b"k", [71; 3000]).unwrap();
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    let view = db.read().unwrap();
    assert_eq!(view.get(&store, b"k").unwrap().unwrap(), [71; 3000]);
    damage(&p.join("data.alder"), 71);
    assert!(matches!(db.verify(), Err(Error::Corrupt(_))));
    assert!(matches!(db.read(), Err(Error::Stopped)));
    drop(view);
    drop(db);
    assert!(matches!(Database::open(&p), Err(Error::Corrupt(_))));
}
