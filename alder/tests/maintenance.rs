use alder::{Database, Durability, Error, MaintenanceOptions, Options, Scan, Stamp};
use std::thread;

#[test]
fn readers_keep_the_committed_base_until_a_nonblocking_switch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("db")).unwrap();
    let mut setup = db.write().unwrap();
    let data = setup.create_store("data").unwrap();
    let feed = setup.create_journal("journal").unwrap();
    setup.put(&data, "key", "original").unwrap();
    setup.commit_with(Durability::Process).unwrap();
    let held = db.read().unwrap();
    let writer = db.write().unwrap();
    assert!(matches!(
        db.maintenance(MaintenanceOptions::default()),
        Err(Error::Busy)
    ));
    drop(writer);
    let mut m = db.maintenance(MaintenanceOptions::default()).unwrap();
    let boundary = db.read_durable().unwrap().durable_position().unwrap();
    assert!(matches!(db.write(), Err(Error::Busy)));
    assert!(matches!(
        db.maintenance(MaintenanceOptions::default()),
        Err(Error::Busy)
    ));
    assert!(matches!(db.checkpoint(), Err(Error::Busy)));
    assert_eq!(m.append(&feed, "first").unwrap(), 0);
    m.put(&data, "key", "first").unwrap();
    assert_eq!(m.get(&data, "key").unwrap().as_deref(), Some(&b"first"[..]));
    m.stage().unwrap();
    assert_eq!(m.staged_edits(), 2);
    assert_eq!(db.stats().staging_bytes, 0);
    thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..150 {
                let r = db.read_durable().unwrap();
                assert_eq!(r.durable_position(), Some(boundary));
                assert_eq!(r.get(&data, "key").unwrap().unwrap(), b"original");
                assert!(r.scan(&feed, Scan::all()).unwrap().is_empty());
            }
        });
        for i in 0..30 {
            m.put(&data, "key", [i; 6300]).unwrap();
            m.stage().unwrap();
            assert_eq!(m.get(&data, "key").unwrap().unwrap(), [i; 6300]);
        }
    });
    m.put(&data, "key", "final").unwrap();
    let ordinal = m.append(&feed, "second").unwrap();
    assert_eq!(ordinal, 1);
    assert!(matches!(m.try_publish(), Err(Error::Busy)));
    assert!(matches!(db.read(), Err(Error::Busy)));
    assert_eq!(held.get(&data, "key").unwrap().unwrap(), b"original");
    m.resume_reads().unwrap();
    assert_eq!(
        db.read().unwrap().get(&data, "key").unwrap().unwrap(),
        b"original"
    );
    drop(held);
    let receipt = m.try_publish().unwrap();
    assert_eq!(receipt.sequence(), boundary.sequence() + 1);
    assert!(m.get(&data, "key").is_err());
    assert!(m.try_publish().is_err());
    let view = db.read_durable().unwrap();
    assert_eq!(view.get(&data, "key").unwrap().unwrap(), b"final");
    let journal = view
        .since(&feed, boundary)
        .unwrap()
        .collect::<alder::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(journal.len(), 2);
    assert_eq!(
        Stamp::decode(&journal[1].0).unwrap(),
        receipt.stamp(ordinal).unwrap()
    );
    let mut check = MaintenanceOptions::default();
    check.expected = Some(boundary);
    assert!(matches!(db.maintenance(check), Err(Error::Conflict)));
    assert!(db.write().is_ok());
}

#[test]
fn abort_and_limit_failures_never_publish_partial_batches() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::create(&path).unwrap();
    let data = db.create_store("data").unwrap();
    let mut opts = MaintenanceOptions::default();
    opts.max_edits = 2;
    let mut bulk = db.maintenance(opts).unwrap();
    bulk.put(&data, "key", "one").unwrap();
    bulk.stage().unwrap();
    bulk.put(&data, "key", "two").unwrap();
    bulk.stage().unwrap();
    bulk.put(&data, "key", "three").unwrap();
    assert!(matches!(bulk.try_publish(), Err(Error::Limit(_))));
    drop(bulk);
    assert_eq!(db.stats().staging_bytes, 0);
    let pin = db.read().unwrap();
    let mut bulk = db.maintenance(MaintenanceOptions::default()).unwrap();
    bulk.put(&data, "a", "discard").unwrap();
    assert!(matches!(bulk.try_publish(), Err(Error::Busy)));
    drop(bulk);
    assert!(db.write().is_ok());
    drop(pin);
    drop(db);
    let restored = Database::open(&path).unwrap();
    let data = restored.store("data").unwrap();
    assert!(
        restored
            .read()
            .unwrap()
            .scan(&data, Scan::all())
            .unwrap()
            .is_empty()
    );
}

#[cfg(target_os = "linux")]
#[test]
fn backup_of_old_durable_view_keeps_journal_order_but_rekeys_identity() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let copy = dir.path().join("copy");
    let db = Database::create(&source).unwrap();
    let mut setup = db.write().unwrap();
    let raw = setup.create_store("data").unwrap();
    let feed = setup.create_journal("feed").unwrap();
    let managed = setup.create_managed("index", "test").unwrap();
    setup.put(&managed, "row", "value").unwrap();
    let long = vec![0xff; 8000];
    setup.put(&raw, &long, vec![6; 12600]).unwrap();
    for i in 0..5000u32 {
        setup.put(&raw, i.to_be_bytes(), i.to_le_bytes()).unwrap();
    }
    setup.append(&feed, "first").unwrap();
    setup.commit().unwrap();
    let old = db.read_durable().unwrap();
    let position = old.durable_position().unwrap();
    let mut next = db.write().unwrap();
    next.drop_store(&managed).unwrap();
    next.remove(&raw, &long).unwrap();
    next.append(&feed, "newer").unwrap();
    next.commit().unwrap();
    db.checkpoint().unwrap();
    let mut tiny = Options::default();
    tiny.dirty_bytes = 4095;
    assert!(old.backup_with(&copy, &tiny).is_err());
    assert!(!copy.exists());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    let copy_db = old.backup(&copy).unwrap();
    assert!(matches!(old.backup(&copy), Err(Error::AlreadyExists)));
    let view = copy_db.read_durable().unwrap();
    assert_ne!(copy_db.id(), db.id());
    assert_eq!(view.sequence(), position.sequence());
    assert!(matches!(view.get(&raw, b"x"), Err(Error::StaleHandle)));
    let data = view.store("data").unwrap();
    assert_eq!(data.id(), raw.id());
    assert_eq!(
        old.scan(&raw, Scan::all()).unwrap(),
        view.scan(&data, Scan::all()).unwrap()
    );
    assert_eq!(
        view.get(&view.managed_store("index", "test").unwrap(), "row")
            .unwrap()
            .unwrap(),
        b"value"
    );
    let log = view.store("feed").unwrap();
    assert!(view.since(&log, position).is_err());
    let copy_pos = view.durable_position().unwrap();
    drop(view);
    drop(copy_db);
    let db = Database::open(&copy).unwrap();
    let log = db.store("feed").unwrap();
    let mut tx = db.write().unwrap();
    tx.append(&log, "continued").unwrap();
    let r = tx.commit().unwrap();
    assert_eq!(r.sequence(), position.sequence() + 1);
    let view = db.read_durable().unwrap();
    let rows = view
        .since(&log, copy_pos)
        .unwrap()
        .collect::<alder::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![(r.stamp(0).unwrap().encode().to_vec(), b"continued".to_vec())]
    );
}

#[cfg(target_os = "linux")]
#[test]
fn failed_and_competing_creations_leave_one_valid_destination() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("database");
    let mut results = Vec::new();
    thread::scope(|s| {
        let threads: Vec<_> = (0..8)
            .map(|_| s.spawn(|| Database::create(&path)))
            .collect();
        for handle in threads {
            match handle.join().unwrap() {
                Ok(db) => results.push(db),
                Err(Error::AlreadyExists) => (),
                Err(e) => panic!("{e}"),
            }
        }
    });
    assert_eq!(results.len(), 1);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    let id = results[0].id();
    assert!(matches!(Database::open(&path), Err(Error::Busy)));
    drop(results);
    assert_eq!(Database::open(&path).unwrap().id(), id);
}
