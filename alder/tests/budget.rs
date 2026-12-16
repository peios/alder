use alder::{Database, Durability, Error, MemoryBudget, Options, Pressure, Scan};
use std::sync::Barrier;

#[test]
fn adjusting_staging_uses_the_current_charge_and_refunds_exactly() -> alder::Result<()> {
    let db = Database::memory()?;
    let s = db.create_store("s")?;
    let mut limits = db.memory_budget();
    assert_eq!(limits, MemoryBudget::default());
    let mut tx = db.write()?;
    tx.put(&s, "a", [0; 2048])?;
    tx.get(&s, "missing")?;
    let held = tx.staged_bytes();
    assert_eq!(db.stats().staging_bytes, held);

    limits.cache_bytes = 0;
    limits.staging_bytes = held - 1;
    assert!(matches!(
        db.set_memory_budget(limits),
        Err(Error::Pressure(Pressure::Staging { requested, available })) if requested == available + 1
    ));
    assert_eq!(db.memory_budget(), MemoryBudget::default());
    limits.staging_bytes = held;
    db.set_memory_budget(limits)?;
    assert_eq!(tx.batch_limits().bytes, held);
    let mut second = db.write()?;
    assert!(matches!(second.put(&s, "b", [1]), Err(Error::Pressure(_))));
    assert!(matches!(
        tx.put(&s, "a", [2; 2049]),
        Err(Error::Pressure(Pressure::Staging {
            requested: 1,
            available: 0
        }))
    ));
    assert_eq!(tx.get(&s, "a")?, Some(vec![0; 2048]));
    tx.put(&s, "a", [3])?;
    second.put(&s, "b", [4])?;
    assert_eq!(
        db.stats().staging_bytes,
        tx.staged_bytes() + second.staged_bytes()
    );
    drop(second);
    tx.commit()?;
    assert_eq!(db.stats().staging_bytes, 0);

    limits.staging_bytes = usize::MAX;
    db.set_memory_budget(limits)?;
    let mut tx = db.write()?;
    tx.put(&s, "c", [9; 31])?;
    assert_eq!(db.stats().staging_bytes, tx.staged_bytes());
    drop(tx);
    assert_eq!(db.stats().staging_bytes, 0);
    limits.dirty_bytes = 0;
    assert!(matches!(
        db.set_memory_budget(limits),
        Err(Error::Invalid(_))
    ));
    limits.dirty_bytes = 1;
    assert!(matches!(
        db.set_memory_budget(limits),
        Err(Error::Pressure(Pressure::Memory { required,limit:1 })) if required > 1
    ));
    limits.staging_bytes = 0;
    assert!(matches!(
        db.set_memory_budget(limits),
        Err(Error::Invalid(_))
    ));
    Ok(())
}

#[test]
fn gradual_staging_shrink_preserves_each_outstanding_charge() -> alder::Result<()> {
    let db = Database::memory()?;
    let store = db.create_store("s")?;
    let mut a = db.write()?;
    let mut b = db.write()?;
    a.put(&store, "a", [1; 800])?;
    b.put(&store, "b", [2; 900])?;
    let used = a.staged_bytes() + b.staged_bytes();
    assert!(matches!(db.shrink_staging_to(0), Err(Error::Invalid(_))));
    assert_eq!(db.shrink_staging_to(512)?, used);
    assert_eq!(db.shrink_staging_to(usize::MAX)?, used);
    assert_eq!(db.memory_budget().staging_bytes, used);
    assert!(matches!(b.put(&store, "c", []), Err(Error::Pressure(_))));
    a.commit()?;
    assert_eq!(db.memory_budget().staging_bytes, used);
    assert_eq!(db.shrink_staging_to(512)?, b.staged_bytes());
    b.commit()?;
    assert_eq!(db.shrink_staging_to(512)?, 512);
    assert_eq!(db.stats().staging_bytes, 0);
    assert_eq!(db.read()?.get(&store, "a")?.unwrap(), [1; 800]);
    assert_eq!(db.read()?.get(&store, "b")?.unwrap(), [2; 900]);
    Ok(())
}

#[test]
fn shrinking_history_preserves_snapshot_and_evidence() -> alder::Result<()> {
    let db = Database::memory()?;
    let s = db.create_store("s")?;
    let mut observer = db.write()?;
    let reader = db.read()?;
    assert!(observer.keys(&s, Scan::prefix(b"key"))?.is_empty());
    observer.put(&s, "independent", "x")?;
    let mut change = db.write()?;
    change.put(&s, "key", "x")?;
    change.commit()?;
    let old = db.memory_budget();
    let mut next = old;
    next.history_bytes = 0;
    next.cache_bytes = 0;
    assert!(matches!(
        db.set_memory_budget(next),
        Err(Error::Pressure(Pressure::History { required,limit:0 })) if required == db.stats().history_bytes && required > 0
    ));
    assert_eq!(db.memory_budget(), old);
    assert!(reader.get(&s, "key")?.is_none());
    assert!(matches!(observer.commit(), Err(Error::Conflict)));
    drop(reader);
    db.set_memory_budget(next)?;
    assert_eq!(db.stats().history_bytes, 0);
    let held = db.read()?;
    let mut blocked = db.write()?;
    blocked.put(&s, "key", "y")?;
    assert!(
        matches!(blocked.commit(), Err(Error::Pressure(Pressure::History {required,limit:0})) if required > 0)
    );
    db.set_memory_budget(old)?;
    let mut allowed = db.write()?;
    allowed.put(&s, "key", "z")?;
    allowed.commit()?;
    assert_eq!(held.get(&s, "key")?, Some(b"x".to_vec()));
    Ok(())
}

#[test]
fn shrink_seals_the_original_log_before_using_a_smaller_budget() -> alder::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let db = Database::create(&path)?;
    let s = db.create_store("s")?;
    let mut tx = db.write()?;
    for i in 0..256u32 {
        tx.put(&s, i.to_be_bytes(), [1; 512])?;
    }
    let commit = tx.commit_with(Durability::Process)?;
    let snapshot = db.read()?;
    let mut limits = db.memory_budget();
    limits.dirty_bytes = 64 << 10;
    limits.cache_bytes = 0;
    limits.history_bytes = 0;
    db.set_memory_budget(limits)?;
    let stats = db.stats();
    assert_eq!(stats.budget, limits);
    assert_eq!(stats.checkpoint_sequence, Some(commit.sequence()));
    assert_eq!(
        (stats.dirty_bytes, stats.history_bytes, stats.cache_bytes),
        (0, 0, 0)
    );
    assert_eq!(snapshot.keys(&s, Scan::all())?.len(), 256);
    drop(snapshot);
    let mut tx = db.write()?;
    tx.put(&s, 1u32.to_be_bytes(), [7; 512])?;
    tx.commit()?;
    let mut bulk = db.maintenance(Default::default())?;
    assert!(matches!(db.set_memory_budget(limits), Err(Error::Busy)));
    db.resize_cache(8192);
    assert_eq!(db.memory_budget().cache_bytes, 8192);
    bulk.put(&s, 2u32.to_be_bytes(), [6; 512])?;
    bulk.stage()?;
    drop(bulk);
    let mut tx = db.write()?;
    tx.put(&s, 3u32.to_be_bytes(), [5; 512])?;
    tx.commit()?;
    drop(db);

    let mut opts = Options::default();
    opts.dirty_bytes = limits.dirty_bytes;
    let reopened = opts.open(&path)?;
    let view = reopened.read()?;
    let store = view.store("s")?;
    for (index, byte) in [(1u32, 7), (2, 1), (3, 5)] {
        assert_eq!(
            view.get(&store, index.to_be_bytes())?,
            Some(vec![byte; 512])
        );
    }
    Ok(())
}

#[test]
fn growing_while_concurrent_writers_reserve_and_refund_never_overspends() {
    let db = Database::memory().unwrap();
    let s = db.create_store("s").unwrap();
    let ready = Barrier::new(9);
    std::thread::scope(|scope| {
        for j in 0..8 {
            let (db, s, ready) = (&db, &s, &ready);
            scope.spawn(move || {
                ready.wait();
                for i in 0..1000 {
                    let mut tx = db.write().unwrap();
                    let key = [j, i as u8];
                    match tx.put(s, key, [7; 1024]) {
                        Ok(()) => {
                            tx.put(s, key, [2; 128]).unwrap();
                            assert_eq!(tx.get(s, key).unwrap(), Some(vec![2; 128]));
                        }
                        Err(Error::Pressure(_)) => (),
                        r => panic!("unexpected put: {r:?}"),
                    }
                }
            });
        }
        ready.wait();
        for i in 0..1000 {
            let mut limits = db.memory_budget();
            limits.staging_bytes = [1, 1500, 8192, 16384][i % 4];
            match db.set_memory_budget(limits) {
                Ok(()) | Err(Error::Pressure(_)) => (),
                r => panic!("unexpected adjustment: {r:?}"),
            }
            let stats = db.stats();
            assert!(stats.staging_bytes <= stats.budget.staging_bytes);
        }
    });
    assert_eq!(db.stats().staging_bytes, 0);
    db.set_memory_budget(MemoryBudget::default()).unwrap();
}

#[test]
fn limits_report_the_resource_and_unit_without_parsing_text() -> alder::Result<()> {
    let mut opts = Options::default();
    opts.max_views = 1;
    let db = opts.memory()?;
    let held = db.read()?;
    assert!(matches!(
        db.write(),
        Err(Error::Pressure(Pressure::Views { limit: 1 }))
    ));
    drop(held);
    let dir = tempfile::tempdir()?;
    let db = Database::create(dir.path().join("pressure"))?;
    let store = db.create_store("data")?;
    let mut limits = alder::MaintenanceOptions::default();
    limits.scratch_bytes = 0;
    let mut bulk = db.maintenance(limits)?;
    bulk.put(&store, "z", "z")?;
    assert!(
        matches!(bulk.stage(), Err(Error::Pressure(Pressure::Scratch{required,limit:0})) if required>=4096)
    );
    drop(bulk);
    let snapshot = db.read()?;
    assert!(snapshot.get(&store, "z")?.is_none());
    Ok(())
}
