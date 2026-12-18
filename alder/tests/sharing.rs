//! Reclaim borrowed page memory at publication without changing write admission.
use alder::{Database, Durability, Error, Options, Scan, Stats, Store};
use std::sync::Barrier;

fn options() -> Options {
    let mut options = Options::default();
    options.cache_bytes = 192 << 10;
    options.dirty_bytes = 768 << 10;
    options.share_page_budget = true;
    options
}

fn check(db: &Database) -> Stats {
    let stats = db.stats();
    let budget = stats.budget;
    let dirty = stats.dirty_bytes + stats.retirement_bytes;
    assert!(dirty <= budget.dirty_bytes);
    assert!(stats.cache_bytes <= stats.cache_limit);
    assert!(stats.cache_limit >= budget.cache_bytes);
    assert!(stats.cache_limit - budget.cache_bytes <= budget.dirty_bytes - dirty);
    if !budget.share_page_budget || budget.cache_bytes == 0 {
        assert_eq!(stats.cache_limit, budget.cache_bytes);
    }
    stats
}

fn fill(db: &Database) -> alder::Result<Store> {
    let store = db.create_store("s")?;
    for start in (0..4096u32).step_by(128) {
        let mut tx = db.write()?;
        for i in start..start + 128 {
            tx.put(&store, i.to_be_bytes(), [0; 512])?;
        }
        tx.commit_with(Durability::Process)?;
        check(db);
    }
    db.checkpoint()?;
    Ok(store)
}

#[test]
fn the_cache_returns_space_to_writers_then_grows_again() -> alder::Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let options = options();
    let db = options.create(&path)?;
    let store = fill(&db)?;
    let total = options.cache_bytes + options.dirty_bytes;
    let old = db.read()?;
    assert_eq!(old.keys(&store, Scan::all())?.len(), 4096);
    let full = check(&db);
    assert_eq!(full.cache_limit, total);
    assert!(full.cache_bytes > options.cache_bytes * 2);
    let mut minimum = total;
    for group in 1..=128u32 {
        let mut tx = db.write()?;
        for i in 0..16u32 {
            let key = (i * 256 + group).to_be_bytes();
            tx.put(&store, key, [group as u8; 512])?;
        }
        tx.commit_with(Durability::Process)?;
        let stats = check(&db);
        minimum = minimum.min(stats.cache_limit);
        assert!(stats.retirement_bytes > 0);
    }
    let pending = check(&db);
    assert!(minimum < full.cache_bytes);
    assert!(pending.checkpoint_sequence > full.checkpoint_sequence);
    assert_eq!(old.get(&store, 17u32.to_be_bytes())?, Some(vec![0; 512]));
    drop(old);
    db.sync()?;
    drop(db);
    // A fixed split must still be able to replay the last shared group.
    let mut fixed = options.clone();
    fixed.share_page_budget = false;
    let db = fixed.open(&path)?;
    let state = check(&db);
    assert_eq!(state.sequence, pending.sequence);
    assert_eq!(state.log_used, 0);
    let view = db.read()?;
    let store = view.store("s")?;
    for i in 0..4096u32 {
        let n = i % 256;
        let byte = if n <= 128 { n as u8 } else { 0 };
        assert_eq!(view.get(&store, i.to_be_bytes())?, Some(vec![byte; 512]));
    }
    drop(view);
    let mut tx = db.write()?;
    tx.put(&store, b"next", b"fixed")?;
    let seq = tx.commit()?.sequence();
    drop(db);
    let db = options.open(&path)?;
    let ready = check(&db);
    assert_eq!(ready.cache_limit, total);
    assert_eq!(ready.sequence, seq);
    let view = db.read()?;
    assert_eq!(
        view.get(&view.store("s")?, b"next")?,
        Some(b"fixed".to_vec())
    );
    db.verify()?;
    Ok(())
}

#[test]
fn host_limits_take_effect_during_activity_and_after_a_refusal() -> alder::Result<()> {
    let root = tempfile::tempdir()?;
    let db = options().create(root.path().join("db"))?;
    let store = fill(&db)?;
    let limits = db.memory_budget();
    let mut held = db.write()?;
    held.put(&store, b"held", [3; 3000])?;
    let mut target = limits;
    target.cache_bytes = 0;
    target.staging_bytes = 1;
    target.share_page_budget = false;
    assert!(matches!(
        db.set_memory_budget(target),
        Err(Error::Pressure(_))
    ));
    assert_eq!(check(&db).budget, limits);
    drop(held);
    let mut bulk = db.maintenance(Default::default())?;
    bulk.put(&store, b"next", b"value")?;
    bulk.stage()?;
    assert!(matches!(db.set_memory_budget(target), Err(Error::Busy)));
    db.resize_cache(128 << 10);
    assert!(!check(&db).budget.share_page_budget);
    bulk.try_publish()?;
    assert_eq!(check(&db).cache_limit, 128 << 10);
    db.set_memory_budget(limits)?;
    assert_eq!(
        check(&db).cache_limit,
        limits.cache_bytes + limits.dirty_bytes
    );
    let mut ordinary = db.write()?;
    ordinary.put(&store, b"next", [4; 3000])?;
    let tip = ordinary.commit_with(Durability::Process)?.sequence();
    let mut small = limits;
    small.dirty_bytes = 128 << 10;
    db.set_memory_budget(small)?;
    let after = check(&db);
    assert_eq!(after.checkpoint_sequence, Some(tip));
    assert_eq!(after.cache_limit, small.cache_bytes + small.dirty_bytes);
    assert!(!db.trim(1 << 16)?.budget.share_page_budget);
    assert_eq!(check(&db).cache_limit, 1 << 16);
    db.set_memory_budget(limits)?;
    assert!(check(&db).budget.share_page_budget);
    Ok(())
}

#[test]
fn sharing_respects_zero_and_does_not_expand_memory_databases() -> alder::Result<()> {
    let root = tempfile::tempdir()?;
    assert!(!Options::default().share_page_budget);
    let mut config = options();
    let mem = config.memory()?;
    assert_eq!(mem.stats().cache_limit, 0);
    assert_eq!(mem.stats().budget.dirty_bytes, config.dirty_bytes);
    config.cache_bytes = 0;
    let db = config.create(root.path().join("db"))?;
    let store = fill(&db)?;
    assert_eq!(db.read()?.keys(&store, Scan::all())?.len(), 4096);
    assert_eq!(check(&db).cache_limit, 0);
    let mut max = db.memory_budget();
    max.cache_bytes = usize::MAX;
    db.set_memory_budget(max)?;
    assert_eq!(check(&db).cache_limit, usize::MAX);
    assert!(db.read()?.get(&store, 0u32.to_be_bytes())?.is_some());
    db.trim(0)?;
    assert_eq!(check(&db).cache_bytes, 0);
    Ok(())
}

#[test]
fn concurrent_sampling_observes_a_single_split() -> alder::Result<()> {
    let root = tempfile::tempdir()?;
    let db = options().create(root.path().join("db"))?;
    let store = fill(&db)?;
    let initial = db.memory_budget();
    let barrier = Barrier::new(3);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            for i in 0..160u32 {
                let mut tx = db.write().unwrap();
                for j in 0..8u32 {
                    tx.put(&store, (j * 512 + i).to_be_bytes(), [i as u8; 512])
                        .unwrap();
                }
                tx.commit_with(Durability::Process).unwrap();
            }
        });
        scope.spawn(|| {
            barrier.wait();
            for i in 0..36 {
                let mut budget = initial;
                budget.share_page_budget = i % 4 != 0;
                budget.cache_bytes >>= i % 3;
                budget.dirty_bytes >>= i % 2;
                db.set_memory_budget(budget).unwrap();
                assert_eq!(
                    db.read().unwrap().keys(&store, Scan::all()).unwrap().len(),
                    4096
                );
            }
        });
        barrier.wait();
        for _ in 0..3000 {
            check(&db);
            std::thread::yield_now();
        }
    });
    check(&db);
    db.verify()?;
    Ok(())
}
