//! Same semantics for ordinary reader slots, nested readers, writers and
//! registrations which cannot use a slot.
use alder::{Database, Error, MaintenanceOptions, Options};
use std::sync::{
    Barrier,
    atomic::{AtomicUsize, Ordering},
};
use std::thread;
use std::time::Duration;

#[test]
fn statistics_follow_the_earliest_sequence_even_if_it_registered_later() -> alder::Result<()> {
    use alder::Durability;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("db"))?;
    let s = db.create_store("values")?;
    let mut tx = db.write()?;
    tx.put(&s, [], b"new")?;
    tx.commit_with(Durability::Process)?;
    let writer = db.write()?;
    let w = db.stats().oldest_lease.unwrap();
    assert!(w.writer && w.expires_in.is_none());
    let old = db.read_durable()?;
    let r = db.stats().oldest_lease.unwrap();
    assert!(!r.writer && r.sequence < w.sequence);
    assert_eq!(r.sequence, old.sequence());
    drop(old);
    let earlier = db.stats().oldest_lease.unwrap();
    assert!(earlier.writer && earlier.age >= w.age);
    drop(writer);
    let held = db.read()?;
    let mut maintenance = db.maintenance(MaintenanceOptions::default())?;
    let before = db.stats();
    assert!(before.maintenance && !before.admission_paused);
    assert_eq!(before.checkpoint_sequence, Some(w.sequence));
    maintenance.put(&s, b"extra", vec![5; 256 * 1024])?;
    maintenance.stage()?;
    let staged = db.stats();
    assert_eq!(before.live_pages, staged.live_pages);
    assert!(staged.data_file_bytes > before.data_file_bytes);
    assert!(matches!(maintenance.try_publish(), Err(Error::Busy)));
    assert!(db.stats().admission_paused);
    drop(held);
    let receipt = maintenance.try_publish()?;
    let published = db.stats();
    assert!(!published.admission_paused && !published.maintenance);
    assert_eq!(published.checkpoint_sequence, Some(receipt.sequence()));
    assert!(published.live_pages > staged.live_pages);
    assert_eq!(published.oldest_lease, None);
    Ok(())
}

#[test]
fn statistics_include_expiration_for_both_kinds_of_transaction() -> alder::Result<()> {
    let mut options = Options::default();
    let lifetime = Duration::from_secs(30);
    options.view_lifetime = Some(lifetime);
    let db = options.memory()?;
    let read = db.read()?;
    let writer = db.write()?;
    let info = db.stats().oldest_lease.unwrap();
    assert!(!info.writer);
    assert_eq!(info.age + info.expires_in.unwrap(), lifetime);
    drop(read);
    let info = db.stats().oldest_lease.unwrap();
    assert!(info.writer);
    assert_eq!(info.age + info.expires_in.unwrap(), lifetime);
    drop(writer);
    assert_eq!(db.stats().active_views, 0);
    Ok(())
}

#[test]
fn exact_limit_across_threads_and_nested_snapshots() {
    let mut options = Options::default();
    options.max_views = 23;
    let db = options.memory().unwrap();
    let store = db.create_store("values").unwrap();
    let lasting = db.write().unwrap();
    let held: Vec<_> = (0..11).map(|_| db.read().unwrap()).collect();
    let readers = AtomicUsize::new(0);
    let full = Barrier::new(25);
    let release = Barrier::new(25);
    thread::scope(|scope| {
        for _ in 0..24 {
            scope.spawn(|| {
                let view = db.read();
                if view.is_ok() {
                    readers.fetch_add(1, Ordering::Relaxed);
                }
                full.wait();
                release.wait();
                match view {
                    Ok(r) => assert!(!r.contains_key(&store, b"test").unwrap()),
                    Err(Error::Pressure(_)) => (),
                    Err(e) => panic!("{e:?}"),
                }
            });
        }
        full.wait();
        let count = readers.load(Ordering::Relaxed);
        let stats = db.stats();
        let attempt = db.write();
        release.wait();
        assert_eq!(count, 11);
        assert_eq!(stats.active_views, 23);
        assert!(matches!(attempt, Err(Error::Pressure(_))));
    });
    drop(lasting);
    thread::spawn(move || drop(held)).join().unwrap();
    assert_eq!(db.stats().active_views, 0);
}

#[test]
fn snapshots_keep_independent_history_after_slot_collisions_and_transfers() {
    let db = Database::memory().unwrap();
    let store = db.create_store("numbers").unwrap();
    let mut held = Vec::new();
    for i in 0..80u8 {
        let mut w = db.write().unwrap();
        w.put(&store, [], [i]).unwrap();
        w.commit().unwrap();
        held.push(db.read().unwrap());
    }
    let mut remaining = Vec::new();
    for (i, r) in held.into_iter().enumerate() {
        if i % 3 == 0 {
            remaining.push((i as u8, r));
        }
    }
    let count = remaining.len();
    let stats = db.trim(0).unwrap();
    assert_eq!(stats.active_views, count);
    assert_eq!(stats.oldest_view, Some(remaining[0].1.sequence()));
    thread::spawn(move || {
        for (i, r) in remaining {
            assert_eq!(r.get(&store, []).unwrap().unwrap(), [i]);
        }
    })
    .join()
    .unwrap();
    let stats = db.trim(0).unwrap();
    assert_eq!((stats.active_views, stats.history_versions), (0, 0));
}

#[test]
fn racing_registration_and_publication_either_waits_or_sees_the_new_tree() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("db")).unwrap();
    let store = db.create_store("values").unwrap();
    for i in 0..48u8 {
        let mut m = db.maintenance(MaintenanceOptions::default()).unwrap();
        m.put(&store, [], [i]).unwrap();
        m.stage().unwrap();
        let start = Barrier::new(2);
        let (receipt, read) = thread::scope(|scope| {
            let reader = scope.spawn(|| {
                start.wait();
                db.read()
            });
            start.wait();
            let published = m.try_publish();
            (published, reader.join().unwrap())
        });
        // A successful snapshot stays open until both calls have
        // returned. It proves either the old view blocked publication
        // or the new view was acquired afterwards.
        match read {
            Ok(view) => {
                let published = receipt.is_ok();
                let before = i.checked_sub(1);
                let expected = if published { Some(i) } else { before };
                assert_eq!(view.sequence(), 1 + u64::from(i) + u64::from(published));
                assert_eq!(view.get(&store, []).unwrap(), expected.map(|n| vec![n]));
            }
            Err(Error::Busy) => (),
            Err(e) => panic!("{e:?}"),
        }
        match receipt {
            Ok(_) => (),
            Err(Error::Busy) => {
                m.try_publish().unwrap();
            }
            Err(e) => panic!("{e:?}"),
        }
        assert_eq!(db.read().unwrap().get(&store, []).unwrap(), Some(vec![i]));
    }
}
