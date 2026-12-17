//! The explicit turn admits an ordinary transaction after prior writers.
//! Readers keep their snapshots and a stalled caller cannot hold priority forever.
use alder::{Database, Error, MaintenanceOptions, Options, Scan};
use std::thread;
use std::time::{Duration, Instant};

fn later() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[test]
fn prior_writers_can_finish_and_readers_do_not_have_to_drain() -> alder::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::create(dir.path().join("example"))?;
    let s = db.create_store("items")?;
    let held = db.read()?;
    let mut first = db.write()?;
    first.put(&s, [0], b"first")?;
    let second = db.write()?;
    let deadline = later();
    thread::scope(|scope| -> alder::Result<()> {
        let waiting = scope.spawn(|| db.write_exclusive_until(deadline));
        while !db.stats().exclusive_writer {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        assert_eq!(db.stats().active_writers, 2);
        assert!(matches!(db.write(), Err(Error::Busy)));
        assert!(matches!(
            db.write_exclusive_until(later()),
            Err(Error::Busy)
        ));
        assert!(matches!(
            db.maintenance(MaintenanceOptions::default()),
            Err(Error::Busy)
        ));
        assert_eq!(db.read()?.get(&s, [0])?, None);
        let receipt = first.commit()?;
        assert_eq!(db.read()?.sequence(), receipt.sequence());
        assert!(!waiting.is_finished());
        drop(second);
        let mut turn = waiting.join().unwrap()?;
        assert_eq!(turn.sequence(), receipt.sequence());
        assert_eq!(turn.get(&s, [0])?.unwrap(), b"first");
        assert!(matches!(db.write(), Err(Error::Busy)));
        assert!(db.stats().exclusive_writer);
        turn.put(&s, [0], b"second")?;
        db.checkpoint()?;
        assert_eq!(db.read_durable()?.get(&s, [0])?.unwrap(), b"first");
        turn.commit()?;
        Ok(())
    })?;
    assert!(!db.stats().exclusive_writer);
    assert_eq!(db.read()?.get(&s, [0])?.unwrap(), b"second");
    assert_eq!(held.get(&s, [0])?, None);
    drop(db.write()?);
    Ok(())
}

#[test]
fn only_an_explicit_drain_closes_reads_and_makes_the_overwrite_fit() -> alder::Result<()> {
    for persistent in [false, true] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("large");
        let mut options = Options::default();
        options.history_bytes = 1024;
        let db = if persistent {
            options.create(&path)?
        } else {
            options.memory()?
        };
        let s = db.create_store("blob")?;
        let mut w = db.write()?;
        w.put(&s, "key", vec![1; 32000])?;
        w.commit()?;
        let held: Vec<_> = (0..40).map(|_| db.read()).collect::<alder::Result<_>>()?;
        let mut ordinary = db.write_exclusive_until(later())?;
        ordinary.put(&s, "key", "small")?;
        assert!(matches!(
            ordinary.commit(),
            Err(Error::Pressure(alder::Pressure::History { .. }))
        ));
        let until = later();
        let mut turn = db.write_exclusive_until(until)?;
        turn.put(&s, "key", "small")?;
        let last = db.read()?;
        thread::scope(|scope| -> alder::Result<()> {
            let publisher = scope.spawn(move || turn.commit_after_readers());
            while !matches!(db.read(), Err(Error::Busy)) {
                assert!(Instant::now() < until);
                thread::yield_now();
            }
            assert!(db.stats().admission_paused);
            if persistent {
                assert!(matches!(db.read_durable(), Err(Error::Busy)));
                assert!(matches!(
                    db.maintenance(MaintenanceOptions::default()),
                    Err(Error::Busy)
                ));
            }
            assert!(matches!(db.write(), Err(Error::Busy)));
            drop(held);
            assert_eq!(last.get(&s, "key")?, Some(vec![1; 32000]));
            assert!(!publisher.is_finished());
            drop(last);
            let receipt = publisher.join().unwrap()?;
            assert_eq!(db.read()?.sequence(), receipt.sequence());
            Ok(())
        })?;
        assert_eq!(db.read()?.get(&s, "key")?.unwrap(), b"small");
        assert!(!db.stats().exclusive_writer);
        assert_eq!(db.stats().active_views, 0);
        assert!(!db.stats().admission_paused);
        if persistent {
            drop(db);
            let db = Database::open(&path)?;
            assert_eq!(
                db.read_durable()?.get(&db.store("blob")?, "key")?.unwrap(),
                b"small"
            );
        }
    }
    Ok(())
}

#[test]
fn a_drain_must_have_a_turn_and_cannot_outlive_it() -> alder::Result<()> {
    let mut options = Options::default();
    options.view_lifetime = Some(Duration::from_secs(60));
    let db = options.memory()?;
    let s = db.create_store("items")?;
    let held = db.read()?;
    assert!(matches!(
        db.write()?.commit_after_readers(),
        Err(Error::Invalid(_))
    ));
    let mut tx = db.write_exclusive_until(Instant::now() + Duration::from_millis(100))?;
    tx.put(&s, "lost", "unpublished")?;
    assert!(matches!(tx.commit_after_readers(), Err(Error::Expired)));
    assert!(!db.stats().exclusive_writer);
    assert_eq!(db.stats().staging_bytes, 0);
    assert_eq!(db.read()?.get(&s, "lost")?, None);
    drop(held);
    db.write_exclusive_until(later())?.commit_after_readers()?;
    drop(db.write()?);
    Ok(())
}

#[test]
fn failed_drained_commit_releases_admission() -> alder::Result<()> {
    let mut options = Options::default();
    options.dirty_bytes = 64 << 10;
    let db = options.memory()?;
    let s = db.create_store("items")?;
    let mut tx = db.write_exclusive_until(later())?;
    tx.put(&s, "key", vec![0; 128 << 10])?;
    assert!(matches!(
        tx.commit_after_readers(),
        Err(Error::Pressure(_) | Error::Limit(_))
    ));
    assert!(db.read()?.get(&s, "key")?.is_none());
    drop(db.write()?);
    Ok(())
}

#[test]
fn expired_turn_releases_admission_even_with_an_older_unlimited_reader() -> alder::Result<()> {
    let db = Database::memory()?;
    let s = db.create_store("data")?;
    // More than the number of fast slots, so tracked readers are older too.
    let held = (0..40)
        .map(|_| db.read())
        .collect::<alder::Result<Vec<_>>>()?;
    let end = Instant::now() + Duration::from_millis(100);
    let mut tx = db.write_exclusive_until(end)?;
    tx.put(&s, b"original", b"stale")?;
    thread::sleep(end.saturating_duration_since(Instant::now()) + Duration::from_millis(1));
    let mut current = db.write()?;
    current.put(&s, b"original", b"current")?;
    current.commit()?;
    assert!(matches!(tx.commit(), Err(Error::Expired)));
    assert_eq!(db.stats().active_views, held.len());
    assert!(!db.stats().exclusive_writer);
    assert!(held[0].scan(&s, Scan::all())?.is_empty());
    assert_eq!(db.read()?.get(&s, b"original")?.unwrap(), b"current");
    Ok(())
}

#[test]
fn an_expired_exclusive_writer_cannot_keep_the_last_reader_slot() -> alder::Result<()> {
    let mut options = Options::default();
    options.max_views = 1;
    let db = options.memory()?;
    let end = Instant::now() + Duration::from_millis(100);
    let writer = db.write_exclusive_until(end)?;
    assert!(matches!(db.read(), Err(Error::Pressure(_))));
    thread::sleep(end.saturating_duration_since(Instant::now()) + Duration::from_millis(1));
    let _read = db.read()?;
    assert!(matches!(writer.commit(), Err(Error::Expired)));
    Ok(())
}

#[test]
fn timeout_expiry_unwind_and_budget_refusal_release_reservation() -> alder::Result<()> {
    let mut options = Options::default();
    options.max_views = 1;
    let db = options.memory()?;
    assert!(matches!(
        db.write_exclusive_until(Instant::now()),
        Err(Error::Busy)
    ));
    let old = db.write()?;
    assert!(matches!(
        db.write_exclusive_until(Instant::now() + Duration::from_millis(5)),
        Err(Error::Busy)
    ));
    assert!(!db.stats().exclusive_writer);
    drop(old);
    let held = db.read()?;
    assert!(matches!(
        db.write_exclusive_until(later()),
        Err(Error::Pressure(_))
    ));
    assert!(!db.stats().exclusive_writer);
    drop(held);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _turn = db.write_exclusive_until(later()).unwrap();
        panic!("application failure")
    }));
    assert!(result.is_err());
    drop(db.write()?);
    assert_eq!(db.stats().active_writers, 0);
    Ok(())
}

#[test]
fn instance_lifetime_also_wakes_a_waiter_without_a_drop() -> alder::Result<()> {
    let mut options = Options::default();
    let lifetime = Duration::from_millis(150);
    options.view_lifetime = Some(lifetime);
    let db = options.memory()?;
    let stalled = db.write()?;
    let priority = db.write_exclusive_until(later())?;
    let stats = db.stats();
    assert_eq!(stats.active_writers, 1);
    assert!(stats.exclusive_writer);
    assert!(stats.oldest_lease.unwrap().expires_in.unwrap() <= lifetime);
    assert!(matches!(stalled.commit(), Err(Error::Expired)));
    drop(priority);
    assert!(!db.stats().exclusive_writer);
    Ok(())
}
