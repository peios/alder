use alder::{Database, Durability, Error, Options, Position, Scan, Stamp};
use std::sync::{Arc, Barrier};
use std::thread;

#[test]
fn racing_multi_store_updates_preserve_snapshots_and_commit_stamps() {
    const WORKERS: usize = 8;
    const EACH: usize = 80;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut options = Options::default();
    options.dirty_bytes = 160 << 10;
    options.cache_bytes = 64 << 10;
    options.log_file_bytes = alder::FILE_HEADER_BYTES + (120 << 10);
    let db = options.create(&path).unwrap();
    let mut setup = db.write().unwrap();
    let people = setup.create_store("people").unwrap();
    let names = setup.create_store("names").unwrap();
    let feed = setup.create_journal("feed").unwrap();
    setup.commit().unwrap();
    let start = db.read_durable().unwrap();
    let initial = start.durable_position().unwrap();
    let ready = Arc::new(Barrier::new(WORKERS + 1));
    let mut receipts = thread::scope(|scope| {
        let mut handles = Vec::new();
        for worker in 0..WORKERS {
            let ready = ready.clone();
            let (db, people, names, feed) = (&db, &people, &names, &feed);
            handles.push(scope.spawn(move || {
                let mut out = vec![];
                for n in 0..EACH {
                    let key = (worker * EACH + n).to_be_bytes();
                    let mut w = db.write().unwrap();
                    assert!(w.insert(people, key, key).unwrap());
                    w.put(names, key, key).unwrap();
                    let first = w.append(feed, key).unwrap();
                    let second = w.append(feed, key).unwrap();
                    if n == 0 {
                        ready.wait();
                    }
                    let level = if n % 17 == 0 {
                        Durability::Durable
                    } else {
                        Durability::Process
                    };
                    let receipt = w.commit_with(level).unwrap();
                    assert!(receipt.durability() >= level);
                    assert_eq!(first, 0);
                    assert_eq!(second, 1);
                    assert!(receipt.stamp(2).is_none());
                    out.push((receipt.sequence(), key));
                }
                out
            }));
        }
        ready.wait();
        for _ in 0..35 {
            let reader = db.read().unwrap();
            let rows = reader.scan(&people, Scan::all()).unwrap();
            let other = reader.scan(&names, Scan::all()).unwrap();
            assert_eq!(rows, other);
            assert_eq!(
                reader
                    .key_cursor(&feed, Scan::all())
                    .unwrap()
                    .collect::<alder::Result<Vec<_>>>()
                    .unwrap()
                    .len(),
                2 * rows.len()
            );
            let stable = db.read_durable().unwrap();
            let position = stable.durable_position().unwrap();
            assert_eq!(
                stable.scan(&people, Scan::all()).unwrap().len() as u64,
                position.sequence() - initial.sequence()
            );
            assert!(stable.since(&feed, position).unwrap().next().is_none());
            db.trim(64 << 10).unwrap();
        }
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    receipts.sort();
    assert!(start.scan(&people, Scan::all()).unwrap().is_empty());
    drop(start);
    let durable = db.sync().unwrap();
    assert_eq!(
        durable.sequence(),
        initial.sequence() + (WORKERS * EACH) as u64
    );
    let stats = db.trim(0).unwrap();
    assert_eq!(stats.history_versions, 0);
    assert_eq!(stats.cache_bytes, 0);
    assert_eq!(stats.staging_bytes, 0);
    assert_eq!(stats.active_views, 0);
    assert_eq!(stats.commits, (WORKERS * EACH + 1) as u64);
    eprintln!(
        "published {} transactions in {} groups",
        stats.commits, stats.groups
    );
    drop(db);
    let db = options.open(&path).unwrap();
    let snap = db.read_durable().unwrap();
    assert_eq!(snap.durable_position().unwrap(), durable);
    let feed = snap.store("feed").unwrap();
    let mut entries = snap
        .since(&feed, Position::decode(&initial.encode()).unwrap())
        .unwrap();
    for (seq, id) in receipts {
        for i in 0..2 {
            let (k, v) = entries.next().unwrap().unwrap();
            let actual = Stamp::decode(&k).unwrap();
            assert_eq!((actual.sequence(), actual.ordinal()), (seq, i));
            assert_eq!(id.as_slice(), v);
        }
    }
    assert!(entries.next().is_none());
}

#[test]
fn same_key_contention_produces_an_exact_increment_count() {
    let db = Database::memory().unwrap();
    let data = db.create_store("data").unwrap();
    let ready = Barrier::new(8);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for n in 0..125 {
                    let mut first = true;
                    loop {
                        let mut w = db.write().unwrap();
                        let value = w
                            .get(&data, "count")
                            .unwrap()
                            .map_or(0, |n| u64::from_be_bytes(n.try_into().unwrap()));
                        w.put(&data, "count", (value + 1).to_be_bytes()).unwrap();
                        if n == 0 && first {
                            ready.wait();
                            first = false
                        }
                        match w.commit() {
                            Ok(_) => break,
                            Err(Error::Conflict) => {}
                            Err(e) => panic!("{e}"),
                        }
                    }
                }
            });
        }
    });
    assert!(db.stats().conflicts >= 7);
    assert_eq!(
        db.read().unwrap().get(&data, "count").unwrap().unwrap(),
        1000_u64.to_be_bytes()
    );
}

#[test]
fn alternating_durable_and_weak_stops_under_pressure() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("db")).unwrap();
    let key = db.create_store("values").unwrap();
    let old = db.read_durable().unwrap();
    let mut receipts = Vec::new();
    for n in 0..100 {
        let mut w = db.write().unwrap();
        w.put(&key, "a", [n]).unwrap();
        receipts.push(w.commit_with(Durability::Volatile).unwrap());
        let reader = db.read_durable().unwrap();
        assert_eq!(reader.get(&key, "a").unwrap(), None);
        assert_eq!(db.read().unwrap().get(&key, "a").unwrap(), Some(vec![n]));
        assert!(db.read().unwrap().durable_position().is_none());
        db.trim(0).unwrap();
    }
    let p = db.sync_through(receipts[0]).unwrap();
    assert!(p.sequence() >= receipts.last().unwrap().sequence());
    assert_eq!(
        db.read_durable().unwrap().get(&key, "a").unwrap(),
        Some(vec![99])
    );
    assert_eq!(old.get(&key, "a").unwrap(), None);
    assert_eq!(db.trim(0).unwrap().history_versions, 1);
    drop(old);
    assert_eq!(db.trim(0).unwrap().history_versions, 0);
    assert!(matches!(
        Database::memory().unwrap().sync_through(receipts[0]),
        Err(Error::StaleHandle)
    ));
}

#[test]
fn narrow_budgets_apply_before_publishing_and_refund_on_drop() {
    let mut options = Options::default();
    options.max_views = 2;
    options.staging_bytes = 4096;
    options.history_bytes = 32;
    let db = options.memory().unwrap();
    let store = db.create_store("s").unwrap();
    let reader = db.read().unwrap();
    let mut a = db.write().unwrap();
    assert!(matches!(db.write(), Err(Error::Pressure(_))));
    a.put(&store, b"a", vec![2; 2000]).unwrap();
    assert!(matches!(
        a.put(&store, b"b", vec![3; 2000]),
        Err(Error::Pressure(_))
    ));
    assert_eq!(a.get(&store, b"a").unwrap(), Some(vec![2; 2000]));
    assert!(matches!(a.commit(), Err(Error::Pressure(_))));
    assert!(!reader.contains_key(&store, b"a").unwrap());
    drop(reader);
    assert_eq!(db.stats().staging_bytes, 0);
    let mut w = db.write().unwrap();
    w.put(&store, "a", vec![1; 2000]).unwrap();
    w.commit().unwrap();
    assert!(db.read().unwrap().contains_key(&store, "a").unwrap());
}
