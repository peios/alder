use alder::{
    Database, Error, MAX_KEY_SIZE, MaintenanceOptions, Options, Position, ReadTransaction, Scan,
    Store,
};

const ROWS: u32 = 20_000;

fn key(i: u32) -> [u8; 8] {
    (u64::from(i).wrapping_mul(0x9e37_79b9_7f4a_7c15)).to_be_bytes()
}

fn long_key(i: u32) -> Vec<u8> {
    let mut k = vec![b'k'; MAX_KEY_SIZE];
    k[MAX_KEY_SIZE - 4..].copy_from_slice(&i.to_be_bytes());
    k
}

struct Fixture {
    db: Database,
    data: Store,
    wide: Store,
    feed: Store,
}

/// Random-order inserts in one store, wide keys and overflow values in
/// another, and a journal.
fn populated(path: &std::path::Path) -> Fixture {
    let db = Database::create(path).unwrap();
    let mut tx = db.write().unwrap();
    let data = tx.create_store("data").unwrap();
    let wide = tx.create_store("wide").unwrap();
    let feed = tx.create_journal("feed").unwrap();
    tx.commit().unwrap();
    for batch in 0..ROWS / 1000 {
        let mut tx = db.write().unwrap();
        for i in batch * 1000..(batch + 1) * 1000 {
            tx.put(&data, key(i), [i as u8; 100]).unwrap();
        }
        tx.put(&wide, long_key(batch), vec![batch as u8; 20_000])
            .unwrap();
        tx.append(&feed, format!("event {batch}")).unwrap();
        tx.commit().unwrap();
    }
    Fixture {
        db,
        data,
        wide,
        feed,
    }
}

// Touch very few leaves together. Neighbouring dirty leaves can now be
// combined even when most of their siblings stay clean. Repack still
// needs to demonstrate the space it recovers across clean gaps.
fn sparse(path: &std::path::Path) -> Fixture {
    let f = populated(path);
    let mut m = f.db.maintenance(Default::default()).unwrap();
    for (n, i) in (0..ROWS).filter(|i| i % 25 != 0).enumerate() {
        m.remove(&f.data, key(i)).unwrap();
        if n % 8 == 7 {
            m.stage().unwrap();
        }
    }
    m.try_publish().unwrap();
    f
}

#[test]
fn checkpoint_packs_dirty_neighbours_without_expiring_views() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let f = populated(&path);
    let held = f.db.read().unwrap();
    let initial = contents(&held, &f);
    for batch in 0..ROWS / 1000 {
        let mut tx = f.db.write().unwrap();
        for i in (batch * 1000..(batch + 1) * 1000).filter(|i| i % 25 != 0) {
            tx.remove(&f.data, key(i)).unwrap();
        }
        tx.commit().unwrap();
    }
    let expected = contents(&f.db.read().unwrap(), &f);
    assert_eq!(expected[0].len(), (ROWS / 25) as usize);
    let before = f.db.stats();
    f.db.checkpoint().unwrap();
    let after = f.db.stats();
    assert!(after.live_pages * 2 < before.live_pages);
    assert_eq!(after.sequence, before.sequence);
    assert_eq!(before.page_reads, after.page_reads);
    f.db.trim(0).unwrap();
    f.db.verify().unwrap();
    assert_eq!(contents(&held, &f), initial);
    assert_eq!(contents(&f.db.read().unwrap(), &f), expected);
    drop(held);
    drop(f);
    let db = Database::open(&path).unwrap();
    db.verify().unwrap();
    let view = db.read_durable().unwrap();
    for (i, name) in ["data", "wide", "feed"].iter().enumerate() {
        assert_eq!(
            view.scan(&view.store(name).unwrap(), Scan::all()).unwrap(),
            expected[i]
        );
    }
}

fn contents(view: &ReadTransaction, f: &Fixture) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    [&f.data, &f.wide, &f.feed]
        .into_iter()
        .map(|s| view.scan(s, Scan::all()).unwrap())
        .collect()
}

fn feed_since(db: &Database, feed: &Store, at: Position) -> Vec<(Vec<u8>, Vec<u8>)> {
    let view = db.read().unwrap();
    view.since(feed, at).unwrap().map(Result::unwrap).collect()
}

#[test]
fn sparse_deletion_is_reclaimed_by_one_publication() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let f = sparse(&path);
    let db = &f.db;
    let id = db.id();
    let before = db.stats();
    let expected = contents(&db.read().unwrap(), &f);
    assert_eq!(expected[0].len(), (ROWS / 25) as usize);
    let resume = db.read_durable().unwrap().durable_position().unwrap();
    let mut m = db.repack(MaintenanceOptions::default()).unwrap();
    assert!(matches!(db.write(), Err(Error::Busy)));
    // The private view already holds the copy. Others still see the base.
    assert_eq!(contents(&m, &f), expected);
    m.put(&f.data, "added", "during repack").unwrap();
    let first = m.append(&f.feed, "after repack").unwrap();
    assert!(db.read().unwrap().get(&f.data, "added").unwrap().is_none());
    let receipt = m.try_publish().unwrap();
    assert_eq!(receipt.sequence(), before.sequence + 1);
    drop(m);
    db.checkpoint().unwrap();
    let after = db.stats();
    assert!(
        after.live_pages * 4 < before.live_pages,
        "{} live pages after repack, {} before",
        after.live_pages,
        before.live_pages
    );
    assert!(after.data_file_bytes >= before.data_file_bytes);
    // Freed slots are reused rather than extending the file.
    let mut tx = db.write().unwrap();
    for i in 0..2000 {
        tx.put(&f.data, key(ROWS + i), [7; 100]).unwrap();
    }
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    assert_eq!(db.stats().data_file_bytes, after.data_file_bytes);

    // Old handles, identity, journal keys and order survive a reopen.
    assert_eq!(db.id(), id);
    let view = db.read().unwrap();
    let mut now = contents(&view, &f);
    assert_eq!(now[1], expected[1]);
    let appended = now[2].pop().unwrap();
    assert_eq!(appended.1, b"after repack");
    assert_eq!(
        alder::Stamp::decode(&appended.0).unwrap(),
        receipt.stamp(first).unwrap()
    );
    assert_eq!(now[2], expected[2]);
    drop(view);
    let tail = feed_since(db, &f.feed, resume);
    assert_eq!(tail.len(), 1);
    drop(f);
    let db = Database::open(&path).unwrap();
    assert_eq!(db.id(), id);
    let feed = db.store("feed").unwrap();
    assert_eq!(feed_since(&db, &feed, resume), tail);
    let data = db.store("data").unwrap();
    let view = db.read().unwrap();
    assert_eq!(view.get(&data, "added").unwrap().unwrap(), b"during repack");
    assert_eq!(
        view.scan(&data, Scan::all()).unwrap().len(),
        expected[0].len() + 2001
    );
    db.verify().unwrap();
}

#[test]
fn aborts_and_refusals_leave_the_original() {
    let dir = tempfile::tempdir().unwrap();
    let f = sparse(&dir.path().join("db"));
    let db = &f.db;
    let expected = contents(&db.read().unwrap(), &f);
    let pages = db.stats().live_pages;
    let unchanged = |db: &Database| {
        assert_eq!(contents(&db.read().unwrap(), &f), expected);
        db.write().unwrap().commit().unwrap();
        db.checkpoint().unwrap();
        assert_eq!(db.stats().live_pages, pages);
    };

    // Plain abort, and a count of the rows the copy costs.
    let m = db.repack(MaintenanceOptions::default()).unwrap();
    let copied = m.staged_edits();
    assert!(copied > expected.iter().map(Vec::len).sum::<usize>() as u64);
    assert!(m.scratch_bytes() > 0);
    drop(m);
    unchanged(db);

    // Each cap, including one only reached by the caller's own changes.
    let mut caps = MaintenanceOptions::default();
    caps.max_edits = copied - 1;
    assert!(matches!(db.repack(caps), Err(Error::Limit(_))));
    unchanged(db);
    caps.max_edits = copied;
    let mut m = db.repack(caps).unwrap();
    m.put(&f.data, "one more", "row").unwrap();
    assert!(matches!(m.try_publish(), Err(Error::Limit(_))));
    drop(m);
    unchanged(db);
    let mut caps = MaintenanceOptions::default();
    caps.max_bytes = 4096;
    assert!(matches!(db.repack(caps), Err(Error::Limit(_))));
    caps = MaintenanceOptions::default();
    caps.scratch_bytes = 16 * 4096;
    assert!(matches!(db.repack(caps), Err(Error::Pressure(_))));
    caps = MaintenanceOptions::default();
    let stale = db.read_durable().unwrap().durable_position().unwrap();
    db.write().unwrap().commit().unwrap();
    db.sync().unwrap();
    caps.expected = Some(stale);
    assert!(matches!(db.repack(caps), Err(Error::Conflict)));
    unchanged(db);

    // A live reader refuses publication without losing the copy.
    let held = db.read().unwrap();
    let writer = db.write().unwrap();
    assert!(matches!(
        db.repack(MaintenanceOptions::default()),
        Err(Error::Busy)
    ));
    drop(writer);
    let mut m = db.repack(MaintenanceOptions::default()).unwrap();
    m.remove(&f.data, key(0)).unwrap();
    assert!(matches!(m.try_publish(), Err(Error::Busy)));
    assert_eq!(contents(&held, &f), expected);
    drop(held);
    m.try_publish().unwrap();
    assert!(db.read().unwrap().get(&f.data, key(0)).unwrap().is_none());
    assert_eq!(
        db.read().unwrap().scan(&f.wide, Scan::all()).unwrap(),
        expected[1]
    );
}

#[test]
fn split_stages_never_reuse_pages_an_old_view_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::create(&path).unwrap();
    let data = db.create_store("data").unwrap();
    for batch in 0..ROWS / 1000 {
        let mut tx = db.write().unwrap();
        for i in batch * 1000..(batch + 1) * 1000 {
            tx.put(&data, key(i), [i as u8; 100]).unwrap();
        }
        tx.commit().unwrap();
    }
    db.checkpoint().unwrap();
    drop(db);
    // 24 KiB of planning memory makes stage bisect copied batches internally
    // (observed by instrumentation, not asserted). 16 KiB refuses one row.
    let mut options = Options::default();
    options.dirty_bytes = 24 << 10;
    let db = options.open(&path).unwrap();
    let data = db.store("data").unwrap();
    let held = db.read().unwrap();
    let expected = held.scan(&data, Scan::all()).unwrap();
    // Old pages must be read from disk after staging, not from the cache.
    let m = db.repack(MaintenanceOptions::default()).unwrap();
    let reads = db.trim(0).unwrap().page_reads;
    assert_eq!(held.scan(&data, Scan::all()).unwrap(), expected);
    assert!(db.stats().page_reads > reads);
    drop((held, m));
    drop(db);
    let db = options.open(&path).unwrap();
    db.verify().unwrap();
    let data = db.store("data").unwrap();
    assert_eq!(
        db.read().unwrap().scan(&data, Scan::all()).unwrap(),
        expected
    );
    // A copy cannot outlive the view lifetime of its source snapshot.
    drop(db);
    let mut brief = options.clone();
    brief.view_lifetime = Some(std::time::Duration::from_nanos(1));
    let db = brief.open(&path).unwrap();
    assert!(matches!(
        db.repack(MaintenanceOptions::default()),
        Err(Error::Expired)
    ));
    drop(db);
    let db = options.open(&path).unwrap();
    let data = db.store("data").unwrap();
    let mut m = db.repack(MaintenanceOptions::default()).unwrap();
    m.try_publish().unwrap();
    assert_eq!(
        db.read().unwrap().scan(&data, Scan::all()).unwrap(),
        expected
    );
    db.verify().unwrap();
}

#[test]
fn empty_and_memory_only_databases() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("db")).unwrap();
    let receipt = db
        .repack(MaintenanceOptions::default())
        .unwrap()
        .try_publish()
        .unwrap();
    assert_eq!(receipt.sequence(), 1);
    let empty = db.create_store("empty").unwrap();
    let mut m = db.repack(MaintenanceOptions::default()).unwrap();
    assert!(m.scan(&empty, Scan::all()).unwrap().is_empty());
    m.put(&empty, "k", "v").unwrap();
    m.try_publish().unwrap();
    assert_eq!(db.read().unwrap().get(&empty, "k").unwrap().unwrap(), b"v");
    let memory = Options::default().memory().unwrap();
    assert!(matches!(
        memory.repack(MaintenanceOptions::default()),
        Err(Error::MemoryOnly)
    ));
}
