//! Capacity and catalog races across ordinary and exclusive writers.
use alder::{Durability, Error, Isolation, MaintenanceOptions, Options};

#[test]
fn memory_rejects_persistence_requirements_on_open() {
    for level in [Durability::Process, Durability::Durable] {
        let mut options = Options::default();
        options.durability = Some(level);
        assert!(matches!(options.memory(), Err(Error::MemoryOnly)));
    }
    let mut options = Options::default();
    options.durability = Some(Durability::Volatile);
    let db = options.memory().unwrap();
    assert_eq!(
        db.write().unwrap().commit().unwrap().durability(),
        Durability::Volatile
    );
    let mut data = options.clone();
    data.data_file_bytes = 128 << 20;
    assert!(matches!(data.memory(), Err(Error::MemoryOnly)));
    let mut log = options.clone();
    log.log_file_bytes = 128 << 20;
    assert!(matches!(log.memory(), Err(Error::MemoryOnly)));
    let mut paced = options.clone();
    paced.checkpoint_pause = Some(std::time::Duration::from_millis(10));
    assert!(matches!(paced.memory(), Err(Error::MemoryOnly)));
    let mut deferred = options.clone();
    deferred.header_flush = alder::HeaderFlush::Deferred;
    assert!(matches!(deferred.memory(), Err(Error::MemoryOnly)));
    options.page_checks = alder::PageChecks::OnRead;
    assert!(matches!(options.memory(), Err(Error::MemoryOnly)));
}

#[test]
fn a_zero_checkpoint_pause_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = Options::default();
    options.checkpoint_pause = Some(std::time::Duration::ZERO);
    let refused = options.create(dir.path().join("db"));
    assert!(matches!(refused, Err(Error::Invalid(_))));
    options.checkpoint_pause = Some(std::time::Duration::from_millis(10));
    options.create(dir.path().join("db")).unwrap();
}

#[test]
fn continuous_short_views_do_not_fill_history() {
    let db = Options::default().memory().unwrap();
    let store = db.create_store("data").unwrap();
    let mut overlapping = db.read().unwrap();
    for i in 0u32..2048 {
        let key = i.to_be_bytes();
        let mut tx = db.write().unwrap();
        tx.put(&store, key, [1; 128]).unwrap();
        tx.commit().unwrap();
        let next = db.read().unwrap();
        assert!(!overlapping.contains_key(&store, key).unwrap());
        assert!(next.contains_key(&store, key).unwrap());
        overlapping = next;
    }
    assert!(db.stats().history_versions < 256);
    assert_eq!(db.trim(0).unwrap().history_versions, 0);
}

#[test]
fn incremental_reclamation_protects_a_weak_commits_durable_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let db = Options::default().create(dir.path().join("db")).unwrap();
    let store = db.create_store("data").unwrap();
    let start = db.read_durable().unwrap().sequence();
    for i in 0u32..512 {
        let mut tx = db.write().unwrap();
        tx.put(&store, i.to_be_bytes(), [1]).unwrap();
        tx.commit_with(Durability::Process).unwrap();
    }
    // No actual reader held the boundary during the writes.
    let old = db.read_durable().unwrap();
    assert_eq!(old.sequence(), start);
    assert!(old.keys(&store, alder::Scan::all()).unwrap().is_empty());
    db.sync().unwrap();
    assert_eq!(db.trim(0).unwrap().history_versions, 512);
    drop(old);
    assert_eq!(db.trim(0).unwrap().history_versions, 0);
}

#[test]
fn weak_publications_flush_the_old_durable_view_under_pressure() {
    let mut options = Options::default();
    options.history_bytes = 4096;
    let dir = tempfile::tempdir().unwrap();
    let db = options.create(dir.path().join("db")).unwrap();
    let store = db.create_store("data").unwrap();
    let start = db.read_durable().unwrap().sequence();
    for i in 0..200u32 {
        let reader = db.read().unwrap();
        let mut write = db.write().unwrap();
        write.put(&store, i.to_be_bytes(), b"x").unwrap();
        write.commit_with(Durability::Process).unwrap();
        assert!(!reader.contains_key(&store, i.to_be_bytes()).unwrap());
        assert!(db.stats().history_bytes <= options.history_bytes);
    }
    assert!(db.read_durable().unwrap().sequence() > start);
    db.sync().unwrap();
    assert!(
        db.read_durable()
            .unwrap()
            .contains_key(&store, 199u32.to_be_bytes())
            .unwrap()
    );
}

#[test]
fn an_actual_old_durable_reader_survives_pressure() {
    let mut options = Options::default();
    options.history_bytes = 4096;
    let dir = tempfile::tempdir().unwrap();
    let db = options.create(dir.path().join("db")).unwrap();
    let store = db.create_store("data").unwrap();
    let old = db.read_durable().unwrap();
    let mut refused = None;
    for i in 0..200u32 {
        let mut write = db.write().unwrap();
        write.put(&store, i.to_be_bytes(), []).unwrap();
        match write.commit_with(Durability::Process) {
            Ok(_) => (),
            Err(Error::Pressure(_)) => {
                refused = Some(i);
                break;
            }
            Err(e) => panic!("{e}"),
        }
    }
    let key = refused
        .expect("the held reader must constrain history")
        .to_be_bytes();
    assert!(old.keys(&store, alder::Scan::all()).unwrap().is_empty());
    assert!(!db.read().unwrap().contains_key(&store, key).unwrap());
    drop(old);
    let mut write = db.write().unwrap();
    write.put(&store, key, b"retry").unwrap();
    write.commit().unwrap();
}

#[test]
fn dropping_a_store_writes_its_whole_range_even_at_snapshot_isolation() {
    for isolation in [Isolation::Snapshot, Isolation::Serializable] {
        for journal in [false, true] {
            let mut options = Options::default();
            options.isolation = isolation;
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let db = options.create(&path).unwrap();
            let s = if journal {
                db.create_journal("data")
            } else {
                db.create_store("data")
            }
            .unwrap();
            let mut dropping = db.write().unwrap();
            dropping.drop_store(&s).unwrap();
            let mut other = db.write().unwrap();
            if journal {
                other.append(&s, b"x").unwrap();
            } else {
                other.put(&s, b"k", vec![1; 1 << 20]).unwrap();
            }
            other.commit().unwrap();
            assert!(matches!(dropping.commit(), Err(Error::Conflict)));
            let mut retry = db.write().unwrap();
            retry.drop_store(&s).unwrap();
            retry.commit().unwrap();
            db.checkpoint().unwrap();
            drop(db);
            let db = options.open(&path).unwrap();
            assert_eq!(db.stats().live_pages, 0);
        }
    }
}

#[test]
fn a_late_space_refusal_preserves_the_private_tree() {
    let mut options = Options::default();
    options.data_file_bytes = alder::FILE_HEADER_BYTES + 6 * 4096;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = options.create(&path).unwrap();
    let store = db.create_store("data").unwrap();
    let mut tx = db.maintenance(MaintenanceOptions::default()).unwrap();
    // Thirteen rows still require a fourth leaf even if staging packs
    // four values per page. Staging fits, the final path reserve does not.
    for i in 0..13u32 {
        tx.put(&store, i.to_be_bytes(), [1; 900]).unwrap();
    }
    tx.stage().unwrap();
    for _ in 0..2 {
        assert!(
            matches!(tx.try_publish(), Err(Error::Pressure(alder::Pressure::DataFile { required, limit })) if required > limit)
        );
        assert!(tx.contains_key(&store, 0u32.to_be_bytes()).unwrap());
        tx.resume_reads().unwrap();
        assert!(
            !db.read()
                .unwrap()
                .contains_key(&store, 0u32.to_be_bytes())
                .unwrap()
        );
    }
    drop(tx);
    assert!(db.write().is_ok());
}
