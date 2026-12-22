#![cfg(target_os = "linux")]

use alder::{Database, Durability, Error, Options, PageChecks, Scan};
use std::fs;
use std::path::Path;

fn files(path: &Path) -> [Vec<u8>; 2] {
    ["data.alder", "wal.alder"].map(|name| fs::read(path.join(name)).unwrap())
}

#[test]
fn restored_databases_cannot_exchange_feed_positions() -> alder::Result<()> {
    let dir = tempfile::tempdir()?;
    let archive = dir.path().join("archive");
    let dest = dir.path().join("restored");
    let original = Database::create(&archive)?;
    let mut setup = original.write()?;
    let raw = setup.create_store("rows")?;
    let journal = setup.create_journal("journal")?;
    setup.put(&raw, [0xab; 4096], vec![1; 300_000])?;
    setup.append(&journal, "before")?;
    setup.commit()?;
    original.checkpoint()?;
    let position = original.read_durable()?.durable_position().unwrap();
    let mut edit = original.write()?;
    edit.put(&raw, "a", "after")?;
    edit.append(&journal, "second")?;
    let receipt = edit.commit_with(Durability::Process)?;
    let expected = original.read()?.scan(&raw, Scan::all())?;
    assert!(matches!(
        Database::restore(&archive, &dest),
        Err(Error::Busy)
    ));
    assert!(!dest.exists());
    drop(original);
    let contents = files(&archive);
    let a = Database::restore(&archive, &dest)?;
    let b = Database::restore(&archive, dir.path().join("alternate"))?;
    assert_ne!(a.id(), b.id());
    assert_ne!(a.id(), position.database());
    assert_ne!(b.id(), position.database());
    assert_eq!(files(&archive), contents);
    let start = a.read_durable()?.durable_position().unwrap();
    for (db, name) in [(&a, "one"), (&b, "two")] {
        let view = db.read_durable()?;
        let store = view.store("rows")?;
        let feed = view.store("journal")?;
        assert_eq!(view.sequence(), receipt.sequence());
        assert_eq!(raw.id(), store.id());
        assert_eq!(feed.id(), journal.id());
        assert_eq!(view.scan(&store, Scan::all())?, expected);
        assert!(view.since(&feed, position).is_err());
        assert!(matches!(db.sync_through(receipt), Err(Error::StaleHandle)));
        let mut change = db.write()?;
        change.put(&store, "a", name)?;
        change.append(&feed, name)?;
        assert_eq!(change.commit()?.sequence(), start.sequence() + 1);
        db.verify()?;
    }
    assert!(
        b.read_durable()?
            .since(&b.store("journal")?, start)
            .is_err()
    );
    drop(a);
    let a = Database::open(&dest)?;
    let view = a.read_durable()?;
    assert_eq!(view.get(&view.store("rows")?, "a")?.unwrap(), b"one");
    let items = view
        .since(&view.store("journal")?, start)?
        .collect::<alder::Result<Vec<_>>>()?;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].1, b"one");
    assert!(matches!(
        Database::restore(&archive, &dest),
        Err(Error::AlreadyExists)
    ));
    assert_eq!(files(&archive), contents);
    Ok(())
}

#[test]
fn a_refusal_never_exposes_a_partial_database() -> alder::Result<()> {
    let dir = tempfile::tempdir()?;
    let archive = dir.path().join("archive");
    let dest = dir.path().join("new");
    let db = Database::create(&archive)?;
    let rows = db.create_store("rows")?;
    let mut tx = db.write()?;
    tx.put(&rows, "big", vec![2; 300_000])?;
    tx.commit()?;
    db.checkpoint()?;
    drop(db);
    let mut options = Options::default();
    options.data_file_bytes = alder::FILE_HEADER_BYTES + 4096;
    assert!(matches!(
        options.restore(&archive, &dest),
        Err(Error::Limit(_))
    ));
    assert!(!dest.exists());
    let mut data = files(&archive)[0].clone();
    for block in data[alder::FILE_HEADER_BYTES as usize..].chunks_exact_mut(4096) {
        block[0] ^= 0xff;
    }
    fs::write(archive.join("data.alder"), data)?;
    let damaged = files(&archive);
    let mut options = Options::default();
    options.page_checks = PageChecks::OnRead;
    assert!(matches!(
        options.restore(&archive, &dest),
        Err(Error::Corrupt(_))
    ));
    assert!(!dest.exists());
    assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    assert_eq!(files(&archive), damaged);
    Ok(())
}

/// A note left by a failed write or flush keeps the database closed until
/// the caller accepts the risk. `failed.alder` is private; any content that
/// cannot be read as a note for other files or another boot applies.
#[test]
fn a_database_that_stopped_on_a_storage_failure_needs_acceptance() -> alder::Result<()> {
    let dir = tempfile::tempdir()?;
    let (path, dest) = (dir.path().join("db"), dir.path().join("new"));
    let db = Database::create(&path)?;
    let rows = db.create_store("rows")?;
    let mut tx = db.write()?;
    tx.put(&rows, "k", "v")?;
    tx.commit_with(Durability::Durable)?;
    drop(db);
    let note = path.join("failed.alder");
    fs::write(&note, "unreadable")?;
    let before = files(&path);

    assert!(matches!(Database::open(&path), Err(Error::Unverified)));
    assert!(matches!(
        Database::restore(&path, &dest),
        Err(Error::Unverified)
    ));
    assert!(!dest.exists());
    assert_eq!(files(&path), before);
    assert!(note.exists());

    let mut options = Options::default();
    options.accept_storage_failure = true;
    let copy = options.restore(&path, &dest)?;
    assert_eq!(copy.read()?.get(&copy.store("rows")?, "k")?.unwrap(), b"v");
    assert!(note.exists() && !dest.join("failed.alder").exists());
    drop(copy);

    let db = options.open(&path)?;
    assert_eq!(db.read()?.get(&db.store("rows")?, "k")?.unwrap(), b"v");
    assert!(!note.exists());
    drop(db);
    drop(Database::open(&path)?);
    Ok(())
}
