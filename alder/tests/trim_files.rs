//! Returning file space keeps the same journal and live reader snapshots.
use alder::{
    Database, Durability, Error, LogLayout, Options, PageChecks, Result, Scan, SpaceReserve,
};
use std::path::Path;

const BLOCK: u64 = 4096;
/// Fixed space at the start of each file, which trimming never returns.
const HEADERS: u64 = alder::FILE_HEADER_BYTES;

fn sizes(path: &Path) -> [u64; 2] {
    ["data.alder", "wal.alder"].map(|f| path.join(f).metadata().unwrap().len())
}

#[test]
fn trim_keeps_the_database_and_journal_and_releases_real_file_tails() -> Result<()> {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("db");
        let mut options = Options::default();
        options.log_layout = Some(layout);
        options.page_checks = PageChecks::OnRead;
        options.cache_bytes = 0;
        let db = options.create(&path)?;
        assert_eq!(db.trim_files()?, 0);
        let id = db.id();
        let store = db.create_store("s")?;
        let journal = db.create_journal("journal")?;
        // Put the old data on disk before deleting it. A reader held
        // across the operation still needs those values implicitly.
        let mut load = db.write()?;
        for key in 0..256u32 {
            load.put(&store, key.to_be_bytes(), vec![key as u8; 2800])?;
        }
        load.append(&journal, "first")?;
        load.commit()?;
        db.checkpoint()?;
        let old = db.read_durable()?;
        let pos = old.durable_position().unwrap();
        let mut edit = db.write()?;
        for key in 0..256u32 {
            edit.remove(&store, key.to_be_bytes())?;
        }
        edit.append(&journal, "second")?;
        let receipt = edit.commit_with(Durability::Process)?;
        let before = sizes(&path);
        let released = db.trim_files()?;
        let after = sizes(&path);
        assert!(released > 0);
        assert_eq!(
            released,
            before.iter().sum::<u64>() - after.iter().sum::<u64>()
        );
        assert!(after[1] < before[1]);
        let s = db.stats();
        assert_eq!(s.checkpoint_sequence, Some(receipt.sequence()));
        assert_eq!(s.durable_sequence, s.checkpoint_sequence);
        assert_eq!([s.data_file_bytes, s.log_file_bytes], after);
        assert_eq!(db.trim_files()?, 0);
        assert_eq!(db.id(), id);
        assert_eq!(old.scan(&store, Scan::all())?.len(), 256);
        assert_eq!(old.get(&store, 77u32.to_be_bytes())?, Some(vec![77; 2800]));
        assert!(db.read()?.scan(&store, Scan::all())?.is_empty());
        drop(old);
        // Move the remaining small tree into the low slots freed by
        // the checkpoint. The old generation is no longer needed.
        let mut m = db.repack(Default::default())?;
        assert!(matches!(db.trim_files(), Err(Error::Busy)));
        assert!(matches!(db.compact_files(), Err(Error::Busy)));
        m.try_publish()?;
        drop(m);
        db.trim_files()?;
        let small = sizes(&path);
        assert!(small[0] - HEADERS < (before[0] - HEADERS) / 10);
        db.verify()?;
        drop(db);

        options.data_file_bytes = small[0];
        options.log_file_bytes = small[1];
        let db = options.open(&path)?;
        let r = db.read_durable()?;
        assert_eq!(db.id(), id);
        let rows = r
            .since(&r.store("journal")?, pos)?
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, b"second");
        drop(r);
        drop(db);

        let db = Database::open(&path)?;
        let mut again = db.write()?;
        again.put(&db.store("s")?, "bigger", vec![7; 256 << 10])?;
        again.append(&db.store("journal")?, "third")?;
        again.commit()?;
        drop(db);
        let db = Database::open(&path)?;
        db.verify()?;
        let r = db.read_durable()?;
        assert_eq!(r.get(&r.store("s")?, "bigger")?, Some(vec![7; 256 << 10]));
        assert_eq!(
            r.since(&r.store("journal")?, pos)?
                .collect::<Result<Vec<_>>>()?
                .len(),
            2
        );
    }
    Ok(())
}

#[test]
fn an_active_reserve_survives_and_releasing_it_does_not_implicitly_trim() -> Result<()> {
    assert!(matches!(
        Database::memory()?.compact_files(),
        Err(Error::MemoryOnly)
    ));
    assert!(matches!(
        Database::memory()?.trim_files(),
        Err(Error::MemoryOnly)
    ));
    let tmp = tempfile::tempdir()?;
    let db = Database::create(tmp.path().join("db"))?;
    db.create_store("store")?;
    db.checkpoint()?;
    db.set_space_reserve(SpaceReserve {
        data_bytes: 8 << 20,
        log_bytes: 5 << 20,
    })?;
    let keep = SpaceReserve {
        data_bytes: 31 * BLOCK,
        log_bytes: 11 * BLOCK,
    };
    db.set_space_reserve(keep)?;
    assert!(db.trim_files()? > 10 << 20);
    assert_eq!(db.stats().space_available, keep);
    db.set_space_reserve(SpaceReserve::default())?;
    db.checkpoint()?;
    assert_eq!(db.stats().space_available, keep);
    assert!(db.trim_files()? > 0);
    db.verify()
}

#[test]
fn moving_high_blocks_preserves_readers_writers_and_journal_positions() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("db");
    let db = Database::create(&path)?;
    assert_eq!(db.compact_files()?, 0);
    let id = db.id();
    let store = db.create_store("records")?;
    let journal = db.create_journal("changes")?;
    let long = vec![255; alder::MAX_KEY_SIZE];
    let replace = |version: u8| -> Result<_> {
        let mut tx = db.write()?;
        for i in 0..3000u32 {
            tx.put(&store, i.to_be_bytes(), vec![i as u8 ^ version; 500])?;
        }
        tx.put(&store, &long, vec![version; 20_000])?;
        tx.append(&journal, [version])?;
        tx.commit()
    };
    replace(1)?;
    db.checkpoint()?;
    let old = db.read_durable()?;
    let first = old.durable_position().unwrap();
    let seq = replace(2)?.sequence();
    db.trim_files()?;
    let keep = SpaceReserve {
        data_bytes: 40 * BLOCK,
        log_bytes: 3 * BLOCK,
    };
    db.set_space_reserve(keep)?;
    let before = sizes(&path);
    let mut writer = db.write()?;
    assert_eq!(writer.get(&store, &long)?, Some(vec![2; 20_000]));
    let boundary = db.read_durable()?.durable_position().unwrap();
    let live = db.stats().live_pages;
    db.trim(0)?;
    let returned = db.compact_files()?;
    let after = sizes(&path);
    assert!((after[0] - HEADERS) * 3 < (before[0] - HEADERS) * 2);
    assert_eq!(before[0] + before[1] - after[0] - after[1], returned);
    assert_eq!(db.compact_files()?, 0);
    assert_eq!(db.stats().sequence, seq);
    assert_eq!(db.stats().live_pages, live);
    assert_eq!(db.stats().space_available, keep);
    assert_eq!(db.read_durable()?.durable_position(), Some(boundary));
    assert_eq!(old.get(&store, &long)?, Some(vec![1; 20_000]));
    assert_eq!(old.scan(&store, Scan::all())?.len(), 3001);
    drop(old);
    writer.put(&store, "new", "row")?;
    writer.append(&journal, [3])?;
    assert_eq!(writer.commit()?.sequence(), seq + 1);
    drop(db);
    let db = Database::open(&path)?;
    db.verify()?;
    let r = db.read_durable()?;
    let store = r.store("records")?;
    assert_eq!(db.id(), id);
    assert_eq!(r.get(&store, "new")?, Some(b"row".to_vec()));
    assert_eq!(r.get(&store, &long)?, Some(vec![2; 20_000]));
    for i in 0..3000u32 {
        assert_eq!(
            r.get(&store, i.to_be_bytes())?,
            Some(vec![i as u8 ^ 2; 500])
        );
    }
    for (pos, expected) in [(first, vec![2, 3]), (boundary, vec![3])] {
        let seen = r
            .since(&r.store("changes")?, pos)?
            .map(|row| row.map(|(_, v)| v[0]))
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(seen, expected);
    }
    Ok(())
}
