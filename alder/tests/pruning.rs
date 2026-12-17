use alder::{Database, Durability, Error, Options, ReadTransaction, Store};
fn check(view: &ReadTransaction, store: &Store, generation: u8, count: u32) -> alder::Result<()> {
    for k in 0..count {
        assert_eq!(
            view.get(store, k.to_be_bytes())?,
            Some(vec![generation; 16])
        );
    }
    Ok(())
}
fn change(
    db: &Database,
    store: &Store,
    generation: u8,
    count: u32,
    mode: Durability,
) -> alder::Result<()> {
    let mut w = db.write()?;
    for k in 0..count {
        w.put(store, k.to_be_bytes(), [generation; 16])?;
    }
    w.commit_with(mode)?;
    Ok(())
}
#[test]
fn short_views_keep_just_one_wide_group() -> alder::Result<()> {
    let db = Database::memory()?;
    let store = db.create_store("data")?;
    for count in [257u32, 768, 2048, 7936] {
        change(&db, &store, 0, count, Durability::Volatile)?;
        for generation in 1..=8 {
            let old = db.read()?;
            change(&db, &store, generation, count, Durability::Volatile)?;
            check(&old, &store, generation - 1, count)?;
            check(&db.read()?, &store, generation, count)?;
            assert_eq!(db.stats().history_versions, count as usize);
        }
    }
    Ok(())
}
#[test]
fn rotating_readers_do_not_accumulate_dead_wide_groups() -> alder::Result<()> {
    let dir = tempfile::tempdir()?;
    for (db, mode) in [
        (Database::memory()?, Durability::Volatile),
        (
            Options::default().create(dir.path().join("db"))?,
            Durability::Durable,
        ),
    ] {
        let s = db.create_store("wide")?;
        let n = 768;
        change(&db, &s, 0, n, mode)?;
        let mut older = db.read()?;
        change(&db, &s, 1, n, mode)?;
        for generation in 2..=10 {
            // Keep the previous group live so the whole-table shortcut
            // cannot help. Each new group makes one older group obsolete.
            let newer = db.read()?;
            change(&db, &s, generation, n, mode)?;
            check(&older, &s, generation - 2, n)?;
            check(&newer, &s, generation - 1, n)?;
            check(&db.read()?, &s, generation, n)?;
            assert_eq!(db.stats().history_versions, 2 * n as usize);
            older = newer;
        }
    }
    Ok(())
}

#[test]
fn large_cleanup_preserves_snapshots_conflicts_and_durable_floor() -> alder::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Options::default().create(dir.path().join("db"))?;
    let s = db.create_store("s")?;
    let n = 1024;
    change(&db, &s, 0, n, Durability::Durable)?;
    // No active reader at sequence 0. A future durable reader still needs the data.
    for i in 1..=5 {
        let previous = db.read()?;
        change(&db, &s, i, n, Durability::Process)?;
        check(&previous, &s, i - 1, n)?;
        check(&db.read_durable()?, &s, 0, n)?;
    }
    let before = db.read_durable()?;
    let mut conflict = db.write()?;
    assert_eq!(conflict.get(&s, 0u32.to_be_bytes())?, Some(vec![5; 16]));
    conflict.put(&s, b"extra", b"x")?;
    for i in 6..=12 {
        let prev = db.read()?;
        change(&db, &s, i, n, Durability::Durable)?;
        check(&prev, &s, i - 1, n)?;
        check(&before, &s, 0, n)?;
    }
    drop(before);
    let next = db.read()?;
    change(&db, &s, 13, n, Durability::Durable)?;
    assert!(matches!(conflict.commit(), Err(Error::Conflict)));
    check(&next, &s, 12, n)?;
    drop(next);
    let final_view = db.read()?;
    change(&db, &s, 14, n, Durability::Durable)?;
    check(&final_view, &s, 13, n)?;
    check(&db.read_durable()?, &s, 14, n)?;
    db.verify()?;
    Ok(())
}
