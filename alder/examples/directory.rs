//! One local transaction updates a record, its name index and a change feed.
//! Run with `cargo run -p alder --example directory`.
use alder::{Database, Result, Stamp};

fn main() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("people");
    let db = Database::create(&path)?;
    let mut setup = db.write()?;
    let people = setup.create_store("people")?;
    let names = setup.create_store("names")?;
    let changes = setup.create_journal("changes")?;
    setup.commit()?;

    let id = 42_u64.to_be_bytes();
    let mut tx = db.write()?;
    tx.put(&people, id, "Jack")?;
    if !tx.insert(&names, "jack", id)? {
        // Dropping the transaction discards the record as well.
        return Ok(());
    }
    tx.append(&changes, id)?;
    tx.commit()?;

    let snapshot = db.read_durable()?;
    let boundary = snapshot.durable_position().unwrap();
    let mut rename = db.write()?;
    if rename.get(&names, "jack")?.as_deref() == Some(&id)
        && rename.insert(&names, "jack smith", id)?
    {
        rename.remove(&names, "jack")?;
        rename.put(&people, id, "Jack Smith")?;
        rename.append(&changes, id)?;
        rename.commit()?;
    }
    assert_eq!(snapshot.get(&people, id)?.unwrap(), b"Jack");
    drop(snapshot);

    let live = db.read_durable()?;
    assert_eq!(live.get(&people, id)?.unwrap(), b"Jack Smith");
    for entry in live.since(&changes, boundary)? {
        let (key, value) = entry?;
        let stamp = Stamp::decode(&key)?;
        let person = u64::from_be_bytes(value.try_into().expect("a person ID has eight bytes"));
        println!("Commit {} changed person {person}", stamp.sequence());
    }
    Ok(())
}
