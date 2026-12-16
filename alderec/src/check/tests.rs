use super::*;
use crate::{Index, Key, KeyReader};

struct Person {
    id: u32,
    tag: u32,
    city: u32,
}

impl Record for Person {
    const FORMAT: &'static str = "test.people/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::new("tag", |p| p.tag.to_be_bytes().to_vec()).unique(),
        Index::<Self>::many("city", |p, out| {
            out.cover(p.city.to_be_bytes(), p.tag.to_be_bytes())
        })
        .fixed(4),
    ];

    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.id.to_be_bytes()
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Key::new().u32(self.tag).u32(self.city).into_bytes())
    }
    fn decode(pk: &[u8], value: &[u8]) -> Result<Self> {
        let mut k = KeyReader::new(pk);
        let mut v = KeyReader::new(value);
        let row = Self {
            id: k.u32()?,
            tag: v.u32()?,
            city: v.u32()?,
        };
        k.finish()?;
        v.finish()?;
        Ok(row)
    }
}

fn create(db: &Database) -> Result<Collection<Person>> {
    let mut tx = db.write()?;
    let collection = Collection::<Person>::create(&mut tx, "people")?;
    for id in 0..127 {
        collection.put(
            &mut tx,
            &Person {
                id,
                tag: 1000 - id,
                city: id % 3,
            },
        )?;
    }
    tx.commit()?;
    Ok(collection)
}

#[test]
fn detect_rebuild_and_publish_without_exposing_partial_results() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::create(&path)?;
    let people = create(&db)?;
    let expected = Verification {
        records: 127,
        entries: 254,
    };
    let healthy = db.read()?;
    assert_eq!(people.verify(&healthy)?, expected);
    let mut raw = db.write()?;
    let tag = raw
        .seek(&people.store, Scan::prefix(1u16.to_be_bytes()))?
        .unwrap();
    raw.remove(&people.store, &tag.0)?;
    assert!(matches!(
        people.verify(&raw),
        Err(Error::Inconsistent("tag"))
    ));
    raw.put(&people.store, tag.0, tag.1)?;
    let city = raw
        .seek(&people.store, Scan::prefix(2u16.to_be_bytes()))?
        .unwrap();
    let mut extra = city.0.clone();
    extra.push(255);
    raw.put(&people.store, extra, [])?;
    assert!(matches!(
        people.verify(&raw),
        Err(Error::Inconsistent("city"))
    ));
    raw.put(&people.store, city.0, [42])?;
    raw.commit()?;
    assert_eq!(people.verify(&healthy)?, expected);
    let broken = db.read()?;
    assert!(matches!(
        people.verify(&broken),
        Err(Error::Inconsistent("city"))
    ));
    let mut limits = MaintenanceOptions::default();
    limits.max_edits = 19;
    assert!(matches!(
        people.rebuild_indexes(&db, limits, 7),
        Err(Error::Storage(alder::Error::Limit(_)))
    ));
    assert!(db.write().is_ok());
    let mut staged = people.rebuild_indexes(&db, MaintenanceOptions::default(), 11)?;
    assert_eq!(people.verify(&staged)?, expected);
    assert!(matches!(staged.try_publish(), Err(alder::Error::Busy)));
    staged.resume_reads()?;
    assert!(matches!(
        people.verify(&db.read()?),
        Err(Error::Inconsistent("city"))
    ));
    drop(healthy);
    drop(broken);
    staged.try_publish()?;
    drop(staged);
    drop(db);
    let db = Database::open(path)?;
    let tx = db.read_durable()?;
    let people = Collection::<Person>::open(&tx, "people")?;
    assert_eq!(people.verify(&tx)?, expected);
    Ok(())
}

#[test]
fn a_duplicate_claim_across_batches_aborts_the_entire_rebuild() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("db"))?;
    let people = create(&db)?;
    let mut tx = db.write()?;
    let duplicate = Person {
        id: 126,
        tag: 1000,
        city: 0,
    };
    tx.put(
        &people.store,
        crate::layout::primary(&126u32.to_be_bytes())?,
        duplicate.encode()?,
    )?;
    tx.commit()?;
    let before = db.read()?;
    let seq = before.sequence();
    let rows = before.scan(&people.store, Scan::all())?;
    assert!(matches!(
        people.rebuild_indexes(&db, MaintenanceOptions::default(), 10),
        Err(Error::Unique("tag"))
    ));
    let current = db.read()?;
    assert_eq!(current.sequence(), seq);
    assert_eq!(current.scan(&people.store, Scan::all())?, rows);
    assert!(db.write().is_ok());
    Ok(())
}
