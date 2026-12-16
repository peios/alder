//! Add a unique email index to an existing collection of contacts. The
//! migration stages bounded batches, then publishes atomically.
use alder::{Database, MaintenanceOptions};
use alderec::{Collection, Index, Key, KeyReader, Record, Result};

struct Contact {
    id: u32,
    email: String,
}

fn encode(c: &Contact) -> Result<Vec<u8>> {
    Ok(Key::new().text(&c.email).into_bytes())
}

fn decode(key: &[u8], value: &[u8]) -> Result<Contact> {
    let mut v = KeyReader::new(value);
    let email = v.text()?;
    v.finish()?;
    let mut k = KeyReader::new(key);
    let id = k.u32()?;
    k.finish()?;
    Ok(Contact { id, email })
}

/// The stored format before the change: no secondary indexes.
struct V1(Contact);
/// The same encoding, now with a unique index. The format name must change.
struct V2(Contact);

impl Record for V1 {
    const FORMAT: &'static str = "example.contact/1";
    fn primary_key(&self) -> impl AsRef<[u8]> {
        Key::new().u32(self.0.id).into_bytes()
    }
    fn encode(&self) -> Result<Vec<u8>> {
        encode(&self.0)
    }
    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        decode(key, value).map(Self)
    }
}

impl Record for V2 {
    const FORMAT: &'static str = "example.contact/2";
    const INDEXES: &'static [Index<Self>] =
        &[Index::<Self>::new("email", |c| c.0.email.as_bytes().to_vec()).unique()];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        Key::new().u32(self.0.id).into_bytes()
    }
    fn encode(&self) -> Result<Vec<u8>> {
        encode(&self.0)
    }
    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        decode(key, value).map(Self)
    }
}

fn main() -> Result<()> {
    let dir = tempfile::tempdir().expect("temporary directory");
    let db = Database::create(dir.path().join("db"))?;
    let mut tx = db.write()?;
    let contacts = Collection::<V1>::create(&mut tx, "contacts")?;
    for id in 0..1000 {
        let email = format!("person{id}@example.org");
        contacts.put(&mut tx, &V1(Contact { id, email }))?;
    }
    tx.commit()?;

    let mut work = contacts.migrate(&db, MaintenanceOptions::default(), 256, |c| Ok(V2(c.0)))?;
    // This example has no other readers. With active readers, Busy leaves
    // the staged migration available for a later publication attempt.
    let receipt = work.try_publish()?;
    drop(work);

    let tx = db.read()?;
    let contacts = Collection::<V2>::open(&tx, "contacts")?;
    let person = contacts
        .get_unique(&tx, "email", "person42@example.org")?
        .expect("the email index includes person42");
    assert_eq!(person.0.id, 42);
    println!(
        "Published at sequence {}. The ID for person42 is {}.",
        receipt.sequence(),
        person.0.id
    );
    Ok(())
}
