//! Two collections and a journal share one local commit. Find every laptop
//! assigned to a member of Finance using only the two ordered indexes.
use alder::Database;
use alderec::{Collection, Entries, Error, Index, Key, KeyReader, Record, Result};

type Id = [u8; 16];

struct Laptop {
    id: Id,
    owner: Id,
    tag: String,
}

impl Record for Laptop {
    const FORMAT: &'static str = "example.laptop/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::many("owner", |row, entries: &mut Entries<'_>| {
            entries.cover(row.owner, row.tag.as_bytes())
        })
        .fixed(16),
        Index::<Self>::new("tag", |row| row.tag.as_bytes().to_vec()).unique(),
    ];

    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.id
    }

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Key::new().id(self.owner).text(&self.tag).into_bytes())
    }

    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        let mut fields = KeyReader::new(value);
        let row = Self {
            id: key.try_into().map_err(|_| Error::Malformed("laptop ID"))?,
            owner: fields.id()?,
            tag: fields.text()?,
        };
        fields.finish()?;
        Ok(row)
    }
}

struct Member(Id);

impl Record for Member {
    const FORMAT: &'static str = "example.member/1";
    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.0
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        if !value.is_empty() {
            return Err(Error::Malformed("unexpected member data"));
        }
        Ok(Self(
            key.try_into().map_err(|_| Error::Malformed("member ID"))?,
        ))
    }
}

fn main() -> Result<()> {
    let db = Database::memory()?;
    let mut tx = db.write()?;
    let laptops = Collection::<Laptop>::create(&mut tx, "laptops")?;
    let finance = Collection::<Member>::create(&mut tx, "finance")?;
    let events = tx.create_journal("events")?;
    finance.put(&mut tx, &Member([1; 16]))?;
    for (number, owner) in [(1, 1), (2, 2), (3, 1)] {
        let laptop = Laptop {
            id: [number; 16],
            owner: [owner; 16],
            tag: format!("L-{number:03}"),
        };
        laptops.put(&mut tx, &laptop)?;
        tx.append(&events, laptop.id)?;
    }
    tx.commit()?;

    let snapshot = db.read()?;
    let owners = laptops.index("owner")?;
    let tags = owners
        .matching(&snapshot, &finance.primary())?
        .map(|entry| String::from_utf8(entry?.projection).map_err(Error::codec))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(tags, ["L-001", "L-003"]);
    println!("Finance laptops include {}", tags.join(", "));
    Ok(())
}
