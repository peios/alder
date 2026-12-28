//! Consumer tests of [Collection::migrate]: a format change far larger than
//! one ordinary transaction, published atomically with a caller's journal.

#![forbid(unsafe_code)]

use alder::{Database, Error as Core, MaintenanceOptions, Options, Scan};
use alderec::{Collection, Error, Index, Key, KeyReader, Record, Result};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::time::Duration;

macro_rules! fails {
    ($e:expr, $p:pat) => {
        match $e {
            Err($p) => {}
            Err(e) => panic!("{}: unexpected error {e:?}", stringify!($e)),
            Ok(_) => panic!("{}: unexpectedly succeeded", stringify!($e)),
        }
    };
}

/// Version 1: a name index that allows repeats. "corrupt" cannot be read back.
#[derive(Debug, PartialEq)]
struct Old {
    id: u32,
    name: String,
}

impl Record for Old {
    const FORMAT: &'static str = "test.migrate.user/1";
    const INDEXES: &'static [Index<Self>] =
        &[Index::<Self>::new("name", |u| u.name.as_bytes().to_vec())];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.id.to_be_bytes()
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Key::new().text(&self.name).into_bytes())
    }
    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        let mut v = KeyReader::new(value);
        let name = v.text()?;
        v.finish()?;
        if name == "corrupt" {
            return Err(Error::Malformed("corrupt user"));
        }
        let id = u32::from_be_bytes(key.try_into().map_err(|_| Error::Malformed("id"))?);
        Ok(Self { id, name })
    }
}

/// Version 2: the same "name" index is now unique, plus a fixed "rank" index.
#[derive(Debug, PartialEq)]
struct New {
    id: u32,
    name: String,
    rank: u32,
}

impl Record for New {
    const FORMAT: &'static str = "test.migrate.user/2";
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::new("name", |u| u.name.as_bytes().to_vec()).unique(),
        Index::<Self>::new("rank", |u| u.rank.to_be_bytes().to_vec()).fixed(4),
    ];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.id.to_be_bytes()
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Key::new().text(&self.name).u32(self.rank).into_bytes())
    }
    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        let mut v = KeyReader::new(value);
        let row = Self {
            id: u32::from_be_bytes(key.try_into().map_err(|_| Error::Malformed("id"))?),
            name: v.text()?,
            rank: v.u32()?,
        };
        v.finish()?;
        Ok(row)
    }
}

fn upgrade(u: Old) -> Result<New> {
    Ok(New {
        rank: u.id % 97,
        id: u.id,
        name: u.name,
    })
}

const EDITS: usize = 64;

fn scratch() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let path = dir.path().join("db");
    (dir, path)
}

fn small() -> Options {
    let mut options = Options::default();
    options.max_edits = EDITS;
    options
}

#[test]
fn one_record_with_indexes_can_fill_the_entire_edit_budget() -> Result<()> {
    let (_dir, path) = scratch();
    let mut options = small();
    options.max_edits = 3;
    let db = options.create(path)?;
    let users = populate(&db, 1);
    let mut work = users.migrate(&db, MaintenanceOptions::default(), 64, upgrade)?;
    work.publish()?;
    let view = db.read()?;
    assert_eq!(
        Collection::<New>::open(&view, "users")?
            .verify(&view)?
            .records,
        1
    );
    Ok(())
}

/// Create `n` users across as many ordinary commits as the edit limit requires.
fn populate(db: &Database, n: u32) -> Collection<Old> {
    let mut tx = db.write().unwrap();
    let users = Collection::<Old>::create(&mut tx, "users").unwrap();
    tx.commit().unwrap();
    for chunk in (0..n).collect::<Vec<_>>().chunks(EDITS / 2) {
        let mut tx = db.write().unwrap();
        for &id in chunk {
            let name = format!("user{id:05}");
            users.put(&mut tx, &Old { id, name }).unwrap();
        }
        tx.commit().unwrap();
    }
    users
}

#[test]
fn migration_far_beyond_one_transaction_publishes_with_a_journal() -> Result<()> {
    let (_dir, path) = scratch();
    let db = small().create(&path)?;
    let users = populate(&db, 3000);
    let mut tx = db.write()?;
    fails!(
        users.drop_collection(&mut tx),
        Error::Storage(Core::Limit(_))
    );
    drop(tx);

    let before = db.read()?;
    let mut work = users.migrate(&db, MaintenanceOptions::default(), 1000, upgrade)?;
    fails!(db.write(), Core::Busy);
    let audit = work.create_journal("audit")?;
    work.append(&audit, b"users/2")?;
    let staged = Collection::<New>::open(&work, "users")?;
    assert_ne!(staged.id(), users.id());
    assert_eq!(staged.verify(&work)?.entries, 6000);
    let rank = staged.index("rank")?;
    assert_eq!(rank.equal(5u32.to_be_bytes()).keys(&work)?.count(), 31);

    // Readers outside the maintenance transaction see only the original.
    let during = db.read()?;
    assert_eq!(users.verify(&during)?.records, 3000);
    fails!(
        Collection::<New>::open(&during, "users"),
        Error::WrongFormat
    );
    fails!(during.store("audit"), Core::NotFound);
    let receipt = work.publish()?;
    drop(work);
    // They keep it after the publication too.
    let name = format!("user{:05}", 42);
    assert_eq!(
        users.get(&before, 42u32.to_be_bytes())?,
        Some(Old { id: 42, name })
    );
    assert_eq!(users.verify(&during)?.records, 3000);
    drop((before, during));

    let after = db.read()?;
    assert_eq!(after.sequence(), receipt.sequence());
    fails!(
        users.get(&after, 1u32.to_be_bytes()),
        Error::Storage(Core::StaleHandle)
    );
    fails!(Collection::<Old>::open(&after, "users"), Error::WrongFormat);
    fails!(
        users.migrate(&db, MaintenanceOptions::default(), 10, upgrade),
        Error::Storage(Core::StaleHandle)
    );
    let fresh = Collection::<New>::open(&after, "users")?;
    assert_eq!(fresh.id(), staged.id());
    assert!(staged.contains(&after, 7u32.to_be_bytes())?);
    drop((after, db));

    let db = Database::open(&path)?;
    let tx = db.read_durable()?;
    let users = Collection::<New>::open(&tx, "users")?;
    assert_eq!(users.verify(&tx)?.records, 3000);
    let name = format!("user{:05}", 2999);
    let found = users.get(&tx, 2999u32.to_be_bytes())?.unwrap();
    assert_eq!((found.name, found.rank), (name, 2999 % 97));
    let audit = tx.store("audit")?;
    assert_eq!(tx.scan(&audit, Scan::all())?.len(), 1);
    Ok(())
}

/// Each failure happens after most batches were staged and leaves nothing.
#[test]
fn late_failures_abort_all_staged_work() -> Result<()> {
    let (_dir, path) = scratch();
    let db = small().create(&path)?;
    let users = populate(&db, 400);
    let limits = MaintenanceOptions::default();
    let last = |u: &Old| u.id == 399;
    let unchanged = |db: &Database| {
        let tx = db.read().unwrap();
        assert_eq!(users.verify(&tx).unwrap().records, 400);
        drop(tx);
        drop(db.write().unwrap());
    };
    let seq = db.read()?.sequence();

    // The caller abandons a complete, verified migration.
    drop(users.migrate(&db, limits, 50, upgrade)?);
    unchanged(&db);
    fails!(users.migrate(&db, limits, 0, upgrade), Error::Limit(_));
    fails!(
        users.migrate(&db, limits, 50, |u| match last(&u) {
            true => Err(Error::Malformed("rejected by converter")),
            false => upgrade(u),
        }),
        Error::Malformed("rejected by converter")
    );
    unchanged(&db);
    fails!(
        users.migrate(&db, limits, 50, |u| {
            let id = if last(&u) { 0 } else { u.id };
            upgrade(Old { id, ..u })
        }),
        Error::Unique("primary")
    );
    unchanged(&db);
    fails!(
        users.migrate(&db, limits, 50, |u| {
            let name = if last(&u) { "user00000".into() } else { u.name };
            upgrade(Old { name, ..u })
        }),
        Error::Unique("name")
    );
    unchanged(&db);
    let mut tight = limits;
    tight.max_edits = 1000;
    fails!(
        users.migrate(&db, tight, 50, upgrade),
        Error::Storage(Core::Limit(_))
    );
    unchanged(&db);
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        users.migrate(&db, limits, 50, |u| match last(&u) {
            true => panic!("converter panicked"),
            false => upgrade(u),
        })
    }));
    assert!(panicked.is_err());
    unchanged(&db);
    assert_eq!(db.read()?.sequence(), seq);

    // A stored row that no longer decodes.
    let mut tx = db.write()?;
    users.put(
        &mut tx,
        &Old {
            id: 398,
            name: "corrupt".into(),
        },
    )?;
    tx.commit()?;
    fails!(
        users.migrate(&db, limits, 50, upgrade),
        Error::Malformed("corrupt user")
    );
    drop(db.write()?);
    Ok(())
}

#[test]
fn the_original_view_expiring_aborts_the_migration() -> Result<()> {
    let (_dir, path) = scratch();
    drop(populate(&small().create(&path)?, 200));
    let mut options = small();
    options.view_lifetime = Some(Duration::from_millis(300));
    let db = options.open(&path)?;
    let users = Collection::<Old>::open(&db.read()?, "users")?;
    fails!(
        users.migrate(&db, MaintenanceOptions::default(), 10, |u| {
            if u.id == 100 {
                std::thread::sleep(Duration::from_millis(400));
            }
            upgrade(u)
        }),
        Error::Storage(Core::Expired)
    );
    let tx = db.read()?;
    assert_eq!(users.verify(&tx)?.records, 200);
    drop(db.write()?);
    Ok(())
}

#[test]
fn stale_or_empty_sources() -> Result<()> {
    let (_dir, path) = scratch();
    let db = Database::create(&path)?;
    let users = populate(&db, 0);
    let mut tx = db.write()?;
    users.drop_collection(&mut tx)?;
    let current = Collection::<Old>::create(&mut tx, "users")?;
    tx.commit()?;
    let limits = MaintenanceOptions::default();
    fails!(
        users.migrate(&db, limits, 10, upgrade),
        Error::Storage(Core::StaleHandle)
    );
    let mut work = current.migrate(&db, limits, 10, upgrade)?;
    work.publish()?;
    let tx = db.read()?;
    assert_eq!(
        Collection::<New>::open(&tx, "users")?.verify(&tx)?.records,
        0
    );
    let memory = Database::memory()?;
    let users = populate(&memory, 3);
    fails!(
        users.migrate(&memory, limits, 10, upgrade),
        Error::Storage(Core::MemoryOnly)
    );
    Ok(())
}
