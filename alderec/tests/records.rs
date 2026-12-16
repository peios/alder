//! Consumer tests of alderec: a contacts collection with a composite primary
//! key and every kind of secondary index, used alongside byte stores and
//! journals in ordinary Alder transactions. Query and write results are
//! compared against the independent model in `records/model.rs`.

#![forbid(unsafe_code)]

#[path = "records/model.rs"]
mod model;

use alder::{Database, Durability, Isolation, MaintenanceOptions, Options, Scan, Stamp};
use alderec::{Change, Collection, Entries, Error, Index, Key, KeyReader, Record, Result};
use model::{
    Contact, Entry, Model, Op, Rng, Selection, check, check_selection, pk, random_edit,
    read_records,
};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::path::PathBuf;

/// Assert that an expression fails with an error matching a pattern.
macro_rules! fails {
    ($e:expr, $p:pat) => {
        match $e {
            Err($p) => {}
            Err(e) => panic!("{}: unexpected error {e:?}", stringify!($e)),
            Ok(_) => panic!("{}: unexpectedly succeeded", stringify!($e)),
        }
    };
}

fn memory(isolation: Isolation) -> Database {
    let mut options = Options::default();
    options.isolation = isolation;
    options.memory().unwrap()
}

/// Scratch space inside the Cargo target directory, removed on drop.
fn scratch() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let path = dir.path().join("db");
    (dir, path)
}

fn contacts(db: &Database) -> Collection<Contact> {
    let mut tx = db.write().unwrap();
    let coll = Collection::<Contact>::create(&mut tx, "contacts").unwrap();
    tx.commit().unwrap();
    coll
}

fn emails(tx: &alder::ReadTransaction, coll: &Collection<Contact>, scan: Scan) -> Vec<Vec<u8>> {
    coll.index("email")
        .unwrap()
        .select(scan)
        .records(tx)
        .unwrap()
        .map(|c| c.unwrap().email)
        .collect()
}

fn whole(tx: &alder::ReadTransaction, coll: &Collection<Contact>) -> Model {
    Model {
        rows: read_records(tx, coll, None, &Selection::all())
            .into_iter()
            .map(|c| (c.key(), c))
            .collect(),
    }
}

// ---------------------------------------------------------------------------
// A deterministic consumer scenario
// ---------------------------------------------------------------------------

#[test]
fn collection_commits_with_byte_stores_and_journals() {
    let db = memory(Isolation::Serializable);
    let mut tx = db.write().unwrap();
    let coll = Collection::<Contact>::create(&mut tx, "contacts").unwrap();
    let settings = tx.create_store("settings").unwrap();
    let audit = tx.create_journal("audit").unwrap();

    let mut ada = Contact::new(b"acme", 1, b"ada@acme", [0, 1]);
    ada.city = b"London".to_vec();
    ada.tags = vec![b"vip".to_vec(), b"eng".to_vec(), b"vip".to_vec()];
    ada.handle = Some(b"ada".to_vec());
    let mut bob = Contact::new(b"acme", 2, b"bob@acme", [0, 2]);
    bob.city = b"London".to_vec();
    bob.tags = vec![b"eng".to_vec()];
    let cy = Contact::new(b"zeta", 1, b"cy@zeta", [0, 3]);

    assert!(coll.insert(&mut tx, &ada).unwrap());
    coll.put(&mut tx, &bob).unwrap();
    coll.apply(&mut tx, [Change::Put(&cy)]).unwrap();
    tx.put(&settings, "owner", "acme").unwrap();
    let ordinal = tx.append(&audit, "created three contacts").unwrap();

    // The writer sees its own rows through every path.
    assert_eq!(coll.get(&tx, ada.key()).unwrap(), Some(ada.clone()));
    assert_eq!(
        coll.get_unique(&tx, "handle", "ada").unwrap(),
        Some(ada.clone())
    );
    assert_eq!(
        emails(&tx, &coll, Scan::all()),
        [&b"ada@acme"[..], b"bob@acme", b"cy@zeta"]
    );
    // Uncommitted appends are invisible to scans.
    assert!(tx.scan(&audit, Scan::all()).unwrap().is_empty());
    let before = db.read().unwrap();
    let receipt = tx.commit().unwrap();

    let view = db.read().unwrap();
    assert!(Collection::<Contact>::open(&before, "contacts").is_err());
    assert_eq!(view.get(&settings, "owner").unwrap().unwrap(), b"acme");
    let journal = view.scan(&audit, Scan::all()).unwrap();
    assert_eq!(journal.len(), 1);
    assert_eq!(
        Stamp::decode(&journal[0].0).unwrap(),
        receipt.stamp(ordinal).unwrap()
    );
    assert_eq!(receipt.stamp(ordinal + 1), None);

    // A tenant's contacts are a primary prefix of the composite key.
    let acme: Vec<u64> = coll
        .primary()
        .select(Scan::prefix(Key::new().bytes("acme")))
        .records(&view)
        .unwrap()
        .map(|c| c.unwrap().serial)
        .collect();
    assert_eq!(acme, [1, 2]);
    let newest = coll
        .primary()
        .select(Scan::prefix(Key::new().bytes("acme")).reverse().limit(1))
        .records(&view)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(newest, bob);
    let tenant_range = Scan::range(Key::new().bytes("acme").u64(2)..Key::new().bytes("zeta"));
    assert_eq!(read_ids(&view, &coll, tenant_range), [pk(b"acme", 2)]);
    let zeta = pk(b"zeta", 1);
    let mut reader = KeyReader::new(&zeta);
    assert_eq!(reader.bytes().unwrap(), b"zeta");

    // Non-unique entries with equal keys follow primary key order, and a
    // record repeating an identical tag appears once under that tag.
    let london: Vec<Entry> = entries(&view, &coll, "city", Scan::exact("London"));
    assert_eq!(
        london,
        [
            (b"London".to_vec(), ada.key(), Vec::new()),
            (b"London".to_vec(), bob.key(), Vec::new()),
        ]
    );
    let eng = entries(&view, &coll, "tags", Scan::exact(b"eng"));
    assert_eq!(
        eng.iter().map(|e| &e.1).collect::<Vec<_>>(),
        [&ada.key(), &bob.key()]
    );
    assert!(
        eng.iter().all(|e| e.2 == b"London"),
        "tags project the city"
    );
    let vip = entries(&view, &coll, "tags", Scan::exact(b"vip"));
    assert_eq!(vip, [(b"vip".to_vec(), ada.key(), b"London".to_vec())]);
    // Sparse indexes omit records that emit nothing.
    assert_eq!(entries(&view, &coll, "handle", Scan::all()).len(), 1);
    assert_eq!(entries(&view, &coll, "handle", Scan::all())[0].2, [0, 0, 0]);
    assert_eq!(entries(&view, &coll, "tags", Scan::prefix("zeta")).len(), 0);

    // An aborted transaction leaves no trace in any store.
    let mut tx = db.write().unwrap();
    coll.remove(&mut tx, ada.key()).unwrap();
    tx.put(&settings, "owner", "nobody").unwrap();
    tx.append(&audit, "removed ada").unwrap();
    drop(tx);
    let view = db.read().unwrap();
    assert_eq!(coll.get(&view, ada.key()).unwrap(), Some(ada.clone()));
    assert_eq!(view.get(&settings, "owner").unwrap().unwrap(), b"acme");
    assert_eq!(view.scan(&audit, Scan::all()).unwrap().len(), 1);

    // A failed record edit keeps earlier writes in the same transaction,
    // and later byte-store and journal writes commit alongside them.
    let mut tx = db.write().unwrap();
    assert!(coll.remove(&mut tx, cy.key()).unwrap());
    let mut thief = Contact::new(b"zeta", 9, b"ada@acme", [9, 9]);
    fails!(coll.put(&mut tx, &thief), Error::Unique("email"));
    thief.email = b"thief@zeta".to_vec();
    thief.handle = Some(b"ada".to_vec());
    fails!(coll.insert(&mut tx, &thief), Error::Unique("handle"));
    tx.put(&settings, "owner", "zeta").unwrap();
    let ordinal = tx.append(&audit, "removed cy").unwrap();
    let receipt = tx.commit().unwrap();
    let view = db.read().unwrap();
    assert_eq!(coll.get(&view, cy.key()).unwrap(), None);
    assert_eq!(coll.get(&view, thief.key()).unwrap(), None);
    assert_eq!(coll.get_unique(&view, "email", "cy@zeta").unwrap(), None);
    assert_eq!(view.get(&settings, "owner").unwrap().unwrap(), b"zeta");
    let journal = view.scan(&audit, Scan::all()).unwrap();
    assert_eq!(
        Stamp::decode(&journal[1].0).unwrap(),
        receipt.stamp(ordinal).unwrap()
    );
    assert_eq!(whole(&view, &coll).rows.len(), 2);
}

fn read_ids(tx: &alder::ReadTransaction, coll: &Collection<Contact>, scan: Scan) -> Vec<Vec<u8>> {
    coll.primary()
        .select(scan)
        .keys(tx)
        .unwrap()
        .map(|e| e.unwrap().primary_key().to_vec())
        .collect()
}

fn entries(
    tx: &alder::ReadTransaction,
    coll: &Collection<Contact>,
    index: &str,
    scan: Scan,
) -> Vec<Entry> {
    coll.index(index)
        .unwrap()
        .select(scan)
        .entries(tx)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (e.key.clone(), e.primary_key().to_vec(), e.projection)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Unique keys
// ---------------------------------------------------------------------------

#[test]
fn unique_keys_move_and_swap_only_within_one_edit() {
    let db = memory(Isolation::Serializable);
    let coll = contacts(&db);
    let mut a = Contact::new(b"t", 1, b"x", [1, 1]);
    a.handle = Some(b"h1".to_vec());
    let mut b = Contact::new(b"t", 2, b"y", [2, 2]);
    b.handle = Some(b"h2".to_vec());
    let mut tx = db.write().unwrap();
    coll.put(&mut tx, &a).unwrap();
    coll.put(&mut tx, &b).unwrap();

    // Exchanging unique keys one put at a time collides; in one edit it works.
    let mut a2 = a.clone();
    let mut b2 = b.clone();
    std::mem::swap(&mut a2.email, &mut b2.email);
    std::mem::swap(&mut a2.badge, &mut b2.badge);
    std::mem::swap(&mut a2.handle, &mut b2.handle);
    fails!(coll.put(&mut tx, &a2), Error::Unique(_));
    assert_eq!(coll.get(&tx, a.key()).unwrap(), Some(a.clone()));
    coll.apply(&mut tx, [Change::Put(&a2), Change::Put(&b2)])
        .unwrap();
    assert_eq!(
        coll.get_unique(&tx, "email", "x").unwrap(),
        Some(b2.clone())
    );
    assert_eq!(
        coll.get_unique(&tx, "badge", [1, 1]).unwrap(),
        Some(b2.clone())
    );
    assert_eq!(
        coll.get_unique(&tx, "handle", "h2").unwrap(),
        Some(a2.clone())
    );

    // Releasing a claim by removal lets a new record take it, in either order.
    let mut c = Contact::new(b"t", 3, b"x", [1, 1]);
    c.handle = Some(b"h1".to_vec());
    coll.apply(&mut tx, [Change::Put(&c), Change::Remove(&b2.key())])
        .unwrap();
    assert_eq!(coll.get_unique(&tx, "email", "x").unwrap(), Some(c.clone()));
    coll.apply(&mut tx, [Change::Remove(&c.key()), Change::Put(&b2)])
        .unwrap();
    assert_eq!(
        coll.get_unique(&tx, "email", "x").unwrap(),
        Some(b2.clone())
    );

    // A repeated primary key in one edit is rejected without effect.
    fails!(
        coll.apply(&mut tx, [Change::Put(&c), Change::Remove(&c.key())]),
        Error::DuplicatePrimary
    );
    fails!(
        coll.apply(&mut tx, [Change::Put(&a2), Change::Put(&a2)]),
        Error::DuplicatePrimary
    );
    assert!(!coll.contains(&tx, c.key()).unwrap());

    // Insert reports an existing primary key before considering unique keys.
    let clash = Contact::new(b"t", 1, b"y", [2, 2]);
    assert!(!coll.insert(&mut tx, &clash).unwrap());
    assert_eq!(coll.get(&tx, a.key()).unwrap(), Some(a2.clone()));

    // Unique keys of an added record are claimed as usual.
    let mut twice = Contact::new(b"t", 4, b"z", [4, 4]);
    twice.handle = Some(b"h4".to_vec());
    coll.put(&mut tx, &twice).unwrap();
    tx.commit().unwrap();

    let view = db.read().unwrap();
    let model = whole(&view, &coll);
    assert_eq!(model.rows.len(), 3);
    check(&view, &coll, &model, &mut Rng(1), "after swaps");
}

/// A record whose extractor emits one unique key with two projections.
struct Doubled(Vec<u8>);

fn doubled(r: &Doubled, out: &mut Entries<'_>) -> Result<()> {
    out.cover(&r.0, "one")?;
    out.cover(&r.0, "one")?;
    out.cover(&r.0, "two")
}

fn doubled_plain(r: &Doubled, out: &mut Entries<'_>) -> Result<()> {
    out.cover(&r.0, "one")?;
    out.cover(&r.0, "two")
}

impl Record for Doubled {
    const FORMAT: &'static str = "test.doubled/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::many("unique", doubled).unique(),
        Index::many("plain", doubled_plain),
    ];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        &self.0
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn decode(primary_key: &[u8], _: &[u8]) -> Result<Self> {
        Ok(Self(primary_key.to_vec()))
    }
}

#[test]
fn conflicting_projections_for_one_key_are_rejected() {
    let db = memory(Isolation::Serializable);
    let mut tx = db.write().unwrap();
    let coll = Collection::<Doubled>::create(&mut tx, "doubled").unwrap();
    // Only one record is involved, so there is no competing claim.
    fails!(
        coll.put(&mut tx, &Doubled(b"k".to_vec())),
        Error::Definition(_)
    );
    assert!(!coll.contains(&tx, "k").unwrap());
    tx.commit().unwrap();
}

/// A non-unique index emitting one key with two projections.
struct Projected(Vec<u8>);

impl Record for Projected {
    const FORMAT: &'static str = "test.projected/1";
    const INDEXES: &'static [Index<Self>] = &[Index::many("plain", projected)];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        &self.0
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn decode(primary_key: &[u8], _: &[u8]) -> Result<Self> {
        Ok(Self(primary_key.to_vec()))
    }
}

fn projected(r: &Projected, out: &mut Entries<'_>) -> Result<()> {
    out.cover(&r.0, "one")?;
    out.cover(&r.0, "one")?;
    out.cover(&r.0, "two")
}

#[test]
fn conflicting_non_unique_projections_are_a_definition_error() {
    let db = memory(Isolation::Serializable);
    let mut tx = db.write().unwrap();
    let coll = Collection::<Projected>::create(&mut tx, "projected").unwrap();
    fails!(
        coll.put(&mut tx, &Projected(b"k".to_vec())),
        Error::Definition(_)
    );
    assert!(!coll.contains(&tx, "k").unwrap());
}

// ---------------------------------------------------------------------------
// Failure atomicity
// ---------------------------------------------------------------------------

#[test]
fn failed_edits_preserve_the_transaction() {
    let mut options = Options::default();
    // Room for the setup rows, but not for a record with many tags.
    options.max_edits = 24;
    let db = options.memory().unwrap();
    let coll = contacts(&db);
    let mut tx = db.write().unwrap();
    let raw = tx.create_store("raw").unwrap();
    let mut model = Model::default();
    let mut rng = Rng(7);
    for serial in 0..3 {
        let mut c = Contact::new(b"t", serial, &[b'e', serial as u8], [0, serial as u8]);
        c.tags = vec![b"a".to_vec()];
        coll.put(&mut tx, &c).unwrap();
        model.rows.insert(c.key(), c);
    }
    tx.put(&raw, "before", "1").unwrap();
    check(&tx, &coll, &model, &mut rng, "staged");

    let base = model.rows.values().next().unwrap().clone();
    let mut bad: Vec<(Contact, &str)> = Vec::new();
    let mut c = base.clone();
    c.email = model::BAD_ENCODE.to_vec();
    bad.push((c, "encoder"));
    let mut c = base.clone();
    c.tags.push(model::BAD_TAG.to_vec());
    bad.push((c, "extractor"));
    let mut c = base.clone();
    c.badge = vec![1, 2, 3];
    bad.push((c, "wide badge"));
    let mut c = base.clone();
    c.badge = Vec::new();
    bad.push((c, "empty badge"));
    let mut c = base.clone();
    c.serial = 99;
    bad.push((c, "duplicate email and badge"));
    let mut c = base.clone();
    c.tags = (0..20u8).map(|i| vec![i]).collect();
    bad.push((c, "too many entries"));

    for (c, what) in &bad {
        let err = coll.put(&mut tx, c).unwrap_err();
        let expected = match *what {
            "encoder" | "extractor" => matches!(err, Error::Codec(_)),
            "wide badge" | "empty badge" => matches!(err, Error::Definition(_)),
            "duplicate email and badge" => matches!(err, Error::Unique(_)),
            _ => matches!(
                err,
                Error::Limit(_) | Error::Storage(alder::Error::Limit(_))
            ),
        };
        assert!(expected, "{what}: unexpected {err:?}");
        // The same edit inside a larger batch also fails without effect.
        let other = Contact::new(b"u", 0, b"fresh", [7, 7]);
        assert!(
            coll.apply(&mut tx, [Change::Put(&other), Change::Put(c)])
                .is_err(),
            "{what}"
        );
        assert!(
            coll.apply(&mut tx, [Change::Put(c), Change::Put(&other)])
                .is_err(),
            "{what}"
        );
        check(&tx, &coll, &model, &mut rng, what);
    }

    // Writes after the failures commit with the earlier ones.
    tx.put(&raw, "after", "2").unwrap();
    tx.commit().unwrap();
    let view = db.read().unwrap();
    check(&view, &coll, &model, &mut rng, "committed");
    assert_eq!(
        view.keys(&raw, Scan::all()).unwrap(),
        [b"after".to_vec(), b"before".to_vec()]
    );
}

// ---------------------------------------------------------------------------
// Query bounds
// ---------------------------------------------------------------------------

/// A simple record with raw primary keys and one index of each layout.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Item {
    id: Vec<u8>,
    word: Vec<u8>,
    code: [u8; 2],
}

fn item_word(i: &Item) -> Vec<u8> {
    i.word.clone()
}

fn item_code(i: &Item) -> Vec<u8> {
    i.code.to_vec()
}

impl Record for Item {
    const FORMAT: &'static str = "test.items/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::new("word", item_word),
        Index::new("code", item_code).fixed(2),
        Index::new("unique_code", item_code).unique().fixed(2),
    ];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        &self.id
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok([&self.code[..], &self.word].concat())
    }
    fn decode(id: &[u8], value: &[u8]) -> Result<Self> {
        if value.len() < 2 {
            return Err(Error::Malformed("item"));
        }
        Ok(Self {
            id: id.to_vec(),
            code: [value[0], value[1]],
            word: value[2..].to_vec(),
        })
    }
}

fn item_ids<R: AsRef<[u8]>>(
    tx: &alder::ReadTransaction,
    coll: &Collection<Item>,
    index: &str,
    range: impl std::ops::RangeBounds<R>,
) -> Vec<Vec<u8>> {
    item_scan(tx, coll, index, Scan::range(range))
}

fn item_scan(
    tx: &alder::ReadTransaction,
    coll: &Collection<Item>,
    index: &str,
    scan: Scan,
) -> Vec<Vec<u8>> {
    let q = if index.is_empty() {
        coll.primary()
    } else {
        coll.index(index).unwrap()
    };
    q.select(scan)
        .keys(tx)
        .unwrap()
        .map(|e| e.unwrap().primary_key().to_vec())
        .collect()
}

#[test]
fn bounds_on_raw_keys_with_zero_and_ff_bytes() {
    let db = memory(Isolation::Serializable);
    let mut tx = db.write().unwrap();
    let coll = Collection::<Item>::create(&mut tx, "items").unwrap();
    let items = [
        (&b""[..], &b""[..], [0x00, 0x00]),
        (b"\0", b"\0", [0x00, 0xff]),
        (b"\0\0", b"\0\xff", [0x01, 0x00]),
        (b"a", b"a", [0xff, 0x00]),
        (b"a\0", b"a\0", [0xff, 0xff]),
        (b"a\xff", b"a", [0x00, 0x00]),
        (b"\xff", b"\xff\xff", [0x01, 0x01]),
    ];
    for (id, word, code) in items {
        let item = Item {
            id: id.to_vec(),
            word: word.to_vec(),
            code,
        };
        // The unique fixed index rejects the repeated code.
        let r = coll.insert(&mut tx, &item);
        if id == b"a\xff" {
            fails!(r, Error::Unique("unique_code"));
            coll.put(
                &mut tx,
                &Item {
                    code: [0x02, 0x02],
                    ..item.clone()
                },
            )
            .unwrap();
            fails!(
                coll.put(
                    &mut tx,
                    &Item {
                        code: [0x00, 0x00],
                        ..item
                    }
                ),
                Error::Unique(_)
            );
        } else {
            assert!(r.unwrap());
        }
    }
    tx.commit().unwrap();
    let tx = db.read().unwrap();
    let ids = |v: &[&[u8]]| v.iter().map(|x| x.to_vec()).collect::<Vec<_>>();

    // Primary keys: the empty key, prefixes and 0xFF-ended keys.
    let all: &[&[u8]] = &[b"", b"\0", b"\0\0", b"a", b"a\0", b"a\xff", b"\xff"];
    assert_eq!(item_scan(&tx, &coll, "", Scan::all()), ids(all));
    assert_eq!(item_scan(&tx, &coll, "", Scan::exact("")), ids(&[b""]));
    assert_eq!(
        item_scan(&tx, &coll, "", Scan::prefix(b"\0")),
        ids(&[b"\0", b"\0\0"])
    );
    assert_eq!(
        item_scan(&tx, &coll, "", Scan::prefix(b"a")),
        ids(&[b"a", b"a\0", b"a\xff"])
    );
    assert_eq!(
        item_scan(&tx, &coll, "", Scan::prefix(b"\xff")),
        ids(&[b"\xff"])
    );
    assert_eq!(item_ids(&tx, &coll, "", ..=&b"\0"[..]), ids(&[b"", b"\0"]));
    assert_eq!(
        item_ids::<&str>(&tx, &coll, "", (Excluded(""), Excluded("a"))),
        ids(&[b"\0", b"\0\0"])
    );
    assert_eq!(
        item_ids(&tx, &coll, "", [b'a']..),
        ids(&[b"a", b"a\0", b"a\xff", b"\xff"])
    );
    assert_eq!(item_ids(&tx, &coll, "", "b".."a"), ids(&[]), "inverted");
    assert_eq!(item_ids(&tx, &coll, "", "a".."a"), ids(&[]), "empty");
    assert_eq!(
        item_scan(
            &tx,
            &coll,
            "",
            Scan::range(vec![0u8]..vec![0xffu8]).reverse().limit(3)
        ),
        ids(&[b"a\xff", b"a\0", b"a"])
    );
    assert_eq!(item_scan(&tx, &coll, "", Scan::all().limit(0)), ids(&[]));

    // Variable non-unique keys order "a" < "a\0" and keep equal keys together.
    // Words: "" | "\0" | "\0\xff" | "a" x2 (ids a, a\xff) | "a\0" | "\xff\xff".
    let by_word: &[&[u8]] = &[b"", b"\0", b"\0\0", b"a", b"a\xff", b"a\0", b"\xff"];
    assert_eq!(item_scan(&tx, &coll, "word", Scan::all()), ids(by_word));
    assert_eq!(
        item_scan(&tx, &coll, "word", Scan::exact("a")),
        ids(&[b"a", b"a\xff"])
    );
    assert_eq!(item_scan(&tx, &coll, "word", Scan::exact("")), ids(&[b""]));
    assert_eq!(
        item_scan(&tx, &coll, "word", Scan::prefix("a")),
        ids(&[b"a", b"a\xff", b"a\0"]),
        "a prefix includes keys extending it with zero"
    );
    assert_eq!(
        item_scan(&tx, &coll, "word", Scan::prefix(b"\0")),
        ids(&[b"\0", b"\0\0"])
    );
    assert_eq!(
        item_scan(&tx, &coll, "word", Scan::prefix(b"\0\0")),
        ids(&[])
    );
    assert_eq!(
        item_ids(&tx, &coll, "word", (Excluded(b"a".to_vec()), Unbounded)),
        ids(&[b"a\0", b"\xff"]),
        "an excluded lower bound skips the whole equal group"
    );
    // Explicit endpoints disambiguate borrowed slice keys.
    let borrowed = Scan::from_bounds(Excluded(&b"a"[..]), Unbounded);
    assert_eq!(
        item_scan(&tx, &coll, "word", borrowed),
        ids(&[b"a\0", b"\xff"])
    );
    assert_eq!(
        item_ids(&tx, &coll, "word", ..=&b"a"[..]),
        ids(&by_word[..5])
    );
    assert_eq!(
        item_ids(&tx, &coll, "word", ..&b"a"[..]),
        ids(&by_word[..3])
    );
    assert_eq!(
        item_ids(
            &tx,
            &coll,
            "word",
            (Excluded(vec![0]), Included(vec![0, 0xff]))
        ),
        ids(&[b"\0\0"])
    );
    assert_eq!(
        item_ids(&tx, &coll, "word", (Excluded([0xff, 0xff]), Unbounded)),
        ids(&[])
    );
    assert_eq!(
        item_ids(&tx, &coll, "word", (Excluded([0xff]), Unbounded)),
        ids(&[b"\xff"])
    );
    assert_eq!(
        item_scan(&tx, &coll, "word", Scan::exact("a").reverse()),
        ids(&[b"a\xff", b"a"]),
        "equal keys reverse by primary key"
    );
    assert_eq!(
        item_scan(&tx, &coll, "word", Scan::exact("a").limit(1)),
        ids(&[b"a"])
    );

    // Fixed width: partial bounds sort before every full key they prefix,
    // overlong bounds after the key they extend.
    // Codes: 0000 "" | 00ff "\0" | 0100 "\0\0" | 0101 "\xff" | 0202 "a\xff" | ff00 "a" | ffff "a\0".
    for index in ["code", "unique_code"] {
        let by_code: &[&[u8]] = &[b"", b"\0", b"\0\0", b"\xff", b"a\xff", b"a", b"a\0"];
        assert_eq!(
            item_scan(&tx, &coll, index, Scan::all()),
            ids(by_code),
            "{index}"
        );
        assert_eq!(
            item_scan(&tx, &coll, index, Scan::prefix([0x01])),
            ids(&[b"\0\0", b"\xff"])
        );
        assert_eq!(
            item_scan(&tx, &coll, index, Scan::prefix([0xff])),
            ids(&[b"a", b"a\0"])
        );
        assert_eq!(
            item_scan(&tx, &coll, index, Scan::prefix([0u8; 0])),
            ids(by_code)
        );
        assert_eq!(
            item_scan(&tx, &coll, index, Scan::exact([0x01])),
            ids(&[]),
            "{index} partial exact"
        );
        assert_eq!(
            item_scan(&tx, &coll, index, Scan::exact([0x01, 0x00, 0x00])),
            ids(&[])
        );
        assert_eq!(
            item_scan(&tx, &coll, index, Scan::exact([0x01, 0x01])),
            ids(&[b"\xff"])
        );
        assert_eq!(
            item_ids(&tx, &coll, index, [0x01]..),
            ids(&by_code[2..]),
            "{index} partial lower"
        );
        assert_eq!(
            item_ids(&tx, &coll, index, (Excluded([0x01]), Unbounded)),
            ids(&by_code[2..]),
            "{index} excluded partial lower"
        );
        assert_eq!(
            item_ids(&tx, &coll, index, ..=[0x01]),
            ids(&by_code[..2]),
            "{index} partial upper"
        );
        assert_eq!(
            item_ids(&tx, &coll, index, &[0x01, 0x00, 0x00][..]..),
            ids(&by_code[3..]),
            "{index} overlong lower"
        );
        assert_eq!(
            item_ids(&tx, &coll, index, ..&[0x01, 0x00, 0x00][..]),
            ids(&by_code[..3]),
            "{index} overlong upper"
        );
        assert_eq!(
            item_ids(&tx, &coll, index, (Excluded([0xff, 0xff]), Unbounded)),
            ids(&[])
        );
        assert_eq!(
            item_ids(&tx, &coll, index, (Excluded([0xff]), Unbounded)),
            ids(&[b"a", b"a\0"])
        );
        assert_eq!(
            item_ids(&tx, &coll, index, [0x01, 0x01]..=[0x00, 0x00]),
            ids(&[]),
            "{index} inverted"
        );
        assert_eq!(
            item_ids(&tx, &coll, index, (Excluded([0u8; 0]), Excluded([0u8; 0]))),
            ids(&[])
        );
        assert_eq!(
            item_ids(&tx, &coll, index, (Unbounded, Included([0u8; 0]))),
            ids(&[])
        );
        assert_eq!(
            item_ids(&tx, &coll, index, (Excluded([0u8; 0]), Unbounded)),
            ids(by_code)
        );
        assert_eq!(
            item_scan(
                &tx,
                &coll,
                index,
                Scan::range(&[0x00, 0xff][..]..=&[0x02][..])
                    .reverse()
                    .limit(2)
            ),
            ids(&[b"\xff", b"\0\0"]),
            "{index} reversed and limited"
        );
    }
    assert!(
        coll.get_unique(&tx, "unique_code", [0x02])
            .unwrap()
            .is_none()
    );
    assert!(
        coll.get_unique(&tx, "unique_code", [0x02, 0x02, 0x00])
            .unwrap()
            .is_none()
    );
    assert_eq!(
        coll.get_unique(&tx, "unique_code", [0x02, 0x02])
            .unwrap()
            .unwrap()
            .id,
        b"a\xff"
    );
    fails!(coll.get_unique(&tx, "code", [0x02, 0x02]), Error::Query(_));
    fails!(coll.index("missing"), Error::UnknownIndex(_));
}

#[test]
fn random_selections_match_the_model() {
    selections(0..12);
}

fn selections(seeds: impl IntoIterator<Item = u64>) {
    for seed in seeds {
        let db = memory(Isolation::Serializable);
        let coll = contacts(&db);
        let mut rng = Rng(seed);
        let mut model = Model::default();
        let mut tx = db.write().unwrap();
        for step in 0..60 {
            random_edit(
                &mut rng,
                &mut tx,
                &coll,
                &mut model,
                &format!("seed {seed} step {step}"),
            );
        }
        tx.commit().unwrap();
        let view = db.read().unwrap();
        for i in 0..200 {
            let index = *rng.pick(&[
                None,
                Some("email"),
                Some("city"),
                Some("region"),
                Some("badge"),
                Some("tags"),
                Some("handle"),
            ]);
            let sel = model::random_selection(&mut rng, &model, index);
            check_selection(
                &view,
                &coll,
                &model,
                index,
                &sel,
                &format!("seed {seed} query {i}"),
            );
        }
    }
}

/// Bounds and prefixes accept any byte container.
#[test]
fn queries_accept_varied_byte_containers() {
    let db = memory(Isolation::Serializable);
    let coll = contacts(&db);
    let mut tx = db.write().unwrap();
    for (i, city) in ["Bath", "Bristol", "Leeds"].into_iter().enumerate() {
        let mut c = Contact::new(b"t", i as u64, city.as_bytes(), [0, i as u8]);
        c.city = city.as_bytes().to_vec();
        coll.put(&mut tx, &c).unwrap();
    }
    let city = |scan: Scan| -> Vec<Vec<u8>> {
        coll.index("city")
            .unwrap()
            .select(scan)
            .keys(&tx)
            .unwrap()
            .map(|e| e.unwrap().key)
            .collect()
    };
    let b: Vec<Vec<u8>> = vec![b"Bath".to_vec(), b"Bristol".to_vec()];
    assert_eq!(city(Scan::prefix("B")), b);
    assert_eq!(city(Scan::prefix(b"B")), b);
    assert_eq!(city(Scan::prefix(vec![b'B'])), b);
    assert_eq!(city(Scan::prefix(String::from("B"))), b);
    assert_eq!(city(Scan::range("B".."C")), b);
    assert_eq!(city(Scan::range(b"B".to_vec()..b"C".to_vec())), b);
    assert_eq!(city(Scan::range([b'B']..[b'C'])), b);
    assert_eq!(city(Scan::range(Key::new().id([0; 16])..)).len(), 3);
    assert_eq!(
        coll.index("city")
            .unwrap()
            .equal(String::from("Leeds"))
            .records(&tx)
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        coll.index("city")
            .unwrap()
            .equal(*b"Leeds")
            .records(&tx)
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        coll.get_unique(&tx, "email", String::from("Bath"))
            .unwrap()
            .unwrap()
            .serial,
        0
    );
    assert_eq!(
        coll.get(&tx, Key::new().bytes("t").u64(2))
            .unwrap()
            .unwrap()
            .city,
        b"Leeds"
    );
    let q = coll.index("city").unwrap().select(Scan::prefix("B"));
    let again = q.clone().select(Scan::all());
    assert_eq!(q.keys(&tx).unwrap().count(), 2);
    assert_eq!(again.keys(&tx).unwrap().count(), 3);
}

// ---------------------------------------------------------------------------
// Randomized transactions
// ---------------------------------------------------------------------------

#[test]
fn random_transactions_match_the_model() {
    transactions(100..110);
}

fn transactions(seeds: impl IntoIterator<Item = u64>) {
    for seed in seeds {
        let db = memory(Isolation::Serializable);
        let coll = contacts(&db);
        let mut rng = Rng(seed);
        let mut committed = Model::default();
        for round in 0..30 {
            let ctx = format!("seed {seed} round {round}");
            let held = db.read().unwrap();
            let held_model = committed.clone();
            let mut tx = db.write().unwrap();
            let mut working = committed.clone();
            for step in 0..1 + rng.below(6) {
                random_edit(
                    &mut rng,
                    &mut tx,
                    &coll,
                    &mut working,
                    &format!("{ctx} step {step}"),
                );
                if rng.chance(30) {
                    check(
                        &tx,
                        &coll,
                        &working,
                        &mut rng,
                        &format!("{ctx} step {step} view"),
                    );
                }
            }
            if rng.chance(70) {
                tx.commit().unwrap();
                committed = working;
            } else {
                drop(tx);
            }
            let view = db.read().unwrap();
            check(
                &view,
                &coll,
                &committed,
                &mut rng,
                &format!("{ctx} committed"),
            );
            check(
                &held,
                &coll,
                &held_model,
                &mut rng,
                &format!("{ctx} held snapshot"),
            );
        }
    }
}

/// Two writers from one snapshot. Whatever commits, the result equals the
/// committed writers applied in order, and unique claims never duplicate.
#[test]
fn concurrent_writers_never_break_unique_claims() {
    concurrent(200..206, true);
}

#[test]
#[ignore = "vary ALDER_SEED to check typed records against the consumer model"]
fn seeded_records() {
    let seed = std::env::var("ALDER_SEED")
        .map(|raw| raw.parse::<u64>().expect("numeric ALDER_SEED"))
        .unwrap_or(1);
    selections([seed]);
    transactions([seed]);
    // Require actual conflicts in the fixed coverage traces only. A
    // randomly generated sequence of non-overlapping edits is legal.
    concurrent([seed], false);
}

fn concurrent(seeds: impl IntoIterator<Item = u64> + Clone, require_conflict: bool) {
    for isolation in [Isolation::Snapshot, Isolation::Serializable] {
        for seed in seeds.clone() {
            let db = memory(isolation);
            let coll = contacts(&db);
            let mut rng = Rng(seed);
            let mut committed = Model::default();
            let mut conflicts = 0;
            for round in 0..40 {
                let ctx = format!("{isolation:?} seed {seed} round {round}");
                let mut writers = [db.write().unwrap(), db.write().unwrap()];
                let mut effects: [Vec<Op>; 2] = Default::default();
                for (w, tx) in writers.iter_mut().enumerate() {
                    let mut own = committed.clone();
                    for step in 0..1 + rng.below(3) {
                        effects[w].extend(random_edit(
                            &mut rng,
                            tx,
                            &coll,
                            &mut own,
                            &format!("{ctx} w{w} s{step}"),
                        ));
                    }
                }
                let [a, b] = writers;
                let order = rng.chance(50);
                let (first, second, fe, se) = if order {
                    (a, b, &effects[0], &effects[1])
                } else {
                    (b, a, &effects[1], &effects[0])
                };
                first.commit().unwrap();
                replay(&mut committed, fe);
                let overlapping = fe.iter().any(|x| se.iter().any(|y| x.key() == y.key()));
                let mut merged = committed.clone();
                replay(&mut merged, se);
                match second.commit() {
                    Ok(_) => {
                        assert!(
                            !overlapping,
                            "{ctx}: writers of one primary key both committed"
                        );
                        assert!(
                            !merged.violates_unique(),
                            "{ctx}: duplicate unique claim committed"
                        );
                        committed = merged;
                    }
                    Err(e) => {
                        assert!(e.is_conflict(), "{ctx}: {e:?}");
                        conflicts += 1;
                    }
                }
                let view = db.read().unwrap();
                check(&view, &coll, &committed, &mut rng, &ctx);
            }
            assert!(
                !require_conflict || conflicts > 0,
                "{isolation:?} seed {seed}: workload produced no conflicts"
            );
        }
    }
}

fn replay(model: &mut Model, ops: &[Op]) {
    for op in ops {
        match op {
            Op::Put(c) => {
                model.rows.insert(c.key(), c.clone());
            }
            Op::Remove(k) => {
                model.rows.remove(k);
            }
        }
    }
}

#[test]
fn racing_unique_claims_conflict_under_both_isolations() {
    for isolation in [Isolation::Snapshot, Isolation::Serializable] {
        let db = memory(isolation);
        let coll = contacts(&db);
        let a = Contact::new(b"t", 1, b"shared", [1, 1]);
        let b = Contact::new(b"t", 2, b"shared", [2, 2]);
        let mut w1 = db.write().unwrap();
        let mut w2 = db.write().unwrap();
        assert!(coll.insert(&mut w1, &a).unwrap());
        assert!(coll.insert(&mut w2, &b).unwrap());
        w1.commit().unwrap();
        assert!(w2.commit().unwrap_err().is_conflict(), "{isolation:?}");

        // A swap racing with a claim on one of the swapped keys.
        let c = Contact::new(b"t", 3, b"other", [3, 3]);
        let mut tx = db.write().unwrap();
        coll.put(&mut tx, &c).unwrap();
        tx.commit().unwrap();
        let mut a2 = a.clone();
        a2.email = c.email.clone();
        let mut c2 = c.clone();
        c2.email = a.email.clone();
        let mut swap = db.write().unwrap();
        let mut steal = db.write().unwrap();
        coll.apply(&mut swap, [Change::Put(&a2), Change::Put(&c2)])
            .unwrap();
        // The thief releases "shared" by removing its holder and claims it.
        let thief = Contact::new(b"t", 4, b"shared", [4, 4]);
        coll.apply(&mut steal, [Change::Remove(&a.key()), Change::Put(&thief)])
            .unwrap();
        swap.commit().unwrap();
        assert!(steal.commit().unwrap_err().is_conflict(), "{isolation:?}");
        let view = db.read().unwrap();
        assert_eq!(
            coll.get_unique(&view, "email", "shared").unwrap(),
            Some(c2.clone())
        );
        assert_eq!(
            coll.get_unique(&view, "email", "other").unwrap(),
            Some(a2.clone())
        );
        assert!(!coll.contains(&view, thief.key()).unwrap());

        // Releasing a claim races with a new claim on the released key:
        // the new claim was planned against a snapshot where it was taken.
        let mut release = db.write().unwrap();
        let mut claim = db.write().unwrap();
        assert!(coll.remove(&mut release, c2.key()).unwrap());
        fails!(coll.insert(&mut claim, &thief), Error::Unique("email"));
        release.commit().unwrap();
        drop(claim);
        let view = db.read().unwrap();
        assert_eq!(coll.get_unique(&view, "email", "shared").unwrap(), None);
    }
}

/// An index scan is a predicate read: Serializable rejects a phantom in it,
/// Snapshot accepts the write skew.
#[test]
fn index_scans_detect_phantoms_only_when_serializable() {
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = memory(isolation);
        let coll = contacts(&db);
        let mut paris = Contact::new(b"t", 1, b"p1", [1, 1]);
        paris.city = b"Paris".to_vec();
        let mut tx = db.write().unwrap();
        coll.put(&mut tx, &paris).unwrap();
        tx.commit().unwrap();

        let mut reader = db.write().unwrap();
        let seen = coll
            .index("city")
            .unwrap()
            .equal("Paris")
            .records(&reader)
            .unwrap()
            .count();
        assert_eq!(seen, 1);
        let mut rome = Contact::new(b"t", 2, b"r1", [2, 2]);
        rome.city = b"Rome".to_vec();
        coll.put(&mut reader, &rome).unwrap();

        let mut other = db.write().unwrap();
        let mut second = Contact::new(b"t", 3, b"p2", [3, 3]);
        second.city = b"Paris".to_vec();
        coll.put(&mut other, &second).unwrap();
        other.commit().unwrap();

        let result = reader.commit();
        match isolation {
            Isolation::Serializable => assert!(result.unwrap_err().is_conflict()),
            _ => {
                result.unwrap();
            }
        }

        // A unique lookup that misses is also a predicate in Serializable mode.
        let mut probe = db.write().unwrap();
        assert_eq!(coll.get_unique(&probe, "handle", "new").unwrap(), None);
        coll.put(&mut probe, &Contact::new(b"t", 9, b"z", [9, 9]))
            .unwrap();
        let mut claimer = db.write().unwrap();
        let mut h = Contact::new(b"t", 8, b"y", [8, 8]);
        h.handle = Some(b"new".to_vec());
        coll.put(&mut claimer, &h).unwrap();
        claimer.commit().unwrap();
        let result = probe.commit();
        match isolation {
            Isolation::Serializable => assert!(result.unwrap_err().is_conflict()),
            _ => {
                result.unwrap();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Persistence, reopening and maintenance
// ---------------------------------------------------------------------------

#[test]
fn reopened_collections_keep_rows_and_reject_old_handles() {
    let (_dir, path) = scratch();
    let mut rng = Rng(300);
    let mut committed = Model::default();
    let mut db = Database::create(&path).unwrap();
    let mut coll = contacts(&db);
    let id = coll.id();
    for opening in 0..3 {
        for round in 0..6 {
            let ctx = format!("opening {opening} round {round}");
            let mut tx = db.write().unwrap();
            let mut working = committed.clone();
            for step in 0..1 + rng.below(5) {
                random_edit(
                    &mut rng,
                    &mut tx,
                    &coll,
                    &mut working,
                    &format!("{ctx} step {step}"),
                );
            }
            if round % 3 == 2 {
                drop(tx);
            } else {
                tx.commit_with(if round % 2 == 0 {
                    Durability::Durable
                } else {
                    Durability::Process
                })
                .unwrap();
                committed = working;
            }
        }
        // An uncommitted transaction is lost at close.
        let mut lost = db.write().unwrap();
        coll.put(&mut lost, &Contact::new(b"lost", 0, b"lost", [7, 7]))
            .unwrap();
        drop(lost);
        drop(db);

        db = Database::open(&path).unwrap();
        let view = db.read().unwrap();
        fails!(
            coll.get(&view, pk(b"t", 0)),
            Error::Storage(alder::Error::StaleHandle)
        );
        fails!(
            coll.primary().keys(&view),
            Error::Storage(alder::Error::StaleHandle)
        );
        let mut tx = db.write().unwrap();
        fails!(
            coll.put(&mut tx, &Contact::new(b"x", 0, b"x", [0, 0])),
            Error::Storage(alder::Error::StaleHandle)
        );
        drop(tx);
        coll = Collection::open(&view, "contacts").unwrap();
        assert_eq!(coll.id(), id);
        assert_eq!(coll.name(), "contacts");
        check(
            &view,
            &coll,
            &committed,
            &mut rng,
            &format!("reopened {opening}"),
        );
    }
}

#[test]
fn maintenance_batches_read_their_own_staged_records() {
    let (_dir, path) = scratch();
    let db = Database::create(&path).unwrap();
    let coll = contacts(&db);
    let mut model = Model::default();
    let mut tx = db.write().unwrap();
    for serial in 0..4u64 {
        let c = Contact::new(b"base", serial, &[b'b', serial as u8], [0, serial as u8]);
        coll.put(&mut tx, &c).unwrap();
        model.rows.insert(c.key(), c);
    }
    tx.commit().unwrap();
    let base = model.clone();
    let mut rng = Rng(400);

    // An aborted maintenance run publishes nothing, including a new collection.
    let mut m = db.maintenance(MaintenanceOptions::default()).unwrap();
    let extra = Collection::<Item>::create(&mut m, "items").unwrap();
    extra
        .put(
            &mut m,
            &Item {
                id: b"i".to_vec(),
                word: b"w".to_vec(),
                code: [1, 2],
            },
        )
        .unwrap();
    coll.remove(&mut m, pk(b"base", 0)).unwrap();
    m.stage().unwrap();
    drop(m);
    let view = db.read().unwrap();
    check(&view, &coll, &base, &mut rng, "after aborted maintenance");
    fails!(
        Collection::<Item>::open(&view, "items"),
        Error::Storage(alder::Error::NotFound)
    );
    fails!(
        extra.get(&view, "i"),
        Error::Storage(alder::Error::StaleHandle)
    );
    drop(view);

    // Several staged batches, each reading what earlier batches staged.
    let mut m = db.maintenance(MaintenanceOptions::default()).unwrap();
    let items = Collection::<Item>::create(&mut m, "items").unwrap();
    for batch in 0..5u64 {
        for serial in 0..20u64 {
            let mut c = Contact::new(
                b"bulk",
                batch * 100 + serial,
                &[b'k', batch as u8, serial as u8],
                [1 + batch as u8, serial as u8],
            );
            c.city = vec![serial as u8 % 3];
            c.tags = vec![vec![batch as u8]];
            coll.put(&mut m, &c).unwrap();
            model.rows.insert(c.key(), c);
        }
        items
            .put(
                &mut m,
                &Item {
                    id: vec![batch as u8],
                    word: b"w".to_vec(),
                    code: [batch as u8, 0],
                },
            )
            .unwrap();
        if batch == 2 {
            // Exchange unique keys between staged and committed records.
            let x = model.rows[&pk(b"base", 1)].clone();
            let y = model.rows[&pk(b"bulk", 5)].clone();
            let (mut x2, mut y2) = (x.clone(), y.clone());
            std::mem::swap(&mut x2.email, &mut y2.email);
            coll.apply(&mut m, [Change::Put(&x2), Change::Put(&y2)])
                .unwrap();
            model.rows.insert(x2.key(), x2);
            model.rows.insert(y2.key(), y2);
        }
        m.stage().unwrap();
        // Bounded reads of the private state through every path.
        let first = coll
            .index("tags")
            .unwrap()
            .select(Scan::exact([batch as u8]).limit(5))
            .records(&m)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(first.len(), 5, "batch {batch}");
        assert!(first.iter().all(|c| c.serial / 100 == batch));
        assert_eq!(
            items.primary().keys(&m).unwrap().count(),
            batch as usize + 1
        );
        check(
            &m,
            &coll,
            &model,
            &mut rng,
            &format!("maintenance batch {batch}"),
        );
        // Other readers still see the committed base.
        let view = db.read().unwrap();
        assert_eq!(whole(&view, &coll), base, "batch {batch}");
    }
    let receipt = m.try_publish().unwrap();
    assert!(receipt.sequence() > 0);
    // Even after publication the transaction value keeps the instance open.
    drop(m);
    let view = db.read().unwrap();
    check(&view, &coll, &model, &mut rng, "published");
    // Handles created in maintenance remain usable after publication.
    assert_eq!(items.primary().keys(&view).unwrap().count(), 5);
    drop(view);
    let mut tx = db.write().unwrap();
    items.remove(&mut tx, [0u8]).unwrap();
    coll.remove(&mut tx, pk(b"bulk", 0)).unwrap();
    model.rows.remove(&pk(b"bulk", 0));
    tx.commit().unwrap();
    drop(db);
    let db = Database::open(&path).unwrap();
    let view = db.read().unwrap();
    let coll = Collection::<Contact>::open(&view, "contacts").unwrap();
    check(&view, &coll, &model, &mut rng, "reopened after maintenance");
    let items = Collection::<Item>::open(&view, "items").unwrap();
    assert_eq!(items.primary().keys(&view).unwrap().count(), 4);
}

// ---------------------------------------------------------------------------
// Handles and format guards
// ---------------------------------------------------------------------------

#[test]
fn dropped_and_recreated_collections_reject_old_handles() {
    let db = memory(Isolation::Serializable);
    let old = contacts(&db);
    let c = Contact::new(b"t", 1, b"e", [1, 1]);
    let mut tx = db.write().unwrap();
    old.put(&mut tx, &c).unwrap();
    tx.commit().unwrap();

    let mut tx = db.write().unwrap();
    old.drop_collection(&mut tx).unwrap();
    fails!(
        old.get(&tx, c.key()),
        Error::Storage(alder::Error::StaleHandle)
    );
    fails!(
        old.put(&mut tx, &c),
        Error::Storage(alder::Error::StaleHandle)
    );
    fails!(
        Collection::<Contact>::open(&tx, "contacts"),
        Error::Storage(alder::Error::NotFound)
    );
    let new = Collection::<Contact>::create(&mut tx, "contacts").unwrap();
    assert_ne!(new.id(), old.id());
    assert_eq!(new.get(&tx, c.key()).unwrap(), None);
    assert_eq!(new.index("email").unwrap().keys(&tx).unwrap().count(), 0);
    new.put(&mut tx, &c).unwrap();
    tx.commit().unwrap();

    let view = db.read().unwrap();
    fails!(
        old.get(&view, c.key()),
        Error::Storage(alder::Error::StaleHandle)
    );
    fails!(
        old.index("email").unwrap().records(&view),
        Error::Storage(alder::Error::StaleHandle)
    );
    fails!(
        old.get_unique(&view, "email", "e"),
        Error::Storage(alder::Error::StaleHandle)
    );
    assert_eq!(
        new.get_unique(&view, "email", "e").unwrap(),
        Some(c.clone())
    );

    // A collection created in an aborted transaction never existed.
    let mut tx = db.write().unwrap();
    let ghost = Collection::<Item>::create(&mut tx, "ghost").unwrap();
    drop(tx);
    let mut tx = db.write().unwrap();
    fails!(
        ghost.put(
            &mut tx,
            &Item {
                id: vec![],
                word: vec![],
                code: [0, 0]
            }
        ),
        Error::Storage(alder::Error::StaleHandle)
    );
    fails!(
        ghost.contains(&tx, ""),
        Error::Storage(alder::Error::StaleHandle)
    );
    // Names are unique across collections and byte stores.
    fails!(
        Collection::<Item>::create(&mut tx, "contacts"),
        Error::Storage(alder::Error::AlreadyExists)
    );
    drop(tx);

    // A handle from another database is foreign.
    let other = memory(Isolation::Serializable);
    let foreign = contacts(&other);
    let view = db.read().unwrap();
    fails!(
        foreign.get(&view, c.key()),
        Error::Storage(alder::Error::StaleHandle)
    );
}

/// A minimal record and variants differing in one part of the declaration.
#[derive(Debug, PartialEq)]
struct Note(Vec<u8>);

fn note_body<T: AsNote>(n: &T) -> Vec<u8> {
    n.note().0.clone()
}

fn note_many<T: AsNote>(n: &T, out: &mut Entries<'_>) -> Result<()> {
    out.add(&n.note().0)
}

trait AsNote {
    fn note(&self) -> &Note;
}

macro_rules! note {
    ($name:ident, $format:expr, [$($index:expr),* $(,)?]) => {
        #[derive(Debug, PartialEq)]
        struct $name(Note);
        impl AsNote for $name {
            fn note(&self) -> &Note { &self.0 }
        }
        impl Record for $name {
            const FORMAT: &'static str = $format;
            const INDEXES: &'static [Index<Self>] = &[$($index),*];
            fn primary_key(&self) -> impl AsRef<[u8]> { b"note".to_vec() }
            fn encode(&self) -> Result<Vec<u8>> { Ok(self.0.0.clone()) }
            fn decode(_: &[u8], value: &[u8]) -> Result<Self> { Ok(Self(Note(value.to_vec()))) }
        }
    };
}

note!(
    Plain,
    "test.note/1",
    [Index::new("body", note_body::<Self>)]
);
note!(
    Renumbered,
    "test.note/2",
    [Index::new("body", note_body::<Self>)]
);
note!(
    SameDeclaration,
    "test.note/1",
    [Index::new("body", note_many_scalar::<Self>)]
);
note!(
    Unique,
    "test.note/1",
    [Index::new("body", note_body::<Self>).unique()]
);
note!(
    Fixed,
    "test.note/1",
    [Index::new("body", note_body::<Self>).fixed(3)]
);
note!(
    Renamed,
    "test.note/1",
    [Index::new("text", note_body::<Self>)]
);
note!(
    Multi,
    "test.note/1",
    [Index::many("body", note_many::<Self>)]
);
note!(
    Extra,
    "test.note/1",
    [
        Index::new("body", note_body::<Self>),
        Index::new("more", note_body::<Self>)
    ]
);
note!(Bare, "test.note/1", []);
note!(NoFormat, "", []);
note!(
    Repeated,
    "test.note/1",
    [
        Index::new("body", note_body::<Self>),
        Index::new("body", note_body::<Self>)
    ]
);
note!(Unnamed, "test.note/1", [Index::new("", note_body::<Self>)]);
note!(
    TooWide,
    "test.note/1",
    [Index::new("body", note_body::<Self>).fixed(u16::MAX)]
);

fn note_many_scalar<T: AsNote>(n: &T) -> Vec<u8> {
    let mut v = n.note().0.clone();
    v.reverse();
    v
}

/// Decodes under the right declaration but reports another primary key.
#[derive(Debug)]
struct Liar;

impl Record for Liar {
    const FORMAT: &'static str = "test.note/1";
    const INDEXES: &'static [Index<Self>] = &[Index::new("body", liar_body)];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        b"other"
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn decode(_: &[u8], _: &[u8]) -> Result<Self> {
        Ok(Self)
    }
}

fn liar_body(_: &Liar) -> Vec<u8> {
    Vec::new()
}

#[test]
fn format_guards_reject_other_declarations() {
    let db = memory(Isolation::Serializable);
    let mut tx = db.write().unwrap();
    let plain = Collection::<Plain>::create(&mut tx, "notes").unwrap();
    plain.put(&mut tx, &Plain(Note(b"hello".to_vec()))).unwrap();
    tx.create_store("bytes").unwrap();
    tx.commit().unwrap();
    let view = db.read().unwrap();

    fn wrong<R: Record>(view: &alder::ReadTransaction, what: &str) {
        match Collection::<R>::open(view, "notes") {
            Err(Error::WrongFormat) => {}
            other => panic!("{what}: {:?}", other.map(|_| ())),
        }
    }
    wrong::<Renumbered>(&view, "format name");
    wrong::<Unique>(&view, "uniqueness");
    wrong::<Fixed>(&view, "width");
    wrong::<Renamed>(&view, "index name");
    wrong::<Multi>(&view, "extractor kind");
    wrong::<Extra>(&view, "index count");
    wrong::<Bare>(&view, "no indexes");
    match Collection::<Plain>::open(&view, "bytes") {
        Err(Error::WrongFormat) => {}
        other => panic!("byte store: {:?}", other.map(|_| ())),
    }
    // Ordinary byte-store access refuses a collection.
    assert!(matches!(view.store("notes"), Err(alder::Error::Managed)));
    let reopened = Collection::<Plain>::open(&view, "notes").unwrap();
    assert_eq!(
        reopened.get(&view, "note").unwrap(),
        Some(Plain(Note(b"hello".to_vec())))
    );

    // The guard covers the declaration, not the extractor code or codec.
    let same = Collection::<SameDeclaration>::open(&view, "notes").unwrap();
    assert_eq!(
        same.get(&view, "note").unwrap().unwrap().0,
        Note(b"hello".to_vec())
    );
    let liar = Collection::<Liar>::open(&view, "notes").unwrap();
    fails!(liar.get(&view, "note"), Error::Malformed(_));
    fails!(
        liar.primary().records(&view).unwrap().next().unwrap(),
        Error::Malformed(_)
    );
    drop(view);

    let mut tx = db.write().unwrap();
    fails!(
        Collection::<NoFormat>::create(&mut tx, "a"),
        Error::Definition(_)
    );
    fails!(
        Collection::<Repeated>::create(&mut tx, "b"),
        Error::Definition(_)
    );
    fails!(
        Collection::<Unnamed>::create(&mut tx, "c"),
        Error::Definition(_)
    );
    fails!(
        Collection::<TooWide>::create(&mut tx, "d"),
        Error::Definition(_)
    );
    fails!(
        Collection::<NoFormat>::open(&tx, "notes"),
        Error::Definition(_)
    );
    assert_eq!(tx.stores().unwrap().count(), 2);
}

#[test]
fn oversized_keys_are_limits_not_corruption() {
    let db = memory(Isolation::Serializable);
    let mut tx = db.write().unwrap();
    let coll = Collection::<Item>::create(&mut tx, "items").unwrap();
    let max = alder::MAX_KEY_SIZE;
    let long = Item {
        id: vec![1; max],
        word: Vec::new(),
        code: [0, 0],
    };
    fails!(
        coll.put(&mut tx, &long),
        Error::Limit(_) | Error::Storage(alder::Error::Limit(_))
    );
    fails!(coll.get(&tx, vec![1; max]), Error::Limit(_));
    let fits = Item {
        id: vec![1; 8],
        word: vec![0; max / 2],
        code: [0, 0],
    };
    // Each zero takes two bytes in a variable non-unique index.
    fails!(
        coll.put(&mut tx, &fits),
        Error::Limit(_) | Error::Storage(alder::Error::Limit(_))
    );
    let ok = Item {
        id: vec![1; 8],
        word: vec![0; max / 4],
        code: [0, 0],
    };
    coll.put(&mut tx, &ok).unwrap();
    assert_eq!(coll.primary().keys(&tx).unwrap().count(), 1);
    // A bound whose escaped form exceeds the key size.
    let bound = coll
        .index("word")
        .unwrap()
        .equal(vec![0; max / 2 + 8])
        .keys(&tx)
        .map(|c| c.count());
    assert_eq!(bound.unwrap(), 0);
}
