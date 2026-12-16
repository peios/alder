use alder::{Database, ReadTransaction};
use alderec::{Collection, Error, Index, IndexEntry, Key, KeyReader, Query, Record, Result, Scan};

#[derive(Debug, Clone)]
struct Asset {
    id: u32,
    assigned_to: u32,
}

impl Record for Asset {
    const FORMAT: &'static str = "asset/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::many("owner", |row, out| {
            out.cover(row.assigned_to.to_be_bytes(), row.id.to_le_bytes())
        })
        .fixed(4),
        Index::<Self>::new("variable", |row| row.assigned_to.to_be_bytes().to_vec()),
    ];

    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.id.to_be_bytes()
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(Key::new().u32(self.assigned_to).into_bytes())
    }
    fn decode(pk: &[u8], value: &[u8]) -> Result<Self> {
        let mut id = KeyReader::new(pk);
        let mut fields = KeyReader::new(value);
        let asset = Self {
            id: id.u32()?,
            assigned_to: fields.u32()?,
        };
        id.finish()?;
        fields.finish()?;
        Ok(asset)
    }
}

fn id(entry: &IndexEntry) -> u32 {
    u32::from_be_bytes(entry.primary_key().try_into().unwrap())
}

fn check(
    snapshot: &ReadTransaction,
    left: Query<'_, Asset>,
    right: Query<'_, Asset>,
    a: &[Asset],
    b: &[Asset],
    probe: bool,
) -> Result<()> {
    let mut expected = Vec::new();
    let mut present = Vec::new();
    let mut missing = Vec::new();
    for x in a {
        let start = expected.len();
        for y in b {
            if x.assigned_to == y.assigned_to {
                expected.push((x.id, y.id));
            }
        }
        if expected.len() != start {
            present.push(x.id)
        } else {
            missing.push(x.id)
        }
    }
    let mut merged = Vec::new();
    let count = left.merge_join(snapshot, &right, 64 << 10, |l, r| {
        assert_eq!(l.projection, id(l).to_le_bytes());
        merged.push((id(l), id(r)));
        Ok(())
    })?;
    assert_eq!(merged, expected);
    assert_eq!(count, expected.len() as u64);
    let mut looked_up = Vec::new();
    let count = left.lookup_join(snapshot, &right, |l, r| {
        looked_up.push((id(l), id(r)));
        Ok(())
    });
    if probe {
        assert_eq!(count?, expected.len() as u64);
        assert_eq!(looked_up, expected);
    } else {
        assert!(matches!(count, Err(Error::Query(_))));
    }
    let actual = left
        .matching(snapshot, &right)?
        .map(|v| v.map(|row| id(&row)))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(actual, present);
    let actual = left
        .without(snapshot, &right)?
        .map(|v| v.map(|row| id(&row)))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(actual, missing);
    Ok(())
}

#[test]
fn both_algorithms_match_nested_loops_including_duplicate_runs() -> Result<()> {
    let db = Database::memory()?;
    let mut tx = db.write()?;
    let left = Collection::<Asset>::create(&mut tx, "assigned")?;
    let right = Collection::<Asset>::create(&mut tx, "membership")?;
    let mut a = Vec::new();
    let mut b = Vec::new();
    for i in 0..600 {
        let x = Asset {
            id: i,
            assigned_to: (i * 5839 + 419) % 127,
        };
        let y = Asset {
            id: 1500 - i,
            assigned_to: (i * 5279 + 947) % 113 + 3,
        };
        left.put(&mut tx, &x)?;
        right.put(&mut tx, &y)?;
        a.push(x);
        b.push(y);
    }
    tx.commit()?;
    let old = db.read()?;
    let mut change = db.write()?;
    for i in 0u32..600 {
        left.remove(&mut change, i.to_be_bytes())?;
    }
    change.commit()?;
    for rows in [&mut a, &mut b] {
        rows.sort_by_key(|row| (row.assigned_to, row.id));
    }
    let x = left.index("owner")?;
    let y = right.index("variable")?;
    check(&old, x.clone(), y.clone(), &a, &b, true)?;
    let subset: Vec<_> = b
        .iter()
        .filter(|row| (30..100).contains(&row.assigned_to))
        .cloned()
        .collect();
    check(
        &old,
        x.clone(),
        y.clone()
            .select(Scan::range(30u32.to_be_bytes()..100u32.to_be_bytes())),
        &a,
        &subset,
        true,
    )?;
    a.reverse();
    b.reverse();
    let reverse = Scan::all().reverse();
    check(
        &old,
        x.clone().select(reverse.clone()),
        y.clone().select(reverse.clone()),
        &a,
        &b,
        true,
    )?;
    check(
        &old,
        x.clone().select(reverse.clone().limit(321)),
        y.clone().select(reverse.clone().limit(431)),
        &a[..321],
        &b[..431],
        false,
    )?;
    assert!(matches!(
        x.matching(&old, &y.clone().select(reverse)),
        Err(Error::Query(_))
    ));
    assert!(matches!(
        x.merge_join(&old, &y, 1, |_, _| Ok(())),
        Err(Error::Limit(_))
    ));
    assert!(matches!(
        x.merge_join(&old, &y, 64 << 10, |_, _| Err(Error::Malformed("stop"))),
        Err(Error::Malformed("stop"))
    ));
    b.reverse();
    check(&db.read()?, x, y, &[], &b, true)?;
    Ok(())
}

#[test]
fn financial_assignment_uses_only_primary_membership_and_owner_index() -> Result<()> {
    let db = Database::memory()?;
    let mut tx = db.write()?;
    let assets = Collection::<Asset>::create(&mut tx, "assets")?;
    let members = Collection::<Asset>::create(&mut tx, "members")?;
    let mut expected = 0;
    for id in 0..300 {
        let assigned_to = (id * 9341) % 251;
        assets.put(&mut tx, &Asset { id, assigned_to })?;
        if id % 4 == 0 {
            members.put(&mut tx, &Asset { id, assigned_to: 0 })?;
        }
        if assigned_to % 4 == 0 {
            expected += 1;
        }
    }
    let query = assets.index("owner")?;
    let count = query
        .matching(&tx, &members.primary())?
        .try_fold(0, |n, e| e.map(|_| n + 1))?;
    assert_eq!(count, expected);
    tx.commit()?;
    assert_eq!(assets.verify(&db.read()?)?.records, 300);
    Ok(())
}

#[test]
fn joins_track_missing_right_keys_for_serialization() -> Result<()> {
    let db = Database::memory()?;
    let mut tx = db.write()?;
    let items = Collection::<Asset>::create(&mut tx, "items")?;
    let holders = Collection::<Asset>::create(&mut tx, "holders")?;
    items.put(
        &mut tx,
        &Asset {
            id: 17,
            assigned_to: 9,
        },
    )?;
    tx.commit()?;
    for lookup in [false, true] {
        let mut check = db.write()?;
        let left = items.index("owner")?;
        let right = holders.primary();
        let n = if lookup {
            left.lookup_join(&check, &right, |_, _| Ok(()))?
        } else {
            left.merge_join(&check, &right, 8192, |_, _| Ok(()))?
        };
        assert_eq!(n, 0);
        items.remove(&mut check, 17u32.to_be_bytes())?;
        let mut later = db.write()?;
        holders.put(
            &mut later,
            &Asset {
                id: 9,
                assigned_to: 0,
            },
        )?;
        later.commit()?;
        assert!(matches!(check.commit(), Err(alder::Error::Conflict)));
        let mut clean = db.write()?;
        holders.remove(&mut clean, 9u32.to_be_bytes())?;
        clean.commit()?;
    }
    Ok(())
}
