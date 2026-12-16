//! A realistic consumer record and an independent reference model of its
//! collection: the rows, every secondary index and every query result.
//!
//! The model never uses alderec's storage layout. It derives logical index
//! entries straight from the records and answers queries by plain byte
//! comparison of logical keys, which is the documented query contract.

use alderec::{Collection, Entries, Error, Index, Key, KeyReader, Record, Result, Scan};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};

/// SplitMix64. Every assertion that depends on it reports the seed.
pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    pub(crate) fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub(crate) fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    /// Short strings over a dense alphabet including the escape byte and 0xFF.
    pub(crate) fn dense(&mut self, max: usize) -> Vec<u8> {
        let n = self.below(max + 1);
        (0..n)
            .map(|_| *self.pick(&[0x00, 0x01, 0x61, 0xfe, 0xff]))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// The consumer record
// ---------------------------------------------------------------------------

/// Email value that makes the application encoder fail.
pub(crate) const BAD_ENCODE: &[u8] = b"!encode";
/// Tag value that makes the multi-valued extractor fail.
pub(crate) const BAD_TAG: &[u8] = b"!extract";

/// A contact owned by a tenant. Its primary key is the composite
/// `(tenant bytes, serial u64)` built with [Key].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Contact {
    pub(crate) tenant: Vec<u8>,
    pub(crate) serial: u64,
    /// Unique, variable width.
    pub(crate) email: Vec<u8>,
    /// Non-unique, variable width.
    pub(crate) city: Vec<u8>,
    /// Non-unique, fixed width 3.
    pub(crate) region: [u8; 3],
    /// Unique, declared fixed width 2. Other lengths are a consumer bug.
    pub(crate) badge: Vec<u8>,
    /// Sparse multi-valued index projecting the city. Repeats are allowed.
    pub(crate) tags: Vec<Vec<u8>>,
    /// Sparse unique index projecting the region.
    pub(crate) handle: Option<Vec<u8>>,
}

pub(crate) fn pk(tenant: &[u8], serial: u64) -> Vec<u8> {
    Key::new().bytes(tenant).u64(serial).into_bytes()
}

impl Contact {
    pub(crate) fn new(tenant: &[u8], serial: u64, email: &[u8], badge: [u8; 2]) -> Self {
        Self {
            tenant: tenant.to_vec(),
            serial,
            email: email.to_vec(),
            city: Vec::new(),
            region: [0; 3],
            badge: badge.to_vec(),
            tags: Vec::new(),
            handle: None,
        }
    }

    pub(crate) fn key(&self) -> Vec<u8> {
        pk(&self.tenant, self.serial)
    }
}

fn email(c: &Contact) -> Vec<u8> {
    c.email.clone()
}

fn city(c: &Contact) -> Vec<u8> {
    c.city.clone()
}

fn region(c: &Contact) -> Vec<u8> {
    c.region.to_vec()
}

fn badge(c: &Contact) -> Vec<u8> {
    c.badge.clone()
}

fn tags(c: &Contact, out: &mut Entries<'_>) -> Result<()> {
    for tag in &c.tags {
        if tag == BAD_TAG {
            return Err(Error::codec(std::io::Error::other("rejected tag")));
        }
        out.cover(tag, &c.city)?;
    }
    Ok(())
}

fn handle(c: &Contact, out: &mut Entries<'_>) -> Result<()> {
    if let Some(h) = &c.handle {
        out.cover(h, c.region)?;
    }
    Ok(())
}

fn field(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u16).to_be_bytes());
    out.extend(bytes);
}

struct Fields<'a>(&'a [u8]);

impl Fields<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8]> {
        if self.0.len() < n {
            return Err(Error::Malformed("truncated contact"));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.take(2)?;
        let n = u16::from_be_bytes([n[0], n[1]]) as usize;
        Ok(self.take(n)?.to_vec())
    }
}

impl Record for Contact {
    const FORMAT: &'static str = "test.contacts/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::new("email", email).unique(),
        Index::new("city", city),
        Index::new("region", region).fixed(3),
        Index::new("badge", badge).unique().fixed(2),
        Index::many("tags", tags),
        Index::many("handle", handle).unique(),
    ];

    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.key()
    }

    fn encode(&self) -> Result<Vec<u8>> {
        if self.email == BAD_ENCODE {
            return Err(Error::codec(std::io::Error::other("rejected email")));
        }
        let mut out = Vec::new();
        field(&mut out, &self.email);
        field(&mut out, &self.city);
        out.extend(self.region);
        field(&mut out, &self.badge);
        out.push(self.tags.len() as u8);
        for t in &self.tags {
            field(&mut out, t);
        }
        match &self.handle {
            None => out.push(0),
            Some(h) => {
                out.push(1);
                field(&mut out, h);
            }
        }
        Ok(out)
    }

    fn decode(primary_key: &[u8], value: &[u8]) -> Result<Self> {
        let mut key = KeyReader::new(primary_key);
        let tenant = key.bytes()?;
        let serial = key.u64()?;
        key.finish()?;
        let mut f = Fields(value);
        let email = f.bytes()?;
        let city = f.bytes()?;
        let region = f.take(3)?.try_into().unwrap();
        let badge = f.bytes()?;
        let n = f.take(1)?[0];
        let tags = (0..n).map(|_| f.bytes()).collect::<Result<_>>()?;
        let handle = match f.take(1)?[0] {
            0 => None,
            1 => Some(f.bytes()?),
            _ => return Err(Error::Malformed("handle flag")),
        };
        if !f.0.is_empty() {
            return Err(Error::Malformed("trailing contact bytes"));
        }
        Ok(Self {
            tenant,
            serial,
            email,
            city,
            region,
            badge,
            tags,
            handle,
        })
    }
}

// ---------------------------------------------------------------------------
// Reference model
// ---------------------------------------------------------------------------

/// Secondary index names in declaration order. `None` is the primary ordering.
pub(crate) const INDEXES: [&str; 6] = ["email", "city", "region", "badge", "tags", "handle"];

pub(crate) fn is_unique(index: Option<&str>) -> bool {
    matches!(index, None | Some("email" | "badge" | "handle"))
}

/// (logical key, primary key, projection), as returned by `Query::entries`.
pub(crate) type Entry = (Vec<u8>, Vec<u8>, Vec<u8>);

/// The documented logical entries of one record in one ordering.
fn derive(c: &Contact, index: Option<&str>) -> Vec<(Vec<u8>, Vec<u8>)> {
    match index {
        None => vec![(c.key(), Vec::new())],
        Some("email") => vec![(c.email.clone(), Vec::new())],
        Some("city") => vec![(c.city.clone(), Vec::new())],
        Some("region") => vec![(c.region.to_vec(), Vec::new())],
        Some("badge") => vec![(c.badge.clone(), Vec::new())],
        Some("tags") => c.tags.iter().map(|t| (t.clone(), c.city.clone())).collect(),
        Some("handle") => c
            .handle
            .iter()
            .map(|h| (h.clone(), c.region.to_vec()))
            .collect(),
        Some(other) => panic!("unknown index {other}"),
    }
}

/// A selection independent of Alder's own bound and prefix representation.
#[derive(Clone, Debug)]
pub(crate) enum Select {
    All,
    Range(Bound<Vec<u8>>, Bound<Vec<u8>>),
    Prefix(Vec<u8>),
    Exact(Vec<u8>),
}

#[derive(Clone, Debug)]
pub(crate) struct Selection {
    pub(crate) select: Select,
    pub(crate) reverse: bool,
    pub(crate) limit: Option<usize>,
}

impl Selection {
    pub(crate) fn all() -> Self {
        Self {
            select: Select::All,
            reverse: false,
            limit: None,
        }
    }

    pub(crate) fn scan(&self) -> Scan {
        let mut scan = match &self.select {
            Select::All => Scan::all(),
            Select::Range(lo, hi) => Scan::range((lo.clone(), hi.clone())),
            Select::Prefix(p) => Scan::prefix(p),
            Select::Exact(k) => Scan::exact(k),
        };
        if self.reverse {
            scan = scan.reverse();
        }
        if let Some(n) = self.limit {
            scan = scan.limit(n);
        }
        scan
    }

    fn matches(&self, key: &[u8]) -> bool {
        let above = |b: &Bound<Vec<u8>>| match b {
            Unbounded => true,
            Included(v) => key >= v.as_slice(),
            Excluded(v) => key > v.as_slice(),
        };
        let below = |b: &Bound<Vec<u8>>| match b {
            Unbounded => true,
            Included(v) => key <= v.as_slice(),
            Excluded(v) => key < v.as_slice(),
        };
        match &self.select {
            Select::All => true,
            Select::Range(lo, hi) => above(lo) && below(hi),
            Select::Prefix(p) => key.starts_with(p),
            Select::Exact(k) => key == k.as_slice(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Model {
    pub(crate) rows: BTreeMap<Vec<u8>, Contact>,
}

impl Model {
    /// All entries of an ordering, sorted by logical key then primary key.
    pub(crate) fn entries(&self, index: Option<&str>) -> Vec<Entry> {
        let set: BTreeSet<Entry> = self
            .rows
            .iter()
            .flat_map(|(pk, c)| {
                derive(c, index)
                    .into_iter()
                    .map(|(k, p)| (k, pk.clone(), p))
            })
            .collect();
        set.into_iter().collect()
    }

    pub(crate) fn query(&self, index: Option<&str>, sel: &Selection) -> Vec<Entry> {
        let mut rows: Vec<Entry> = self
            .entries(index)
            .into_iter()
            .filter(|e| sel.matches(&e.0))
            .collect();
        if sel.reverse {
            rows.reverse();
        }
        if let Some(n) = sel.limit {
            rows.truncate(n);
        }
        rows
    }

    /// The single record holding a unique key, if any.
    pub(crate) fn unique(&self, index: &str, key: &[u8]) -> Option<&Contact> {
        let mut hits = self.entries(Some(index)).into_iter().filter(|e| e.0 == key);
        let hit = hits.next()?;
        assert!(hits.next().is_none(), "model holds a duplicate {index} key");
        Some(&self.rows[&hit.1])
    }

    /// Whether some unique index has one key claimed by two records.
    pub(crate) fn violates_unique(&self) -> bool {
        ["email", "badge", "handle"].into_iter().any(|index| {
            let entries = self.entries(Some(index));
            entries.windows(2).any(|w| w[0].0 == w[1].0)
        })
    }
}

// ---------------------------------------------------------------------------
// Write prediction
// ---------------------------------------------------------------------------

/// One requested edit, owning its data so it can be replayed.
#[derive(Clone, Debug)]
pub(crate) enum Op {
    Put(Contact),
    Remove(Vec<u8>),
}

impl Op {
    pub(crate) fn key(&self) -> Vec<u8> {
        match self {
            Op::Put(c) => c.key(),
            Op::Remove(k) => k.clone(),
        }
    }
}

/// Error classes a consumer can tell apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Fault {
    Unique,
    Duplicate,
    Codec,
    Definition,
}

pub(crate) fn fault(e: &Error) -> Option<Fault> {
    match e {
        Error::Unique(_) => Some(Fault::Unique),
        Error::DuplicatePrimary => Some(Fault::Duplicate),
        Error::Codec(_) => Some(Fault::Codec),
        Error::Definition(_) => Some(Fault::Definition),
        _ => None,
    }
}

/// Predict a batch from documented rules only. Returns the new model, or
/// every error class the input justifies. Any one of them is acceptable.
pub(crate) fn predict(model: &Model, ops: &[Op]) -> std::result::Result<Model, BTreeSet<Fault>> {
    let mut faults = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut next = model.clone();
    for op in ops {
        if !seen.insert(op.key()) {
            faults.insert(Fault::Duplicate);
        }
        match op {
            Op::Put(c) => {
                if c.email == BAD_ENCODE || c.tags.iter().any(|t| t == BAD_TAG) {
                    faults.insert(Fault::Codec);
                }
                if c.badge.len() != 2 {
                    faults.insert(Fault::Definition);
                }
                next.rows.insert(c.key(), c.clone());
            }
            Op::Remove(k) => {
                next.rows.remove(k);
            }
        }
    }
    if faults.is_empty() && next.violates_unique() {
        faults.insert(Fault::Unique);
    }
    // A record failing to encode or extract cannot be used to detect a
    // unique collision reliably, so allow Unique alongside other faults.
    if !faults.is_empty() && next_unique_possible(model, ops) {
        faults.insert(Fault::Unique);
    }
    if faults.is_empty() {
        Ok(next)
    } else {
        Err(faults)
    }
}

/// With another fault present the implementation may stop at a unique
/// collision first. Allow that if any prefix of the batch collides.
fn next_unique_possible(model: &Model, ops: &[Op]) -> bool {
    let mut next = model.clone();
    for op in ops {
        match op {
            Op::Put(c) => {
                next.rows.insert(c.key(), c.clone());
            }
            Op::Remove(k) => {
                next.rows.remove(k);
            }
        }
    }
    next.violates_unique() || {
        // Claims made inside the batch can collide with each other even if a
        // later removal in the same batch would release one of them.
        let mut claimed = BTreeMap::new();
        ops.iter().any(|op| match op {
            Op::Put(c) => ["email", "badge", "handle"].into_iter().any(|i| {
                derive(c, Some(i)).into_iter().any(|(k, _)| {
                    claimed
                        .insert((i, k), c.key())
                        .is_some_and(|p| p != c.key())
                })
            }),
            Op::Remove(_) => false,
        })
    }
}

// ---------------------------------------------------------------------------
// Random generation
// ---------------------------------------------------------------------------

pub(crate) const TENANTS: [&[u8]; 4] = [b"", b"\0", b"a", b"a\0"];

pub(crate) fn random_pk(rng: &mut Rng) -> Vec<u8> {
    pk(rng.pick(&TENANTS[..]), rng.below(4) as u64)
}

pub(crate) fn random_contact(rng: &mut Rng) -> Contact {
    let tenant = rng.pick(&TENANTS[..]).to_vec();
    let serial = rng.below(4) as u64;
    let email = if rng.chance(2) {
        BAD_ENCODE.to_vec()
    } else {
        rng.dense(2)
    };
    let symbols = [0x00, 0x01, 0xfe, 0xff];
    let mut badge = vec![*rng.pick(&symbols), *rng.pick(&symbols)];
    if rng.chance(3) {
        badge.truncate(rng.below(2));
    } else if rng.chance(2) {
        badge.push(0);
    }
    let mut tags = Vec::new();
    for _ in 0..rng.below(4) {
        tags.push(if rng.chance(3) {
            BAD_TAG.to_vec()
        } else {
            rng.dense(2)
        });
    }
    if !tags.is_empty() && rng.chance(20) {
        tags.push(tags[0].clone());
    }
    let handle = rng.chance(50).then(|| rng.dense(2));
    let r = [0x00, 0x01, 0xff];
    Contact {
        tenant,
        serial,
        email,
        city: rng.dense(3),
        region: [*rng.pick(&r), *rng.pick(&r), *rng.pick(&r)],
        badge,
        tags,
        handle,
    }
}

/// A bound value for an ordering, drawn from existing keys and their
/// neighbours: prefixes, extensions, partial and overlong fixed keys.
pub(crate) fn random_key(rng: &mut Rng, model: &Model, index: Option<&str>) -> Vec<u8> {
    let entries = model.entries(index);
    let mut base = if !entries.is_empty() && rng.chance(70) {
        rng.pick(&entries).0.clone()
    } else if index.is_none() && rng.chance(50) {
        random_pk(rng)
    } else {
        rng.dense(4)
    };
    match rng.below(6) {
        0 => base.truncate(rng.below(base.len() + 1)),
        1 => base.push(*rng.pick(&[0x00, 0x01, 0xff])),
        2 if !base.is_empty() => {
            let last = base.len() - 1;
            base[last] = base[last].wrapping_add(1);
        }
        _ => {}
    }
    base
}

pub(crate) fn random_selection(rng: &mut Rng, model: &Model, index: Option<&str>) -> Selection {
    let bound = |rng: &mut Rng| match rng.below(5) {
        0 => Unbounded,
        1 | 2 => Included(random_key(rng, model, index)),
        _ => Excluded(random_key(rng, model, index)),
    };
    let select = match rng.below(10) {
        0 => Select::All,
        1 | 2 => Select::Prefix(random_key(rng, model, index)),
        3 | 4 => Select::Exact(random_key(rng, model, index)),
        _ => Select::Range(bound(rng), bound(rng)),
    };
    Selection {
        select,
        reverse: rng.chance(40),
        limit: rng.chance(30).then(|| rng.below(4)),
    }
}

// ---------------------------------------------------------------------------
// Comparing a collection with the model
// ---------------------------------------------------------------------------

fn query<'c>(coll: &'c Collection<Contact>, index: Option<&str>) -> alderec::Query<'c, Contact> {
    match index {
        None => coll.primary(),
        Some(name) => coll.index(name).unwrap(),
    }
}

pub(crate) fn read_entries(
    tx: &alder::ReadTransaction,
    coll: &Collection<Contact>,
    index: Option<&str>,
    sel: &Selection,
    projections: bool,
) -> Vec<Entry> {
    let q = query(coll, index).select(sel.scan());
    let cursor = if projections {
        q.entries(tx)
    } else {
        q.keys(tx)
    }
    .unwrap();
    cursor
        .map(|e| {
            let e = e.unwrap();
            (e.key.clone(), e.primary_key().to_vec(), e.projection)
        })
        .collect()
}

pub(crate) fn read_records(
    tx: &alder::ReadTransaction,
    coll: &Collection<Contact>,
    index: Option<&str>,
    sel: &Selection,
) -> Vec<Contact> {
    query(coll, index)
        .select(sel.scan())
        .records(tx)
        .unwrap()
        .collect::<Result<_>>()
        .unwrap()
}

/// Check one selection through entries, keys and records.
pub(crate) fn check_selection(
    tx: &alder::ReadTransaction,
    coll: &Collection<Contact>,
    model: &Model,
    index: Option<&str>,
    sel: &Selection,
    ctx: &str,
) {
    let want = model.query(index, sel);
    assert_eq!(
        read_entries(tx, coll, index, sel, true),
        want,
        "{ctx}: entries of {index:?} for {sel:?}"
    );
    let keys: Vec<Entry> = want
        .iter()
        .map(|(k, p, _)| (k.clone(), p.clone(), Vec::new()))
        .collect();
    assert_eq!(
        read_entries(tx, coll, index, sel, false),
        keys,
        "{ctx}: keys of {index:?} for {sel:?}"
    );
    let records: Vec<Contact> = want.iter().map(|e| model.rows[&e.1].clone()).collect();
    assert_eq!(
        read_records(tx, coll, index, sel),
        records,
        "{ctx}: records of {index:?} for {sel:?}"
    );
}

/// Compare every ordering in full plus random selections and point reads.
pub(crate) fn check(
    tx: &alder::ReadTransaction,
    coll: &Collection<Contact>,
    model: &Model,
    rng: &mut Rng,
    ctx: &str,
) {
    assert!(
        !model.violates_unique(),
        "{ctx}: model itself violates uniqueness"
    );
    for index in std::iter::once(None).chain(INDEXES.into_iter().map(Some)) {
        let q = query(coll, index);
        assert_eq!(
            q.is_unique(),
            is_unique(index),
            "{ctx}: uniqueness of {index:?}"
        );
        assert_eq!(q.index_name(), index, "{ctx}");
        check_selection(tx, coll, model, index, &Selection::all(), ctx);
        for _ in 0..3 {
            let sel = random_selection(rng, model, index);
            check_selection(tx, coll, model, index, &sel, ctx);
        }
        if let Some(name) = index {
            let key = random_key(rng, model, index);
            if is_unique(index) {
                let got = coll.get_unique(tx, name, &key).unwrap();
                assert_eq!(
                    got.as_ref(),
                    model.unique(name, &key),
                    "{ctx}: get_unique {name} {key:?}"
                );
            } else {
                assert!(
                    matches!(coll.get_unique(tx, name, &key), Err(Error::Query(_))),
                    "{ctx}: get_unique on non-unique {name}"
                );
            }
        }
    }
    let keys: Vec<Vec<u8>> = (0..4).map(|_| random_pk(rng)).collect();
    let many = coll
        .get_many(tx, keys.iter().chain(keys.iter().take(1)))
        .unwrap();
    for (key, got) in keys.iter().chain(keys.iter().take(1)).zip(many) {
        assert_eq!(got.as_ref(), model.rows.get(key), "{ctx}: get_many {key:?}");
        assert_eq!(
            coll.get(tx, key).unwrap().as_ref(),
            model.rows.get(key),
            "{ctx}: get"
        );
        assert_eq!(
            coll.contains(tx, key).unwrap(),
            model.rows.contains_key(key),
            "{ctx}"
        );
    }
}

/// Perform one random edit through the public API and check its outcome
/// against the prediction. Returns the ops that took effect, if any.
pub(crate) fn random_edit<M>(
    rng: &mut Rng,
    tx: &mut alder::Transaction<M>,
    coll: &Collection<Contact>,
    model: &mut Model,
    ctx: &str,
) -> Vec<Op> {
    let existing: Vec<Vec<u8>> = model.rows.keys().cloned().collect();
    let some_pk = |rng: &mut Rng| {
        if !existing.is_empty() && rng.chance(70) {
            rng.pick(&existing).clone()
        } else {
            random_pk(rng)
        }
    };
    match rng.below(10) {
        0..=2 => {
            let mut c = random_contact(rng);
            if !existing.is_empty() && rng.chance(40) {
                // Update an existing record, often keeping its unique keys.
                let old = &model.rows[rng.pick(&existing)];
                c.tenant = old.tenant.clone();
                c.serial = old.serial;
                if rng.chance(60) {
                    c.email = old.email.clone();
                    c.badge = old.badge.clone();
                    c.handle = old.handle.clone();
                }
            }
            let ops = [Op::Put(c.clone())];
            let result = coll.put(tx, &c);
            settle(model, &ops, result, |_| true, ctx)
        }
        3 | 4 => {
            let c = random_contact(rng);
            if model.rows.contains_key(&c.key()) {
                assert!(
                    !coll.insert(tx, &c).unwrap(),
                    "{ctx}: insert over existing key"
                );
                return Vec::new();
            }
            let ops = [Op::Put(c.clone())];
            let result = coll.insert(tx, &c);
            settle(model, &ops, result, |inserted| *inserted, ctx)
        }
        5 => {
            let key = some_pk(rng);
            let present = model.rows.contains_key(&key);
            let ops = [Op::Remove(key.clone())];
            let result = coll.remove(tx, &key);
            settle(model, &ops, result, |r| *r == present, ctx)
        }
        6 | 7 if existing.len() >= 2 => {
            // Exchange or rotate unique keys among existing records.
            let n = 2 + rng.below(existing.len().min(4) - 1);
            let mut chosen: Vec<Contact> = Vec::new();
            while chosen.len() < n {
                let c = &model.rows[rng.pick(&existing)];
                if !chosen.iter().any(|x| x.key() == c.key()) {
                    chosen.push(c.clone());
                }
            }
            let mut next = chosen.clone();
            for i in 0..n {
                let from = &chosen[(i + 1) % n];
                next[i].email = from.email.clone();
                next[i].badge = from.badge.clone();
                next[i].handle = from.handle.clone();
                if rng.chance(30) {
                    next[i].city = rng.dense(2);
                }
            }
            let mut ops: Vec<Op> = next.into_iter().map(Op::Put).collect();
            if rng.chance(25) {
                // Release one record entirely and hand its claims to a new one.
                let mut fresh = random_contact(rng);
                let gone = ops.remove(0);
                if let Op::Put(g) = &gone {
                    fresh.email = g.email.clone();
                    fresh.badge = g.badge.clone();
                    fresh.handle = g.handle.clone();
                    ops.insert(rng.below(ops.len() + 1), Op::Remove(g.key()));
                }
                ops.insert(rng.below(ops.len() + 1), Op::Put(fresh));
            }
            let result = apply(tx, coll, &ops);
            settle(model, &ops, result, |_| true, ctx)
        }
        _ => {
            let n = 1 + rng.below(4);
            let ops: Vec<Op> = (0..n)
                .map(|_| {
                    if rng.chance(30) {
                        Op::Remove(some_pk(rng))
                    } else {
                        Op::Put(random_contact(rng))
                    }
                })
                .collect();
            let result = apply(tx, coll, &ops);
            settle(model, &ops, result, |_| true, ctx)
        }
    }
}

pub(crate) fn apply<M>(
    tx: &mut alder::Transaction<M>,
    coll: &Collection<Contact>,
    ops: &[Op],
) -> Result<()> {
    coll.apply(
        tx,
        ops.iter().map(|op| match op {
            Op::Put(c) => alderec::Change::Put(c),
            Op::Remove(k) => alderec::Change::Remove(k.as_slice()),
        }),
    )
}

fn settle<T: std::fmt::Debug>(
    model: &mut Model,
    ops: &[Op],
    result: Result<T>,
    ok: impl FnOnce(&T) -> bool,
    ctx: &str,
) -> Vec<Op> {
    match (predict(model, ops), result) {
        (Ok(next), Ok(value)) => {
            assert!(ok(&value), "{ctx}: unexpected return {value:?} for {ops:?}");
            *model = next;
            ops.to_vec()
        }
        (Err(faults), Err(e)) => {
            let got = fault(&e);
            assert!(
                got.is_some_and(|f| faults.contains(&f)),
                "{ctx}: {e:?} for {ops:?}, expected one of {faults:?}"
            );
            Vec::new()
        }
        (Ok(_), Err(e)) => panic!("{ctx}: unexpected {e:?} for {ops:?}"),
        (Err(faults), Ok(v)) => panic!("{ctx}: {ops:?} returned {v:?}, expected {faults:?}"),
    }
}
