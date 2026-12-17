//! Qualification of alderec against an equivalent application written
//! directly on Alder Core, measured only through the published APIs.
//!
//! `records [name=value ...]` builds UD-like synthetic data from a seed: a
//! 16-byte primary id, a unique (parent, name) index, a sparse fixed-width
//! member index and a commit-stamped journal appended in the same
//! transaction as every change. One operation list is generated against an
//! in-memory model, then replayed on a fresh database per engine. The
//! `core` engine stores the same logical rows in one plain store, copying the
//! key shapes of alderec's current private layout. Parity holds by
//! construction only: Core cannot open a managed store to compare bytes.
//! Each engine's results must match the model exactly. Output is CSV with one
//! header. `*_staging` and `*_commit` phases split the time spent building
//! transactions from the time spent committing them. A failed check exits
//! non-zero.
//!
//! Not equivalent, by design: alderec `put` and `remove` read the old row
//! and recheck unique claims internally, while the core engine reuses the row
//! and checks its caller already made; alderec uses a managed store, core a
//! plain one. All reads run inside the write transaction of their batch.
//! Memory databases have no durable position, so their journal resume uses a
//! raw sequence bound.

#![forbid(unsafe_code)]

use alder::{Database, Durability, Options, ReadTransaction, Scan, Store, WriteTransaction};
use alderec::{Collection, Entries, Error, Index, Key, KeyReader, Record, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

type Id = [u8; 16];

/// Application key lengths of the unique entry in the `long` shape. These
/// match Core's own long-key boundary tests plus wider keys.
const LONG_KEYS: [usize; 6] = [751, 752, 753, 1036, 2821, 4096];
const HEADER: &str =
    "kind,engine,mode,durability,shape,key_len,rows,work,batch,seed,name,items,nanos,detail";

#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    id: Id,
    parent: Id,
    name: String,
    group: Option<Id>,
    payload: Vec<u8>,
}

fn name_key(parent: Id, name: &str) -> Vec<u8> {
    Key::new().id(parent).text(name).into_bytes()
}

impl Entry {
    fn value(&self) -> Vec<u8> {
        Key::new()
            .id(self.parent)
            .text(&self.name)
            .boolean(self.group.is_some())
            .id(self.group.unwrap_or_default())
            .bytes(&self.payload)
            .into_bytes()
    }

    fn parse(key: &[u8], value: &[u8]) -> Result<Self> {
        let mut r = KeyReader::new(value);
        let (parent, name, has) = (r.id()?, r.text()?.to_owned(), r.boolean()?);
        let (group, payload) = (r.id()?, r.bytes()?);
        r.finish()?;
        let id = key.try_into().map_err(|_| Error::Malformed("entry id"))?;
        let group = has.then_some(group);
        Ok(Self {
            id,
            parent,
            name,
            group,
            payload,
        })
    }

    fn hash(&self, h: &mut Fnv) {
        h.write(&self.id)
            .write(&self.parent)
            .write(self.name.as_bytes());
        h.write(&self.group.map_or(vec![0], |g| [&[1][..], &g].concat()));
        h.write(&self.payload);
    }
}

impl Record for Entry {
    const FORMAT: &'static str = "alder-bench.records/1";
    const INDEXES: &'static [Index<Self>] = &[
        Index::<Self>::new("name", |e| name_key(e.parent, &e.name)).unique(),
        Index::<Self>::many("member", |e, out: &mut Entries<'_>| match e.group {
            Some(g) => out.add(g),
            None => Ok(()),
        })
        .fixed(16),
    ];
    fn primary_key(&self) -> impl AsRef<[u8]> {
        self.id
    }
    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.value())
    }
    fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        Self::parse(key, value)
    }
}

/// FNV-1a with length framing, enough to compare result streams.
struct Fnv(u64);
impl Fnv {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
    fn write(&mut self, bytes: &[u8]) -> &mut Self {
        for b in (bytes.len() as u32).to_be_bytes().iter().chain(bytes) {
            self.0 = (self.0 ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3);
        }
        self
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn id(&mut self) -> Id {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&self.next().to_be_bytes());
        id[8..].copy_from_slice(&self.next().to_be_bytes());
        id
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next() as u8).collect()
    }
}

/// The ordered access an application needs. Both engines see the same calls.
trait Engine: Sized {
    fn create(tx: &mut WriteTransaction) -> Result<Self>;
    fn open(tx: &ReadTransaction) -> Result<Self>;
    fn get(&self, tx: &ReadTransaction, id: &Id) -> Result<Option<Entry>>;
    fn by_name(&self, tx: &ReadTransaction, key: &[u8]) -> Result<Option<Id>>;
    /// Up to `limit` (name key, id) pairs under `parent`, in either direction.
    fn children(
        &self,
        tx: &ReadTransaction,
        parent: &Id,
        rev: bool,
        limit: usize,
        h: &mut Fnv,
    ) -> Result<()>;
    /// Up to `limit` member ids of `group`, in either direction.
    fn members(
        &self,
        tx: &ReadTransaction,
        group: &Id,
        rev: bool,
        limit: usize,
        h: &mut Fnv,
    ) -> Result<()>;
    fn insert(&self, tx: &mut WriteTransaction, e: &Entry) -> Result<bool>;
    fn update(&self, tx: &mut WriteTransaction, old: &Entry, new: &Entry) -> Result<()>;
    fn remove(&self, tx: &mut WriteTransaction, old: &Entry) -> Result<()>;
    /// Check every index against the rows. Returns (records, index entries).
    fn verify(&self, tx: &ReadTransaction) -> Result<(u64, u64)>;
    fn rows(&self, tx: &ReadTransaction) -> Result<Vec<Entry>>;
}

impl Engine for Collection<Entry> {
    fn create(tx: &mut WriteTransaction) -> Result<Self> {
        Collection::create(tx, "entries")
    }
    fn open(tx: &ReadTransaction) -> Result<Self> {
        Collection::open(tx, "entries")
    }
    fn get(&self, tx: &ReadTransaction, id: &Id) -> Result<Option<Entry>> {
        Collection::get(self, tx, id)
    }
    fn by_name(&self, tx: &ReadTransaction, key: &[u8]) -> Result<Option<Id>> {
        let mut found = self.index("name")?.equal(key).keys(tx)?;
        found
            .next()
            .transpose()?
            .map(|e| id_of(e.primary_key()))
            .transpose()
    }
    fn children(
        &self,
        tx: &ReadTransaction,
        parent: &Id,
        rev: bool,
        limit: usize,
        h: &mut Fnv,
    ) -> Result<()> {
        let scan = bounded(Scan::prefix(parent), rev, limit);
        for e in self.index("name")?.select(scan).keys(tx)? {
            let e = e?;
            h.write(&e.key).write(e.primary_key());
        }
        Ok(())
    }
    fn members(
        &self,
        tx: &ReadTransaction,
        group: &Id,
        rev: bool,
        limit: usize,
        h: &mut Fnv,
    ) -> Result<()> {
        let scan = bounded(Scan::exact(group), rev, limit);
        for e in self.index("member")?.select(scan).keys(tx)? {
            h.write(e?.primary_key());
        }
        Ok(())
    }
    fn insert(&self, tx: &mut WriteTransaction, e: &Entry) -> Result<bool> {
        Collection::insert(self, tx, e)
    }
    fn update(&self, tx: &mut WriteTransaction, _: &Entry, new: &Entry) -> Result<()> {
        self.put(tx, new)
    }
    fn remove(&self, tx: &mut WriteTransaction, old: &Entry) -> Result<()> {
        Collection::remove(self, tx, old.id).map(drop)
    }
    fn verify(&self, tx: &ReadTransaction) -> Result<(u64, u64)> {
        let v = Collection::verify(self, tx)?;
        Ok((v.records, v.entries))
    }
    fn rows(&self, tx: &ReadTransaction) -> Result<Vec<Entry>> {
        self.primary().records(tx)?.collect()
    }
}

/// The hand-written equivalent: one plain store with alderec's key shapes.
/// Primary `00 00 id`; unique `00 01 key` to `00 10 id`; member `00 02 group id`.
struct Core(Store);
const PRIMARY: [u8; 2] = [0, 0];
const NAME: [u8; 2] = [0, 1];
const MEMBER: [u8; 2] = [0, 2];

fn tag(prefix: [u8; 2], parts: &[&[u8]]) -> Vec<u8> {
    [&prefix[..]]
        .iter()
        .chain(parts)
        .copied()
        .collect::<Vec<_>>()
        .concat()
}
fn id_of(raw: &[u8]) -> Result<Id> {
    raw.try_into().map_err(|_| Error::Malformed("id width"))
}
fn name_value(id: &Id) -> Vec<u8> {
    tag([0, 16], &[id])
}

impl Core {
    fn entries(e: &Entry) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = vec![(
            tag(NAME, &[&name_key(e.parent, &e.name)]),
            name_value(&e.id),
        )];
        if let Some(g) = e.group {
            out.push((tag(MEMBER, &[&g, &e.id]), Vec::new()));
        }
        out
    }
}

impl Engine for Core {
    fn create(tx: &mut WriteTransaction) -> Result<Self> {
        Ok(Self(tx.create_store("entries")?))
    }
    fn open(tx: &ReadTransaction) -> Result<Self> {
        Ok(Self(tx.store("entries")?))
    }
    fn get(&self, tx: &ReadTransaction, id: &Id) -> Result<Option<Entry>> {
        let raw = tx.get(&self.0, tag(PRIMARY, &[id]))?;
        raw.map(|v| Entry::parse(id, &v)).transpose()
    }
    fn by_name(&self, tx: &ReadTransaction, key: &[u8]) -> Result<Option<Id>> {
        let raw = tx.get(&self.0, tag(NAME, &[key]))?;
        raw.map(|v| id_of(&v[2..])).transpose()
    }
    fn children(
        &self,
        tx: &ReadTransaction,
        parent: &Id,
        rev: bool,
        limit: usize,
        h: &mut Fnv,
    ) -> Result<()> {
        let scan = bounded(Scan::prefix(tag(NAME, &[parent])), rev, limit);
        for row in tx.cursor(&self.0, scan)? {
            let (k, v) = row?;
            h.write(&k[2..]).write(&v[2..]);
        }
        Ok(())
    }
    fn members(
        &self,
        tx: &ReadTransaction,
        group: &Id,
        rev: bool,
        limit: usize,
        h: &mut Fnv,
    ) -> Result<()> {
        let scan = bounded(Scan::prefix(tag(MEMBER, &[group])), rev, limit);
        for k in tx.key_cursor(&self.0, scan)? {
            h.write(&k?[18..]);
        }
        Ok(())
    }
    fn insert(&self, tx: &mut WriteTransaction, e: &Entry) -> Result<bool> {
        if tx.contains_key(&self.0, tag(PRIMARY, &[&e.id]))? {
            return Ok(false);
        }
        if self.by_name(tx, &name_key(e.parent, &e.name))?.is_some() {
            return Err(Error::Unique("name"));
        }
        let mut edits = Self::entries(e);
        edits.push((tag(PRIMARY, &[&e.id]), e.value()));
        tx.apply(&self.0, edits.into_iter().map(|(k, v)| (k, Some(v))))?;
        Ok(true)
    }
    /// Like alderec, write only index entries whose key or value changed.
    fn update(&self, tx: &mut WriteTransaction, old: &Entry, new: &Entry) -> Result<()> {
        let (before, after) = (Self::entries(old), Self::entries(new));
        let stale = before.iter().filter(|o| !after.contains(o));
        let mut edits: Vec<_> = stale.map(|(k, _)| (k.clone(), None)).collect();
        let fresh = after.into_iter().filter(|n| !before.contains(n));
        edits.extend(fresh.map(|(k, v)| (k, Some(v))));
        edits.push((tag(PRIMARY, &[&new.id]), Some(new.value())));
        Ok(tx.apply(&self.0, edits)?)
    }
    fn remove(&self, tx: &mut WriteTransaction, old: &Entry) -> Result<()> {
        let mut edits: Vec<_> = Self::entries(old).into_iter().map(|(k, _)| k).collect();
        edits.push(tag(PRIMARY, &[&old.id]));
        Ok(tx.apply(&self.0, edits.into_iter().map(|k| (k, None::<Vec<u8>>)))?)
    }
    fn verify(&self, tx: &ReadTransaction) -> Result<(u64, u64)> {
        let (mut rows, mut expected) = (0u64, 0u64);
        for row in tx.cursor(&self.0, Scan::prefix(PRIMARY))? {
            let (k, v) = row?;
            let e = Entry::parse(&k[2..], &v)?;
            for (key, value) in Self::entries(&e) {
                if tx.get(&self.0, key)?.as_deref() != Some(&value[..]) {
                    return Err(Error::Inconsistent("core index entry"));
                }
                expected += 1;
            }
            rows += 1;
        }
        let mut entries = 0;
        for prefix in [NAME, MEMBER] {
            entries += tx.key_cursor(&self.0, Scan::prefix(prefix))?.count() as u64;
        }
        if entries != expected {
            return Err(Error::Inconsistent("core surplus index entries"));
        }
        Ok((rows, entries))
    }
    fn rows(&self, tx: &ReadTransaction) -> Result<Vec<Entry>> {
        tx.cursor(&self.0, Scan::prefix(PRIMARY))?
            .map(|r| {
                r.map_err(Error::from)
                    .and_then(|(k, v)| Entry::parse(&k[2..], &v))
            })
            .collect()
    }
}

#[derive(Clone, Debug)]
enum Op {
    Get(Id),
    Name(Vec<u8>),
    Children(Id, bool),
    Members(Id, bool),
    Rename(Id, String),
    Regroup(Id, Option<Id>, Vec<u8>),
    Insert(Entry),
    Remove(Id),
}

struct Config {
    rows: usize,
    work: usize,
    batch: usize,
    load_batch: usize,
    seed: u64,
    payload: usize,
    limit: usize,
    disk: bool,
    memory: bool,
    engines: Vec<String>,
    long: bool,
    durability: Durability,
}

/// The oracle. It also generates the workload so both engines see one list.
struct Model {
    rng: Rng,
    rows: BTreeMap<Id, Entry>,
    names: BTreeMap<Vec<u8>, Id>,
    members: BTreeSet<(Id, Id)>,
    ids: Vec<Id>,
    at: HashMap<Id, usize>,
    parents: Vec<Id>,
    groups: Vec<Id>,
    counter: u64,
    name_len: Option<usize>,
    payload: usize,
    journal: Vec<Vec<u8>>,
    tally: BTreeMap<&'static str, usize>,
}

impl Model {
    fn new(c: &Config, key_len: Option<usize>) -> Self {
        let mut rng = Rng(c.seed);
        let parents = (0..c.rows.div_ceil(16).max(1)).map(|_| rng.id()).collect();
        let groups = (0..c.rows.div_ceil(64).max(1)).map(|_| rng.id()).collect();
        let (rows, names, members) = Default::default();
        Self {
            rng,
            rows,
            names,
            members,
            ids: Vec::new(),
            at: HashMap::new(),
            parents,
            groups,
            counter: 0,
            name_len: key_len.map(|n| n - 20),
            payload: c.payload,
            journal: Vec::new(),
            tally: BTreeMap::new(),
        }
    }
    fn name(&mut self) -> String {
        self.counter += 1;
        let len = self.name_len.unwrap_or(16 + self.rng.below(24));
        format!("{:016x}{}", self.counter, "n".repeat(len - 16))
    }
    fn entry(&mut self) -> Entry {
        let parent = self.parents[self.rng.below(self.parents.len())];
        let group =
            (self.rng.below(4) == 0).then(|| self.groups[self.rng.below(self.groups.len())]);
        let (id, name, payload) = (self.rng.id(), self.name(), self.rng.bytes(self.payload));
        Entry {
            id,
            parent,
            name,
            group,
            payload,
        }
    }
    fn pick(&mut self) -> Id {
        self.ids[self.rng.below(self.ids.len())]
    }
    fn add(&mut self, e: Entry) {
        self.names.insert(name_key(e.parent, &e.name), e.id);
        e.group.map(|g| self.members.insert((g, e.id)));
        self.at.insert(e.id, self.ids.len());
        self.ids.push(e.id);
        self.rows.insert(e.id, e);
    }
    fn del(&mut self, id: &Id) -> Entry {
        let e = self.rows.remove(id).unwrap();
        self.names.remove(&name_key(e.parent, &e.name));
        e.group.map(|g| self.members.remove(&(g, e.id)));
        let i = self.at.remove(id).unwrap();
        self.ids.swap_remove(i);
        if let Some(moved) = self.ids.get(i) {
            self.at.insert(*moved, i);
        }
        e
    }
    fn event(&mut self, op: u64, kind: u8, id: &Id) {
        self.journal.push(event(op, kind, id));
    }

    fn generate(&mut self) -> Op {
        let roll = self.rng.below(100);
        if self.ids.is_empty() || roll >= 95 {
            return Op::Insert(self.entry());
        }
        let id = self.pick();
        let e = self.rows[&id].clone();
        let reverse = self.rng.below(2) == 1;
        match roll {
            0..25 => Op::Get(if roll < 3 { self.rng.id() } else { id }),
            25..40 => Op::Name(name_key(e.parent, &e.name)),
            40..55 => Op::Children(e.parent, reverse),
            55..65 => Op::Members(self.groups[self.rng.below(self.groups.len())], reverse),
            65..80 => {
                let taken = self.names.range(name_key(e.parent, "")..).next();
                let target = match taken {
                    Some((k, other)) if roll < 69 && k.starts_with(&e.parent) => {
                        self.rows[other].name.clone()
                    }
                    _ => self.name(),
                };
                Op::Rename(if roll == 65 { self.rng.id() } else { id }, target)
            }
            80..90 => {
                let g = (self.rng.below(2) == 0)
                    .then(|| self.groups[self.rng.below(self.groups.len())]);
                Op::Regroup(id, g, self.rng.bytes(self.payload))
            }
            90..92 => Op::Insert(Entry { id, ..self.entry() }),
            _ => Op::Remove(id),
        }
    }

    /// Apply an operation and return the result digest every engine must produce.
    fn apply(&mut self, n: u64, op: &Op, limit: usize) -> u64 {
        let mut h = Fnv::new();
        let outcome = self.outcome(op);
        *self.tally.entry(outcome).or_default() += 1;
        match op {
            Op::Get(id) => hash_opt(self.rows.get(id), &mut h),
            Op::Name(key) => hash_opt(self.names.get(key).map(|id| &self.rows[id]), &mut h),
            Op::Children(parent, reverse) => {
                let all = self
                    .names
                    .range(parent.to_vec()..)
                    .take_while(|(k, _)| k.starts_with(parent));
                let mut all: Vec<_> = all.collect();
                if *reverse {
                    all.reverse();
                }
                for (k, id) in all.into_iter().take(limit) {
                    h.write(k).write(id);
                }
            }
            Op::Members(g, reverse) => {
                let all = self.members.range((*g, [0; 16])..=(*g, [0xff; 16]));
                let all: Vec<_> = if *reverse {
                    all.rev().take(limit).collect()
                } else {
                    all.take(limit).collect()
                };
                for (_, id) in all {
                    h.write(id);
                }
            }
            Op::Rename(id, name) => {
                let code = match outcome {
                    "rename_missing" => 2,
                    "rename_taken" => 0,
                    _ => {
                        let e = Entry {
                            name: name.clone(),
                            ..self.del(id)
                        };
                        self.add(e);
                        self.event(n, b'R', id);
                        1
                    }
                };
                h.write(&[code]);
            }
            Op::Regroup(id, group, payload) => {
                let e = Entry {
                    group: *group,
                    payload: payload.clone(),
                    ..self.del(id)
                };
                self.add(e);
                self.event(n, b'G', id);
            }
            Op::Insert(e) => {
                let fresh = outcome == "insert";
                if fresh {
                    self.add(e.clone());
                    self.event(n, b'I', &e.id);
                }
                h.write(&[fresh as u8]);
            }
            Op::Remove(id) => {
                self.del(id);
                self.event(n, b'D', id);
            }
        }
        h.0
    }

    /// Classify an operation before applying it. [Model::apply] relies on this.
    fn outcome(&self, op: &Op) -> &'static str {
        match op {
            Op::Get(id) if self.rows.contains_key(id) => "get",
            Op::Get(_) => "get_miss",
            Op::Name(_) => "name",
            Op::Children(..) => "children",
            Op::Members(..) => "members",
            Op::Rename(id, name) => match self.rows.get(id) {
                None => "rename_missing",
                Some(e) if self.names.contains_key(&name_key(e.parent, name)) => "rename_taken",
                Some(_) => "rename",
            },
            Op::Regroup(..) => "regroup",
            Op::Insert(e) if self.rows.contains_key(&e.id) => "insert_present",
            Op::Insert(_) => "insert",
            Op::Remove(_) => "remove",
        }
    }
}

fn event(op: u64, kind: u8, id: &Id) -> Vec<u8> {
    [&op.to_be_bytes()[..], &[kind], id].concat()
}
fn hash_opt(e: Option<&Entry>, h: &mut Fnv) {
    match e {
        Some(e) => e.hash(h),
        None => drop(h.write(b"-")),
    }
}
fn bounded(scan: Scan, reverse: bool, limit: usize) -> Scan {
    let scan = if reverse { scan.reverse() } else { scan };
    scan.limit(limit)
}

/// Execute one operation through an engine, inside the caller's transaction.
fn execute<E: Engine>(
    e: &E,
    tx: &mut WriteTransaction,
    journal: &Store,
    n: u64,
    op: &Op,
    limit: usize,
) -> Result<(u64, Option<u32>)> {
    let mut h = Fnv::new();
    let mut append = None;
    match op {
        Op::Get(id) => hash_opt(e.get(tx, id)?.as_ref(), &mut h),
        Op::Name(key) => match e.by_name(tx, key)? {
            Some(id) => hash_opt(e.get(tx, &id)?.as_ref(), &mut h),
            None => hash_opt(None, &mut h),
        },
        Op::Children(p, r) => e.children(tx, p, *r, limit, &mut h)?,
        Op::Members(g, r) => e.members(tx, g, *r, limit, &mut h)?,
        Op::Rename(id, name) => {
            let code = match e.get(tx, id)? {
                None => 2,
                Some(old) if e.by_name(tx, &name_key(old.parent, name))?.is_some() => 0,
                Some(old) => {
                    e.update(
                        tx,
                        &old,
                        &Entry {
                            name: name.clone(),
                            ..old.clone()
                        },
                    )?;
                    append = Some(tx.append(journal, event(n, b'R', id))?);
                    1
                }
            };
            h.write(&[code]);
        }
        Op::Regroup(id, group, payload) => {
            let old = e
                .get(tx, id)?
                .ok_or(Error::Malformed("regroup target missing"))?;
            e.update(
                tx,
                &old,
                &Entry {
                    group: *group,
                    payload: payload.clone(),
                    ..old.clone()
                },
            )?;
            append = Some(tx.append(journal, event(n, b'G', id))?);
        }
        Op::Insert(row) => {
            let fresh = e.insert(tx, row)?;
            if fresh {
                append = Some(tx.append(journal, event(n, b'I', &row.id))?);
            }
            h.write(&[fresh as u8]);
        }
        Op::Remove(id) => {
            let old = e
                .get(tx, id)?
                .ok_or(Error::Malformed("remove target missing"))?;
            e.remove(tx, &old)?;
            append = Some(tx.append(journal, event(n, b'D', id))?);
        }
    }
    Ok((h.0, append))
}

/// One generated workload with the model's predictions, shared by every run.
struct Workload {
    key_len: Option<usize>,
    load: Vec<Entry>,
    ops: Vec<Op>,
    expected: Vec<u64>,
    journal: Vec<Vec<u8>>,
    loaded_events: usize,
    rows: Vec<Entry>,
    members: u64,
    tally: String,
}

impl Workload {
    fn new(c: &Config, key_len: Option<usize>) -> Self {
        let mut m = Model::new(c, key_len);
        let load: Vec<Entry> = (0..c.rows).map(|_| m.entry()).collect();
        for (i, e) in load.iter().enumerate() {
            m.add(e.clone());
            m.event(i as u64, b'L', &e.id);
        }
        let loaded_events = m.journal.len();
        let (mut ops, mut expected) = (Vec::new(), Vec::new());
        for n in 0..c.work {
            let op = m.generate();
            expected.push(m.apply(n as u64, &op, c.limit));
            ops.push(op);
        }
        let members = m.members.len() as u64;
        let tally = m
            .tally
            .iter()
            .map(|(k, n)| format!("{k}={n}"))
            .collect::<Vec<_>>()
            .join(";");
        let rows = m.rows.into_values().collect();
        Self {
            key_len,
            load,
            ops,
            expected,
            journal: m.journal,
            loaded_events,
            rows,
            members,
            tally,
        }
    }
}

/// Collected CSV lines and failed checks.
struct Report {
    lines: Vec<String>,
    failures: Vec<String>,
}

struct Run<'a> {
    report: &'a mut Report,
    prefix: String,
}

impl Run<'_> {
    fn phase(&mut self, name: &str, items: usize, nanos: Option<u128>, detail: &str) {
        let nanos = nanos.map_or(String::new(), |n| n.to_string());
        let detail = detail.replace([',', '\n'], ";");
        let line = format!("phase,{},{name},{items},{nanos},{detail}", self.prefix);
        self.report.lines.push(line);
    }
    fn check(&mut self, name: &str, ok: bool, detail: String) {
        let status = if ok { "ok" } else { "FAIL" };
        let detail = detail.replace([',', '\n'], ";");
        let line = format!("check,{},{name},,,{status} {detail}", self.prefix);
        if !ok {
            self.report.failures.push(line.clone());
        }
        self.report.lines.push(line);
    }
}

fn run<E: Engine>(c: &Config, w: &Workload, disk: bool, out: &mut Run<'_>) -> Result<()> {
    let mut options = Options::default();
    let durability = if disk {
        c.durability
    } else {
        Durability::Volatile
    };
    options.durability = Some(durability);
    let dir = if disk {
        let scratch = PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../target"));
        std::fs::create_dir_all(&scratch).map_err(Error::codec)?;
        let dir = tempfile::Builder::new()
            .prefix("records-")
            .tempdir_in(&scratch);
        Some(dir.map_err(Error::codec)?)
    } else {
        None
    };
    let path = dir.as_ref().map(|d| d.path().join("db"));
    let mut db: Database = match &path {
        Some(path) => options.create(path)?,
        None => options.memory()?,
    };

    let mut tx = db.write()?;
    let mut engine = E::create(&mut tx)?;
    let mut journal = tx.create_journal("journal")?;
    tx.commit_with(durability)?;

    // Commit, record each append's stamp, and return (sequence, commit nanos).
    let mut stamps = Vec::new();
    let mut commit = |tx: WriteTransaction, ords: Vec<u32>| -> Result<(u64, u128)> {
        let start = Instant::now();
        let receipt = tx.commit_with(durability)?;
        let nanos = start.elapsed().as_nanos();
        for o in ords {
            let stamp = receipt.stamp(o).ok_or(Error::Malformed("missing stamp"))?;
            stamps.push(stamp.encode());
        }
        Ok((receipt.sequence(), nanos))
    };

    let (start, mut committing, mut loaded_through) = (Instant::now(), 0, 0);
    for (n, chunk) in w.load.chunks(c.load_batch).enumerate() {
        let mut tx = db.write()?;
        let mut ords = Vec::new();
        for (i, e) in chunk.iter().enumerate() {
            if !engine.insert(&mut tx, e)? {
                return Err(Error::Malformed("duplicate generated id"));
            }
            let i = (n * c.load_batch + i) as u64;
            ords.push(tx.append(&journal, event(i, b'L', &e.id))?);
        }
        let (seq, nanos) = commit(tx, ords)?;
        (loaded_through, committing) = (seq, committing + nanos);
    }
    let staging = start.elapsed().as_nanos() - committing;
    out.phase("load_staging", w.load.len(), Some(staging), "");
    out.phase("load_commit", w.load.len(), Some(committing), "");
    let resume = if disk {
        Some(db.sync()?.encode())
    } else {
        None
    };

    let (start, mut committing) = (Instant::now(), 0);
    let mut results = Vec::with_capacity(w.ops.len());
    for (n, chunk) in w.ops.chunks(c.batch).enumerate() {
        let mut tx = db.write()?;
        let mut ords = Vec::new();
        for (i, op) in chunk.iter().enumerate() {
            let i = (n * c.batch + i) as u64;
            let (digest, ord) = execute(&engine, &mut tx, &journal, i, op, c.limit)?;
            results.push(digest);
            ords.extend(ord);
        }
        committing += commit(tx, ords)?.1;
    }
    let staging = start.elapsed().as_nanos() - committing;
    out.phase("operations_staging", w.ops.len(), Some(staging), &w.tally);
    out.phase("operations_commit", w.ops.len(), Some(committing), "");

    if let Some(path) = &path {
        let start = Instant::now();
        db.checkpoint()?;
        out.phase("checkpoint", 0, Some(start.elapsed().as_nanos()), "");
        drop((engine, journal));
        let start = Instant::now();
        drop(db);
        db = options.open(path)?;
        let tx = db.read()?;
        (engine, journal) = (E::open(&tx)?, tx.store("journal")?);
        out.phase("reopen", 0, Some(start.elapsed().as_nanos()), "");
    } else {
        out.phase("checkpoint", 0, None, "n/a memory");
        out.phase("reopen", 0, None, "n/a memory");
    }

    let tx = if disk { db.read_durable()? } else { db.read()? };
    let start = Instant::now();
    let (records, entries) = engine.verify(&tx)?;
    out.phase(
        "verify",
        records as usize,
        Some(start.elapsed().as_nanos()),
        "",
    );

    let want = (w.rows.len() as u64, w.rows.len() as u64 + w.members);
    out.check(
        "cardinality",
        (records, entries) == want,
        format!(
            "records={records} entries={entries} model_records={} model_entries={}",
            want.0, want.1
        ),
    );
    let wrong = results.iter().zip(&w.expected).position(|(a, b)| a != b);
    let detail = wrong.map_or(format!("{} results", results.len()), |i| {
        format!("first mismatch op {i}: {:?}", w.ops[i])
    });
    out.check(
        "results",
        wrong.is_none() && results.len() == w.expected.len(),
        detail,
    );
    let rows = engine.rows(&tx)?;
    out.check(
        "rows",
        rows == w.rows,
        format!("stored={} model={}", rows.len(), w.rows.len()),
    );

    let all = tx
        .cursor(&journal, Scan::all())?
        .collect::<alder::Result<Vec<_>>>()?;
    let keys: Vec<&[u8]> = all.iter().map(|(k, _)| &k[..]).collect();
    let ordered = keys.windows(2).all(|p| p[0] < p[1]);
    let stamped = keys.iter().copied().eq(stamps.iter().map(|s| &s[..]));
    let values = all.iter().map(|(_, v)| v).eq(w.journal.iter());
    out.check(
        "journal",
        ordered && stamped && values,
        format!(
            "entries={} ordered={ordered} stamped={stamped} values={values}",
            all.len()
        ),
    );

    let tail = match resume {
        Some(raw) => tx.since(&journal, alder::Position::decode(&raw)?)?,
        None => tx.cursor(&journal, Scan::range((loaded_through + 1).to_be_bytes()..))?,
    };
    let tail = tail.collect::<alder::Result<Vec<_>>>()?;
    let resumed = tail
        .iter()
        .map(|(_, v)| v)
        .eq(w.journal[w.loaded_events..].iter());
    let how = if disk {
        "saved Position across reopen"
    } else {
        "sequence bound; no durable position in memory"
    };
    out.check(
        "resume",
        resumed,
        format!("entries={} via {how}", tail.len()),
    );
    drop(tx);
    drop(db);
    dir.map_or(Ok(()), |d| d.close().map_err(Error::codec))
}

impl Config {
    const USAGE: &str = "rows=10000 work=10000 batch=1 load_batch=1000 seed=1 payload=48 \
limit=16 mode=disk|memory|both engine=both|core|alderec shape=normal|long durability=durable|process";

    fn parse(args: &[String]) -> std::result::Result<Self, String> {
        let mut c = Config {
            rows: 10_000,
            work: 10_000,
            batch: 1,
            load_batch: 1000,
            seed: 1,
            payload: 48,
            limit: 16,
            disk: true,
            memory: false,
            engines: vec!["core".into(), "alderec".into()],
            long: false,
            durability: Durability::Durable,
        };
        for arg in args {
            let (k, v) = arg
                .split_once('=')
                .ok_or(format!("expected name=value: {arg}"))?;
            let num = || v.parse::<usize>().map_err(|_| format!("bad number: {arg}"));
            match k {
                "rows" => c.rows = num()?,
                "work" => c.work = num()?,
                "batch" => c.batch = num()?.max(1),
                "load_batch" => c.load_batch = num()?.max(1),
                "seed" => c.seed = num()? as u64,
                "payload" => c.payload = num()?,
                "limit" => c.limit = num()?.max(1),
                "mode" if ["disk", "memory", "both"].contains(&v) => {
                    (c.disk, c.memory) = (v != "memory", v != "disk")
                }
                "engine" if v == "both" => {}
                "engine" if v == "core" || v == "alderec" => c.engines = vec![v.into()],
                "shape" if v == "normal" || v == "long" => c.long = v == "long",
                "durability" if v == "durable" => c.durability = Durability::Durable,
                "durability" if v == "process" => c.durability = Durability::Process,
                _ => {
                    return Err(format!(
                        "unknown argument {arg}; usage: records {}",
                        Self::USAGE
                    ));
                }
            }
        }
        Ok(c)
    }
}

fn qualify(c: &Config) -> Report {
    let mut report = Report {
        lines: vec![HEADER.into()],
        failures: Vec::new(),
    };
    let shapes: Vec<Option<usize>> = if c.long {
        LONG_KEYS.map(Some).to_vec()
    } else {
        vec![None]
    };
    let modes = [(true, c.disk), (false, c.memory)];
    for key_len in shapes {
        let w = Workload::new(c, key_len);
        for (disk, _) in modes.iter().filter(|m| m.1) {
            for engine in &c.engines {
                let durability = if *disk {
                    format!("{:?}", c.durability)
                } else {
                    "Volatile".into()
                };
                let prefix = format!(
                    "{engine},{},{},{},{},{},{},{},{}",
                    if *disk { "disk" } else { "memory" },
                    durability.to_lowercase(),
                    if key_len.is_some() { "long" } else { "normal" },
                    key_len.map_or("mixed".into(), |n| n.to_string()),
                    c.rows,
                    c.work,
                    c.batch,
                    c.seed
                );
                let mut out = Run {
                    report: &mut report,
                    prefix,
                };
                if let Some(n) = w.key_len {
                    let real = w
                        .load
                        .first()
                        .map_or(n, |e| 2 + name_key(e.parent, &e.name).len());
                    out.check("key_len", real == n, format!("core key bytes={real}"));
                }
                let result = match engine.as_str() {
                    "core" => run::<Core>(c, &w, *disk, &mut out),
                    _ => run::<Collection<Entry>>(c, &w, *disk, &mut out),
                };
                if let Err(e) = result {
                    out.check("run", false, format!("error: {e}"));
                }
            }
        }
    }
    report
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let config = match Config::parse(&args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let report = qualify(&config);
    for line in &report.lines {
        println!("{line}");
    }
    for failure in &report.failures {
        eprintln!("{failure}");
    }
    if report.failures.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(args: &[&str]) -> Config {
        Config::parse(&args.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn long_names_reach_requested_core_key_lengths() {
        for n in LONG_KEYS {
            let w = Workload::new(&config(&["rows=4", "work=0"]), Some(n));
            assert!(
                w.load
                    .iter()
                    .all(|e| 2 + name_key(e.parent, &e.name).len() == n)
            );
        }
    }

    #[test]
    fn engines_agree_with_the_model_in_memory() {
        let report = qualify(&config(&[
            "rows=300",
            "work=2000",
            "batch=7",
            "load_batch=64",
            "mode=memory",
        ]));
        assert!(report.failures.is_empty(), "{:#?}", report.failures);
        assert!(report.lines.iter().any(|l| l.contains("results,,,ok")));
    }

    #[test]
    fn engines_agree_across_disk_reopen_with_long_keys() {
        let report = qualify(&config(&[
            "rows=40",
            "work=200",
            "batch=3",
            "shape=long",
            "mode=both",
        ]));
        assert!(report.failures.is_empty(), "{:#?}", report.failures);
    }
}
