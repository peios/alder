//! A seeded run of everything the public interface offers beside
//! overlapped checkpoints, with the checkpoint on its thread, readers and
//! several writers at once, and power cuts in between. Expected rows come
//! from a model, never from the database.
use super::*;
use crate::campaign::Rng;
use crate::fault::{CrashPoint, Interruption};
use crate::{Durability, HeaderFlush, LogLayout, PageChecks};
use std::collections::HashMap;
use std::sync::RwLock;

/// For each key the length of its value and the byte that fills it.
type Model = BTreeMap<u32, (u32, u8)>;
type Found = Vec<(Vec<u8>, Vec<u8>)>;

const SHORT: u32 = 400;
const LONG: u32 = 150;
const EXACT: u32 = 6;
const BURST: u32 = 4 * 600;

fn key_bytes(id: u32) -> Vec<u8> {
    if id < SHORT {
        return id.to_be_bytes().to_vec();
    }
    let id = id - SHORT;
    if id < LONG {
        let mut key = vec![0xe0 + (id / 50) as u8; 800];
        key.extend_from_slice(&(id % 50).to_be_bytes());
        return key;
    }
    let id = id - LONG;
    if id < EXACT {
        // With the 16 bytes of the store these end at, or beside, the
        // length at which a key moves into a tree of its own.
        return vec![0xe0 + (id % 3) as u8; if id < 3 { 752 } else { 800 }];
    }
    let id = id - EXACT;
    let mut key = vec![0x50];
    key.extend_from_slice(&id.to_be_bytes());
    key
}

fn value(rng: &mut Rng, cap: usize) -> Option<(u32, u8)> {
    let byte = rng.below(250) as u8 + 1;
    let len = match rng.below(100) {
        0..15 => return None,
        15..55 => 20 + rng.below(180),
        55..80 => 300 + rng.below(1700),
        80..96 => 2500 + rng.below(6500),
        _ => 20_000 + rng.below(40_000),
    };
    Some((len.min(cap) as u32, byte))
}

/// A group that fits a clean tree under `budget`, whatever leaves its
/// rows fall on: each row may dirty a leaf of its own.
fn edits(rng: &mut Rng, budget: usize) -> Vec<(u32, Option<(u32, u8)>)> {
    let most = budget / (20 << 10);
    let count = match rng.below(20) {
        0 => most / 2 + rng.below(most / 2),
        _ => 1 + rng.below(10.min(most)),
    };
    let mut left = budget / 6;
    let mut out: BTreeMap<u32, Option<(u32, u8)>> = BTreeMap::new();
    for _ in 0..count {
        let id = match rng.below(10) {
            0..6 => rng.below(SHORT as usize) as u32,
            6..9 => SHORT + rng.below(LONG as usize) as u32,
            _ => SHORT + LONG + rng.below(EXACT as usize) as u32,
        };
        let v = value(rng, left.max(64));
        left = left.saturating_sub(v.map_or(0, |(len, _)| len as usize));
        out.insert(id, v);
    }
    out.into_iter().collect()
}

fn apply(model: &mut Model, edits: &[(u32, Option<(u32, u8)>)]) {
    for (id, v) in edits {
        match v {
            Some(v) => model.insert(*id, *v),
            None => model.remove(id),
        };
    }
}

fn expect(rows: Found, model: &Model, what: &str) {
    let wanted: BTreeMap<Vec<u8>, (u32, u8)> =
        model.iter().map(|(id, v)| (key_bytes(*id), *v)).collect();
    assert_eq!(rows.len(), wanted.len(), "{what}: number of rows");
    for (key, value) in rows {
        let (len, byte) = *wanted
            .get(&key)
            .unwrap_or_else(|| panic!("{what}: unexpected key of {} bytes", key.len()));
        assert!(
            value.len() == len as usize && value.iter().all(|b| *b == byte),
            "{what}: wrong value under a key of {} bytes",
            key.len()
        );
    }
}

fn scan(db: &Database, store: &Store) -> (u64, Found) {
    let view = db.read().unwrap();
    let rows = view.scan(store, Scan::all()).unwrap();
    (view.sequence(), rows.into_iter().collect())
}

fn survivors(rng: &mut Rng) -> Survivors {
    match rng.below(5) {
        0 => Survivors::Nothing,
        1 => Survivors::Everything,
        2 => Survivors::Newest,
        3 => Survivors::Sectors(rng.next()),
        _ => Survivors::Torn(rng.next()),
    }
}

fn run_seed(seed: u64, steps: usize) {
    let mut rng = Rng::new(seed);
    // Most calls that are not commits send the log back to its start by a
    // checkpoint of their own. Half the seeds make few of them, so that
    // overlapped checkpoints do it.
    let calm = rng.below(2) == 0;
    let dirty = [384 << 10, 768 << 10, 2 << 20][rng.below(3)];
    let options = Options {
        cache_bytes: [0, 96 << 10, 512 << 10][rng.below(3)],
        share_page_budget: rng.below(2) == 0,
        dirty_bytes: dirty,
        log_layout: Some([LogLayout::Compact, LogLayout::Extended][rng.below(2)]),
        page_checks: [PageChecks::OnOpen, PageChecks::OnRead][rng.below(2)],
        header_flush: [HeaderFlush::Both, HeaderFlush::Deferred][rng.below(2)],
        log_file_bytes: crate::storage::LOG_START
            + [768 << 10, 3 << 20, 64 << 20][rng.below(3)] as u64,
        ..Options::default()
    };
    let pause = Duration::from_micros([0, 300, 3000][rng.below(3)]);
    eprintln!("seed {seed}: {options:?} pause {pause:?}");
    let device = FaultDevice::new(Image::empty());
    let threaded = Arc::new(Threaded {
        inner: device.clone(),
        pause,
        gate: Gate::default(),
    });
    let db = Database::from_device(options.clone(), Some((threaded, true))).unwrap();
    let store = db.create_store("rows").unwrap();
    db.overlapped_checkpoints(true).unwrap();
    let mut overlap = true;
    let mut model = Model::new();
    let snapshots: Arc<RwLock<HashMap<u64, Arc<Model>>>> = Arc::default();
    let mut seq = db.stats().sequence;
    snapshots
        .write()
        .unwrap()
        .insert(seq, Arc::new(model.clone()));
    let mut durable = seq;
    let stop = Arc::new(AtomicBool::new(false));
    let checked = Arc::new(AtomicU64::new(0));
    let readers: Vec<_> = (0..2u64)
        .map(|r| {
            let (db, store) = (db.clone(), store.clone());
            let (stop, snapshots, checked) = (stop.clone(), snapshots.clone(), checked.clone());
            thread::spawn(move || {
                let mut rng = Rng::new(seed ^ ((r + 1) * 0x5555));
                while !stop.load(Relaxed) {
                    let view = if rng.below(4) == 0 {
                        db.read_durable().unwrap()
                    } else {
                        db.read().unwrap()
                    };
                    let at = view.sequence();
                    for round in 0..1 + rng.below(3) {
                        if round != 0 {
                            thread::sleep(Duration::from_millis(rng.below(12) as u64));
                        }
                        let rows = view.scan(&store, Scan::all()).unwrap();
                        let model = snapshots.read().unwrap().get(&at).cloned();
                        if let Some(model) = model {
                            expect(rows.into_iter().collect(), &model, &format!("view {at}"));
                            checked.fetch_add(1, Relaxed);
                        }
                    }
                }
            })
        })
        .collect();

    // Views that stay open for a while on this thread, across whatever
    // else happens, and the last sequence before the last publication.
    let mut kept: Vec<(crate::ReadTransaction, Model)> = Vec::new();
    let mut boundary = 0;
    let (mut published, mut refused) = (0, 0);
    let mut budget = dirty;
    let (mut flights, mut flying, mut recoveries) = (0, false, 0);
    let mut burst = 0u32;
    let recover = |seq: u64, durable: u64, rng: &mut Rng, step: usize| {
        let cut = survivors(rng);
        let mut image = device.image().after_power_loss(cut);
        let mut survivors = format!("{cut:?}");
        // The power fails again at any point of the recovery.
        for _ in 0..rng.below(3) {
            let reopened = FaultDevice::new(image);
            let db =
                Database::from_device(options.clone(), Some((Arc::new(reopened.clone()), false)))
                    .unwrap_or_else(|e| panic!("seed {seed} step {step} {survivors}: open: {e}"));
            let point = CrashPoint {
                cut: rng.below(reopened.position() + 1),
                interruption: Interruption::Power(self::survivors(rng)),
            };
            image = reopened.trace().replay(point);
            drop(db);
            survivors = format!("{survivors}, {point:?}");
        }
        let reopened = Arc::new(FaultDevice::new(image));
        let again = Database::from_device(options.clone(), Some((reopened, false)))
            .unwrap_or_else(|e| panic!("seed {seed} step {step} {survivors}: open: {e}"));
        again
            .verify()
            .unwrap_or_else(|e| panic!("seed {seed} step {step} {survivors}: verify: {e}"));
        let (found, rows) = scan(&again, &again.store("rows").unwrap());
        assert!(
            (durable..=seq).contains(&found),
            "seed {seed} step {step} {survivors}: recovered {found}, promised {durable}, last {seq}"
        );
        let wanted = snapshots.read().unwrap().get(&found).cloned().unwrap();
        expect(
            rows,
            &wanted,
            &format!("seed {seed} step {step} {survivors} at {found}"),
        );
    };
    for step in 0..steps {
        let op = if calm && rng.below(12) != 0 {
            rng.below(70)
        } else {
            rng.below(100)
        };
        let label = format!("seed {seed} step {step} op {op}");
        match op {
            0..70 => {
                let list = edits(&mut rng, dirty / 4 * 3);
                let level = match rng.below(20) {
                    0..12 => Durability::Durable,
                    12..17 => Durability::Process,
                    _ => Durability::Volatile,
                };
                let mut tx = db.write().unwrap();
                for (id, v) in &list {
                    match v {
                        Some((len, byte)) => tx
                            .put(&store, key_bytes(*id), vec![*byte; *len as usize])
                            .unwrap(),
                        None => tx.remove(&store, key_bytes(*id)).unwrap(),
                    };
                }
                apply(&mut model, &list);
                snapshots
                    .write()
                    .unwrap()
                    .insert(seq + 1, Arc::new(model.clone()));
                let receipt = tx
                    .commit_with(level)
                    .unwrap_or_else(|e| panic!("{label}: commit: {e}"));
                seq += 1;
                assert_eq!(receipt.sequence(), seq, "{label}");
                if receipt.durability() == Durability::Durable {
                    durable = seq;
                }
            }
            70..74 => {
                db.checkpoint().unwrap_or_else(|e| panic!("{label}: {e}"));
                durable = seq;
            }
            74..78 => {
                db.sync().unwrap_or_else(|e| panic!("{label}: {e}"));
                durable = seq;
            }
            78..81 => db.verify().unwrap_or_else(|e| panic!("{label}: {e}")),
            81..83 => {
                db.trim_files().unwrap_or_else(|e| panic!("{label}: {e}"));
                durable = seq;
            }
            83..85 => {
                db.compact_files()
                    .unwrap_or_else(|e| panic!("{label}: {e}"));
                durable = seq;
            }
            85..88 => {
                budget = if budget == dirty {
                    dirty / 4 * 3
                } else {
                    dirty
                };
                let target = MemoryBudget {
                    dirty_bytes: budget,
                    share_page_budget: rng.below(2) == 0,
                    ..db.stats().budget
                };
                match db.set_memory_budget(target) {
                    Ok(()) | Err(Error::Pressure(_)) => (),
                    Err(e) => panic!("{label}: {e}"),
                }
                budget = db.stats().budget.dirty_bytes;
            }
            88..90 => {
                overlap = !overlap;
                db.overlapped_checkpoints(overlap).unwrap();
            }
            90..93 => {
                let reserve = SpaceReserve {
                    data_bytes: (rng.below(40) as u64) << 12,
                    log_bytes: (rng.below(60) as u64) << 12,
                };
                match db.set_space_reserve(reserve) {
                    Ok(()) | Err(Error::Pressure(_) | Error::Limit(_)) => (),
                    Err(e) => panic!("{label}: {e}"),
                }
            }
            93..95 => {
                let mut tx = if rng.below(2) == 0 {
                    db.maintenance(MaintenanceOptions::default())
                } else {
                    db.repack(MaintenanceOptions::default())
                }
                .unwrap_or_else(|e| panic!("{label}: {e}"));
                durable = seq;
                if rng.below(3) == 0 {
                    tx.put(&store, [0xff; 9], [1; 300]).unwrap();
                    tx.stage().unwrap_or_else(|e| panic!("{label}: stage: {e}"));
                    continue;
                }
                let mut next = model.clone();
                for _ in 0..1 + rng.below(3) {
                    let list = edits(&mut rng, dirty / 4 * 3);
                    for (id, v) in &list {
                        match v {
                            Some((len, byte)) => tx
                                .put(&store, key_bytes(*id), vec![*byte; *len as usize])
                                .unwrap(),
                            None => tx.remove(&store, key_bytes(*id)).unwrap(),
                        };
                    }
                    apply(&mut next, &list);
                    tx.stage().unwrap_or_else(|e| panic!("{label}: stage: {e}"));
                }
                snapshots
                    .write()
                    .unwrap()
                    .insert(seq + 1, Arc::new(next.clone()));
                // A reader thread lets go of an old view by itself. Those
                // of this thread have to be dropped.
                while let Err(e) = tx.publish() {
                    assert!(matches!(e, Error::Busy), "{label}: publish: {e}");
                    refused += 1;
                    kept.retain(|(view, _)| view.sequence() > boundary);
                    thread::sleep(Duration::from_millis(1));
                }
                boundary = seq;
                published += 1;
                model = next;
                seq += 1;
                durable = seq;
            }
            95..97 => {
                // Four writers at once, each with a group wide enough for
                // the others to help with. Their keys are disjoint, so the
                // rows after all four do not depend on their order.
                burst += 1;
                let base = SHORT + LONG + EXACT;
                let writers: Vec<_> = (0..4u32)
                    .map(|w| {
                        let (db, store) = (db.clone(), store.clone());
                        let tag = (burst % 250) as u8 + 1;
                        thread::spawn(move || {
                            let mut tx = db.write().unwrap();
                            for i in 0..600u32 {
                                let id = base + w * 600 + i;
                                tx.put(&store, key_bytes(id), vec![tag; 40 + (i % 60) as usize])
                                    .unwrap();
                            }
                            tx.commit().unwrap().sequence()
                        })
                    })
                    .collect();
                for writer in writers {
                    writer
                        .join()
                        .unwrap_or_else(|_| panic!("{label}: a writer of the burst"));
                }
                let tag = (burst % 250) as u8 + 1;
                for id in 0..BURST {
                    model.insert(base + id, (40 + (id % 600 % 60), tag));
                }
                seq += 4;
                assert_eq!(db.stats().sequence, seq, "{label}");
                snapshots
                    .write()
                    .unwrap()
                    .insert(seq, Arc::new(model.clone()));
                durable = seq;
            }
            _ => {
                recover(seq, durable, &mut rng, step);
                recoveries += 1;
            }
        }
        let now = {
            let writer = db.inner.lock_writer().unwrap();
            writer.as_ref().unwrap().in_flight()
        };
        flights += usize::from(now && !flying);
        flying = now;
        if step % 7 == 0 && kept.len() < 3 {
            kept.push((db.read().unwrap(), model.clone()));
        } else if !kept.is_empty() && rng.below(12) == 0 {
            let (view, model) = kept.swap_remove(rng.below(kept.len()));
            let rows = view.scan(&store, Scan::all()).unwrap();
            let what = format!("{label}: kept view {}", view.sequence());
            expect(rows.into_iter().collect(), &model, &what);
        }
        if step % 23 == 0 {
            recover(seq, durable, &mut rng, step);
            recoveries += 1;
        }
        assert!(!db.stats().stopped, "{label}: stopped");
    }
    for (view, model) in kept {
        let rows = view.scan(&store, Scan::all()).unwrap();
        expect(rows.into_iter().collect(), &model, "a kept view");
    }
    stop.store(true, Relaxed);
    readers.into_iter().for_each(|r| r.join().unwrap());
    let (found, rows) = scan(&db, &store);
    assert_eq!(found, seq);
    expect(rows, &model, "at the end");
    db.verify().unwrap();
    recover(seq, durable, &mut rng, steps);
    eprintln!(
        "seed {seed}: {steps} steps, {flights} flights seen, {published} publications, {refused} refused, \
         {recoveries} recoveries, {} views checked",
        checked.load(Relaxed)
    );
}

/// `ALDER_SEED` chooses the run.
#[test]
#[ignore = "seeded run of the public interface for the endurance kit"]
fn everything_beside_overlapped_checkpoints() {
    let seed = std::env::var("ALDER_SEED")
        .map(|raw| raw.parse().expect("numeric ALDER_SEED"))
        .unwrap_or(1);
    run_seed(seed, 600);
}
