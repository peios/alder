//! Read progress while storage is slow (UND-41, audit F2 and F3).
//!
//! A test device holds one chosen reader inside a real data-block read. While it is held,
//! unrelated work must finish, racing commits must not change what the held reader returns,
//! and checkpoints may reuse the blocks it was reading. The compaction test
//! takes a physical pin directly to span the second root switch.
//!
//! Waits are bounded: the main thread touches the database only through helper threads and
//! channels while a reader is held, and the hold is released on drop, so a failure ends in a
//! message rather than a hang. Elapsed time is never asserted.

mod prefetch;

use crate::device::{Device, FileId};
use crate::fault::{FaultDevice, Image, Interruption, Plan as Cuts};
use crate::{
    Database, Durability, Durability::Volatile, Error, Options, Receipt, Result, Row, Scan, Store,
    WriteTransaction,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::{Scope, scope, sleep};
use std::time::{Duration, Instant};

/// How long work that must not depend on the held reader may take.
const SAFETY: Duration = Duration::from_secs(5);
/// Last resort inside the device, in case a test loses its release handle.
const BACKSTOP: Duration = Duration::from_secs(30);
/// Quiet period after which the checkpoint churn is assumed to wait for the reader.
const STALL: Duration = Duration::from_millis(300);
const ROWS: u32 = 2000;
const CACHE: usize = 8 << 20;
const BIG: &[u8] = b"key001500~big";

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
type Edits = Vec<(Vec<u8>, Option<Vec<u8>>)>;

thread_local! {
    /// Number of further data reads this thread may make before it is held.
    static ARM: Cell<Option<usize>> = const { Cell::new(None) };
    static HOLD_SYNC: Cell<bool> = const { Cell::new(false) };
    static PANIC_SYNC: Cell<bool> = const { Cell::new(false) };
    static FAIL_READ: Cell<bool> = const { Cell::new(false) };
    /// Data reads made by this thread.
    static SEEN: Cell<usize> = const { Cell::new(0) };
}

/// Holds an armed thread at a data read until released, before the bytes are read,
/// so a released reader sees whatever the block holds by then.
struct Trap {
    inner: FaultDevice,
    entered: Mutex<Option<Sender<u64>>>,
    release: Mutex<Option<Receiver<()>>>,
    held: Mutex<Option<u64>>,
    /// A data write overlapped the held block while it was held. Coverage only.
    overwritten: AtomicBool,
}

impl Trap {
    /// One hold: a receiver for the held offset and the release handle (drop to release).
    fn episode(&self) -> (Receiver<u64>, Sender<()>) {
        let ((etx, erx), (rtx, rrx)) = (channel(), channel());
        *self.entered.lock().unwrap() = Some(etx);
        *self.release.lock().unwrap() = Some(rrx);
        (erx, rtx)
    }
    fn hold(&self, at: u64) {
        *self.held.lock().unwrap() = Some(at);
        if let Some(tx) = self.entered.lock().unwrap().take() {
            let _ = tx.send(at);
        }
        if let Some(rx) = self.release.lock().unwrap().take() {
            let _ = rx.recv_timeout(BACKSTOP);
        }
        *self.held.lock().unwrap() = None;
    }
}

impl Device for Trap {
    fn len(&self, f: FileId) -> io::Result<u64> {
        self.inner.len(f)
    }
    fn read(&self, f: FileId, o: u64, b: &mut [u8]) -> io::Result<()> {
        if f == FileId::Data {
            SEEN.set(SEEN.get() + 1);
            if FAIL_READ.replace(false) {
                return Err(io::Error::other("injected read failure"));
            }
            match ARM.get() {
                Some(0) => {
                    ARM.set(None);
                    self.hold(o)
                }
                Some(n) => ARM.set(Some(n - 1)),
                None => (),
            }
        }
        self.inner.read(f, o, b)
    }
    fn write(&self, f: FileId, o: u64, b: &[u8]) -> io::Result<()> {
        let held = *self.held.lock().unwrap();
        if f == FileId::Data && held.is_some_and(|h| h < o + b.len() as u64 && o < h + 4096) {
            self.overwritten.store(true, Relaxed);
        }
        self.inner.write(f, o, b)
    }
    fn grow(&self, f: FileId, m: u64) -> io::Result<()> {
        self.inner.grow(f, m)
    }
    fn recover_length(&self, f: FileId, t: u64) -> io::Result<()> {
        self.inner.recover_length(f, t)
    }
    fn sync(&self, f: FileId) -> io::Result<()> {
        if f == FileId::Log && HOLD_SYNC.replace(false) {
            self.hold(0);
        }
        assert!(!PANIC_SYNC.replace(false), "injected publisher panic");
        self.inner.sync(f)
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}
fn val(i: u32, generation: u32) -> Vec<u8> {
    let mut v = format!("{generation}/{i}/").into_bytes();
    v.resize(100, b'.');
    v
}
/// About six overflow blocks.
fn big(generation: u8) -> Vec<u8> {
    (0..24_000u32).map(|i| i as u8 ^ generation).collect()
}
fn put(k: Vec<u8>, v: Vec<u8>) -> (Vec<u8>, Option<Vec<u8>>) {
    (k, Some(v))
}

/// A checkpointed store of `ROWS` small rows and one overflow value.
fn fixture(options: Options) -> (Database, Arc<Trap>, Store, Model) {
    let dev = Arc::new(Trap {
        inner: FaultDevice::new(Image::empty()),
        entered: Mutex::default(),
        release: Mutex::default(),
        held: Mutex::default(),
        overwritten: AtomicBool::new(false),
    });
    let db = Database::from_device(options, Some((dev.clone() as Arc<dyn Device>, true))).unwrap();
    let mut model = Model::new();
    let mut tx = db.write().unwrap();
    let s = tx.create_store("s").unwrap();
    let mut seed: Edits = (0..ROWS).map(|i| put(key(i), val(i, 0))).collect();
    seed.push(put(BIG.to_vec(), big(0)));
    stage(&mut tx, &s, &seed).unwrap();
    tx.commit().unwrap();
    update(&mut model, &seed);
    db.checkpoint().unwrap();
    (db, dev, s, model)
}
fn cached() -> Options {
    Options {
        cache_bytes: CACHE,
        ..Options::default()
    }
}

/// Evicts every clean page, then warms only the path to an unrelated key.
fn cold(db: &Database, s: &Store) {
    db.resize_cache(0);
    db.resize_cache(CACHE);
    db.read().unwrap().get(s, key(1900)).unwrap();
}

fn stage(tx: &mut WriteTransaction, s: &Store, edits: &Edits) -> Result<()> {
    for (k, v) in edits {
        match v {
            Some(v) => tx.put(s, k, v)?,
            None => tx.remove(s, k)?,
        }
    }
    Ok(())
}
fn commit(db: &Database, s: &Store, edits: &Edits) -> Result<Receipt> {
    let mut tx = db.write()?;
    stage(&mut tx, s, edits)?;
    tx.commit_with(Volatile)
}
fn update(model: &mut Model, edits: &Edits) {
    for (k, v) in edits {
        match v {
            Some(v) => model.insert(k.clone(), v.clone()),
            None => model.remove(k),
        };
    }
}

/// Runs `f` on a scoped thread and returns a receiver for its result.
fn bg<'s, T: Send + 's>(sc: &'s Scope<'s, '_>, f: impl FnOnce() -> T + Send + 's) -> Receiver<T> {
    let (tx, rx) = channel();
    sc.spawn(move || {
        let _ = tx.send(f());
    });
    rx
}
fn within<T>(rx: &Receiver<T>, wait: Duration, what: &str) -> std::result::Result<T, String> {
    rx.recv_timeout(wait)
        .map_err(|_| format!("{what} did not finish within {wait:?}"))
}

#[test]
fn trimming_during_a_flush_cancels_the_cache_loan() {
    for tight in [false, true] {
        let mut options = cached();
        options.share_page_budget = true;
        if tight {
            options.history_bytes = 0;
        }
        let (db, dev, s, _) = fixture(options);
        let mut tx = db.write().unwrap();
        tx.put(&s, key(1200), big(1)).unwrap();
        assert!(db.stats().cache_limit > CACHE);
        let db = &db;
        scope(|sc| {
            let (entered, release) = dev.episode();
            let writer = bg(sc, move || {
                HOLD_SYNC.set(true);
                tx.commit()
            });
            within(&entered, SAFETY, "flush before publication").unwrap();
            let sample = within(&bg(sc, || db.trim(0)), SAFETY, "cancel loan");
            drop(release);
            within(&writer, SAFETY, "publication after trim")
                .unwrap()
                .unwrap();
            let sample = sample.unwrap().unwrap();
            assert_eq!(sample.admission_paused, tight);
            assert_eq!(sample.cache_limit, 0);
        });
        db.checkpoint().unwrap();
        assert_eq!(db.read().unwrap().get(&s, key(1200)).unwrap(), Some(big(1)));
        assert_eq!(db.inner.pager.frames(), 0);
        assert_eq!(db.stats().cache_bytes, 0);
    }
}

#[test]
fn a_panic_during_an_explicit_sync_stops_new_reads_too() {
    let (db, _, s, _) = fixture(cached());
    commit(&db, &s, &vec![put(key(900), val(900, 1))]).unwrap();
    let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        PANIC_SYNC.set(true);
        db.sync()
    }));
    assert!(attempt.is_err());
    assert!(db.stats().stopped);
    assert!(matches!(db.read(), Err(Error::Stopped)));
    assert!(matches!(db.sync(), Err(Error::Stopped)));
}

#[test]
fn a_publisher_panic_leaves_diagnostics_and_a_stopped_instance() {
    let (db, _, s, _) = fixture(cached());
    let mut tx = db.write().unwrap();
    tx.put(&s, key(800), b"during sync").unwrap();
    let read = db.read().unwrap();
    let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        PANIC_SYNC.set(true);
        tx.commit()
    }));
    assert!(attempt.is_err());
    let stats = db.stats();
    assert!(stats.stopped && !stats.publishing);
    assert_eq!(stats.active_writers, 0);
    assert!(matches!(db.write(), Err(Error::Stopped)));
    assert!(matches!(db.read(), Err(Error::Stopped)));
    assert!(matches!(read.get(&s, key(800)), Err(Error::Stopped)));
    assert!(matches!(db.checkpoint(), Err(Error::Stopped)));
    assert!(matches!(db.sync(), Err(Error::Stopped)));
    assert!(matches!(
        db.set_memory_budget(stats.budget),
        Err(Error::Stopped)
    ));
    assert!(matches!(
        db.set_space_reserve(stats.space_reserve),
        Err(Error::Stopped)
    ));
    assert!(matches!(db.verify(), Err(Error::Stopped)));
}

#[test]
fn a_tight_history_reservation_only_pauses_new_views() {
    let (db, dev, s, _) = fixture(Options {
        history_bytes: 512,
        ..cached()
    });
    let held = db.read().unwrap();
    let mut tx = db.write().unwrap();
    tx.put(&s, key(1200), big(1)).unwrap();
    tx.commit().unwrap();
    // A late registration would need the large value. The existing
    // reader only needs the small original, already held in history.
    let (db, s) = (&db, &s);
    scope(|sc| {
        let (entered, release) = dev.episode();
        let writer = bg(sc, move || {
            HOLD_SYNC.set(true);
            commit(db, s, &vec![put(key(1200), val(1200, 2))])
        });
        within(&entered, SAFETY, "commit flush").unwrap();
        let reader = bg(sc, move || held.get(s, key(1200)));
        let (start, started) = channel();
        let late = bg(sc, move || {
            start.send(()).unwrap();
            db.read().and_then(|v| v.get(s, key(1200)))
        });
        within(&started, SAFETY, "reader startup").unwrap();
        let old = within(&reader, SAFETY, "existing reader during flush");
        let stats = within(&bg(sc, || db.stats()), SAFETY, "stats during slow sync");
        drop(release);
        let receipt = within(&writer, SAFETY, "tight publication")
            .unwrap()
            .unwrap();
        assert_eq!(receipt.durability(), crate::Durability::Durable);
        assert_eq!(old.unwrap().unwrap(), Some(val(1200, 0)));
        assert_eq!(
            within(&late, SAFETY, "late reader").unwrap().unwrap(),
            Some(val(1200, 2))
        );
        let stats = stats.unwrap();
        assert!(stats.admission_paused && stats.publishing);
        assert_eq!(stats.sequence + 1, receipt.sequence());
        assert_eq!(stats.active_writers, 1);
    });
}

#[test]
fn tight_publication_admits_waiters_before_the_next_leader() {
    for panic in [false, true] {
        let (db, dev, s, _) = fixture(Options {
            history_bytes: 4096,
            group_size: 1,
            ..cached()
        });
        let mut next = db.write().unwrap();
        next.put(&s, key(1201), b"next").unwrap();
        let mut tx = db.write().unwrap();
        tx.put(&s, key(1200), big(1)).unwrap();
        let base = tx.commit().unwrap().sequence();
        let mut tx = db.write().unwrap();
        tx.put(&s, key(1200), b"first").unwrap();
        let db = &db;
        scope(|sc| {
            let (entered, release) = dev.episode();
            let current = bg(sc, move || {
                HOLD_SYNC.set(true);
                PANIC_SYNC.set(panic);
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tx.commit()))
            });
            within(&entered, SAFETY, "paused commit").unwrap();
            let later = bg(sc, move || next.commit());
            let readers = [
                bg(sc, || db.read().map(|v| v.sequence())),
                bg(sc, || db.read_durable().map(|v| v.sequence())),
                bg(sc, || db.write().map(|v| v.sequence())),
            ];
            let deadline = Instant::now() + SAFETY;
            while db.inner.queue.waiting_views() < 3 || db.stats().queued_writers == 0 {
                assert!(Instant::now() < deadline, "callers failed to queue");
                std::thread::yield_now();
            }
            drop(release);
            let first = within(&current, SAFETY, "first writer").unwrap();
            let second = within(&later, SAFETY, "queued writer").unwrap();
            for rx in readers {
                let result = within(&rx, SAFETY, "queued view").unwrap();
                if panic {
                    assert!(matches!(result, Err(Error::Stopped)));
                } else {
                    assert_eq!(result.unwrap(), base + 1);
                }
            }
            if panic {
                assert!(first.is_err());
                assert!(matches!(second, Err(Error::Indeterminate(_))));
                assert!(db.stats().stopped);
            } else {
                assert_eq!(first.unwrap().unwrap().sequence(), base + 1);
                assert_eq!(second.unwrap().sequence(), base + 2);
            }
            assert_eq!(db.inner.queue.waiting_views(), 0);
        });
    }
}

#[test]
fn expired_drain_admits_reads_while_an_unrelated_sync_is_still_held() {
    let (db, dev, store, _) = fixture(cached());
    commit(&db, &store, &vec![put(key(900), b"visible".to_vec())]).unwrap();
    let db = &db;
    let end = Instant::now() + Duration::from_millis(400);
    let mut turn = db.write_exclusive_until(end).unwrap();
    turn.put(&store, key(900), b"expired").unwrap();
    scope(|sc| {
        let (entered, release) = dev.episode();
        let syncing = bg(sc, || {
            HOLD_SYNC.set(true);
            db.sync()
        });
        within(&entered, SAFETY, "held sync").unwrap();
        let publishing = bg(sc, move || turn.commit_after_readers());
        // Wait for the commit to queue behind sync. Calling stats() or
        // opening a writer after the deadline would expire the turn for us.
        while !db.inner.queue.status().0 {
            assert!(Instant::now() < end, "exclusive commit never queued");
            std::thread::yield_now();
        }
        assert!(matches!(db.read(), Err(Error::Busy)));
        sleep(end.saturating_duration_since(Instant::now()) + Duration::from_millis(1));
        let read = within(&bg(sc, || db.read()), SAFETY, "reader after expiry").unwrap();
        drop(release);
        within(&syncing, SAFETY, "released sync").unwrap().unwrap();
        assert!(matches!(
            within(&publishing, SAFETY, "expired turn").unwrap(),
            Err(Error::Expired)
        ));
        assert_eq!(
            read.unwrap().get(&store, key(900)).unwrap().unwrap(),
            b"visible"
        );
    });
}

#[test]
fn exclusive_turn_waits_for_an_expired_writer_already_past_validation() {
    let (db, dev, s, _) = fixture(cached());
    let (db, s) = (&db, &s);
    let expires = Instant::now() + Duration::from_millis(250);
    let mut prior = db.write_exclusive_until(expires).unwrap();
    prior.put(s, key(800), b"after").unwrap();
    scope(|sc| {
        let (entered, release) = dev.episode();
        let in_flight = bg(sc, move || {
            HOLD_SYNC.set(true);
            prior.commit()
        });
        within(&entered, SAFETY, "commit at flush").unwrap();
        sleep(expires.saturating_duration_since(Instant::now()) + Duration::from_millis(1));
        let blocked = bg(sc, || {
            db.write_exclusive_until(Instant::now() + Duration::from_millis(10))
        });
        let refusal = within(&blocked, SAFETY, "turn timeout");
        drop(release);
        let receipt = within(&in_flight, SAFETY, "prior publication")
            .unwrap()
            .unwrap();
        assert!(matches!(refusal.unwrap(), Err(Error::Busy)));
        let turn = db.write_exclusive_until(Instant::now() + SAFETY).unwrap();
        assert_eq!(turn.sequence(), receipt.sequence());
        assert_eq!(turn.get(s, key(800)).unwrap().unwrap(), b"after");
    });
}

#[test]
fn stats_report_a_queue_when_the_publisher_is_waiting_for_io() {
    let (db, dev, s, _) = fixture(cached());
    let held = db.read().unwrap();
    let (db, s) = (&db, &s);
    scope(|sc| {
        let (entered, release) = dev.episode();
        let writer = bg(sc, move || {
            HOLD_SYNC.set(true);
            let mut tx = db.write()?;
            tx.put(s, key(800), b"first")?;
            tx.commit()
        });
        within(&entered, SAFETY, "publisher at flush").unwrap();
        let follower = bg(sc, move || commit(db, s, &vec![put(key(900), val(900, 1))]));
        let report = bg(sc, move || {
            let start = std::time::Instant::now();
            loop {
                let stats = db.stats();
                if stats.queued_writers > 0 || start.elapsed() > SAFETY {
                    return stats;
                }
                std::thread::yield_now();
            }
        });
        let status = within(&report, SAFETY, "stats during a queued commit");
        drop(release);
        let first = within(&writer, SAFETY, "first writer").unwrap().unwrap();
        let last = within(&follower, SAFETY, "queued writer").unwrap().unwrap();
        let stats = status.unwrap();
        assert!(stats.publishing && !stats.admission_paused);
        assert_eq!(stats.queued_writers, 1);
        assert!(stats.oldest_queued_for.is_some());
        assert_eq!(stats.active_writers, 2);
        assert_eq!(stats.active_views, 3);
        assert_eq!(stats.oldest_view, Some(held.sequence()));
        assert!(!stats.oldest_lease.unwrap().writer);
        assert_eq!(stats.sequence + 1, first.sequence());
        let completed = db.stats();
        assert_eq!(completed.sequence, last.sequence());
        assert_eq!(completed.active_views, 1);
        assert_eq!(completed.queued_writers, 0);
        assert!(!completed.publishing);
        assert!(completed.oldest_queued_for.is_none());
    });
}

#[test]
fn unrelated_work_completes_while_a_read_waits_for_storage() {
    let (db, dev, s, _) = fixture(cached());
    let view = db.read().unwrap();
    cold(&db, &s);
    let (db, s, dev) = (&db, &s, &dev);
    scope(|sc| {
        let (entered, release) = dev.episode();
        let reader = bg(sc, move || {
            ARM.set(Some(0));
            view.get(s, key(1200))
        });
        let held = within(&entered, SAFETY, "the reader's data read");
        let edit = vec![put(key(10), val(10, 1))];
        let wrote = bg(sc, move || commit(db, s, &edit));
        let read = bg(sc, move || {
            SEEN.set(0);
            let got = db.read().and_then(|v| v.get(s, key(1900)));
            (got, SEEN.get())
        });
        let wrote = within(&wrote, SAFETY, "a volatile unrelated commit");
        let read = within(&read, SAFETY, "a resident unrelated read");
        drop(release);
        let got = within(&reader, SAFETY, "the released reader").unwrap();
        held.unwrap();
        wrote.unwrap().unwrap();
        let (read, reads) = read.unwrap();
        assert_eq!(read.unwrap(), Some(val(1900, 0)));
        assert_eq!(reads, 0, "the unrelated read was not resident");
        assert_eq!(got.unwrap(), Some(val(1200, 0)));
    });
    assert!(!db.stats().stopped);
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Point,
    Overflow,
    Scan,
}
/// `Io` holds inside a data read. `BeforeRead` holds the same reader before it starts: a
/// control that runs the same race and assertions without depending on read progress.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Hold {
    Io,
    BeforeRead,
}

struct Plan {
    /// Committed after the reader's snapshot and checkpointed, so the read meets history.
    history: Edits,
    /// The reader's own uncommitted edits.
    pending: Edits,
    /// Two commits made while the reader is held.
    race: [Edits; 2],
    range: (Vec<u8>, Vec<u8>),
}

fn plan(shape: Shape) -> Plan {
    let run = |a: u32, b: u32, step: usize, g: u32| -> Edits {
        (a..b)
            .step_by(step)
            .map(|i| put(key(i), val(i, g)))
            .collect()
    };
    let tag = |i: u32, t: &str| [key(i), t.as_bytes().to_vec()].concat();
    match shape {
        Shape::Point => Plan {
            history: vec![put(key(1199), val(1199, 1)), (key(1201), None)],
            pending: vec![put(key(1202), val(1202, 9))],
            race: [
                vec![put(key(1200), val(1200, 2)), (key(1198), None)],
                run(1200, 1201, 1, 3),
            ],
            range: (key(1200), key(1201)),
        },
        Shape::Overflow => Plan {
            history: vec![put(key(1499), val(1499, 1))],
            pending: vec![put(key(1501), val(1501, 9))],
            race: [vec![put(BIG.to_vec(), big(2))], vec![(BIG.to_vec(), None)]],
            range: (BIG.to_vec(), key(1501)),
        },
        Shape::Scan => Plan {
            history: [
                run(100, 700, 50, 1),
                vec![(key(450), None), put(tag(300, "h"), val(300, 1))],
            ]
            .concat(),
            pending: vec![
                put(key(150), val(150, 9)),
                (key(160), None),
                put(tag(500, "p"), val(500, 9)),
            ],
            race: [
                [
                    run(100, 700, 37, 2),
                    vec![(key(333), None), put(tag(600, "r"), val(600, 2))],
                ]
                .concat(),
                [
                    run(101, 700, 23, 3),
                    vec![(key(650), None), (tag(300, "h"), None)],
                ]
                .concat(),
            ],
            range: (key(100), key(700)),
        },
    }
}

fn snapshot_survives_racing_commits(shape: Shape, hold: Hold) {
    let (db, dev, s, mut model) = fixture(cached());
    let plan = plan(shape);
    let mut t = db.write().unwrap();
    stage(&mut t, &s, &plan.pending).unwrap();
    let mut expected = model.clone();
    update(&mut expected, &plan.pending);
    let expected: Vec<Row> = expected
        .range(plan.range.0.clone()..plan.range.1.clone())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    commit(&db, &s, &plan.history).unwrap();
    update(&mut model, &plan.history);
    db.checkpoint().unwrap();
    let range = Scan::range(plan.range.0.clone()..plan.range.1.clone());
    // Hold the overflow read late in its chain, wherever the chain lies.
    let skip = match shape {
        Shape::Overflow => {
            cold(&db, &s);
            SEEN.set(0);
            t.get(&s, BIG).unwrap();
            SEEN.get()
                .checked_sub(2)
                .expect("a cold overflow read reads several blocks")
        }
        _ => 0,
    };
    cold(&db, &s);
    let (db, s, dev, plan, scan) = (&db, &s, &dev, &plan, &range);
    let (t, receipts) = scope(|sc| {
        let (entered, release) = dev.episode();
        let reader = bg(sc, move || {
            let read = |t: &crate::WriteTransaction| -> Result<Vec<Row>> {
                let mut cursor = t.cursor(s, scan.clone())?;
                let mut rows: Vec<Row> = cursor.by_ref().take(128).collect::<Result<_>>()?;
                if hold == Hold::Io {
                    ARM.set(Some(skip));
                }
                rows.extend(cursor.collect::<Result<Vec<_>>>()?);
                Ok(rows)
            };
            let got = match (hold, shape) {
                (Hold::BeforeRead, _) => {
                    dev.hold(u64::MAX);
                    read(&t)
                }
                (Hold::Io, Shape::Scan) => read(&t),
                (Hold::Io, _) => {
                    ARM.set(Some(skip));
                    t.get(s, &plan.range.0)
                        .map(|v| v.map(|v| (plan.range.0.clone(), v)).into_iter().collect())
                }
            };
            (t, got)
        });
        let held = within(&entered, SAFETY, "the reader's hold");
        let race = bg(sc, move || {
            plan.race
                .iter()
                .map(|e| commit(db, s, e))
                .collect::<Result<Vec<_>>>()
        });
        let race = within(&race, SAFETY, "commits racing the held reader");
        drop(release);
        let (t, got) = within(&reader, SAFETY, "the released reader").unwrap();
        held.unwrap();
        assert_eq!(
            got.unwrap(),
            expected,
            "{shape:?} {hold:?}: the held reader left its snapshot"
        );
        (t, race.unwrap().unwrap())
    });
    assert!(
        receipts[0].sequence() > t.sequence() && receipts[1].sequence() > receipts[0].sequence()
    );
    for e in &plan.race {
        update(&mut model, e);
    }
    assert_eq!(
        t.scan(s, range).unwrap(),
        expected,
        "{shape:?}: a second look moved"
    );
    for (k, v) in &plan.pending {
        assert_eq!(&t.get(s, k).unwrap(), v);
    }
    let err = t.commit().unwrap_err();
    assert!(
        err.is_conflict(),
        "{shape:?}: the reader's commit gave {err:?}"
    );
    let now: Model = db
        .read()
        .unwrap()
        .scan(s, Scan::all())
        .unwrap()
        .into_iter()
        .collect();
    assert!(
        now == model,
        "{shape:?}: contents after the race differ from the model"
    );
    db.verify().unwrap();
    assert!(!db.stats().stopped);
}

#[test]
fn held_point_read_keeps_its_snapshot() {
    snapshot_survives_racing_commits(Shape::Point, Hold::Io);
}
#[test]
fn held_overflow_read_keeps_its_snapshot() {
    snapshot_survives_racing_commits(Shape::Overflow, Hold::Io);
}
#[test]
fn held_chunked_scan_keeps_its_snapshot() {
    snapshot_survives_racing_commits(Shape::Scan, Hold::Io);
}
#[test]
fn race_control_holds_before_the_read() {
    for shape in [Shape::Point, Shape::Overflow, Shape::Scan] {
        snapshot_survives_racing_commits(shape, Hold::BeforeRead);
    }
}

/// Checkpoints while a reader is held may retire and reuse the block it is reading, or may
/// wait for it. Either way the reader returns its snapshot and nothing reports corruption.
#[test]
fn checkpoints_may_reuse_blocks_under_a_held_reader() {
    const ROUNDS: u32 = 40;
    let (db, dev, s, mut model) = fixture(cached());
    let snapshot = model.clone();
    let view = db.read().unwrap();
    cold(&db, &s);
    let round = |g: u32| -> Edits {
        let mut e: Edits = (1150..1250).map(|i| put(key(i), val(i, g))).collect();
        e.push(put(BIG.to_vec(), big(g as u8)));
        e
    };
    let (db, s, dev) = (&db, &s, &dev);
    let (view, during) = scope(|sc| {
        let (entered, release) = dev.episode();
        let reader = bg(sc, move || {
            ARM.set(Some(0));
            let got = view.get(s, key(1200));
            (view, got)
        });
        let held = within(&entered, SAFETY, "the reader's data read");
        let (tx, progress) = channel();
        let round = &round;
        let churn = sc.spawn(move || -> Result<()> {
            for g in 1..=ROUNDS {
                commit(db, s, &round(g))?;
                let _ = tx.send(false);
                db.checkpoint()?;
                let _ = tx.send(true);
            }
            Ok(())
        });
        let first = within(&progress, SAFETY, "the first commit under a held reader");
        let mut checkpoints = 0;
        while checkpoints < ROUNDS {
            match progress.recv_timeout(STALL) {
                Ok(done) => checkpoints += u32::from(done),
                Err(_) => break,
            }
        }
        let overwritten = dev.overwritten.load(Relaxed);
        drop(release);
        let (view, got) = within(&reader, SAFETY, "the released reader").unwrap();
        churn.join().unwrap().unwrap();
        held.unwrap();
        first.unwrap();
        assert_eq!(
            got.unwrap(),
            Some(val(1200, 0)),
            "the held reader did not return its snapshot"
        );
        (view, (checkpoints, overwritten))
    });
    eprintln!(
        "checkpoints while held: {}, held block overwritten: {}",
        during.0, during.1
    );
    let seen: Model = view.scan(s, Scan::all()).unwrap().into_iter().collect();
    assert!(
        seen == snapshot,
        "the old snapshot changed after {ROUNDS} checkpoints"
    );
    drop(view);
    update(&mut model, &round(ROUNDS));
    let now: Model = db
        .read()
        .unwrap()
        .scan(s, Scan::all())
        .unwrap()
        .into_iter()
        .collect();
    assert!(now == model);
    db.verify().unwrap();
    assert!(!db.stats().stopped);
}

/// A read stalled inside a page must outlast every way its bank can end. A checkpoint ends the
/// bank. So does one dirty budget of overwrites, after which the next checkpoint waits only for
/// later readers. Either must wait for the held read before the page can be reused, and the
/// writers queue behind that wait. Afterwards every power cut and process stop in the recorded
/// history recovers a whole prefix which holds each commit that storage had confirmed.
#[test]
fn a_held_read_outlasts_its_bank_under_queued_writers_and_every_cut_recovers_a_prefix() {
    for rotate in [false, true] {
        held_read_under_load(rotate);
    }
}

/// A commit that ends a bank returns only when no read is inside one of the bank's pages, which
/// the next checkpoint relies on. The test above sees a missing wait only if the page is reused
/// before it takes a busy machine for a waiting one. Here the commit itself must still be waiting
/// after the bank has changed, and nothing but that wait is left for it to do.
#[test]
fn a_commit_that_ends_a_bank_waits_for_the_read_inside_it() {
    let (db, dev, s, _) = fixture(Options {
        dirty_bytes: 1 << 20,
        ..cached()
    });
    let view = db.read().unwrap();
    cold(&db, &s);
    let bank = db.inner.visible.read().unwrap().bank;
    let (db, s) = (&db, &s);
    let ended = move || db.inner.visible.read().unwrap().bank != bank;
    scope(|sc| {
        let (entered, release) = dev.episode();
        let reader = bg(sc, move || {
            ARM.set(Some(0));
            view.get(s, key(1200))
        });
        let held = within(&entered, SAFETY, "the reader's data read");
        let (tx, returned) = channel();
        let writer = sc.spawn(move || -> Result<()> {
            for generation in 1..=20 {
                let edits: Edits = (0..ROWS).map(|i| put(key(i), val(i, generation))).collect();
                let mut w = db.write()?;
                stage(&mut w, s, &edits)?;
                w.commit_with(Volatile)?;
                let last = ended();
                let _ = tx.send(last);
                if last {
                    break;
                }
            }
            Ok(())
        });
        let limit = Instant::now() + SAFETY;
        while !ended() && Instant::now() < limit {
            sleep(Duration::from_millis(1));
        }
        let changed = ended();
        // Earlier commits report too. Only the one that ended the bank must not have returned.
        let early = loop {
            match returned.recv_timeout(STALL) {
                Ok(false) => (),
                Ok(true) => break true,
                Err(_) => break false,
            }
        };
        drop(release);
        let got = within(&reader, SAFETY, "the released reader").unwrap();
        writer.join().unwrap().unwrap();
        held.unwrap();
        got.unwrap();
        assert!(changed, "no commit ended the bank");
        assert!(!early, "a commit ended the bank under a read inside it");
    });
    db.verify().unwrap();
}

fn held_read_under_load(rotate: bool) {
    const WRITERS: u32 = 3;
    const ROUNDS: u32 = 16;
    const CHECKPOINTS: u32 = 6;
    let options = Options {
        // One budget of overwrites then ends the bank long before a checkpoint is due.
        dirty_bytes: if rotate {
            1 << 20
        } else {
            cached().dirty_bytes
        },
        ..cached()
    };
    let (db, dev, s, model) = fixture(options.clone());
    let view = db.read().unwrap();
    cold(&db, &s);
    let begun = dev.inner.position();
    let base = db.stats().sequence;
    let bank = db.inner.visible.read().unwrap().bank;
    // Each writer replaces its own rows in every leaf, and the first also the large value. A
    // checkpoint then rewrites the whole tree, so the next one needs every page that it freed.
    let edits = |writer: u32, generation: u32| -> Edits {
        let mut edits: Edits = (0..ROWS)
            .filter(|i| i % WRITERS == writer)
            .map(|i| put(key(i), val(i, generation)))
            .collect();
        if writer == 0 {
            edits.push(put(BIG.to_vec(), big(generation as u8)));
        }
        edits
    };
    let history = Mutex::new(BTreeMap::<u64, Edits>::new());
    // Device positions by which a sequence was acknowledged, and by which storage confirmed it.
    let accepted = Mutex::new(Vec::<(usize, u64)>::new());
    let confirmed = Mutex::new(Vec::<(usize, u64)>::new());
    let commits = AtomicU32::new(0);
    let ended_first = AtomicBool::new(false);
    // A writer that stops early must not leave the checkpoints waiting for its commits.
    struct Finish<'a>(&'a AtomicU32, u32);
    impl Drop for Finish<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(self.1, Relaxed);
        }
    }

    let (db, s, dev) = (&db, &s, &dev);
    let (history, accepted, confirmed) = (&history, &accepted, &confirmed);
    let (commits, ended_first, edits) = (&commits, &ended_first, &edits);
    let view = scope(|sc| {
        let (entered, release) = dev.episode();
        let reader = bg(sc, move || {
            ARM.set(Some(0));
            let got = view.get(s, key(1200));
            (view, got)
        });
        let held = within(&entered, SAFETY, "the reader's data read");
        let (tx, progress) = channel();
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let tx = tx.clone();
                sc.spawn(move || -> Result<()> {
                    let mut rest = Finish(commits, ROUNDS);
                    for generation in 1..=ROUNDS {
                        // A durable commit can reuse the log through a checkpoint of its own.
                        // Until the overwrites have ended the bank, allow none of them.
                        let level = if (generation + writer).is_multiple_of(5)
                            && (!rotate || ended_first.load(Relaxed))
                        {
                            Durability::Durable
                        } else {
                            Volatile
                        };
                        let changes = edits(writer, generation);
                        let mut tx_ = db.write()?;
                        stage(&mut tx_, s, &changes)?;
                        let receipt = tx_.commit_with(level)?;
                        let at = dev.inner.position();
                        history.lock().unwrap().insert(receipt.sequence(), changes);
                        accepted.lock().unwrap().push((at, receipt.sequence()));
                        if receipt.durability() == Durability::Durable {
                            confirmed.lock().unwrap().push((at, receipt.sequence()));
                        }
                        commits.fetch_add(1, Relaxed);
                        rest.1 -= 1;
                        let _ = tx.send(());
                    }
                    Ok(())
                })
            })
            .collect();
        let checkpointer = sc.spawn(move || -> Result<()> {
            let total = WRITERS * ROUNDS;
            // Let the bank end by rotation first, so that a checkpoint cannot stand in for it.
            while rotate
                && db.inner.visible.read().unwrap().bank == bank
                && commits.load(Relaxed) < total
            {
                std::thread::yield_now();
            }
            ended_first.store(db.inner.visible.read().unwrap().bank != bank, Relaxed);
            for round in 1..=CHECKPOINTS {
                // Even the first checkpoint follows a commit which retired the held page. After
                // a rotation it comes at once, before a second one can return to the old bank.
                while commits.load(Relaxed) < total * round / (CHECKPOINTS + 1)
                    && !(rotate && round == 1)
                {
                    std::thread::yield_now();
                }
                let through = history.lock().unwrap().last_key_value().map(|(n, _)| *n);
                db.checkpoint()?;
                if let Some(through) = through {
                    let at = dev.inner.position();
                    confirmed.lock().unwrap().push((at, through));
                }
                let _ = tx.send(());
            }
            Ok(())
        });
        let first = within(&progress, SAFETY, "the first commit under a held reader");
        // Release the reader once its page is reused, which must not happen, or once every
        // other thread waits for it. A quiet moment on a busy machine is not yet that wait.
        let mut quiet = 0;
        while quiet < 3 && !dev.overwritten.load(Relaxed) {
            match progress.recv_timeout(STALL) {
                Ok(()) => quiet = 0,
                Err(_) => quiet += 1,
            }
        }
        let overwritten = dev.overwritten.load(Relaxed);
        drop(release);
        let (view, got) = within(&reader, SAFETY, "the released reader").unwrap();
        let ended: Vec<_> = writers.into_iter().map(|w| w.join().unwrap()).collect();
        let checkpoints = checkpointer.join().unwrap();
        assert!(
            !overwritten,
            "a page was reused while a reader was still inside it"
        );
        ended
            .into_iter()
            .chain([checkpoints])
            .for_each(|result| result.unwrap());
        held.unwrap();
        first.unwrap();
        assert_eq!(
            got.unwrap(),
            Some(val(1200, 0)),
            "the held reader did not return its snapshot"
        );
        view
    });
    assert!(
        !rotate || ended_first.load(Relaxed),
        "the overwrites never ended the bank, so only checkpoints were exercised"
    );
    let seen: Model = view.scan(s, Scan::all()).unwrap().into_iter().collect();
    assert!(seen == model, "the old snapshot changed under load");
    drop(view);
    db.verify().unwrap();
    assert!(!db.stats().stopped);

    let history = history.lock().unwrap();
    let latest = |marks: &Mutex<Vec<(usize, u64)>>, cut: usize| {
        let marks = marks.lock().unwrap();
        let reached = marks.iter().filter(|(at, _)| *at <= cut);
        reached.map(|(_, n)| *n).max().unwrap_or(base)
    };
    let (mut visited, mut checked) = (0, 0);
    let cuts = Cuts {
        samples: 2,
        stride: 64,
        ..Cuts::default()
    };
    for crash in dev.inner.trace().crashes(cuts) {
        let point = crash.point;
        visited += 1;
        // Reopening dominates the cost. A third of the images is still several hundred.
        if point.cut < begun || visited % 3 != usize::from(rotate) {
            continue;
        }
        let low = match point.interruption {
            Interruption::Power(_) => latest(confirmed, point.cut),
            _ => latest(accepted, point.cut),
        };
        let device = Arc::new(FaultDevice::new(crash.image));
        let recovered = Database::from_device(options.clone(), Some((device, false)))
            .unwrap_or_else(|e| panic!("{point:?}: {e}"));
        let sequence = recovered.stats().sequence;
        assert!(
            sequence >= low && (sequence == base || history.contains_key(&sequence)),
            "{point:?}: recovered {sequence}, wanted at least {low}"
        );
        let mut wanted = model.clone();
        for (_, changes) in history.range(..=sequence) {
            update(&mut wanted, changes);
        }
        let store = recovered.store("s").unwrap();
        let found: Model = recovered
            .read()
            .unwrap()
            .scan(&store, Scan::all())
            .unwrap_or_else(|e| panic!("{point:?}: {e}"))
            .into_iter()
            .collect();
        assert!(found == wanted, "{point:?}: not the prefix at {sequence}");
        checked += 1;
    }
    assert!(checked > 100, "{checked}");
    eprintln!("rotate {rotate}: checked {checked} interruptions");
}

/// Start a read after the ordinary checkpoint. The second switch must
/// drain that pin before shortening the data file.
#[test]
fn compaction_serves_the_new_root_while_an_old_pin_defers_truncation() -> Result<()> {
    let (db, dev, store, _) = fixture(Options {
        cache_bytes: 0,
        ..Options::default()
    });
    let mut tx = db.write()?;
    for i in 0..ROWS {
        tx.put(&store, key(i), val(i, 1))?;
    }
    tx.put(&store, BIG, big(1))?;
    tx.commit()?;
    db.trim_files()?;
    let bytes = dev.len(FileId::Data)?;
    scope(|sc| {
        let (entered, release) = dev.episode();
        let done = bg(sc, || {
            ARM.set(Some(0)); // after the entry checkpoint, during verification
            db.compact_files()
        });
        entered.recv_timeout(SAFETY).unwrap();
        let pager = &db.inner.pager;
        let view = db.inner.visible.read().unwrap();
        let root = view.tree.clean_root().unwrap();
        let pin = pager.pin(view.bank);
        let prior = pager.generation();
        drop(view);
        drop(release);
        let start = Instant::now();
        while pager.generation() == prior {
            assert!(start.elapsed() < SAFETY, "second switch never started");
            std::thread::yield_now();
        }
        let read = bg(sc, || db.read()?.get(&store, BIG));
        assert_eq!(read.recv_timeout(SAFETY).unwrap()?, Some(big(1)));
        assert_eq!(dev.len(FileId::Data)?, bytes);
        pager.load(root)?;
        drop(pin);
        assert!(done.recv_timeout(SAFETY).unwrap()? > 0);
        assert!(root.slot * 4096 >= dev.len(FileId::Data)?);
        db.verify()
    })
}

#[test]
fn revoking_a_held_read_releases_history_but_keeps_its_physical_pin() {
    let (db, dev, s, _) = fixture(cached());
    let old = db.read().unwrap();
    cold(&db, &s);
    scope(|sc| {
        let (entered, release) = dev.episode();
        let reader = bg(sc, || {
            ARM.set(Some(0));
            old.get(&s, key(1200))
        });
        within(&entered, SAFETY, "held read").unwrap();
        let changed = bg(sc, || {
            let mut tx = db.write().unwrap();
            tx.put(&s, key(1200), b"replacement").unwrap();
            let position = tx.commit().unwrap().sequence();
            db.revoke_before(position).unwrap()
        });
        let revoked = within(
            &changed,
            SAFETY,
            "revocation without waiting on a disk read",
        );
        drop(release);
        assert_eq!(revoked.unwrap(), 1);
        assert_eq!(db.stats().history_versions, 0);
        let result = within(&reader, SAFETY, "original reader").unwrap();
        match result {
            Ok(v) => assert_eq!(v, Some(val(1200, 0))),
            Err(e) => assert!(matches!(e, Error::Expired)),
        }
    });
    assert!(matches!(old.get(&s, key(1200)), Err(Error::Expired)));
    assert_eq!(
        db.read().unwrap().get(&s, key(1200)).unwrap().unwrap(),
        b"replacement"
    );
}

/// A view that expires while its read waits for storage either returns its snapshot or
/// reports expiry, even after history it needed has been reclaimed.
#[test]
fn expiry_during_a_held_read_never_returns_newer_data() {
    // A slow host can expire the view before its read reaches storage: retry longer.
    for secs in [1, 2, 4] {
        if expire_while_held(Duration::from_secs(secs)) {
            return;
        }
    }
    panic!("the view always expired before its read reached storage");
}

/// False if the view expired before the read was held.
fn expire_while_held(lifetime: Duration) -> bool {
    let options = Options {
        view_lifetime: Some(lifetime),
        ..cached()
    };
    let (db, dev, s, _) = fixture(options);
    let view = db.read().unwrap();
    let deadline = Instant::now() + lifetime;
    cold(&db, &s);
    let (db, s, dev) = (&db, &s, &dev);
    let Some((view, got)) = scope(|sc| {
        let (entered, release) = dev.episode();
        let reader = bg(sc, move || {
            ARM.set(Some(0));
            let got = view.get(s, key(1200));
            (view, got)
        });
        if entered.recv_timeout(SAFETY).is_err() {
            let (_, got) = within(&reader, SAFETY, "an early expiry").unwrap();
            assert!(matches!(got, Err(Error::Expired)), "never held: {got:?}");
            return None;
        }
        let edit = vec![put(key(1200), val(1200, 5))];
        let wrote = within(
            &bg(sc, move || commit(db, s, &edit)),
            SAFETY,
            "a commit under a held reader",
        );
        sleep(deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(20));
        let trimmed = within(
            &bg(sc, move || db.trim(CACHE)),
            SAFETY,
            "history reclamation",
        );
        drop(release);
        let out = within(&reader, SAFETY, "the released reader").unwrap();
        wrote.unwrap().unwrap();
        trimmed.unwrap().unwrap();
        Some(out)
    }) else {
        return false;
    };
    match &got {
        Ok(v) => assert_eq!(
            v,
            &Some(val(1200, 0)),
            "an expired read returned newer data"
        ),
        Err(e) => assert!(matches!(e, Error::Expired), "{e:?}"),
    }
    eprintln!("expiry spanning a held read: Expired = {}", got.is_err());
    assert!(matches!(view.get(s, key(1)), Err(Error::Expired)));
    assert!(!db.stats().stopped);
    assert_eq!(
        db.read().unwrap().get(s, key(1200)).unwrap(),
        Some(val(1200, 5))
    );
    true
}
