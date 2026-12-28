//! Checkpoints that commits overlap, through the public interface.
//!
//! The storage tests take the steps of such a checkpoint in chosen orders
//! on one thread. Here a thread of the database takes them while callers
//! commit and read. The device is the fault device behind a wrapper that
//! accepts calls from two threads and can make a barrier on the data file
//! slow, so that a checkpoint is still in flight when the test wants it.
//! Its trace then has no fixed order, but an image of it is what storage
//! would hold at that moment, with a step of the checkpoint half done.
//!
//! Expected contents come from [`edits`], never from the database.
mod stress;

use crate::device::{Device, FileId};
use crate::fault::{Call, Fault, FaultDevice, Image, Survivors};
use crate::{
    Database, Error, MaintenanceOptions, MemoryBudget, Options, Result, Scan, SpaceReserve, Store,
};
use std::collections::BTreeMap;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

/// The fault device for two threads. A barrier on the data file takes
/// `pause`, and only checkpoints and growth ask for one.
struct Threaded {
    inner: FaultDevice,
    pause: Duration,
    gate: Gate,
}

/// Holds one read of the data file inside the device until released.
#[derive(Default)]
struct Gate {
    state: Mutex<Hold>,
    changed: Condvar,
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Hold {
    #[default]
    Open,
    /// The next read of the data file waits.
    Armed,
    /// A read is waiting.
    Held,
}

impl Gate {
    fn set(&self, hold: Hold) {
        *self.state.lock().unwrap() = hold;
        self.changed.notify_all();
    }

    fn wait_until(&self, hold: Hold) {
        let state = self.state.lock().unwrap();
        drop(self.changed.wait_while(state, |s| *s != hold).unwrap());
    }

    fn pass(&self) {
        let mut state = self.state.lock().unwrap();
        if *state == Hold::Armed {
            *state = Hold::Held;
            self.changed.notify_all();
            drop(
                self.changed
                    .wait_while(state, |s| *s == Hold::Held)
                    .unwrap(),
            );
        }
    }
}

impl Device for Threaded {
    fn len(&self, file: FileId) -> io::Result<u64> {
        self.inner.len(file)
    }
    fn read(&self, file: FileId, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        if file == FileId::Data {
            self.gate.pass();
        }
        self.inner.read(file, offset, buf)
    }
    fn write(&self, file: FileId, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.inner.write(file, offset, buf)
    }
    fn grow(&self, file: FileId, minimum: u64) -> io::Result<()> {
        self.inner.grow(file, minimum)
    }
    fn recover_length(&self, file: FileId, through: u64) -> io::Result<()> {
        self.inner.recover_length(file, through)
    }
    fn sync(&self, file: FileId) -> io::Result<()> {
        self.wait(file);
        self.inner.sync(file)
    }
    fn sync_contents(&self, file: FileId) -> io::Result<()> {
        self.wait(file);
        self.inner.sync_contents(file)
    }
    fn start_writeback(&self, offset: u64, bytes: usize) -> io::Result<()> {
        self.inner.start_writeback(offset, bytes)
    }
    fn concurrent(&self) -> bool {
        true
    }
}

impl Threaded {
    fn wait(&self, file: FileId) {
        if file == FileId::Data && !self.pause.is_zero() {
            thread::sleep(self.pause);
        }
    }
}

struct Run {
    device: FaultDevice,
    db: Database,
    store: Store,
    options: Options,
    /// The sequence of the commit that created the store.
    base: u64,
    done: u64,
    flights: usize,
    flying: bool,
    /// Alive for as long as the database or its thread holds the device.
    held: Weak<Threaded>,
}

fn options(dirty: usize) -> Options {
    Options {
        cache_bytes: 0,
        dirty_bytes: dirty,
        ..Options::default()
    }
}

/// What commit `n` writes: a few rows among 600 keys, with values on both
/// sides of the inline limit, and a removal.
fn edits(n: u64) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut seed = n.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed as usize
    };
    let mut out = Vec::new();
    for i in 0..6 {
        let key = ((next() % 600) as u32).to_be_bytes().to_vec();
        let value = match i {
            0 => None,
            1 => Some(vec![n as u8; 2500 + next() % 4000]),
            _ => Some(vec![n as u8; 100 + next() % 700]),
        };
        out.push((key, value));
    }
    out
}

fn model(through: u64) -> Rows {
    let mut rows = Rows::new();
    for n in 1..=through {
        for (key, value) in edits(n) {
            match value {
                Some(value) => rows.insert(key, value),
                None => rows.remove(&key),
            };
        }
    }
    rows
}

fn contents(db: &Database, store: &Store) -> Result<(u64, Rows)> {
    let view = db.read()?;
    let rows = view.scan(store, Scan::all())?.into_iter().collect();
    Ok((view.sequence(), rows))
}

impl Run {
    fn new(dirty: usize, pause: Duration) -> Self {
        Self::with(options(dirty), pause)
    }

    fn with(options: Options, pause: Duration) -> Self {
        let device = FaultDevice::new(Image::empty());
        let threaded = Arc::new(Threaded {
            inner: device.clone(),
            pause,
            gate: Gate::default(),
        });
        let held = Arc::downgrade(&threaded);
        let db = Database::from_device(options.clone(), Some((threaded, true))).unwrap();
        let store = db.create_store("rows").unwrap();
        db.overlapped_checkpoints(true).unwrap();
        let base = db.stats().sequence;
        Self {
            device,
            db,
            store,
            options,
            base,
            done: 0,
            flights: 0,
            flying: false,
            held,
        }
    }

    /// Whether a checkpoint is in flight. Asking takes the writer position
    /// for a moment and changes nothing.
    fn in_flight(&self) -> bool {
        let writer = self.db.inner.lock_writer().unwrap();
        writer.as_ref().unwrap().in_flight()
    }

    fn commit(&mut self) -> Result<()> {
        let mut tx = self.db.write()?;
        for (key, value) in edits(self.done + 1) {
            match value {
                Some(value) => tx.put(&self.store, key, value)?,
                None => tx.remove(&self.store, key)?,
            };
        }
        let receipt = tx.commit()?;
        self.done += 1;
        assert_eq!(receipt.sequence(), self.base + self.done);
        let flying = self.in_flight();
        self.flights += usize::from(flying && !self.flying);
        self.flying = flying;
        Ok(())
    }

    /// Commit until a cut has just started a checkpoint.
    fn until_in_flight(&mut self) {
        let flights = self.flights;
        while self.flights == flights {
            self.commit().unwrap();
        }
    }

    /// Commit until a checkpoint is in flight whose thread has steps left.
    /// A commit that grew the data file has waited for a step, and by then
    /// the checkpoint may be over.
    fn until_unfinished(&mut self) {
        loop {
            self.until_in_flight();
            let writer = self.db.inner.lock_writer().unwrap();
            if !writer.as_ref().unwrap().landed() {
                return;
            }
        }
    }

    /// Wait until the thread has taken the last step of the checkpoint in
    /// flight, if there is one. The next commit finishes it. What a test
    /// then sees does not depend on the speed of the thread.
    fn rest(&self) {
        while let writer = self.db.inner.lock_writer().unwrap()
            && let Some(storage) = writer.as_ref()
            && storage.in_flight()
            && !storage.landed()
        {
            drop(writer);
            thread::yield_now();
        }
    }

    fn check(&self) {
        let (sequence, rows) = contents(&self.db, &self.store).unwrap();
        assert_eq!(sequence, self.base + self.done);
        assert_eq!(rows, model(self.done));
        assert!(!self.db.stats().stopped);
    }

    /// Reopen what storage would hold after a power loss at this moment,
    /// on one thread, and check that it holds every commit so far.
    fn recover(&self, survivors: Survivors) {
        let image = self.device.image().after_power_loss(survivors);
        let device = Arc::new(FaultDevice::new(image));
        let db = Database::from_device(self.options.clone(), Some((device, false)))
            .unwrap_or_else(|e| panic!("after commit {}, {survivors:?}: {e}", self.done));
        db.verify().unwrap();
        let (sequence, rows) = contents(&db, &db.store("rows").unwrap()).unwrap();
        assert_eq!(sequence, self.base + self.done, "{survivors:?}");
        assert_eq!(rows, model(self.done), "{survivors:?}");
    }
}

#[test]
fn a_thread_checkpoints_while_callers_commit_and_read() {
    let mut run = Run::new(512 << 10, Duration::from_millis(2));
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(AtomicU64::new(0));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (db, store, base) = (run.db.clone(), run.store.clone(), run.base);
            let (stop, seen) = (stop.clone(), seen.clone());
            thread::spawn(move || {
                // Every view is one whole commit, whichever tree it read
                // and whatever the checkpoint thread had written by then.
                while !stop.load(Relaxed) {
                    let (sequence, rows) = contents(&db, &store).unwrap();
                    assert_eq!(rows, model(sequence - base), "at {sequence}");
                    seen.fetch_max(sequence, Relaxed);
                }
            })
        })
        .collect();
    for n in 1..=700u64 {
        run.commit().unwrap();
        // Power fails with the checkpoint thread wherever it happens to be.
        if n % 20 == 0 {
            let seed = n / 20;
            for survivors in [
                Survivors::Nothing,
                Survivors::Everything,
                Survivors::Newest,
                Survivors::Sectors(seed),
                Survivors::Torn(seed),
            ] {
                run.recover(survivors);
            }
        }
    }
    stop.store(true, Relaxed);
    readers.into_iter().for_each(|r| r.join().unwrap());
    assert!(run.flights >= 8, "{} checkpoints overlapped", run.flights);
    assert!(seen.load(Relaxed) > run.base + 100);
    run.check();
    run.db.verify().unwrap();
    run.check();
    run.recover(Survivors::Nothing);
}

/// Each checkpoint frees slots for the ones after it to write over, and
/// the page cache is keyed by slot. A view opened before them must go on
/// reading its own rows, and a new view the newest, whichever pages the
/// cache holds and whichever tree a view reads.
#[test]
fn an_old_view_keeps_its_rows_while_later_checkpoints_reuse_slots() {
    let cached = Options {
        cache_bytes: 256 << 10,
        ..options(256 << 10)
    };
    let mut run = Run::with(cached, Duration::from_millis(1));
    for _ in 0..40 {
        run.commit().unwrap();
    }
    let mut views = Vec::new();
    for _ in 0..6 {
        views.push((run.done, run.db.read().unwrap()));
        // Half the views open with a checkpoint in flight.
        run.until_in_flight();
        views.push((run.done, run.db.read().unwrap()));
        while run.in_flight() {
            run.commit().unwrap();
        }
        for (done, view) in &views {
            let rows: Rows = view
                .scan(&run.store, Scan::all())
                .unwrap()
                .into_iter()
                .collect();
            assert_eq!(view.sequence(), run.base + done);
            assert_eq!(rows, model(*done), "the view of commit {done}");
        }
        run.check();
    }
    drop(views);
    run.db.verify().unwrap();
    run.check();
    run.recover(Survivors::Nothing);
}

/// A reader holds the tree it began with and reads that tree's pages from
/// the device. Commits retire those pages, a checkpoint frees their slots
/// and the checkpoint after it writes over them. So a cut waits for every
/// read that began before it, and only then does its checkpoint start.
#[test]
fn a_cut_waits_for_a_reader_still_inside_a_page() {
    let mut run = Run::new(256 << 10, Duration::ZERO);
    for _ in 0..20 {
        run.commit().unwrap();
    }
    run.db.checkpoint().unwrap();
    let fill = run.db.create_store("fill").unwrap();
    run.base += 1;
    let wanted = (run.base + run.done, model(run.done));

    let device = run.held.upgrade().unwrap();
    device.gate.set(Hold::Armed);
    let reader = {
        let (db, store) = (run.db.clone(), run.store.clone());
        thread::spawn(move || contents(&db, &store))
    };
    device.gate.wait_until(Hold::Held);
    let entered = run.device.calls().len();

    // Each commit alone is half the dirty budget, so the one after it cuts.
    // Smaller commits would first end a bank of the page cache, which waits
    // for readers as well, and the cut would never be the one waiting.
    let progress = Arc::new(AtomicU64::new(0));
    let writer = {
        let (db, progress) = (run.db.clone(), progress.clone());
        thread::spawn(move || {
            for n in 0..12u32 {
                let mut tx = db.write().unwrap();
                tx.put(&fill, n.to_be_bytes(), vec![n as u8; 140_000])
                    .unwrap();
                tx.commit().unwrap();
                progress.store(u64::from(n) + 1, Relaxed);
            }
        })
    };
    // The first commit returns, however long it takes. The second cuts,
    // and does not return while the reader is inside.
    while progress.load(Relaxed) == 0 {
        thread::sleep(Duration::from_millis(1));
    }
    let mut seen = (0, 0);
    while seen.1 < 30 {
        thread::sleep(Duration::from_millis(10));
        let now = progress.load(Relaxed);
        seen = if now == seen.0 {
            (now, seen.1 + 1)
        } else {
            (now, 0)
        };
    }
    assert!((1..12).contains(&seen.0), "{} commits returned", seen.0);
    let during = &run.device.calls()[entered..];
    let wrote = during.iter().filter(|c| **c == (Call::Write, FileId::Data));
    assert_eq!(
        wrote.count(),
        0,
        "a checkpoint wrote pages beside the reader"
    );

    device.gate.set(Hold::Open);
    let (sequence, rows) = reader.join().unwrap().unwrap();
    assert_eq!((sequence, rows), wanted);
    writer.join().unwrap();
    run.base += 12;
    run.check();
    run.db.verify().unwrap();
    run.recover(Survivors::Nothing);
}

/// Maintenance keeps the tree it replaces for the views from before it.
/// A read can outlive its view, so when the last one is revoked that tree
/// goes only after the reads inside it.
#[test]
fn a_replaced_tree_waits_for_a_reader_still_inside_a_page() {
    let mut run = Run::new(256 << 10, Duration::ZERO);
    for _ in 0..20 {
        run.commit().unwrap();
    }
    let (key, value) = model(run.done).pop_first().unwrap();
    let old = run.db.read().unwrap();
    let mut work = run.db.maintenance(MaintenanceOptions::default()).unwrap();
    for i in 0..600u32 {
        work.put(&run.store, i.to_be_bytes(), [7; 500]).unwrap();
    }
    work.publish().unwrap();
    drop(work);

    let device = run.held.upgrade().unwrap();
    device.gate.set(Hold::Armed);
    let through = old.sequence();
    let reader = {
        let store = run.store.clone();
        thread::spawn(move || (old.get(&store, &key), old.get(&store, &key)))
    };
    device.gate.wait_until(Hold::Held);
    let revoked = Arc::new(AtomicBool::new(false));
    let revoker = {
        let (db, revoked) = (run.db.clone(), revoked.clone());
        thread::spawn(move || {
            assert_eq!(db.revoke_before(through + 1).unwrap(), 1);
            revoked.store(true, Relaxed);
        })
    };
    thread::sleep(Duration::from_millis(300));
    assert!(
        !revoked.load(Relaxed),
        "the tree went from under the reader"
    );
    assert!(run.db.stats().held_pages > 0);
    device.gate.set(Hold::Open);
    let (inside, later) = reader.join().unwrap();
    assert_eq!(inside.unwrap(), Some(value));
    assert!(matches!(later, Err(Error::Expired)));
    revoker.join().unwrap();
    assert_eq!(run.db.stats().held_pages, 0);
    run.db.verify().unwrap();
}

/// The dirty budget stops paying for the frozen nodes at the finish, so
/// the tree that readers are given must let go of them then, and not
/// when the next commit happens to replace it. The frozen tree itself is
/// freed once the writer position is.
#[test]
fn the_finish_takes_readers_off_the_frozen_nodes() {
    let mut run = Run::new(256 << 10, Duration::from_millis(5));
    run.until_in_flight();
    let frozen = {
        let view = run.db.inner.visible.read().unwrap();
        view.tree.dirty_count() - view.tree.fresh_count()
    };
    assert!(frozen > 0, "the tree holds nothing from before the cut");
    // No commit follows the landing.
    run.db.verify().unwrap();
    assert!(!run.in_flight());
    let view = run.db.inner.visible.read().unwrap();
    assert_eq!(view.tree.dirty_count(), view.tree.fresh_count());
    drop(view);
    assert_eq!(run.db.inner.replaced(), 0);
    run.check();
}

#[test]
fn closing_waits_for_the_checkpoint_thread() {
    for stopped in [false, true] {
        let mut run = Run::new(256 << 10, Duration::from_millis(40));
        run.until_unfinished();
        let Run {
            device,
            db,
            store,
            options,
            base,
            done,
            held,
            ..
        } = run;
        if stopped {
            db.inner.stop();
        }
        drop(store);
        drop(db);
        // The thread has ended and let go of the device, and nothing writes
        // after the last handle is gone, so whoever opens the files next
        // is alone with them.
        assert!(held.upgrade().is_none(), "the device is still open");
        let calls = device.calls().len();
        thread::sleep(Duration::from_millis(150));
        assert_eq!(device.calls().len(), calls, "a write followed the close");
        // A close lands the checkpoint, which ends with the barrier of its
        // second anchor. A stopped instance starts no further step.
        let all = device.calls();
        let last: Vec<_> = all.iter().rev().take(4).rev().copied().collect();
        let landed = [Call::Write, Call::Sync, Call::Write, Call::Sync].map(|c| (c, FileId::Data));
        assert_eq!(last == landed, !stopped, "{last:?}");
        let image = device.image().after_power_loss(Survivors::Nothing);
        let reopened = Arc::new(FaultDevice::new(image));
        let db = Database::from_device(options, Some((reopened, false))).unwrap();
        db.verify().unwrap();
        let (sequence, rows) = contents(&db, &db.store("rows").unwrap()).unwrap();
        assert_eq!(sequence, base + done);
        assert_eq!(rows, model(done));
    }
}

#[test]
fn commits_that_fill_the_budget_wait_for_the_checkpoint_in_flight() {
    // The checkpoint thread is slow and the budget small, so commits fill
    // the half left to them long before a checkpoint ends. None is refused.
    let mut run = Run::new(192 << 10, Duration::from_millis(15));
    for _ in 0..260 {
        run.commit().unwrap();
        let stats = run.db.stats();
        assert!(
            stats.dirty_bytes <= 192 << 10,
            "{} dirty bytes",
            stats.dirty_bytes
        );
    }
    assert!(run.flights >= 6, "{} checkpoints overlapped", run.flights);
    run.check();
    run.recover(Survivors::Nothing);
}

#[test]
fn whatever_needs_a_finished_checkpoint_lands_the_one_in_flight() {
    let mut run = Run::new(256 << 10, Duration::from_millis(10));
    let small = MaintenanceOptions::default();
    type Call<'a> = &'a dyn Fn(&Run) -> Result<()>;
    let checks: [(&str, Call); 7] = [
        ("verify", &|run| run.db.verify()),
        ("checkpoint", &|run| run.db.checkpoint()),
        ("trim", &|run| run.db.trim_files().map(drop)),
        ("compact", &|run| run.db.compact_files().map(drop)),
        ("maintenance", &|run| {
            let mut tx = run.db.maintenance(small)?;
            tx.put(&tx.store("rows")?, [0xff; 9], [1; 300])?;
            tx.stage()?;
            // Dropped unpublished: the rows stay as the model has them.
            Ok(())
        }),
        ("reserve", &|run| {
            run.db.set_space_reserve(SpaceReserve {
                data_bytes: 64 << 10,
                log_bytes: 1 << 20,
            })
        }),
        ("a smaller budget", &|run| {
            let budget = MemoryBudget {
                dirty_bytes: 200 << 10,
                ..run.db.stats().budget
            };
            run.db.set_memory_budget(budget)
        }),
    ];
    for (name, call) in checks {
        run.until_in_flight();
        call(&run).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert!(!run.in_flight(), "{name} left a checkpoint in flight");
        run.flying = false;
        run.check();
        run.recover(Survivors::Nothing);
    }
    run.db.verify().unwrap();
}

/// Commits `count` groups and returns how many checkpoints finished, how
/// many of those blocked, and the longest log that recovery would have had
/// to replay. One that blocks covers every commit before the group that
/// asked for it and leaves nothing in flight.
fn follow(run: &mut Run, count: usize) -> (usize, usize, u64) {
    let (mut finished, mut blocked, mut most) = (0, 0, 0);
    let mut last = run.db.stats().checkpoint_sequence;
    for _ in 0..count {
        run.commit().unwrap();
        let now = run.db.stats();
        if now.checkpoint_sequence != last {
            finished += 1;
            let all = now.checkpoint_sequence == Some(now.sequence - 1);
            blocked += usize::from(all && !run.flying);
        }
        most = most.max(now.log_used);
        last = now.checkpoint_sequence;
    }
    (finished, blocked, most)
}

#[test]
fn the_log_stays_within_eight_dirty_budgets_and_no_checkpoint_blocks() {
    let dirty = 512 << 10;
    let mut run = Run::new(dirty, Duration::ZERO);
    // A database of a few megabytes checkpoints sooner than grow its log,
    // whatever the mode. Make this one larger than that.
    let filler = run.db.create_store("filler").unwrap();
    run.base += 1;
    for n in 0..170u32 {
        let mut tx = run.db.write().unwrap();
        for i in 0..32u32 {
            let key = (n * 32 + i).to_be_bytes();
            tx.put(&filler, key, vec![7; 4000]).unwrap();
        }
        tx.commit().unwrap();
        run.base += 1;
    }
    run.db.checkpoint().unwrap();
    run.db.trim_files().unwrap();
    let (finished, blocked, most) = follow(&mut run, 2400);
    assert!(finished >= 20, "{finished} checkpoints");
    assert_eq!(blocked, 0, "of {finished} checkpoints");
    let file = run.db.stats().log_file_bytes - crate::storage::LOG_START;
    assert!(most < 5 * dirty as u64, "the chain reached {most} bytes");
    assert!(file < 9 * dirty as u64, "the file reached {file} bytes");
    run.check();
    run.recover(Survivors::Nothing);
}

/// With budgets far larger than the database, only the length of the log
/// asks for a checkpoint. It does so before the log grows for good.
#[test]
fn a_small_database_keeps_a_small_log_beside_overlapped_checkpoints() {
    let mut run = Run::new(64 << 20, Duration::ZERO);
    let small = run.db.create_store("small").unwrap();
    run.base += 1;
    let (mut finished, mut blocked, mut settled) = (0, 0, 0);
    let mut last = run.db.stats().checkpoint_sequence;
    for n in 0..2400u32 {
        let mut tx = run.db.write().unwrap();
        tx.put(&small, (n % 40).to_be_bytes(), n.to_be_bytes().repeat(100))
            .unwrap();
        tx.commit().unwrap();
        run.base += 1;
        run.rest();
        let now = run.db.stats();
        if now.checkpoint_sequence != last {
            finished += 1;
            let all = now.checkpoint_sequence == Some(now.sequence - 1);
            blocked += usize::from(all && !run.in_flight());
        }
        last = now.checkpoint_sequence;
        if n == 1200 {
            settled = now.log_file_bytes;
        }
    }
    assert!(finished >= 8, "{finished} checkpoints");
    assert_eq!(blocked, 0, "of {finished} checkpoints");
    let file = run.db.stats().log_file_bytes;
    assert_eq!(file, settled, "the log file still grows");
    let bytes = file - crate::storage::LOG_START;
    assert!(bytes <= 2 << 20, "the log file reached {bytes} bytes");
    let view = run.db.read().unwrap();
    for key in 0..40u32 {
        let value = view.get(&small, key.to_be_bytes()).unwrap().unwrap();
        assert_eq!(&value[..], (2360 + key).to_be_bytes().repeat(100));
    }
    drop(view);
    run.recover(Survivors::Nothing);
}

/// The log limit leaves room for a few dozen commits, and each checkpoint
/// takes longer than that. A commit that finds no room waits for the
/// checkpoint in flight, and no checkpoint has to block for the log.
#[test]
fn commits_that_fill_the_log_wait_for_the_checkpoint_in_flight() {
    let options = Options {
        log_file_bytes: crate::storage::LOG_START + (512 << 10),
        ..options(4 << 20)
    };
    let mut run = Run::with(options, Duration::from_millis(8));
    let (finished, blocked, most) = follow(&mut run, 500);
    assert!(finished >= 8, "{finished} checkpoints");
    assert_eq!(blocked, 0, "of {finished} checkpoints");
    assert!(most <= 512 << 10, "the chain reached {most} bytes");
    run.check();
    run.recover(Survivors::Nothing);
}

#[test]
fn a_failed_checkpoint_thread_stops_the_database_at_the_next_commit() {
    let mut run = Run::new(256 << 10, Duration::from_millis(40));
    run.until_in_flight();
    // The checkpoint thread is waiting to ask for its first barrier, and a
    // commit that grows the data file meanwhile asks while holding the job.
    // Whichever of the two hears of the failure, both stop.
    run.device.inject(Fault::on(Call::Sync).file(FileId::Data));
    let mut refused = None;
    for _ in 0..400 {
        if let Err(e) = run.commit() {
            refused = Some(e);
            break;
        }
    }
    run.device.clear_faults();
    // Commits went on until a writer looked at the job. Each of them is
    // in the log, and the anchor behind them was never touched.
    assert!(
        matches!(refused, Some(Error::Io(_) | Error::Stopped)),
        "{refused:?}"
    );
    assert!(run.flights >= 1);
    assert!(run.db.stats().stopped);
    assert!(matches!(run.db.write().err(), Some(Error::Stopped)));
    let (done, base, options) = (run.done, run.base, run.options.clone());
    let device = run.device.clone();
    drop(run);
    let image = device.image().after_power_loss(Survivors::Nothing);
    let reopened = Arc::new(FaultDevice::new(image));
    let db = Database::from_device(options, Some((reopened, false))).unwrap();
    let (sequence, rows) = contents(&db, &db.store("rows").unwrap()).unwrap();
    assert_eq!(sequence, base + done);
    assert_eq!(rows, model(done));
}

/// A step that fails on the checkpoint thread has no caller. The instance
/// must stop all the same, though nobody commits, and the first call that it
/// then refuses learns why.
#[test]
fn a_failed_step_stops_the_database_without_a_commit() {
    let mut run = Run::new(256 << 10, Duration::from_millis(40));
    run.until_unfinished();
    let view = run.db.read().unwrap();
    run.device.inject(Fault::on(Call::Sync).file(FileId::Data));
    let limit = Instant::now() + Duration::from_secs(5);
    while !run.db.stats().stopped {
        assert!(Instant::now() < limit, "the failure stopped nothing");
        thread::sleep(Duration::from_millis(1));
    }
    run.device.clear_faults();
    // Asking for the statistics has not used up the cause.
    let before = run.device.calls().len();
    let first = run.db.sync();
    assert!(matches!(first, Err(Error::Io(_))), "{first:?}");
    assert!(matches!(run.db.sync(), Err(Error::Stopped)));
    assert!(matches!(run.db.read().err(), Some(Error::Stopped)));
    assert!(matches!(run.db.write().err(), Some(Error::Stopped)));
    assert!(matches!(view.get(&run.store, b"x"), Err(Error::Stopped)));
    drop(view);
    assert_eq!(run.device.calls().len(), before, "a refused call did I/O");
    run.recover(Survivors::Nothing);
    run.recover(Survivors::Everything);
}

/// An instance that stops for a reason of its own leaves its files as they
/// are. The checkpoint thread completes the step it is in and starts no
/// other, whether a call reported the reason or a writer panicked.
#[test]
fn a_stop_ends_the_checkpoint_in_flight() {
    for panicked in [false, true] {
        let pause = Duration::from_millis(60);
        let mut run = Run::new(256 << 10, pause);
        run.until_unfinished();
        if panicked {
            let db = &run.db;
            let turn = catch_unwind(AssertUnwindSafe(|| {
                let _writer = db.inner.lock_writer().unwrap();
                resume_unwind(Box::new(()));
            }));
            assert!(turn.is_err());
        } else {
            run.db.inner.stop();
        }
        assert!(run.db.stats().stopped);
        let before = run.device.calls().len();
        // Long enough for every barrier that could be left.
        thread::sleep(6 * pause);
        // The step in progress may still ask for its barrier. A checkpoint
        // has three, and an instance that went on would reach the last.
        let barriers = run.device.calls()[before..]
            .iter()
            .filter(|call| **call == (Call::Sync, FileId::Data))
            .count();
        assert!(barriers <= 1, "{barriers} barriers after a stop");
        let writer = run.db.inner.writer_even_if_poisoned();
        assert!(!writer.as_ref().unwrap().landed(), "the checkpoint ended");
        drop(writer);
        run.recover(Survivors::Nothing);
        run.recover(Survivors::Everything);
    }
}

/// The page cache may borrow what the dirty budget doesn't use. Nodes that
/// commits have replaced stay in memory until the checkpoint in flight ends,
/// so they are in use.
#[test]
fn a_shared_page_budget_counts_what_a_checkpoint_in_flight_holds() {
    let dirty = 1 << 20;
    let options = Options {
        cache_bytes: 64 << 10,
        share_page_budget: true,
        ..options(dirty)
    };
    let mut run = Run::with(options, Duration::from_millis(400));
    run.until_unfinished();
    let at_cut = run.db.stats().dirty_bytes;
    // The live tree shrinks to almost nothing. The frozen one stays whole.
    let mut tx = run.db.write().unwrap();
    for (key, _) in model(run.done) {
        tx.remove(&run.store, key).unwrap();
    }
    tx.commit().unwrap();
    let kept = {
        let writer = run.db.inner.lock_writer().unwrap();
        let storage = writer.as_ref().unwrap();
        assert!(storage.in_flight(), "the checkpoint ended too soon");
        storage.kept_bytes()
    };
    assert!(kept > dirty / 4, "{kept} bytes replaced of {at_cut}");
    let stats = run.db.stats();
    assert!(stats.dirty_bytes >= kept, "{stats:?}");
    let loan = stats.cache_limit - stats.budget.cache_bytes;
    let used = stats.dirty_bytes + stats.retirement_bytes;
    assert!(loan + used <= dirty, "{loan} lent beside {used} in use");
    // The loan comes back once the checkpoint has ended.
    run.db.checkpoint().unwrap();
    assert!(run.db.stats().dirty_bytes < kept);
}
