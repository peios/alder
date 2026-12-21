//! A checkpoint confirms a weak log tail beside its page writes and data
//! barrier where the device takes calls from two threads. The simulator
//! records one ordered trace, so these tests force each interleaving onto
//! it in turn and cut every one of them.
use super::*;
use std::sync::{Condvar, Mutex};
use std::thread::{self, ThreadId};
use std::time::Duration;

/// The log thread issues a barrier, the witness and its barrier.
const CONFIRMATION: usize = 3;

/// Neither thread ever waits this long for the other in a correct run.
const PATIENCE: Duration = Duration::from_secs(10);

/// Places the log thread's calls after a chosen number of the publisher's
/// calls on the data file. Either thread waits for the other at that point,
/// so the trace of one run is the same every time. A thread that waits in
/// vain opens the gate and records it, so a broken engine fails a test
/// where it would otherwise hang it.
struct Gate {
    inner: FaultDevice,
    publisher: ThreadId,
    turn: Mutex<Turn>,
    wake: Condvar,
}

#[derive(Default)]
struct Turn {
    armed: bool,
    after: usize,
    data: usize,
    log: usize,
    confirmed: bool,
    stuck: bool,
}

impl Gate {
    fn new(inner: FaultDevice) -> Arc<Self> {
        Arc::new(Self {
            inner,
            publisher: thread::current().id(),
            turn: Mutex::default(),
            wake: Condvar::new(),
        })
    }

    fn arm(&self, after: usize) {
        *self.turn.lock().unwrap() = Turn {
            armed: true,
            after,
            ..Turn::default()
        };
    }

    /// Whether a thread gave up waiting for the other.
    fn stuck(&self) -> bool {
        self.turn.lock().unwrap().stuck
    }

    fn call<T>(&self, file: FileId, f: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        let turn = self.turn.lock().unwrap();
        if !turn.armed {
            drop(turn);
            return f();
        }
        let confirming = thread::current().id() != self.publisher;
        if !confirming && file != Data {
            drop(turn);
            return f();
        }
        let (mut turn, waited) = self
            .wake
            .wait_timeout_while(turn, PATIENCE, |t| {
                t.armed
                    && if confirming {
                        t.data < t.after
                    } else {
                        t.data == t.after && !t.confirmed
                    }
            })
            .unwrap();
        if waited.timed_out() {
            turn.stuck = true;
            turn.armed = false;
        }
        let result = f();
        if confirming {
            turn.stuck |= file != Wal;
            turn.log += 1;
            turn.confirmed = result.is_err() || turn.log == CONFIRMATION;
        } else {
            turn.data += 1;
        }
        self.wake.notify_all();
        result
    }
}

impl Device for Gate {
    fn len(&self, file: FileId) -> io::Result<u64> {
        self.call(file, || self.inner.len(file))
    }

    fn read(&self, file: FileId, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.call(file, || self.inner.read(file, offset, buf))
    }

    fn write(&self, file: FileId, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.call(file, || self.inner.write(file, offset, buf))
    }

    fn grow(&self, file: FileId, minimum: u64) -> io::Result<()> {
        self.call(file, || self.inner.grow(file, minimum))
    }

    fn recover_length(&self, file: FileId, through: u64) -> io::Result<()> {
        self.inner.recover_length(file, through)
    }

    fn sync(&self, file: FileId) -> io::Result<()> {
        self.call(file, || self.inner.sync(file))
    }

    fn sync_contents(&self, file: FileId) -> io::Result<()> {
        self.call(file, || self.inner.sync_contents(file))
    }

    fn start_writeback(&self, offset: u64, bytes: usize) -> io::Result<()> {
        self.call(Data, || self.inner.start_writeback(offset, bytes))
    }

    fn concurrent(&self) -> bool {
        true
    }
}

/// One durable checkpoint at 1, then two weak commits that the next
/// checkpoint has to confirm.
fn weak_tail(dev: FaultDevice, device: Arc<dyn Device>) -> Trial {
    let pager = Pager::new(Some(device.clone()), 64 << 10);
    let (disk, tree) = Storage::open(device, &pager, LIMITS).unwrap();
    let mut t = Trial {
        dev,
        disk,
        pager,
        tree,
    };
    t.disk.log.ensure(&t.dev, LIMITS, 32, 32 * BLOCK).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    t.seal().unwrap();
    t.append(&batch(2), 2, false).unwrap();
    t.append(&batch(3), 3, false).unwrap();
    t
}

fn serial() -> Trial {
    let dev = FaultDevice::new(empty());
    weak_tail(dev.clone(), Arc::new(dev))
}

fn gated() -> (Arc<Gate>, Trial) {
    let gate = Gate::new(FaultDevice::new(empty()));
    let t = weak_tail(gate.inner.clone(), gate.clone());
    (gate, t)
}

fn headers(dev: &FaultDevice) -> Vec<u8> {
    dev.image().read(Data, 0, DATA_START as usize)
}

/// Every cut of the checkpoint recovers a state the commits allow. Where
/// it recovers the checkpoint, reverting both data headers after the log
/// is reused must not roll the database back unnoticed.
fn survey(dev: &FaultDevice, begin: usize, all: usize, old: &[u8]) -> usize {
    let mut count = 0;
    for crash in dev.trace().crashes(Cuts {
        samples: 8,
        ..cuts()
    }) {
        let cut = crash.point.cut;
        if cut < begin {
            continue;
        }
        let mut recovered = open(crash.image).unwrap_or_else(|e| panic!("{:?}: {e}", crash.point));
        let n = recovered.disk.seq() as u8;
        let lower = if cut >= all { 3 } else { 1 };
        assert!((lower..=3).contains(&n), "{:?} -> {n}", crash.point);
        recovered.check(n);
        count += 1;
        if n != 3 {
            continue;
        }
        recovered.append(&batch(4), 4, false).unwrap();
        let mut image = recovered
            .dev
            .image()
            .after_power_loss(Survivors::Everything);
        image.overwrite(Data, 0, old);
        match open(image) {
            Err(Error::Corrupt(_)) => (),
            Err(error) => panic!("{:?}: {error}", crash.point),
            Ok(db) => assert!(
                db.disk.seq() >= 3,
                "{:?} opened a stale pair at {}",
                crash.point,
                db.disk.seq()
            ),
        }
    }
    count
}

/// The calls of the same checkpoint on the simulator alone: the data file
/// calls up to its barrier, the confirmation, then the anchors.
fn reference() -> (Vec<(Call, FileId)>, usize) {
    let mut t = serial();
    let begin = t.dev.calls().len();
    t.seal().unwrap();
    let calls = t.dev.calls()[begin..].to_vec();
    let pages = calls.iter().position(|call| call.1 == Wal).unwrap();
    assert!(pages >= 2, "the checkpoint writes pages and a barrier");
    assert_eq!(calls[pages - 1], (Call::Sync, Data));
    assert!(
        calls[pages..pages + CONFIRMATION]
            .iter()
            .all(|call| call.1 == Wal)
    );
    assert_eq!(calls[pages + CONFIRMATION], (Call::Write, Data));
    (calls, pages)
}

#[test]
fn a_recording_device_confirms_the_weak_tail_before_the_first_anchor() {
    let mut t = serial();
    let old = headers(&t.dev);
    let begin = t.dev.position();
    t.seal().unwrap();
    assert_eq!(t.disk.log.proof.tip.seq, 3);
    let all = t.dev.position();
    assert!(survey(&t.dev, begin, all, &old) > 20);
}

#[test]
fn every_interleaving_of_the_confirmation_recovers_at_every_cut() {
    let (calls, pages) = reference();
    for after in 0..=pages {
        let (gate, mut t) = gated();
        let old = headers(&t.dev);
        let begin = t.dev.position();
        let first = t.dev.calls().len();
        gate.arm(after);
        t.seal().unwrap();
        assert!(!gate.stuck(), "after {after}");
        let all = t.dev.position();
        // The same calls as the reference, with the confirmation moved.
        let mut expected = calls.clone();
        let confirmation: Vec<_> = expected.drain(pages..pages + CONFIRMATION).collect();
        expected.splice(after..after, confirmation);
        assert_eq!(t.dev.calls()[first..], expected, "after {after}");
        t.check(3);
        assert!(survey(&t.dev, begin, all, &old) > 20, "after {after}");
    }
}

#[test]
fn a_failed_confirmation_or_page_write_reaches_no_anchor() {
    let log = Fault::on(Call::Sync).file(Wal);
    let data = Fault::on(Call::Write).file(Data);
    for (faults, confirmed) in [(&[log][..], false), (&[data], true), (&[log, data], false)] {
        let (gate, mut t) = gated();
        let old = headers(&t.dev);
        // The confirmation runs first, so a page failure follows the witness.
        gate.arm(0);
        for &fault in faults {
            t.dev.inject(fault);
        }
        assert!(matches!(t.seal(), Err(Error::Io(_))));
        assert!(!gate.stuck());
        assert_eq!(headers(&t.dev), old);
        assert!(matches!(t.seal(), Err(Error::Stopped)));
        for survivors in [Survivors::Nothing, Survivors::Everything] {
            let recovered = open(t.dev.image().after_power_loss(survivors)).unwrap();
            let n = recovered.disk.seq() as u8;
            assert!((1..=3).contains(&n));
            recovered.check(n);
        }
        if confirmed {
            // The witness was installed, exactly as an explicit sync leaves it.
            open(t.dev.image().after_power_loss(Survivors::Nothing))
                .unwrap()
                .check(3);
        }
    }
}
