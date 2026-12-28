//! Abrupt process death against real Linux files.
//!
//! Each scenario runs this test binary again as a helper process. The helper
//! reports progress over a pipe, then the parent kills it with `SIGKILL`
//! while its `Database` is still open, so no destructor or clean shutdown
//! runs. The parent then reopens the files and checks what survived.
//!
//! A killed process leaves its written pages in the kernel page cache. These
//! tests therefore show that work is safe from a process crash. They cannot
//! show that it is safe from power loss or a host crash: `Process` and
//! `Durable` commits look the same here, and nothing in this file checks
//! that a barrier reached the device. The in-crate fault tests cover lost
//! cache images. Hardware power-cut safety needs separate qualification.
//!
//! Expected contents come from what the helper acknowledged and from a
//! self-describing ledger, never from the database under test alone.
//!
//! The commit and race scenarios run in both log layouts. The parent
//! creates each database with an explicit layout. Helpers open it without
//! one, so recovery must find the layout itself.
#![cfg(target_os = "linux")]

use alder::{
    Database, Durability, Error, LogLayout, MaintenanceOptions, Options, Position, ReadTransaction,
    Row, Scan, Stamp, Store, Transaction,
};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SCENARIO: &str = "ALDER_PROCESS_SCENARIO";
const DATABASE: &str = "ALDER_PROCESS_DB";
const ARGUMENT: &str = "ALDER_PROCESS_ARG";
const MARK: &str = "@alder-process@ ";
/// Follows the layout in a helper's argument when commits overlap checkpoints.
const OVERLAP: &str = "+overlap";
/// Upper bound for one helper report. Only a hang detector.
const STEP: Duration = Duration::from_secs(60);
/// A helper exits by itself after this, even if its parent was killed.
const CHILD_LIFETIME: Duration = Duration::from_secs(180);
/// Bound for retrying `Busy` while a forked process briefly shares a lock.
const OPEN_RETRY: Duration = Duration::from_secs(20);
const WRITERS: u8 = 3;
const MAINTAINER: u8 = 7;
const PARENT: u8 = 8;
const BULK_ROWS: u32 = 3000;
/// One extended copy area.
const AREA: u64 = 64 << 10;

// ---------------------------------------------------------------------------
// The ledger: every transaction of writer `w` moves its counter from `n` to
// `n + 1`, adds row `(w, n)`, increments a shared total and appends `(w, n)`
// to a journal, all in one commit. Any recovered state must be a prefix.

struct Ledger {
    count: Store,
    rows: Store,
    total: Store,
    log: Store,
}

impl Ledger {
    fn create(db: &Database) {
        let mut tx = db.write().unwrap();
        for name in ["count", "rows", "total", "bulk"] {
            tx.create_store(name).unwrap();
        }
        tx.create_journal("log").unwrap();
        tx.commit_with(Durability::Durable).unwrap();
    }

    fn find(view: &ReadTransaction) -> Self {
        Self {
            count: view.store("count").unwrap(),
            rows: view.store("rows").unwrap(),
            total: view.store("total").unwrap(),
            log: view.store("log").unwrap(),
        }
    }
}

fn row_key(writer: u8, n: u32) -> Vec<u8> {
    let mut key = vec![writer];
    key.extend_from_slice(&n.to_be_bytes());
    key
}

/// Values of varied length so pages split and merge differently per run.
fn row_value(writer: u8, n: u32) -> Vec<u8> {
    let len = 16 + (n as usize * 37 + writer as usize * 101) % 1500;
    (0..len)
        .map(|i| (i as u32 ^ n ^ writer as u32) as u8)
        .collect()
}

fn bulk_value(i: u32, generation: u8) -> Vec<u8> {
    let mut value = vec![generation; 200 + (i as usize % 7) * 31];
    value[..4].copy_from_slice(&i.to_le_bytes());
    value
}

fn step<M>(tx: &mut Transaction<M>, l: &Ledger, writer: u8) -> alder::Result<u32> {
    let n = tx
        .get(&l.count, [writer])?
        .map_or(0, |v| u32::from_le_bytes(v.try_into().unwrap()));
    tx.put(&l.rows, row_key(writer, n), row_value(writer, n))?;
    tx.put(&l.count, [writer], (n + 1).to_le_bytes())?;
    let total = tx
        .get(&l.total, "t")?
        .map_or(0, |v| u64::from_le_bytes(v.try_into().unwrap()));
    tx.put(&l.total, "t", (total + 1).to_le_bytes())?;
    tx.append(&l.log, row_key(writer, n))?;
    Ok(n + 1)
}

#[derive(Debug, Clone, PartialEq, Default)]
struct Snapshot {
    counts: BTreeMap<u8, u32>,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
    total: u64,
    journal: Vec<(Stamp, Vec<u8>)>,
}

fn capture(view: &ReadTransaction) -> Snapshot {
    let l = Ledger::find(view);
    let counts = view
        .scan(&l.count, Scan::all())
        .unwrap()
        .into_iter()
        .map(|(k, v)| (k[0], u32::from_le_bytes(v.try_into().unwrap())))
        .collect();
    let total = view
        .get(&l.total, "t")
        .unwrap()
        .map_or(0, |v| u64::from_le_bytes(v.try_into().unwrap()));
    let journal = view
        .scan(&l.log, Scan::all())
        .unwrap()
        .into_iter()
        .map(|(k, v)| (Stamp::decode(&k).unwrap(), v))
        .collect();
    Snapshot {
        counts,
        rows: view
            .scan(&l.rows, Scan::all())
            .unwrap()
            .into_iter()
            .collect(),
        total,
        journal,
    }
}

/// Check that `s` is exactly the ledger after some prefix of each writer's
/// transactions, that every acknowledged transaction is present, and that
/// at most one unacknowledged transaction per writer (its in-flight commit)
/// appeared.
fn verify(s: &Snapshot, acked: &BTreeMap<u8, u32>) -> Result<(), String> {
    for w in acked.keys().chain(s.counts.keys()) {
        let a = acked.get(w).copied().unwrap_or(0);
        let n = s.counts.get(w).copied().unwrap_or(0);
        if n < a {
            return Err(format!("writer {w}: acknowledged {a}, recovered {n}"));
        }
        if n > a + 1 {
            return Err(format!("writer {w}: acknowledged {a}, recovered {n}"));
        }
    }
    let expected: BTreeMap<_, _> = s
        .counts
        .iter()
        .flat_map(|(&w, &n)| (0..n).map(move |i| (row_key(w, i), row_value(w, i))))
        .collect();
    if expected != s.rows {
        let missing = expected.keys().find(|k| s.rows.get(*k) != expected.get(*k));
        let extra = s.rows.keys().find(|k| !expected.contains_key(*k));
        return Err(format!("rows differ: missing {missing:?}, extra {extra:?}"));
    }
    let sum: u64 = s.counts.values().map(|&n| u64::from(n)).sum();
    if s.total != sum {
        return Err(format!("total {} but counters sum to {sum}", s.total));
    }
    if s.journal.len() as u64 != sum {
        return Err(format!(
            "journal has {} entries, expected {sum}",
            s.journal.len()
        ));
    }
    let mut next = BTreeMap::new();
    let mut last: Option<Stamp> = None;
    for (stamp, value) in &s.journal {
        if last.is_some_and(|l| (l.sequence(), l.ordinal()) >= (stamp.sequence(), stamp.ordinal()))
        {
            return Err(format!("journal stamps not increasing at {stamp:?}"));
        }
        last = Some(*stamp);
        let w = value[0];
        let i = u32::from_be_bytes(value[1..].try_into().unwrap());
        let want = next.entry(w).or_insert(0u32);
        if i != *want {
            return Err(format!(
                "journal for writer {w}: expected {want}, found {i}"
            ));
        }
        *want += 1;
    }
    Ok(())
}

/// Every store's rows, for exact before-and-after comparison.
fn everything(view: &ReadTransaction) -> BTreeMap<String, Vec<Row>> {
    let names: Vec<String> = view.stores().unwrap().map(|(n, _)| n.to_owned()).collect();
    names
        .into_iter()
        .map(|n| {
            let rows = view.scan(&view.store(&n).unwrap(), Scan::all()).unwrap();
            (n, rows)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Helper process side.

/// Entry point for helper processes. In the ordinary suite it does nothing.
#[test]
fn helper() {
    let Ok(scenario) = std::env::var(SCENARIO) else {
        return;
    };
    let path = PathBuf::from(std::env::var_os(DATABASE).unwrap());
    let arg = std::env::var(ARGUMENT).unwrap_or_default();
    watch_parent();
    match scenario.as_str() {
        "hold" => {
            let db = open_or_create(&Options::default(), &path);
            say("open", "");
            hold(&db)
        }
        "probe" => {
            let outcome = match Database::open(&path) {
                Err(Error::Busy) => "busy".to_owned(),
                Ok(_) => "opened".to_owned(),
                Err(e) => format!("error {e}"),
            };
            say("probe", &outcome);
        }
        "commits" => child_commits(&path),
        "maintain" => child_maintain(&path, &arg),
        "race" => match arg.strip_suffix(OVERLAP) {
            Some(layout) => child_race(&path, named(layout), true),
            None => child_race(&path, named(&arg), false),
        },
        "recover" => {
            say("opening", "");
            let started = Instant::now();
            let db = open_retry(&race_options(), &path);
            say("opened", &started.elapsed().as_micros().to_string());
            hold(&db)
        }
        other => panic!("unknown scenario {other}"),
    }
}

fn say(tag: &str, payload: &str) {
    println!("{MARK}{tag} {payload}");
}

fn fail(context: &str, e: Error) -> ! {
    say("fatal", &format!("{context}: {e:?}"));
    std::process::exit(1)
}

/// Exit when the parent closes our stdin or disappears, and after a hard
/// lifetime, so a helper can never be left behind.
fn watch_parent() {
    thread::spawn(|| {
        let mut buf = [0; 64];
        loop {
            match std::io::stdin().read(&mut buf) {
                Ok(0) | Err(_) => std::process::exit(0),
                Ok(_) => {}
            }
        }
    });
    thread::spawn(|| {
        thread::sleep(CHILD_LIFETIME);
        say("fatal", "helper lifetime exceeded");
        std::process::exit(2)
    });
}

/// Keep everything alive until the parent kills this process.
fn hold<T>(_alive: &T) -> ! {
    loop {
        thread::park();
    }
}

fn child_commits(path: &Path) -> ! {
    let db = open_retry(&Options::default(), path);
    let l = Ledger::find(&db.read().unwrap());
    let ack = |d: Durability| {
        let mut tx = db.write().unwrap();
        let n = step(&mut tx, &l, 0).unwrap();
        let r = tx.commit_with(d).unwrap();
        (n, r)
    };
    // A medium frame straight after recovery, which an extended log can
    // confirm with one barrier through its copy area.
    let mut tx = db.write().unwrap();
    let n = step(&mut tx, &l, 0).unwrap();
    let bulk = tx.store("bulk").unwrap();
    tx.put(&bulk, "medium", medium_value()).unwrap();
    let r = tx.commit_with(Durability::Durable).unwrap();
    say("ack", &format!("0 {n} {}", r.sequence()));
    let position = db.read_durable().unwrap().durable_position().unwrap();
    say("position", &hex(&position.encode()));
    for _ in 0..2 {
        let (n, r) = ack(Durability::Process);
        say("ack", &format!("0 {n} {}", r.sequence()));
    }
    let stats = db.stats();
    say(
        "stats",
        &format!("{} {}", stats.sequence, stats.durable_sequence.unwrap()),
    );
    let (n, _) = ack(Durability::Volatile);
    say("volatile", &n.to_string());
    let mut open = db.write().unwrap();
    step(&mut open, &l, 0).unwrap();
    say("uncommitted", "");
    hold(&(open, db))
}

fn child_maintain(path: &Path, stop: &str) -> ! {
    let db = open_retry(&Options::default(), path);
    let view = db.read().unwrap();
    let l = Ledger::find(&view);
    let bulk = view.store("bulk").unwrap();
    drop(view);
    let mut m = db.maintenance(MaintenanceOptions::default()).unwrap();
    step(&mut m, &l, MAINTAINER).unwrap();
    for i in 0..BULK_ROWS {
        m.put(&bulk, i.to_be_bytes(), bulk_value(i, 1)).unwrap();
        if i % 500 == 499 {
            m.stage().unwrap();
        }
    }
    m.stage().unwrap();
    if stop == "stage" {
        say("staged", &m.staged_edits().to_string());
        hold(&(m, db))
    }
    let r = m.publish().unwrap();
    say("published", &r.sequence().to_string());
    hold(&db)
}

/// Small log so ordinary commits force implicit checkpoints. The layout
/// itself is left to recovery.
fn race_options() -> Options {
    let mut o = Options::default();
    o.log_file_bytes = alder::FILE_HEADER_BYTES + 30 * 4096;
    o
}

/// Whether either extended copy area holds anything. A new extended log
/// leaves them zero, so this shows that a commit used one. Coverage guard
/// only: it reads the private file layout.
fn copy_areas_used(path: &Path) -> bool {
    let log = std::fs::read(path.join("wal.alder")).unwrap();
    // One area follows each 4096-byte header. The headers are half the
    // reserved space apart.
    [0, alder::FILE_HEADER_BYTES / 2].iter().any(|header| {
        let area = (header + 4096) as usize;
        log[area..area + AREA as usize].iter().any(|b| *b != 0)
    })
}

fn medium_value() -> Vec<u8> {
    (0..20_000u32).map(|i| (i % 251) as u8).collect()
}

fn named(arg: &str) -> LogLayout {
    match arg {
        "extended" => LogLayout::Extended,
        "compact" => LogLayout::Compact,
        other => panic!("unknown layout {other:?}"),
    }
}

fn name(layout: LogLayout) -> &'static str {
    if layout == LogLayout::Extended {
        "extended"
    } else {
        "compact"
    }
}

/// With `overlap`, commits overlap the checkpoints that the small log asks
/// for. The explicit ones and maintenance send the log back to its start, so
/// they come less often.
fn child_race(path: &Path, layout: LogLayout, overlap: bool) -> ! {
    let db = Arc::new(open_retry(&race_options(), path));
    if let Err(e) = db.overlapped_checkpoints(overlap) {
        fail("overlap", e);
    }
    let [rest, idle] = if overlap { [40, 60] } else { [1, 3] }.map(Duration::from_millis);
    let l = Arc::new(Ledger::find(&db.read().unwrap()));
    let start = db.read_durable().unwrap().durable_position().unwrap();
    say("position", &hex(&start.encode()));
    // Maintenance needs a moment without writers to take the writer lease.
    let pause = Arc::new(AtomicBool::new(false));
    for w in 0..WRITERS {
        let (db, l, pause) = (db.clone(), l.clone(), pause.clone());
        thread::spawn(move || {
            loop {
                if pause.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_micros(100));
                    continue;
                }
                let mut tx = match db.write() {
                    Ok(tx) => tx,
                    Err(Error::Busy) => {
                        thread::sleep(Duration::from_micros(200));
                        continue;
                    }
                    Err(e) => fail("write", e),
                };
                let n = match step(&mut tx, &l, w) {
                    Ok(n) => n,
                    Err(Error::Conflict) => continue,
                    Err(e) => fail("step", e),
                };
                let d = if n % 5 == 0 {
                    Durability::Durable
                } else {
                    Durability::Process
                };
                match tx.commit_with(d) {
                    Ok(_) => say("ack", &format!("{w} {n}")),
                    Err(Error::Conflict) => {}
                    Err(e) => fail("commit", e),
                }
            }
        });
    }
    let checkpoints = db.clone();
    let bulk = db.store("bulk").unwrap();
    thread::spawn(move || {
        loop {
            match checkpoints.checkpoint() {
                Ok(()) => {
                    say("checkpoint", "");
                    // A checkpoint leaves a confirmed tip. Try to follow it
                    // with a medium durable frame before a weak commit.
                    if layout == LogLayout::Extended {
                        medium_bulk(&checkpoints, &bulk);
                    }
                }
                Err(Error::Busy) => {}
                Err(e) => fail("checkpoint", e),
            }
            thread::sleep(rest);
        }
    });
    let maintainer = db.clone();
    thread::spawn(move || {
        loop {
            thread::sleep(idle);
            pause.store(true, Ordering::Relaxed);
            let mut m = None;
            for _ in 0..1000 {
                match maintainer.maintenance(MaintenanceOptions::default()) {
                    Ok(started) => {
                        m = Some(started);
                        break;
                    }
                    Err(Error::Busy) => thread::sleep(Duration::from_micros(100)),
                    Err(e) => fail("maintenance", e),
                }
            }
            pause.store(false, Ordering::Relaxed);
            let Some(mut m) = m else { continue };
            let n = step(&mut m, &l, MAINTAINER).unwrap_or_else(|e| fail("maintain", e));
            // Only a view from before the last publication is in the way.
            for _ in 0..1000 {
                match m.publish() {
                    Ok(_) => {
                        say("ack", &format!("{MAINTAINER} {n}"));
                        break;
                    }
                    Err(Error::Busy) => thread::sleep(Duration::from_micros(100)),
                    Err(e) => fail("publish", e),
                }
            }
            // Dropping an unpublished maintenance aborts it.
        }
    });
    hold(&db)
}

/// Overwrite one `bulk` row durably. The ledger check ignores `bulk`.
fn medium_bulk(db: &Database, bulk: &Store) {
    let mut tx = match db.write() {
        Ok(tx) => tx,
        Err(Error::Busy) => return,
        Err(e) => fail("medium write", e),
    };
    tx.put(bulk, "medium", medium_value())
        .unwrap_or_else(|e| fail("medium put", e));
    match tx.commit_with(Durability::Durable) {
        Ok(_) | Err(Error::Conflict) => {}
        Err(e) => fail("medium commit", e),
    }
}

fn open_or_create(options: &Options, path: &Path) -> Database {
    if path.exists() {
        return open_retry(options, path);
    }
    let db = options.create(path).unwrap();
    Ledger::create(&db);
    db
}

/// Open, retrying `Busy` for a bounded time. Another thread's fork can
/// share our lock descriptions until it execs.
fn open_retry(options: &Options, path: &Path) -> Database {
    let deadline = Instant::now() + OPEN_RETRY;
    loop {
        match options.open(path) {
            Err(Error::Busy) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(5))
            }
            result => return result.unwrap(),
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

// ---------------------------------------------------------------------------
// Parent side.

/// A helper process that is always killed and reaped when dropped.
struct Helper {
    child: Child,
    lines: Receiver<(String, String)>,
    reader: Option<JoinHandle<()>>,
    _stdin: Option<ChildStdin>,
}

impl Helper {
    fn spawn(scenario: &str, db: &Path, arg: &str) -> Self {
        // `/proc/self/exe` names the running binary even if a rebuild
        // replaces the file on disk.
        let mut child = Command::new("/proc/self/exe")
            .args(["helper", "--exact", "--nocapture", "--test-threads=1", "-q"])
            .env(SCENARIO, scenario)
            .env(DATABASE, db)
            .env(ARGUMENT, arg)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn helper");
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = mpsc::channel();
        // Drain continuously so a busy helper never blocks on a full pipe.
        let reader = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if let Some(at) = line.find(MARK) {
                    let rest = &line[at + MARK.len()..];
                    let (tag, payload) = rest.split_once(' ').unwrap_or((rest, ""));
                    let _ = tx.send((tag.to_owned(), payload.to_owned()));
                }
            }
        });
        Self {
            _stdin: child.stdin.take(),
            child,
            lines,
            reader: Some(reader),
        }
    }

    fn next(&mut self) -> (String, String) {
        let (tag, payload) = match self.lines.recv_timeout(STEP) {
            Ok(line) => line,
            Err(RecvTimeoutError::Timeout) => panic!("helper silent for {STEP:?}"),
            Err(RecvTimeoutError::Disconnected) => {
                panic!("helper exited early: {:?}", self.child.wait())
            }
        };
        assert_ne!(tag, "fatal", "helper failed: {payload}");
        (tag, payload)
    }

    fn expect(&mut self, tag: &str) -> String {
        let (got, payload) = self.next();
        assert_eq!(got, tag, "unexpected helper report {got} {payload}");
        payload
    }

    /// `SIGKILL` the helper, reap it, and return every report it made
    /// before dying, including those still in the pipe.
    fn kill(&mut self) -> Vec<(String, String)> {
        self.child.kill().unwrap();
        let status = self.child.wait().unwrap();
        assert_eq!(status.signal(), Some(9), "helper was not killed: {status}");
        self.reader.take().unwrap().join().unwrap();
        let rest: Vec<_> = self.lines.try_iter().collect();
        if let Some((_, why)) = rest.iter().find(|(t, _)| t == "fatal") {
            panic!("helper failed: {why}");
        }
        rest
    }

    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + STEP;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "helper did not exit");
            thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A private directory under this package's target directory.
fn scratch() -> tempfile::TempDir {
    let root =
        std::env::var_os("ALDER_TEST_DIR").unwrap_or_else(|| env!("CARGO_TARGET_TMPDIR").into());
    std::fs::create_dir_all(&root).unwrap();
    tempfile::Builder::new()
        .prefix("alder-process-")
        .tempdir_in(root)
        .unwrap()
}

fn ledger_database(options: &Options, path: &Path) {
    let db = options.create(path).unwrap();
    Ledger::create(&db);
}

fn with_layout(layout: LogLayout, options: Options) -> Options {
    let mut o = options;
    o.log_layout = Some(layout);
    o
}

/// Seeded jitter for kill timing. Set `ALDER_PROCESS_SEED` to repeat a run.
struct Jitter(u64);

impl Jitter {
    /// The generator, and the layout and mode its seed selects: compact when
    /// even, overlapped checkpoints for the second two of every four.
    fn new() -> (Self, (LogLayout, bool)) {
        let seed = std::env::var("ALDER_PROCESS_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| {
                let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
                t.as_nanos() as u64 ^ u64::from(std::process::id()) << 32
            });
        let layout = if seed.is_multiple_of(2) {
            LogLayout::Compact
        } else {
            LogLayout::Extended
        };
        eprintln!("process test seed {seed}");
        (Self(seed | 1), (layout, seed % 4 >= 2))
    }

    fn micros(&mut self, below: u64) -> Duration {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        Duration::from_micros(self.0 % below)
    }
}

#[test]
fn ledger_check_rejects_damage() {
    let model = |counts: &[(u8, u32)]| {
        let mut s = Snapshot::default();
        let mut sequence = 1u64;
        for &(w, n) in counts {
            s.counts.insert(w, n);
            for i in 0..n {
                s.rows.insert(row_key(w, i), row_value(w, i));
                sequence += 1;
                let mut raw = [0; 12];
                raw[..8].copy_from_slice(&sequence.to_be_bytes());
                s.journal
                    .push((Stamp::decode(&raw).unwrap(), row_key(w, i)));
            }
            s.total += u64::from(n);
        }
        s
    };
    let acked = BTreeMap::from([(0, 3), (1, 2)]);
    let good = model(&[(0, 3), (1, 2)]);
    verify(&good, &acked).unwrap();
    verify(&model(&[(0, 4), (1, 2)]), &acked).unwrap();
    assert!(verify(&model(&[]), &acked).is_err(), "empty database");
    assert!(
        verify(&model(&[(0, 2), (1, 2)]), &acked).is_err(),
        "lost ack"
    );
    assert!(
        verify(&model(&[(0, 5), (1, 2)]), &acked).is_err(),
        "resurrected"
    );
    let mut hole = good.clone();
    hole.rows.remove(&row_key(0, 1));
    assert!(verify(&hole, &acked).is_err());
    let mut extra = good.clone();
    extra.rows.insert(row_key(1, 2), row_value(1, 2));
    assert!(verify(&extra, &acked).is_err());
    let mut total = good.clone();
    total.total += 1;
    assert!(verify(&total, &acked).is_err());
    let mut order = good.clone();
    let (a, b) = (order.journal[0].1.clone(), order.journal[1].1.clone());
    order.journal[0].1 = b;
    order.journal[1].1 = a;
    assert!(verify(&order, &acked).is_err());
    let mut short = good;
    short.journal.pop();
    assert!(verify(&short, &acked).is_err());
}

#[test]
fn another_process_cannot_open_a_held_database() {
    let dir = scratch();
    let path = dir.path().join("db");
    let mut holder = Helper::spawn("hold", &path, "");
    holder.expect("open");
    assert!(matches!(Database::open(&path), Err(Error::Busy)));
    assert!(matches!(Database::create(&path), Err(Error::AlreadyExists)));
    let mut probe = Helper::spawn("probe", &path, "");
    assert_eq!(probe.expect("probe"), "busy");
    assert!(probe.wait().success());

    // Death releases the locks without any cleanup in the holder.
    holder.kill();
    let db = open_retry(&Options::default(), &path);
    capture(&db.read().unwrap());
    let mut probe = Helper::spawn("probe", &path, "");
    assert_eq!(probe.expect("probe"), "busy");
    assert!(probe.wait().success());
}

/// Process and durable commits survive `SIGKILL` because the kernel keeps
/// the written pages. This does not test power loss.
#[test]
fn acknowledged_commits_survive_process_death_and_open_work_does_not() {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        commits_survive_process_death(layout);
    }
}

fn commits_survive_process_death(layout: LogLayout) {
    let dir = scratch();
    let path = dir.path().join("db");
    ledger_database(&with_layout(layout, Options::default()), &path);
    if layout == LogLayout::Extended {
        assert!(
            !copy_areas_used(&path),
            "a new ledger already used a copy area"
        );
    }
    let mut child = Helper::spawn("commits", &path, "");
    let first: u64 = child
        .expect("ack")
        .split(' ')
        .nth(2)
        .unwrap()
        .parse()
        .unwrap();
    let position = Position::decode(&unhex(&child.expect("position"))).unwrap();
    child.expect("ack");
    child.expect("ack");
    let stats = child.expect("stats");
    let (sequence, durable) = stats.split_once(' ').unwrap();
    let (sequence, durable): (u64, u64) = (sequence.parse().unwrap(), durable.parse().unwrap());
    // The two process commits had not been made durable before the kill,
    // so only the page cache can carry them across it.
    assert_eq!(durable, first);
    assert_eq!(sequence, first + 2);
    child.expect("volatile");
    child.expect("uncommitted");
    child.kill();
    if layout == LogLayout::Extended {
        assert!(
            copy_areas_used(&path),
            "the medium commit used no copy area"
        );
    }

    let db = open_retry(&Options::default(), &path);
    assert_eq!(db.stats().log_layout, Some(layout));
    assert_eq!(db.id(), position.database());
    let view = db.read().unwrap();
    let s = capture(&view);
    verify(&s, &BTreeMap::from([(0, 3)])).unwrap();
    let bulk = view.store("bulk").unwrap();
    assert_eq!(view.get(&bulk, "medium").unwrap(), Some(medium_value()));
    let volatile = s.counts[&0] == 4;
    eprintln!("volatile commit survived process death: {volatile}");
    assert_eq!(view.sequence(), sequence + u64::from(volatile));
    assert_eq!(db.stats().durable_sequence, Some(view.sequence()));

    // The journal resumes from a position taken before the crash.
    let l = Ledger::find(&view);
    let later: Vec<_> = view
        .since(&l.log, position)
        .unwrap()
        .map(|r| r.unwrap().1)
        .collect();
    let want: Vec<_> = (1..s.counts[&0]).map(|i| row_key(0, i)).collect();
    assert_eq!(later, want);
    drop(view);
    let mut tx = db.write().unwrap();
    step(&mut tx, &l, PARENT).unwrap();
    let r = tx.commit().unwrap();
    assert_eq!(r.sequence(), sequence + u64::from(volatile) + 1);
    let after = db.read().unwrap();
    let tail = after
        .since(&l.log, position)
        .unwrap()
        .last()
        .unwrap()
        .unwrap();
    assert_eq!(Stamp::decode(&tail.0).unwrap(), r.stamp(0).unwrap());
}

#[test]
fn maintenance_killed_after_staging_leaves_the_old_tree() {
    let dir = scratch();
    let path = dir.path().join("db");
    ledger_database(&Options::default(), &path);
    {
        let db = open_retry(&Options::default(), &path);
        let l = Ledger::find(&db.read().unwrap());
        for _ in 0..3 {
            let mut tx = db.write().unwrap();
            step(&mut tx, &l, PARENT).unwrap();
            tx.commit().unwrap();
        }
    }
    let before = everything(&open_retry(&Options::default(), &path).read().unwrap());
    let mut sizes = Vec::new();
    for _ in 0..3 {
        let mut child = Helper::spawn("maintain", &path, "stage");
        assert!(child.expect("staged").parse::<u64>().unwrap() > u64::from(BULK_ROWS));
        child.kill();
        let db = open_retry(&Options::default(), &path);
        assert_eq!(everything(&db.read().unwrap()), before);
        let mut names: Vec<_> = std::fs::read_dir(&path)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["data.alder", "wal.alder"]);
        sizes.push(db.stats().data_file_bytes);
    }
    // Repeated interruptions reuse the abandoned scratch space.
    assert_eq!(sizes[1], sizes[2], "data file sizes {sizes:?}");

    let db = open_retry(&Options::default(), &path);
    let view = db.read().unwrap();
    let l = Ledger::find(&view);
    let bulk = view.store("bulk").unwrap();
    drop(view);
    let mut m = db.maintenance(MaintenanceOptions::default()).unwrap();
    step(&mut m, &l, MAINTAINER).unwrap();
    for i in 0..BULK_ROWS {
        m.put(&bulk, i.to_be_bytes(), bulk_value(i, 2)).unwrap();
    }
    m.publish().unwrap();
    let view = db.read().unwrap();
    verify(
        &capture(&view),
        &BTreeMap::from([(PARENT, 3), (MAINTAINER, 1)]),
    )
    .unwrap();
    assert_eq!(
        view.scan(&bulk, Scan::all()).unwrap().len(),
        BULK_ROWS as usize
    );
}

#[test]
fn maintenance_killed_after_publishing_is_complete() {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        maintenance_published(layout);
    }
}

/// The helper opens without a layout, and so does recovery here.
fn maintenance_published(layout: LogLayout) {
    let dir = scratch();
    let path = dir.path().join("db");
    ledger_database(&with_layout(layout, Options::default()), &path);
    let mut child = Helper::spawn("maintain", &path, "publish");
    let published: u64 = child.expect("published").parse().unwrap();
    child.kill();
    let db = open_retry(&Options::default(), &path);
    assert_eq!(db.stats().log_layout, Some(layout));
    let view = db.read().unwrap();
    assert_eq!(view.sequence(), published);
    let s = capture(&view);
    verify(&s, &BTreeMap::from([(MAINTAINER, 1)])).unwrap();
    assert_eq!(s.counts[&MAINTAINER], 1);
    let bulk = view
        .scan(&view.store("bulk").unwrap(), Scan::all())
        .unwrap();
    let want: Vec<_> = (0..BULK_ROWS)
        .map(|i| (i.to_be_bytes().to_vec(), bulk_value(i, 1)))
        .collect();
    assert_eq!(bulk, want);
}

/// Kill racing writers, checkpoints and maintenance at an arbitrary point,
/// then kill a recovering opener at an arbitrary point, then check the
/// recovered ledger, journal resumption and that recovery is repeatable.
/// Without a chosen layout and mode, the seed selects both.
fn race(rounds: usize, acks_per_round: usize, chosen: Option<(LogLayout, bool)>) {
    let dir = scratch();
    let path = dir.path().join("db");
    let (mut jitter, seeded) = Jitter::new();
    let (layout, overlap) = chosen.unwrap_or(seeded);
    eprintln!("{layout:?} log, overlapped checkpoints {overlap}");
    let mode = format!("{}{}", name(layout), if overlap { OVERLAP } else { "" });
    ledger_database(&with_layout(layout, race_options()), &path);
    let acked = Arc::new(Mutex::new(BTreeMap::<u8, u32>::new()));
    let (mut in_flight, mut killed_in_recovery, mut recovered_before_kill) = (0, 0, 0);
    let (mut longest_open, mut window) = (0, 1000u64);
    for round in 0..rounds {
        let mut child = Helper::spawn("race", &path, &mode);
        let start = Position::decode(&unhex(&child.expect("position"))).unwrap();
        // Returns the writer of an acknowledgement.
        let record = |tag: &str, payload: &str| match tag {
            "ack" => {
                let (w, n) = payload.split_once(' ').unwrap();
                let (w, n): (u8, u32) = (w.parse().unwrap(), n.parse().unwrap());
                let mut acked = acked.lock().unwrap();
                let a = acked.entry(w).or_insert(0);
                assert!(n > *a, "writer {w} acknowledged {n} after {a}");
                *a = n;
                Some(w)
            }
            "checkpoint" => None,
            other => panic!("unexpected report {other}"),
        };
        let (mut acks, mut checkpoints, mut published) = (0, 0, 0);
        let deadline = Instant::now() + STEP;
        while acks < acks_per_round || checkpoints == 0 || published == 0 {
            assert!(
                Instant::now() < deadline,
                "round {round}: {acks} acks, {checkpoints} checkpoints, {published} publications"
            );
            let (tag, payload) = child.next();
            match record(&tag, &payload) {
                Some(MAINTAINER) => published += 1,
                Some(_) => acks += 1,
                None => checkpoints += 1,
            }
        }
        thread::sleep(jitter.micros(3000));
        for (tag, payload) in child.kill() {
            record(&tag, &payload);
        }

        // Interrupt recovery itself. The window is twice the longest
        // recovery measured so far, doubling until one has been measured,
        // so kills land both during and after recovery.
        let mut opener = Helper::spawn("recover", &path, name(layout));
        opener.expect("opening");
        thread::sleep(jitter.micros(window));
        match opener.kill().iter().find(|(t, _)| t == "opened") {
            Some((_, micros)) => {
                longest_open = longest_open.max(micros.parse().unwrap());
                window = 2 * longest_open;
                recovered_before_kill += 1;
            }
            None => {
                killed_in_recovery += 1;
                if longest_open == 0 {
                    window = (window * 2).min(STEP.as_micros() as u64 / 10);
                }
            }
        }

        let db = open_retry(&race_options(), &path);
        assert_eq!(db.stats().log_layout, Some(layout));
        assert_eq!(db.id(), start.database());
        let view = db.read().unwrap();
        let s = capture(&view);
        let mut acked = acked.lock().unwrap();
        verify(&s, &acked).unwrap_or_else(|e| panic!("round {round}, seed {}: {e}", jitter.0));
        assert!(s.counts.values().sum::<u32>() > 0);
        in_flight += s
            .counts
            .iter()
            .filter(|(w, n)| acked.get(w) != Some(n))
            .count();
        let later: Vec<_> = view
            .since(&Ledger::find(&view).log, start)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        let want: Vec<_> = s
            .journal
            .iter()
            .filter(|(stamp, _)| stamp.sequence() > start.sequence())
            .map(|(stamp, v)| (stamp.encode().to_vec(), v.clone()))
            .collect();
        assert_eq!(later, want);
        let sequence = view.sequence();
        let l = Ledger::find(&view);
        drop(view);
        let mut tx = db.write().unwrap();
        let n = step(&mut tx, &l, PARENT).unwrap();
        assert_eq!(tx.commit().unwrap().sequence(), sequence + 1);
        // What recovery found is now the baseline for later rounds.
        acked.extend(s.counts);
        acked.insert(PARENT, n);
        let settled = capture(&db.read().unwrap());
        drop(db);
        let again = open_retry(&with_layout(layout, race_options()), &path);
        assert_eq!(capture(&again.read().unwrap()), settled);
        if round % 10 == 9 {
            eprintln!("round {} recovered", round + 1);
        }
    }
    let db = open_retry(&race_options(), &path);
    let stats = db.stats();
    let logical: usize = everything(&db.read().unwrap())
        .values()
        .flatten()
        .map(|(k, v)| k.len() + v.len())
        .sum();
    drop(db);
    let used = (layout == LogLayout::Extended).then(|| copy_areas_used(&path));
    eprintln!(
        "{layout:?}, {rounds} rounds: copy areas used {used:?}; \
         {in_flight} unacknowledged commits recovered; {killed_in_recovery} kills during reopen, {recovered_before_kill} after it \
         (longest {longest_open} us); counts {:?}; data file {} bytes, log {} bytes, \
         {logical} logical bytes",
        acked.lock().unwrap(),
        stats.data_file_bytes,
        stats.log_file_bytes,
    );
}

#[test]
fn racing_writers_checkpoints_and_maintenance_recover_a_prefix() {
    for overlap in [false, true] {
        race(2, 150, Some((LogLayout::Compact, overlap)));
        race(2, 150, Some((LogLayout::Extended, overlap)));
    }
}

/// Keep the number of acknowledged commits small on shared VM storage.
/// `ALDER_PROCESS_SEED` selects the timing, the layout by parity, and
/// whether commits overlap checkpoints by the next bit.
#[test]
#[ignore = "one process and recovery interruption for the endurance kit"]
fn interrupt_once() {
    race(1, 32, None);
}

/// Repeated kill and reopen. Set `ALDER_PROCESS_ROUNDS` to change the count.
#[test]
#[ignore = "stress: repeated process kills"]
fn repeated_kill_and_reopen() {
    let rounds = std::env::var("ALDER_PROCESS_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(50);
    race(rounds, 200, None);
}
