use super::Database;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Barrier, mpsc};

const MB: usize = 1 << 20;

/// A fresh, absent directory under alder/target/wt-dev/tests, removed
/// again unless the test fails. Each database preallocates ~300 MB of log.
struct Scratch(PathBuf);

fn scratch(name: &str) -> Scratch {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/wt-dev/tests");
    let path = root.join(name);
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&root).unwrap();
    Scratch(path)
}

impl std::ops::Deref for Scratch {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

fn value(db: &Database, key: &[u8]) -> Option<Vec<u8>> {
    db.read(|tx| tx.get(key))
}

#[test]
fn ordered_bytes_and_scans() {
    let dir = scratch("order");
    let db = Database::start(&dir, true, 8 * MB);
    assert!(db.read(|tx| tx.scan(&[], &[0xff], 10, false)).is_empty());
    let keys: [&[u8]; 6] = [&[0], &[1], &[1, 0], &[1, 0xff], &[2], &[0xff, 0xff]];
    assert!(db.write(false, |tx| {
        for (i, k) in keys.iter().rev().enumerate() {
            tx.put(k, &[i as u8; 3]);
        }
        tx.put(b"gone", b"");
        tx.remove(b"gone");
        tx.remove(b"never");
        tx.put(b"empty", b"");
    }));
    db.read(|tx| {
        let all = tx.scan(&[], &[0xff, 0xff, 0xff], 100, true);
        let mut expected: Vec<&[u8]> = keys.to_vec();
        expected.push(b"empty");
        expected.sort();
        assert_eq!(
            all.iter().map(|r| r.0.as_slice()).collect::<Vec<_>>(),
            expected
        );
        assert!(all.iter().all(|r| r.1.is_empty()));
        // Exclusive end, inclusive start, limit, start between keys.
        let r = tx.scan(&[1], &[2], 10, false);
        assert_eq!(
            r.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
            [&[1][..], &[1, 0], &[1, 0xff]]
        );
        assert_eq!(r[0].1, [4; 3]);
        assert_eq!(tx.scan(&[1, 0, 0], &[0xff], 2, true).len(), 2);
        assert_eq!(tx.scan(&[1, 1], &[0xff], 1, true)[0].0, [1, 0xff]);
        assert!(tx.scan(&[3], &[3], 10, false).is_empty());
        assert!(
            tx.scan(&[0xff, 0xff, 0], &[0xff, 0xff, 0xff], 10, false)
                .is_empty()
        );
        assert_eq!(tx.get(b"empty"), Some(Vec::new()));
        assert_eq!(tx.get(b"gone"), None);
    });
}

#[test]
fn own_writes_and_rollback_on_panic() {
    let dir = scratch("own");
    let db = Database::start(&dir, true, 8 * MB);
    assert!(db.write(true, |tx| {
        tx.put(b"a", b"1");
        assert_eq!(tx.get(b"a").unwrap(), b"1");
        tx.remove(b"a");
        assert_eq!(tx.get(b"a"), None);
        tx.put(b"a", b"2");
    }));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        db.write(true, |tx| {
            tx.put(b"a", b"3");
            panic!("user failure");
        })
    }));
    assert!(panicked.is_err());
    assert_eq!(value(&db, b"a").unwrap(), b"2");
    // The pooled session is clean and reusable.
    assert!(db.write(true, |tx| tx.put(b"b", b"1")));
}

#[test]
fn conflicting_read_modify_write_retries() {
    let dir = scratch("conflict");
    let db = Database::start(&dir, true, 8 * MB);
    assert!(db.write(true, |tx| tx.put(b"k", b"0")));
    let (read_tx, read_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let after_put = AtomicBool::new(false);
    std::thread::scope(|s| {
        let (db, after_put) = (&db, &after_put);
        let loser = s.spawn(move || {
            db.write(true, |tx| {
                let v = tx.get(b"k").unwrap();
                read_tx.send(v).unwrap();
                go_rx.recv().unwrap();
                tx.put(b"k", b"loser");
                after_put.store(true, Ordering::SeqCst);
            })
        });
        assert_eq!(read_rx.recv().unwrap(), b"0");
        assert!(db.write(true, |tx| {
            assert_eq!(tx.get(b"k").unwrap(), b"0");
            tx.put(b"k", b"winner");
        }));
        go_tx.send(()).unwrap();
        assert!(!loser.join().unwrap());
    });
    assert!(
        !after_put.load(Ordering::SeqCst),
        "callback ran past the failed put"
    );
    assert_eq!(value(&db, b"k").unwrap(), b"winner");
    // A repeat on a fresh snapshot sees the winner and commits.
    assert!(db.write(true, |tx| {
        assert_eq!(tx.get(b"k").unwrap(), b"winner");
        tx.put(b"k", b"retry");
    }));
    assert_eq!(value(&db, b"k").unwrap(), b"retry");
}

#[test]
fn uncommitted_writer_blocks_second_writer() {
    let dir = scratch("uncommitted");
    let db = Database::start(&dir, true, 8 * MB);
    let (held_tx, held_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    std::thread::scope(|s| {
        let db = &db;
        let first = s.spawn(move || {
            db.write(false, |tx| {
                tx.put(b"k", b"first");
                held_tx.send(()).unwrap();
                done_rx.recv().unwrap();
            })
        });
        held_rx.recv().unwrap();
        // Also a removal and a caught unwind must not let the callback on.
        let caught = AtomicBool::new(false);
        assert!(!db.write(false, |tx| {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tx.remove(b"k")));
            caught.store(r.is_err(), Ordering::SeqCst);
            tx.put(b"other", b"x");
        }));
        assert!(caught.load(Ordering::SeqCst));
        done_tx.send(()).unwrap();
        assert!(first.join().unwrap());
    });
    assert_eq!(value(&db, b"k").unwrap(), b"first");
    assert_eq!(value(&db, b"other"), None);
}

#[test]
fn snapshots_are_stable_under_concurrent_writes() {
    const ACCOUNTS: u64 = 8;
    let dir = scratch("snapshots");
    let db = Database::start(&dir, true, 16 * MB);
    assert!(db.write(false, |tx| {
        for i in 0..ACCOUNTS {
            tx.put(&i.to_be_bytes(), &100u64.to_le_bytes());
        }
    }));
    let total = |rows: Vec<(Vec<u8>, Vec<u8>)>| -> u64 {
        rows.iter()
            .map(|(_, v)| u64::from_le_bytes(v[..].try_into().unwrap()))
            .sum()
    };
    let (retries, worst) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let start = Barrier::new(8);
    std::thread::scope(|s| {
        for w in 0..4u64 {
            let (db, retries, worst, start) = (&db, &retries, &worst, &start);
            s.spawn(move || {
                start.wait();
                for n in 0..300u64 {
                    let (a, b) = ((w + n) % ACCOUNTS, (w * 3 + n * 5 + 1) % ACCOUNTS);
                    if a == b {
                        continue;
                    }
                    let mut tries = 0;
                    while !db.write(n % 2 == 0, |tx| {
                        let x = u64::from_le_bytes(
                            tx.get(&a.to_be_bytes()).unwrap()[..].try_into().unwrap(),
                        );
                        let y = u64::from_le_bytes(
                            tx.get(&b.to_be_bytes()).unwrap()[..].try_into().unwrap(),
                        );
                        tx.put(&a.to_be_bytes(), &(x - 1).to_le_bytes());
                        tx.put(&b.to_be_bytes(), &(y + 1).to_le_bytes());
                    }) {
                        tries += 1;
                    }
                    retries.fetch_add(tries, Ordering::Relaxed);
                    worst.fetch_max(tries, Ordering::Relaxed);
                }
            });
        }
        for _ in 0..4 {
            let (db, start) = (&db, &start);
            s.spawn(move || {
                start.wait();
                for _ in 0..300 {
                    db.read(|tx| {
                        let first = tx.scan(&[], &[0xff], 100, false);
                        assert_eq!(total(first.clone()), ACCOUNTS * 100);
                        std::thread::yield_now();
                        // The same snapshot repeats exactly.
                        assert_eq!(tx.scan(&[], &[0xff], 100, false), first);
                        assert_eq!(tx.get(&first[0].0).unwrap(), first[0].1);
                    });
                }
            });
        }
    });
    // Compact and checkpoint while every worker's session keeps its cursor.
    db.drain(true, true);
    assert_eq!(
        total(db.read(|tx| tx.scan(&[], &[0xff], 100, false))),
        ACCOUNTS * 100
    );
    let (retries, worst) = (retries.into_inner(), worst.into_inner());
    eprintln!("conflict retries: {retries}, worst single operation: {worst}");
}

#[test]
fn clean_reopen_and_drain() {
    let path = scratch("reopen");
    {
        let db = Database::start(&path, true, 8 * MB);
        assert!(db.write(true, |tx| tx.put(b"durable", b"1")));
        assert!(db.write(false, |tx| tx.put(b"weak", b"2")));
        for i in 0..2000u32 {
            assert!(db.write(false, |tx| tx.put(&i.to_be_bytes(), &[7; 200])));
        }
        for i in 0..1000u32 {
            assert!(db.write(false, |tx| tx.remove(&i.to_be_bytes())));
        }
        db.drain(false, true);
        db.drain(true, false);
    }
    let db = Database::start(&path, false, 8 * MB);
    assert_eq!(value(&db, b"durable").unwrap(), b"1");
    assert_eq!(value(&db, b"weak").unwrap(), b"2");
    assert_eq!(db.read(|tx| tx.scan(&[0], &[1], 5000, true)).len(), 1000);
}

#[test]
fn create_refuses_existing_database() {
    let path = scratch("exclusive");
    drop(Database::start(&path, true, 8 * MB));
    let again = std::panic::catch_unwind(|| Database::start(&path, true, 8 * MB));
    let message = *again.err().unwrap().downcast::<String>().unwrap();
    assert!(message.contains("open failed"), "{message}");
}

#[test]
fn durable_commits_sync_the_log_and_weak_ones_do_not() {
    let dir = scratch("sync");
    let db = Database::start(&dir, true, 8 * MB);
    let syncs = || db.log_syncs();
    let before = syncs();
    for i in 0..50u32 {
        assert!(db.write(false, |tx| tx.put(&i.to_be_bytes(), b"weak")));
    }
    let weak = syncs() - before;
    let before = syncs();
    for i in 0..50u32 {
        assert!(db.write(true, |tx| tx.put(&i.to_be_bytes(), b"durable")));
    }
    let durable = syncs() - before;
    eprintln!("log syncs: weak {weak}, durable {durable}");
    assert!(durable >= 50, "durable commits did not sync: {durable}");
    assert!(weak < 10, "weak commits synced: {weak}");
}

/// Child half of `acknowledged_commits_survive_abort`: acknowledges
/// durable commits and aborts without closing or checkpointing.
#[test]
#[ignore = "run by acknowledged_commits_survive_abort"]
fn abort_child() {
    let Some(path) = std::env::var_os("ALDER_WT_CHILD") else {
        return;
    };
    let db = Database::start(path.as_ref(), true, 8 * MB);
    db.drain(true, false);
    for i in 0..100u32 {
        assert!(db.write(true, |tx| tx.put(&i.to_be_bytes(), &i.to_le_bytes())));
    }
    std::process::abort();
}

/// Recovery from the log after a process crash. This does not show that
/// the device honours fsync across power loss.
#[test]
fn acknowledged_commits_survive_abort() {
    let path = scratch("abort");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::abort_child", "--ignored", "--nocapture"])
        .env("ALDER_WT_CHILD", path.as_os_str())
        .status()
        .unwrap();
    assert!(!status.success(), "child did not abort");
    let db = Database::start(&path, false, 8 * MB);
    db.read(|tx| {
        for i in 0..100u32 {
            assert_eq!(tx.get(&i.to_be_bytes()).unwrap(), i.to_le_bytes());
        }
    });
}

#[test]
fn transaction_larger_than_cache() {
    let dir = scratch("large");
    let db = Database::start(&dir, true, 2 * MB);
    assert!(db.write(false, |tx| {
        for i in 0..2048u32 {
            tx.put(&i.to_be_bytes(), &[i as u8; 8192]);
        }
    }));
    db.read(|tx| assert_eq!(tx.scan(&[], &[0xff], 4096, true).len(), 2048));
}
