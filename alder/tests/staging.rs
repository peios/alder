//! Staging charges for batches and values under construction.
use alder::{Database, Error, Isolation, Options, Pressure, Store, WriteTransaction};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

/// Counts allocations made by the current thread only, so tests running
/// in parallel do not disturb each other.
struct Counting;

thread_local! {
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    static HOLD_FREE: Cell<bool> = const { Cell::new(false) };
}

const LARGE: usize = 1 << 20;
static FREE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call forwards to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATED.try_with(|n| n.set(n.get().saturating_add(layout.size())));
        // SAFETY: the caller upholds the `GlobalAlloc` contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // Only the armed worker can stop here. Don't allocate, lock,
        // call the database or unwind in an allocator hook.
        if layout.size() >= LARGE && HOLD_FREE.try_with(|b| b.replace(false)).unwrap_or(false) {
            FREE.store(1, SeqCst);
            while FREE.load(SeqCst) == 1 {
                std::hint::spin_loop();
            }
        }
        // SAFETY: the caller upholds the `GlobalAlloc` contract.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = ALLOCATED.try_with(|n| n.set(n.get().saturating_add(size)));
        // SAFETY: the caller upholds the `GlobalAlloc` contract.
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// Bytes allocated on this thread while running `f`.
fn allocated<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOCATED.with(Cell::get);
    let out = f();
    (out, ALLOCATED.with(Cell::get) - before)
}

/// Charge of one row: fixed overhead, store prefix, key and value.
const fn row(key: usize, value: usize) -> usize {
    96 + 16 + key + value
}

const VALUE: usize = 100;
const ROW: usize = row(4, VALUE);

fn key(i: u32) -> [u8; 4] {
    i.to_be_bytes()
}

fn rows(n: u32) -> impl Iterator<Item = ([u8; 4], Option<[u8; VALUE]>)> {
    (0..n).map(|i| (key(i), Some([i as u8; VALUE])))
}

fn open(staging: usize, transaction: usize) -> alder::Result<(Database, Store)> {
    let mut options = Options::default();
    options.staging_bytes = staging;
    options.transaction_bytes = transaction;
    let db = options.memory()?;
    let s = db.create_store("s")?;
    Ok((db, s))
}

fn balanced(db: &Database, txs: &[&WriteTransaction]) {
    let staged: usize = txs.iter().map(|t| t.staged_bytes()).sum();
    assert_eq!(db.stats().staging_bytes, staged);
}

fn pressure<T: std::fmt::Debug>(r: alder::Result<T>) {
    assert!(
        matches!(r, Err(Error::Pressure(Pressure::Staging { .. }))),
        "{r:?}"
    );
}

#[test]
fn apply_charges_each_row_as_it_is_built() -> alder::Result<()> {
    let db = Database::memory()?;
    let s = db.create_store("s")?;
    let other = db.create_store("other")?;
    let mut tx = db.write()?;
    tx.put(&s, "x", [0; 10])?;
    let base = tx.staged_bytes();
    let edits = (0..64u32).map(|i| {
        // Everything pulled so far is charged, and nothing more.
        assert_eq!(db.stats().staging_bytes, base + i as usize * ROW);
        // No database lock is held while the caller's iterator runs.
        let mut w = db.write().unwrap();
        w.put(&other, key(i), "y").unwrap();
        w.commit().unwrap();
        (key(i), Some([1u8; VALUE]))
    });
    tx.apply(&s, edits)?;
    assert_eq!(tx.staged_bytes(), base + 64 * ROW);
    balanced(&db, &[&tx]);
    tx.commit()?;
    assert_eq!(db.stats().staging_bytes, 0);
    Ok(())
}

#[test]
fn apply_is_refused_before_the_batch_is_built() -> alder::Result<()> {
    let (db, s) = open(10 * ROW + ROW / 2, 4 << 20)?;
    let mut w = db.write()?;
    let j = w.create_journal("j")?;
    w.commit()?;
    let mut tx = db.write()?;
    tx.put(&s, key(0), [9; VALUE])?;
    let pulled = Cell::new(0);
    let edits = (100..1100u32).map(|i| {
        pulled.set(pulled.get() + 1);
        (key(i), Some(vec![1u8; VALUE]))
    });
    pressure(tx.apply(&s, edits));
    // One row was already staged, so the tenth batch row is refused.
    assert_eq!(pulled.get(), 10);
    assert_eq!(tx.staged_bytes(), ROW);
    balanced(&db, &[&tx]);
    assert_eq!(tx.get(&s, key(0))?, Some(vec![9; VALUE]));
    assert_eq!(tx.get(&s, key(100))?, None);

    // A large refused value is never copied.
    let big = vec![0u8; 1 << 20];
    let (r, bytes) = allocated(|| tx.apply(&s, [(key(1), Some(&big))]));
    pressure(r);
    assert!(bytes < 4096, "{bytes}");
    let (r, bytes) = allocated(|| tx.put(&s, key(1), &big));
    pressure(r);
    assert!(bytes < 4096, "{bytes}");
    let (r, bytes) = allocated(|| tx.append(&j, &big));
    pressure(r);
    assert!(bytes < 4096, "{bytes}");
    balanced(&db, &[&tx]);
    Ok(())
}

#[test]
fn a_second_writer_cannot_spend_credits_for_a_value_still_being_freed() -> alder::Result<()> {
    let limit = LARGE + 1024;
    let (db, s) = open(limit, limit)?;
    let big = vec![0; LARGE];
    let mut early = Vec::new();
    for case in ["abort", "put", "apply", "repeated", "rejected"] {
        let mut tx = db.write()?;
        if matches!(case, "abort" | "put" | "apply") {
            tx.put(&s, "a", &big)?;
        }
        FREE.store(0, SeqCst);
        let (s, value) = (&s, big.as_slice());
        std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                HOLD_FREE.set(true);
                match case {
                    "abort" => drop(tx),
                    "put" => tx.put(s, "a", []).unwrap(),
                    "apply" => tx.apply(s, [("a", None::<&[u8]>)]).unwrap(),
                    "repeated" => tx.apply(s, [("a", Some(value)), ("a", None)]).unwrap(),
                    _ => assert!(
                        tx.apply(s, [("a", Some(value)), ("b", Some(value))])
                            .is_err()
                    ),
                }
            });
            // These private edits hold no database locks. Release the worker
            // before any assertion, even when the expected free never ran.
            while FREE.load(SeqCst) == 0 && !worker.is_finished() {
                std::thread::yield_now();
            }
            let held = catch_unwind(AssertUnwindSafe(|| db.stats().staging_bytes));
            let armed = FREE.swap(2, SeqCst);
            worker.join().unwrap();
            assert_eq!(armed, 1, "no large value dropped on {case}");
            if held.unwrap() < LARGE {
                early.push(case);
            }
        });
        assert_eq!(db.stats().staging_bytes, 0);
    }
    assert!(early.is_empty(), "early staging refunds on {early:?}");
    Ok(())
}

#[test]
fn completed_batches_are_charged_net() -> alder::Result<()> {
    let db = Database::memory()?;
    let s = db.create_store("s")?;
    let mut tx = db.write()?;
    tx.apply(&s, rows(10))?;
    assert_eq!(tx.staged_bytes(), 10 * ROW);
    // Shrinking staged rows refunds the difference.
    tx.apply(&s, (0..10u32).map(|i| (key(i), Some([0u8; 4]))))?;
    assert_eq!(tx.staged_bytes(), 10 * row(4, 4));
    balanced(&db, &[&tx]);
    // Repeated keys within a batch are charged once.
    let repeated = (0..30u32).map(|i| (key(100 + i % 3), Some([0u8; VALUE])));
    tx.apply(&s, repeated)?;
    assert_eq!(tx.staged_bytes(), 10 * row(4, 4) + 3 * ROW);
    // Deletions of staged rows are charged as deletions.
    tx.apply(&s, (0..10u32).map(|i| (key(i), None::<&[u8]>)))?;
    assert_eq!(tx.staged_bytes(), 10 * row(4, 0) + 3 * ROW);
    balanced(&db, &[&tx]);
    Ok(())
}

#[test]
fn replacements_near_the_limit() -> alder::Result<()> {
    let big = row(1, 1000);
    let (db, s) = open(big, 1 << 20)?;
    let mut tx = db.write()?;
    tx.put(&s, "a", [0; 1000])?;
    // A single-row replacement is charged net, as before.
    tx.put(&s, "a", [1; 1000])?;
    tx.compare_exchange(&s, "a", Some(&[1; 1000]), Some(&[2; 1000]))?;
    assert_eq!(db.stats().staging_bytes, big);
    // A batch must hold its rows until it is merged, even if it replaces
    // staged rows of the same size.
    pressure(tx.apply(&s, [("a", Some([3; 1000]))]));
    assert_eq!(tx.get(&s, "a")?, Some(vec![2; 1000]));
    balanced(&db, &[&tx]);
    drop(tx);

    // Within one batch, a repeated key returns the earlier edit's credits.
    let mut tx = db.write()?;
    tx.apply(&s, (0..20u8).map(|i| ("a", Some([i; 1000]))))?;
    assert_eq!(tx.staged_bytes(), big);
    assert_eq!(tx.get(&s, "a")?, Some(vec![19; 1000]));
    balanced(&db, &[&tx]);
    Ok(())
}

#[test]
fn failed_batches_refund_their_claim() -> alder::Result<()> {
    let mut options = Options::default();
    options.max_edits = 25;
    // Reads in the checks below would otherwise add observations.
    options.isolation = Isolation::Snapshot;
    options.transaction_bytes = 20 * ROW;
    let db = options.memory()?;
    let s = db.create_store("s")?;
    let mut w = db.write()?;
    let j = w.create_journal("j")?;
    w.commit()?;
    let mut tx = db.write()?;
    tx.apply(&s, rows(5))?;
    let held = tx.staged_bytes();
    let check = |tx: &WriteTransaction| -> alder::Result<()> {
        assert_eq!(tx.staged_bytes(), held);
        balanced(&db, &[tx]);
        assert_eq!(tx.get(&s, key(4))?, Some(vec![4; VALUE]));
        assert_eq!(tx.get(&s, key(50))?, None);
        Ok(())
    };
    let more = |n: u32| (50..50 + n).map(|i| (key(i), Some([0u8; VALUE])));

    let r = tx.apply(&s, more(21));
    assert!(matches!(r, Err(Error::Limit("edit batch"))), "{r:?}");
    check(&tx)?;
    let r = tx.apply(&s, (50..80u32).map(|i| (key(i), None::<&[u8]>)));
    assert!(matches!(r, Err(Error::Limit("edit count"))), "{r:?}");
    check(&tx)?;
    let r = tx.apply(&s, (50..71u32).map(|i| (key(i), None::<&[u8]>)));
    assert!(matches!(r, Err(Error::Limit("transaction edits"))), "{r:?}");
    check(&tx)?;
    let r = tx.apply(&s, more(16));
    assert!(matches!(r, Err(Error::Limit("transaction bytes"))), "{r:?}");
    check(&tx)?;
    let long = vec![0u8; alder::MAX_KEY_SIZE + 1];
    let r = tx.apply(
        &s,
        more(3).map(|(k, v)| (k.to_vec(), v)).chain([(long, None)]),
    );
    assert!(matches!(r, Err(Error::Limit("key size"))), "{r:?}");
    check(&tx)?;
    let huge = vec![0u8; (16 << 20) + 1];
    let r = tx.apply(
        &s,
        [(&b"a"[..], Some(&[0u8][..])), (&b"b"[..], Some(&huge[..]))],
    );
    assert!(matches!(r, Err(Error::Limit("value size"))), "{r:?}");
    check(&tx)?;
    let r = tx.apply(&j, [(key(0), None::<&[u8]>), (key(1), Some(&[0][..]))]);
    assert!(matches!(r, Err(Error::Invalid(_))), "{r:?}");
    check(&tx)?;

    // An unwinding iterator or key conversion leaves the transaction usable.
    let r = catch_unwind(AssertUnwindSafe(|| {
        tx.apply(
            &s,
            more(10).map(|(k, v)| {
                assert_ne!(k, key(55), "iterator panic");
                (k, v)
            }),
        )
    }));
    assert!(r.is_err());
    check(&tx)?;
    struct Bad(u32);
    impl AsRef<[u8]> for Bad {
        fn as_ref(&self) -> &[u8] {
            assert_ne!(self.0, 3, "key panic");
            b"k"
        }
    }
    let r = catch_unwind(AssertUnwindSafe(|| {
        tx.apply(&s, (0..5).map(|i| (Bad(i), Some([0u8; VALUE]))))
    }));
    assert!(r.is_err());
    check(&tx)?;
    tx.apply(&s, more(15))?;
    assert_eq!(tx.staged_bytes(), 20 * ROW);
    balanced(&db, &[&tx]);
    drop(tx);
    assert_eq!(db.stats().staging_bytes, 0);
    Ok(())
}

#[test]
fn concurrent_batches_share_the_budget() -> alder::Result<()> {
    const WRITERS: usize = 4;
    const ROWS: u32 = 8;
    let (db, s) = open(WRITERS * ROWS as usize * ROW, 1 << 20)?;
    let built = Barrier::new(WRITERS + 1);
    let checked = Barrier::new(WRITERS + 1);
    std::thread::scope(|scope| -> alder::Result<()> {
        let writers: Vec<_> = (0..WRITERS as u32)
            .map(|w| {
                let (db, s, built, checked) = (&db, &s, &built, &checked);
                scope.spawn(move || -> alder::Result<WriteTransaction> {
                    let mut tx = db.write()?;
                    let mut edits = (0..ROWS).map(|i| (key(w * 100 + i), Some([0u8; VALUE])));
                    // Pause after the last row is claimed, before the merge.
                    let paused = std::iter::from_fn(|| {
                        let next = edits.next();
                        if next.is_none() {
                            built.wait();
                            checked.wait();
                        }
                        next
                    });
                    tx.apply(s, paused)?;
                    Ok(tx)
                })
            })
            .collect();
        built.wait();
        let full = WRITERS * ROWS as usize * ROW;
        let peak = db.stats().staging_bytes;
        let mut late = db.write()?;
        let refused = (
            late.put(&s, "late", ""),
            late.apply(&s, [("late", None::<&[u8]>)]),
        );
        // Release the writers before asserting, so a failure cannot hang.
        checked.wait();
        assert_eq!(peak, full);
        pressure(refused.0);
        pressure(refused.1);
        let txs = writers
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<alder::Result<Vec<_>>>()?;
        assert!(txs.iter().all(|t| t.staged_bytes() == ROWS as usize * ROW));
        let refs: Vec<_> = txs.iter().collect();
        balanced(&db, &refs);
        assert_eq!(db.stats().staging_bytes, full);
        drop(txs);
        assert_eq!(db.stats().staging_bytes, 0);
        late.put(&s, "late", "")?;
        Ok(())
    })
}

#[test]
fn drop_store_claims_its_deletions() -> alder::Result<()> {
    let db = Database::memory()?;
    let s = db.create_store("s")?;
    let mut w = db.write()?;
    w.apply(&s, rows(40))?;
    w.commit()?;

    // The catalog deletion's charge, measured on an empty store.
    let mut tx = db.write()?;
    let empty = tx.create_store("e")?;
    tx.commit()?;
    let mut tx = db.write()?;
    tx.drop_store(&empty)?;
    let entry = tx.staged_bytes();
    drop(tx);

    // Forty deletions replace the staged row, plus the catalog entry.
    let mut tx = db.write()?;
    tx.put(&s, key(0), [1; VALUE])?;
    tx.drop_store(&s)?;
    assert_eq!(tx.staged_bytes(), entry + 40 * row(4, 0));
    balanced(&db, &[&tx]);
    drop(tx);

    // Refused partway through the scan: the claim returns and the store
    // remains. Serializable writers keep what the scan observed.
    let mut budget = db.memory_budget();
    budget.staging_bytes = entry + 10 * row(4, 0);
    db.set_memory_budget(budget)?;
    assert_eq!(db.isolation(), Isolation::Serializable);
    let mut tx = db.write()?;
    // Refused at one row's claim, not after building the whole batch.
    let r = tx.drop_store(&s);
    assert!(
        matches!(r, Err(Error::Pressure(Pressure::Staging { requested, .. })) if requested <= row(4, 0)),
        "{r:?}"
    );
    assert!(tx.store("s").is_ok());
    assert_eq!(tx.get(&s, key(39))?, Some(vec![39; VALUE]));
    balanced(&db, &[&tx]);
    let observed = tx.staged_bytes();
    assert!(observed > 0);

    let mut other = db.write()?;
    other.put(&s, key(0), "changed")?;
    // `tx` holds its observations; `other` needs only a little room.
    other.commit()?;
    let r = tx.commit();
    assert!(matches!(r, Err(Error::Conflict)), "{r:?}");
    assert_eq!(db.stats().staging_bytes, 0);
    Ok(())
}
