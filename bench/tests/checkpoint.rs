//! Check the exact pin and drain code on the weak-memory scheduler.
//! Register before the writer switches banks. Registration after that
//! switch sees the replacement root under the publication lock.
use loom::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use loom::sync::{Arc, RwLock, RwLockReadGuard};
use loom::thread;

#[path = "../../alder/src/pager/epoch.rs"]
mod epoch;

#[derive(Default)]
struct Model {
    epoch: epoch::Epoch,
    stripes: [RwLock<()>; 2],
    reused: AtomicBool,
}

fn race(wait: bool, broken: bool) {
    let stale = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let found = stale.clone();
    loom::model(move || {
        let m = Arc::new(Model::default());
        let root = m.epoch.current();
        let other = m.clone();
        let reader = thread::spawn(move || {
            let guard = if broken {
                // Negative control. Sampling before taking the lock lets
                // a writer reuse the page between the two operations.
                (other.epoch.current() == root).then(|| other.stripes[1].read().unwrap())
            } else {
                other.epoch.pin(&other.stripes[1], root)
            };
            guard.is_some() && other.reused.load(Relaxed)
        });
        if m.epoch.drain(m.stripes.iter(), wait) {
            m.reused.store(true, Relaxed);
            assert!(m.epoch.pin(&m.stripes[0], root).is_none());
        }
        if reader.join().unwrap() {
            found.store(true, Relaxed);
        }
        assert!(m.epoch.pin(&m.stripes[1], root).is_none());
    });
    assert_eq!(stale.load(Relaxed), broken);
}

#[test]
fn checkpoint_waits_out_each_pin() {
    race(true, false);
}

#[test]
fn maintenance_retries_instead_of_reusing_a_pinned_page() {
    race(false, false);
}

#[test]
fn stale_check_is_detected() {
    race(true, true);
}

/// A reader whose root is already stale must not queue on the stripe. A
/// drain can hold or await it for as long as another reader's I/O takes.
/// Here the stripe stays locked until the reader has returned, so a
/// reader that touched it would deadlock the model.
#[test]
fn a_stale_root_is_refused_without_touching_its_stripe() {
    loom::model(|| {
        let m = Arc::new(Model::default());
        let root = m.epoch.current();
        // Invalidate the root as a drain does, before it reaches a stripe.
        assert!(m.epoch.drain(std::iter::empty(), true));
        let held = m.stripes[1].write().unwrap();
        let other = m.clone();
        let reader = thread::spawn(move || other.epoch.pin(&other.stripes[1], root).is_none());
        assert!(reader.join().unwrap());
        drop(held);
        // The current root still pins once the stripe is free.
        assert!(m.epoch.pin(&m.stripes[1], m.epoch.current()).is_some());
    });
}
