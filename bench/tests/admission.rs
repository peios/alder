//! Exercise Core's reader slots and staging credits with Loom atomics. The tests model
//! the publication guard and calls from Registry. OnceLock initialization
//! and the thread-local probe hint are outside the model. Initialize the
//! slots up front so only the actual admission protocol can affect results.
use alder::{Error, Pressure, Result};
use loom::sync::{Arc, RwLock};
use loom::thread;

// Loom 0.7 still calls try_update by its original name. Keep the
// compatibility layer here so Core can use the current std API.
mod atomic {
    use loom::sync::atomic::AtomicUsize as Counter;
    pub(super) use loom::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    pub(super) struct AtomicUsize(Counter);

    impl AtomicUsize {
        pub(super) fn new(value: usize) -> Self {
            Self(Counter::new(value))
        }

        pub(super) fn try_update(
            &self,
            set: Ordering,
            fetch: Ordering,
            change: impl FnMut(usize) -> Option<usize>,
        ) -> Result<usize, usize> {
            self.0.fetch_update(set, fetch, change)
        }
    }

    impl std::ops::Deref for AtomicUsize {
        type Target = Counter;

        fn deref(&self) -> &Counter {
            &self.0
        }
    }
}

#[path = "../../alder/src/lease/readers.rs"]
mod readers;
#[path = "../../alder/src/budget/staging.rs"]
mod staging;
use readers::Readers;
use staging::Staging;

fn initialized() -> Arc<Readers> {
    let slots = Arc::new(Readers::default());
    let slot = slots.register(0, 1).unwrap().unwrap();
    assert_eq!(slots.earliest().unwrap().0, 0);
    slots.unregister(slot);
    assert!(slots.earliest().is_none());
    slots
}

/// A registration arriving during a tight commit either sees the released
/// root itself, or joins the current publisher's finite list. A panic can
/// disconnect that list without acquiring publication access. Model the
/// queue lock, the recheck under it and the single reply slot explicitly.
#[test]
fn a_paused_registration_cannot_miss_its_handoff() {
    use loom::sync::Mutex;
    for panic in [false, true] {
        loom::model(move || {
            let paused = Arc::new(RwLock::new(true));
            let queue = Arc::new(Mutex::new((false, false))); // stopped, registered
            let replies = Arc::new(atomic::AtomicUsize::new(0));
            let reader = {
                let (paused, queue, replies) = (paused.clone(), queue.clone(), replies.clone());
                thread::spawn(move || {
                    let view = paused.read().unwrap();
                    if *view {
                        let mut line = queue.lock().unwrap();
                        if !line.0 {
                            line.1 = true;
                            return;
                        }
                    }
                    replies.fetch_add(1, atomic::Ordering::Relaxed);
                })
            };
            if !panic {
                *paused.write().unwrap() = false;
            }
            let arrived = {
                let mut line = queue.lock().unwrap();
                line.0 = panic;
                std::mem::take(&mut line.1)
            };
            if arrived {
                assert!(panic || !*paused.read().unwrap());
                replies.fetch_add(1, atomic::Ordering::Relaxed);
            }
            reader.join().unwrap();
            assert!(!queue.lock().unwrap().1);
            assert_eq!(replies.load(atomic::Ordering::Relaxed), 1);
        });
    }
}

// Model a single stripe of Pager's physical read pins. The same stripe
// must be safe after a wrap back to bank 0. The old checkpoint's slots
// may be reused once the publisher has drained its bank. A reader never
// needs to reacquire publication access to finish the I/O.
#[test]
fn handing_off_the_root_keeps_its_slots_until_the_last_read_finishes() {
    use atomic::{AtomicUsize, Ordering::Relaxed};
    loom::model(|| {
        let root = Arc::new(RwLock::new(0_usize));
        let pins = Arc::new([RwLock::new(()), RwLock::new(())]);
        let retired = Arc::new(AtomicUsize::new(0));
        let reader = {
            let root = root.clone();
            let pins = pins.clone();
            let retired = retired.clone();
            thread::spawn(move || {
                let view = root.read().unwrap();
                let captured = *view;
                let pin = pins[captured % 2].read().unwrap();
                drop(view);
                assert!(retired.load(Relaxed) <= captured);
                drop(pin);
            })
        };
        for old in 0..2 {
            *root.write().unwrap() = old + 1;
            drop(pins[old % 2].write().unwrap());
            retired.store(old + 1, Relaxed);
        }
        reader.join().unwrap();
    });
}

#[test]
fn shrink_and_private_edit_cannot_both_claim_the_same_credits() {
    loom::model(|| {
        let staging = Arc::new(Staging::new(100));
        staging.replace(0, 40).unwrap();
        let writer = {
            let staging = staging.clone();
            thread::spawn(move || staging.replace(40, 90))
        };
        let shrunk = staging.resize(100, 65).is_ok();
        let charged = writer.join().unwrap().is_ok();
        assert_ne!(shrunk, charged);
        let limit = if shrunk { 65 } else { 100 };
        let used = if charged { 90 } else { 40 };
        assert_eq!(staging.used(limit), used);
        staging.refund(used);
        assert_eq!(staging.used(limit), 0);
    });
}

#[test]
fn partial_shrink_spends_only_free_credits_at_its_linearization_point() {
    loom::model(|| {
        let staging = Arc::new(Staging::new(100));
        staging.replace(0, 40).unwrap();
        let writer = {
            let staging = staging.clone();
            thread::spawn(move || staging.replace(0, 50).is_ok())
        };
        let limit = staging.shrink_to(100, 30);
        let charged = if writer.join().unwrap() { 90 } else { 40 };
        assert_eq!(limit, charged);
        assert_eq!(staging.used(limit), charged);
        staging.refund(charged);
        assert_eq!(staging.shrink_to(limit, 30), 30);
        assert_eq!(staging.used(30), 0);
    });
}

#[test]
fn concurrent_refund_replace_and_resize_conserve_the_budget() {
    loom::model(|| {
        let staging = Arc::new(Staging::new(100));
        staging.replace(0, 40).unwrap();
        staging.replace(0, 30).unwrap();
        let dropper = {
            let staging = staging.clone();
            thread::spawn(move || staging.refund(40))
        };
        let writer = {
            let staging = staging.clone();
            thread::spawn(move || {
                staging.replace(30, 20).unwrap();
                staging.replace(20, 55).is_ok()
            })
        };
        let limit = if staging.resize(100, 50).is_ok() {
            50
        } else {
            100
        };
        dropper.join().unwrap();
        let used = if writer.join().unwrap() { 55 } else { 20 };
        assert!(used <= limit);
        assert_eq!(staging.used(limit), used);
        staging.resize(limit, 125).unwrap();
        assert_eq!(staging.used(125), used);
        staging.refund(used);
        staging.replace(0, 125).unwrap();
        assert!(matches!(staging.replace(0, 1), Err(Error::Pressure(_))));
    });
}

#[test]
fn closing_admission_excludes_a_reader_between_reservation_and_install() {
    loom::model(|| {
        let slots = initialized();
        let sequence = Arc::new(RwLock::new(0_u64));
        let reader = {
            let slots = slots.clone();
            let sequence = sequence.clone();
            thread::spawn(move || {
                let guard = sequence.read().unwrap();
                let captured = *guard;
                let attempt = slots.register(captured, 1);
                drop(guard);
                match attempt {
                    Ok(Some(id)) => {
                        // A bulk switch cannot retain historical versions.
                        assert_eq!(*sequence.read().unwrap(), captured);
                        slots.unregister(id);
                    }
                    Err(Error::Busy) => {}
                    other => panic!("unexpected registration: {other:?}"),
                }
            })
        };
        slots.close();
        if slots.len() == 0
            && let Ok(guard) = sequence.try_write()
        {
            // try_publish drops this guard before writing the new root.
            drop(guard);
            *sequence.write().unwrap() = 1;
        }
        assert!(matches!(slots.register(1, 1), Err(Error::Busy)));
        slots.reopen();
        reader.join().unwrap();
        assert_eq!(slots.len(), 0);
        assert_eq!(slots.positions().count(), 0);
    });
}

#[test]
fn publication_keeps_the_first_change_for_a_live_view() {
    loom::model(|| {
        let slots = initialized();
        let state = Arc::new(RwLock::new((0_u64, None)));
        let reader = {
            let slots = slots.clone();
            let state = state.clone();
            thread::spawn(move || {
                let guard = state.read().unwrap();
                let captured = guard.0;
                let id = slots.register(captured, 1).unwrap().unwrap();
                drop(guard);
                let (latest, before) = *state.read().unwrap();
                if latest != captured {
                    assert_eq!(before, Some(captured));
                }
                slots.unregister(id);
            })
        };
        for next in 1..=2 {
            let mut state = state.write().unwrap();
            let protected = slots.positions().next();
            state.1 = protected.map(|s| {
                if s == state.0 {
                    state.0
                } else {
                    state.1.expect("lost preimage")
                }
            });
            state.0 = next;
        }
        reader.join().unwrap();
        assert_eq!(slots.len(), 0);
    });
}

#[test]
fn an_ordinary_writer_and_a_reader_share_the_last_place() {
    loom::model(|| {
        let slots = initialized();
        let reader = {
            let slots = slots.clone();
            thread::spawn(move || match slots.register(5, 1) {
                Ok(Some(id)) => {
                    assert_eq!(slots.len(), 1);
                    Some(id)
                }
                Err(Error::Pressure(_)) => None,
                other => panic!("unexpected registration: {other:?}"),
            })
        };
        let tracked = slots.reserve(1);
        let fast = reader.join().unwrap();
        assert_ne!(tracked.is_ok(), fast.is_some());
        if let Some(id) = fast {
            assert_eq!(slots.positions().next(), Some(5));
            // A transaction can move to another thread before being dropped.
            slots.unregister(id);
        } else {
            slots.release();
        }
        assert_eq!(slots.len(), 0);
        assert_eq!(slots.positions().count(), 0);
    });
}

#[test]
fn a_late_drop_after_revocation_cannot_free_a_reused_slot() {
    loom::model(|| {
        let slots = initialized();
        let old = slots.register(10, 1).unwrap().unwrap();
        let release = {
            let slots = slots.clone();
            thread::spawn(move || slots.unregister(old))
        };
        let count = slots.revoke_before(11);
        assert!(count <= 1);
        assert!(slots.revoked(10));
        assert!(!slots.revoked(11));
        // A concurrent drop can still be returning its count credit.
        let fresh = slots.register(11, 1);
        release.join().unwrap();
        let new = match fresh {
            Err(Error::Pressure(_)) => slots.register(11, 1).unwrap().unwrap(),
            Ok(Some(id)) => id,
            other => panic!("unexpected registration {other:?}"),
        };
        assert_eq!(slots.len(), 1);
        assert_eq!(slots.positions().collect::<Vec<_>>(), [11]);
        slots.unregister(new);
        assert_eq!(slots.len(), 0);
    });
}

#[test]
fn closed_gate_survives_concurrent_release_and_reopens() {
    loom::model(|| {
        let slots = initialized();
        let early = slots.register(10, 1).unwrap().unwrap();
        let closing = {
            let slots = slots.clone();
            thread::spawn(move || slots.unregister(early))
        };
        slots.close();
        assert!(slots.closed());
        let active = slots.len();
        assert!(active <= 1);
        if active == 0 {
            assert_eq!(slots.positions().count(), 0);
        }
        assert!(matches!(slots.reserve(1), Err(Error::Busy)));
        slots.reopen();
        assert!(!slots.closed());
        let second = slots.register(11, 1);
        closing.join().unwrap();
        match second {
            Ok(Some(id)) => {
                assert_eq!(slots.positions().collect::<Vec<_>>(), vec![11]);
                slots.unregister(id);
            }
            Err(Error::Pressure(_)) => {}
            other => panic!("unexpected registration: {other:?}"),
        }
        assert_eq!(slots.len(), 0);
        assert_eq!(slots.positions().count(), 0);
    });
}
