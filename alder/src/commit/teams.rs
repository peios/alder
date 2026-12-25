use super::*;
use crate::pager::Pager;
use std::sync::atomic::AtomicUsize;

pub(crate) fn check_filter(
    p: &Pending,
    base: u64,
    history: &crate::history::History,
    earlier: &Changes,
) -> bool {
    let mut seen = Seen::build(history, base, 256, true).unwrap();
    for key in earlier.keys() {
        seen.note(key);
    }
    p.filtered(base, history, earlier, |key| seen.maybe(key))
}

/// Exercise the same mailboxes as queued submitters, with deterministic
/// participation, and optionally interrupt one helper before it replies.
pub(crate) fn with_helpers<T>(
    pager: &Pager,
    changes: &Arc<Changes>,
    helpers: usize,
    interrupt: Option<usize>,
    run: impl FnOnce(&Input<'_>) -> T,
) -> (T, usize) {
    let started = AtomicUsize::new(0);
    let result = std::thread::scope(|scope| {
        let mut waiting = Vec::new();
        for index in 0..helpers {
            let (send, recv) = sync_channel(1);
            waiting.push(send);
            let started = &started;
            scope.spawn(move || {
                while let Ok(Reply::Work(f)) = recv.recv() {
                    started.fetch_add(1, Relaxed);
                    if interrupt == Some(index) {
                        break;
                    }
                    f(pager);
                }
            });
        }
        let mut input: Input<'_> = pager.into();
        input.help = Some(Assistance {
            changes,
            waiting: &waiting,
        });
        run(&input)
    });
    (result, started.load(Relaxed))
}

#[test]
fn colliding_point_filter_preserves_fifo_conflicts_and_commit_order() -> Result<()> {
    queued_writers(false, false, false)
}

#[test]
fn split_groups_revalidate_conflicts_and_reuse_waiting_submitters() -> Result<()> {
    queued_writers(true, false, false)
}

#[test]
#[ignore = "walk process and power interruptions through publication and checkpoint"]
fn cooperative_publication_and_splitting_recover_exact_prefixes() -> Result<()> {
    for overlap in [false, true] {
        queued_writers(false, true, overlap)?;
        queued_writers(true, true, overlap)?;
    }
    Ok(())
}

// Hold the writer position until the first caller owns its turn and
// all remaining requests have joined the queue in the intended order.
pub(super) fn queue_in_order(
    db: &crate::Database,
    transactions: Vec<crate::WriteTransaction>,
) -> Vec<Result<Receipt>> {
    std::thread::scope(|s| {
        let guard = db.inner.lock_writer().unwrap();
        let mut joined = Vec::new();
        for (index, tx) in transactions.into_iter().enumerate() {
            // The reserve request always takes its own turn, even when
            // another writer arrives before it starts gathering a group.
            joined.push(s.spawn(move || {
                if index == 0 {
                    tx.commit_using_reserve()
                } else {
                    tx.commit()
                }
            }));
            let end = Instant::now() + Duration::from_secs(10);
            loop {
                let (active, count, _) = db.inner.queue.status();
                if active && count == index {
                    break;
                }
                assert!(Instant::now() < end, "missing queued writer {index}");
                std::thread::yield_now();
            }
        }
        drop(guard);
        joined.into_iter().map(|h| h.join().unwrap()).collect()
    })
}

/// With `overlap`, a checkpoint has just been cut when the writers queue.
fn queued_writers(split: bool, interrupt: bool, overlap: bool) -> Result<()> {
    use crate::fault::{FaultDevice, Image, Survivors};
    use crate::{Database, Options, Scan};
    let dev = FaultDevice::new(Image::empty());
    let options = if split {
        // The log holds two successful 512-key writers at a time. The
        // original decision must be discarded and the queue split again
        // after the first subdivision. The last writers then conflict
        // with installed history instead of the in-flight group.
        Options {
            log_layout: Some(crate::LogLayout::Extended),
            log_file_bytes: crate::storage::LOG_START + (168 << 10),
            ..Options::default()
        }
    } else if overlap {
        Options {
            dirty_bytes: 1 << 20,
            ..Options::default()
        }
    } else {
        Options::default()
    };
    let db = Database::from_device(options, Some((Arc::new(dev.clone()), true)))?;
    db.overlapped_checkpoints(overlap)?;
    db.set_space_reserve(crate::SpaceReserve {
        data_bytes: 4096,
        log_bytes: 4096,
    })?;
    let mut load = db.write()?;
    let store = load.create_store("items")?;
    let journal = load.create_journal("events")?;
    // Identical store, length and last eight bytes force a collision.
    let key = |id: u32| (u128::from(id) << 64).to_be_bytes();
    for i in 0..4096 {
        if split && i > 0 && i % 512 == 0 {
            load.commit()?;
            load = db.write()?;
        }
        load.put(&store, key(i), [0; 100])?;
    }
    load.commit()?;
    let in_flight = || {
        let writer = db.inner.lock_writer().unwrap();
        writer.as_ref().unwrap().in_flight()
    };
    if overlap {
        let store = db.create_store("pad")?;
        for i in 0.. {
            if in_flight() {
                break;
            }
            assert!(i < 40, "no checkpoint began, split={split}");
            let mut pad = db.write()?;
            pad.put(&store, "pad", vec![i; 16 << 10])?;
            pad.commit()?;
        }
    }
    let current = db.read()?;
    let mut transactions = Vec::new();
    for i in 0..=10u32 {
        let mut w = db.write()?;
        match i {
            // One blocker before the group, then six disjoint writers.
            0 => w.put(&store, key(9000), b"earlier")?,
            1..=6 => {
                for j in 0..512 {
                    w.put(&store, key(j * 6 + i - 1), [i as u8; 100])?;
                }
            }
            // Three distinct conflicts and one absent predicate.
            7 => w.put(&store, key(9000), b"late")?,
            8 => w.put(&store, key(11), b"late")?,
            9 => {
                w.get(&store, key(0))?;
            }
            10 => {
                w.keys(&journal, Scan::all())?;
            }
            _ => unreachable!(),
        }
        if i > 0 {
            w.append(&journal, [i as u8])?;
        }
        transactions.push(w);
    }
    let groups = db.stats().groups;
    let start = current.sequence();
    let first = dev.position();
    for (index, result) in queue_in_order(&db, transactions).into_iter().enumerate() {
        if index < 7 {
            assert_eq!(result.unwrap().sequence(), start + 1 + index as u64);
        } else {
            assert!(matches!(result, Err(Error::Conflict)));
        }
    }
    if split {
        assert!(db.stats().groups >= groups + 4);
    } else {
        assert_eq!(db.stats().groups, groups + 2);
    }
    assert_eq!(current.get(&store, key(0))?, Some(vec![0; 100]));
    assert!(current.keys(&journal, Scan::all())?.is_empty());
    drop(current);
    let stats = db.stats();
    assert_eq!(
        (
            stats.staging_bytes,
            stats.active_views,
            stats.queued_writers
        ),
        (0, 0, 0)
    );
    if interrupt {
        let ack = dev.position();
        db.checkpoint()?;
        check_restarts(&dev, first, ack, start, split, overlap)?;
    }
    drop(db);
    let disk = dev.image().after_power_loss(Survivors::Nothing);
    let reopened = Database::from_device(
        Options::default(),
        Some((Arc::new(FaultDevice::new(disk)), false)),
    )?;
    let r = reopened.read_durable()?;
    let store = r.store("items")?;
    for j in 0..3072 {
        assert_eq!(r.get(&store, key(j))?, Some(vec![(j % 6 + 1) as u8; 100]));
    }
    let events = r.scan(&r.store("events")?, Scan::all())?;
    assert_eq!(events.len(), 6);
    for (i, (k, v)) in events.iter().enumerate() {
        assert_eq!(*v, [i as u8 + 1]);
        assert_eq!(
            *k,
            Stamp {
                sequence: start + 2 + i as u64,
                ordinal: 0
            }
            .encode()
        );
    }
    reopened.verify()
}

fn check_restarts(
    device: &crate::fault::FaultDevice,
    first: usize,
    ack: usize,
    start: u64,
    split: bool,
    overlap: bool,
) -> Result<()> {
    use crate::fault::{CrashPoint, FaultDevice, Interruption, Survivors};
    use crate::{Database, Options, Scan};

    let trace = device.trace();
    let mut rng = crate::campaign::Rng::from_env();
    let mut checked = 0;
    let mut seen = [false; 8];
    for cut in first..=trace.len() {
        for interruption in [
            Interruption::Power(Survivors::Nothing),
            Interruption::Power(Survivors::Everything),
            Interruption::Power(Survivors::Sectors(rng.next())),
            Interruption::Power(Survivors::Torn(rng.next())),
            Interruption::Process { applied: 0 },
        ] {
            let point = CrashPoint { cut, interruption };
            let copy = FaultDevice::new(trace.replay(point));
            let db = Database::from_device(Options::default(), Some((Arc::new(copy), false)))
                .unwrap_or_else(|e| {
                    panic!("restart {point:?}, split={split}, overlap={overlap}: {e}")
                });
            let view = db.read_durable()?;
            let prefix = view.sequence().checked_sub(start).unwrap() as usize;
            assert!(prefix <= 7, "{point:?}");
            if !split {
                // One separate reserve transaction, then one atomic group.
                assert!(matches!(prefix, 0 | 1 | 7), "{point:?}");
            }
            if cut >= ack {
                assert_eq!(prefix, 7, "{point:?}");
            }
            seen[prefix] = true;
            let committed = prefix.saturating_sub(1);
            let rows = view.scan(&view.store("items")?, Scan::all())?;
            assert_eq!(rows.len(), 4096 + usize::from(prefix > 0));
            for (i, (key, value)) in rows.iter().take(4096).enumerate() {
                assert_eq!(key, &(u128::try_from(i).unwrap() << 64).to_be_bytes());
                let owner = i % 6 + 1;
                let byte = if i < 3072 && owner <= committed {
                    owner as u8
                } else {
                    0
                };
                assert_eq!(value, &[byte; 100], "row {i} at {point:?}");
            }
            if prefix > 0 {
                assert_eq!(rows[4096].0, (9000_u128 << 64).to_be_bytes());
                assert_eq!(rows[4096].1, b"earlier");
            }
            let events = view.scan(&view.store("events")?, Scan::all())?;
            assert_eq!(events.len(), committed, "{point:?}");
            for (i, (key, value)) in events.into_iter().enumerate() {
                assert_eq!(
                    key,
                    Stamp {
                        sequence: start + 2 + i as u64,
                        ordinal: 0
                    }
                    .encode()
                );
                assert_eq!(value, [i as u8 + 1]);
            }
            db.verify()?;
            checked += 1;
        }
    }
    assert!(seen[0] && seen[1] && seen[7]);
    assert_eq!(seen[2..7].contains(&true), split);
    eprintln!(
        "cooperative restarts split={split} overlap={overlap} checked={checked} prefixes={seen:?}"
    );
    Ok(())
}
