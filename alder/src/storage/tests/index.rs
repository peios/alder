//! The map is expendable. Readers must never need to preserve it, and
//! no cut may pair one's checkpoint with another's allocation decisions.
use super::*;
use crate::PageChecks;

const QUICK: Limits = Limits {
    checks: PageChecks::OnRead,
    ..LIMITS
};

fn quick(image: Image) -> Result<Trial> {
    start(FaultDevice::new(image), QUICK)
}

fn database() -> Trial {
    let mut t = quick(empty()).unwrap();
    t.disk.log.ensure(&t.dev, QUICK, 64, BLOCK * 12).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    t.seal().unwrap();
    t.disk.verify().unwrap();
    t
}

#[test]
fn map_is_optional_and_a_substitute_cannot_authorise_reuse() {
    let mut t = database();
    let offset = t.dev.len(Wal).unwrap() - BLOCK;
    let image = t.dev.image();
    let previous = image.read(Wal, offset, BLOCK_SIZE);
    assert_eq!(&previous[..8], b"ALDERMAP");
    assert!(!open(image.clone()).unwrap().disk.used_index());
    assert!(quick(image.clone()).unwrap().disk.used_index());
    for byte in [0, 8, 24, 32, 33, BLOCK_SIZE - 1] {
        let mut damaged = image.clone();
        damaged.overwrite(Wal, offset + byte as u64, &[previous[byte] ^ 1]);
        let db = quick(damaged).unwrap();
        assert!(!db.disk.used_index());
        db.check(1);
        db.disk.verify().unwrap();
    }
    t.append(&batch(2), 2, true).unwrap();
    t.seal().unwrap();
    let mut stale = t.dev.image();
    stale.overwrite(Wal, offset, &previous);
    let mut recovered = quick(stale).unwrap();
    assert!(!recovered.disk.used_index());
    recovered.check(2);
    recovered.append(&batch(3), 3, true).unwrap();
    recovered.seal().unwrap();
    open(recovered.dev.image()).unwrap().check(3);
}

#[test]
fn a_fresh_chain_never_reuses_a_seed_even_for_the_same_map() {
    let t = database();
    let a = quick(t.dev.image()).unwrap();
    let b = quick(t.dev.image()).unwrap();
    for db in [&a, &b] {
        assert!(db.disk.used_index());
        assert_ne!(t.disk.anchor.tip.previous, db.disk.anchor.tip.previous);
        db.disk.verify().unwrap();
    }
    assert_ne!(a.disk.anchor.tip.previous, b.disk.anchor.tip.previous);
    assert_eq!(a.disk.anchor.root, b.disk.anchor.root);
}

#[test]
fn the_log_can_consume_the_entire_map() {
    let limits = Limits {
        log: LOG_START + 2 * BLOCK,
        ..QUICK
    };
    let mut t = start(FaultDevice::new(empty()), limits).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    t.seal().unwrap();
    let mut db = start(FaultDevice::new(t.dev.image()), limits).unwrap();
    assert!(db.disk.used_index());
    db.append(&batch(2), 2, true).unwrap();
    assert_eq!(db.disk.log.tip.offset, limits.log);
    let mut reopened = start(FaultDevice::new(db.dev.image()), limits).unwrap();
    assert!(!reopened.disk.used_index());
    reopened.check(2);
    reopened.disk.verify().unwrap();
    reopened.append(&batch(3), 3, true).unwrap();
    open(reopened.dev.image()).unwrap().check(3);
}

#[test]
fn map_never_overwrites_required_redo_during_checkpoint() {
    let limits = Limits {
        log: LOG_START + 2 * BLOCK,
        ..QUICK
    };
    let mut t = start(FaultDevice::new(empty()), limits).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    assert_eq!(t.disk.log.tip.offset, limits.log);
    let ack = t.dev.position();
    t.seal().unwrap();
    // The map actually displaced the end of our acknowledged frame.
    assert_eq!(t.dev.image().read(Wal, limits.log - BLOCK, 8), b"ALDERMAP");
    let mut interrupted = 0;
    for cut in t.dev.trace().crashes(cuts()).filter(|c| c.point.cut >= ack) {
        let db = start(FaultDevice::new(cut.image), limits)
            .unwrap_or_else(|e| panic!("{:?}: {e}", cut.point));
        db.check(1);
        db.disk.verify().unwrap();
        interrupted += 1;
    }
    assert!(interrupted > 10);
}

#[test]
fn verification_checks_both_headers_and_the_complete_active_log() {
    for (file, offset) in [
        (Data, 0),
        (Data, GUARD),
        (Wal, 0),
        (Wal, GUARD),
        (Wal, LOG_START),
        (Wal, LOG_START + BLOCK),
    ] {
        let mut t = database();
        let edits = Changes::from([(key(1), Some(key(2)))]);
        t.append(&edits, 2, true).unwrap();
        t.disk.verify().unwrap();
        if offset == LOG_START + BLOCK {
            // A torn weak successor is ignorable on reopen. Here the
            // verifier knows the live end and must report the damage.
            t.append(&edits, 3, false).unwrap();
        }
        t.dev.write(file, offset, b"XXXX").unwrap();
        if offset == LOG_START {
            // Recovery can restore this frame from a witness. An online
            // check must still report its absence and leave it untouched.
            let log = t.disk.log.verify(&t.dev, t.disk.anchor.tip).unwrap();
            assert!(log.repair.is_some());
            assert_eq!(log.end, t.disk.log.tip);
        }
        assert!(
            matches!(t.disk.verify(), Err(Error::Corrupt(_))),
            "{file:?} {offset}"
        );
        assert_eq!(t.dev.image().read(file, offset, 4), b"XXXX");
    }
}

#[test]
fn verification_compares_the_actual_allocations_even_when_counts_match() {
    let mut t = database();
    t.disk
        .arena
        .release(&[t.disk.anchor.root.unwrap().slot])
        .unwrap();
    t.disk.arena.live += 1;
    assert!(matches!(
        t.disk.verify(),
        Err(Error::Corrupt("incorrect allocation map"))
    ));
}

#[test]
fn partial_log_and_private_publication_can_both_restart() {
    let mut t = database();
    t.append(&batch(2), 2, false).unwrap();
    t.disk.verify().unwrap();
    let mut db = quick(t.dev.image()).unwrap();
    assert!(db.disk.used_index());
    db.check(2);
    db.disk.verify().unwrap();
    let mut work = db.disk.begin_private(32 * BLOCK).unwrap();
    db.disk.stage(&mut work, &db.pager, &batch(3)).unwrap();
    db.tree = db.disk.finish_private(&mut work, 3, false).unwrap();
    let reopened = quick(db.dev.image()).unwrap();
    assert!(reopened.disk.used_index());
    reopened.check(3);
    reopened.disk.verify().unwrap();
}

#[test]
fn full_check_finds_damage_on_deferred_pages_even_if_cached() {
    let t = database();
    let mut damaged = t.dev.image();
    let at = t.disk.anchor.root.unwrap().slot * BLOCK;
    damaged.overwrite(Data, at, b"XXXX");
    assert!(matches!(open(damaged.clone()), Err(Error::Corrupt(_))));
    let lazy = quick(damaged).unwrap();
    assert!(lazy.disk.used_index());
    assert!(matches!(lazy.disk.verify(), Err(Error::Corrupt(_))));
    assert!(matches!(
        lazy.tree.get(&lazy.pager, &key(1)),
        Err(Error::Corrupt(_))
    ));

    t.check(1);
    t.dev.write(Data, at, b"XXXX").unwrap();
    t.check(1);
    assert!(matches!(t.disk.verify(), Err(Error::Corrupt(_))));
}

#[test]
fn actual_read_errors_are_never_interpreted_as_a_stale_map() {
    let t = database();
    let mut baseline = quick(t.dev.image()).unwrap();
    baseline.check(1);
    let before = baseline.dev.calls().len();
    baseline.seal().unwrap();
    // Reopen with each WAL read failed in turn.
    let count = baseline.dev.calls()[..before]
        .iter()
        .filter(|c| **c == (Call::Read, Wal))
        .count();
    for i in 0..count {
        let d = FaultDevice::new(t.dev.image());
        d.inject(Fault::on(Call::Read).file(Wal).after(i));
        assert!(matches!(start(d, QUICK), Err(Error::Io(_))), "read {i}");
    }
}

#[test]
fn map_switches_and_slot_reuse_survive_two_crashes() {
    let image = database()
        .dev
        .image()
        .after_power_loss(Survivors::Everything);
    let mut t = quick(image).unwrap();
    let before = t.dev.position();
    t.append(&batch(2), 2, true).unwrap();
    let ack = t.dev.position();
    t.seal().unwrap();
    let mut work = t.disk.begin_private(32 * BLOCK).unwrap();
    t.disk.stage(&mut work, &t.pager, &batch(3)).unwrap();
    let switch = t.dev.position();
    t.tree = t.disk.finish_private(&mut work, 3, false).unwrap();
    let done = t.dev.position();
    t.append(&batch(4), 4, true).unwrap();
    let last = t.dev.position();
    t.seal().unwrap();
    let mut count = 0;
    for cut in t.dev.trace().crashes(cuts()) {
        let p = cut.point.cut;
        let lo = if p >= last {
            4
        } else if p >= done {
            3
        } else if p >= ack {
            2
        } else {
            1
        };
        let hi = if p <= before {
            1
        } else if p <= switch {
            2
        } else if p <= done {
            3
        } else {
            4
        };
        let mut db = quick(cut.image.clone()).unwrap_or_else(|e| panic!("{:?} {e}", cut.point));
        let n = db.disk.seq();
        assert!((lo..=hi).contains(&n), "{:?}: {n}", cut.point);
        // A process crash can expose an unacknowledged publish solely
        // through cached writes. An interruption *during recovery* can
        // still lose those, never the last acknowledged sequence.
        let floor = if cut.image.has_unsynced(Data) || cut.image.has_unsynced(Wal) {
            lo
        } else {
            n
        };
        db.check(n as u8);
        db.disk.verify().unwrap();
        open(cut.image).unwrap().check(n as u8);
        let reopened = db.dev.position();
        db.append(&batch(5), 5, true).unwrap();
        let confirmed = db.dev.position();
        db.seal().unwrap();
        for next in db.dev.trace().crashes(cuts()).step_by(11) {
            let mut d = quick(next.image)
                .unwrap_or_else(|e| panic!("{:?} {:?} {e}", cut.point, next.point));
            let m = d.disk.seq();
            let valid = if next.point.cut < reopened {
                (floor..=n).contains(&m)
            } else if next.point.cut == reopened {
                m == n
            } else if next.point.cut < confirmed {
                m == n || m == 5
            } else {
                m == 5
            };
            assert!(
                valid,
                "{:?} then {:?}: {floor}..={n}, got {m}",
                cut.point, next.point
            );
            d.check(m as u8);
            d.disk.verify().unwrap();
            d.append(&batch(6), 6, true).unwrap();
            d.seal().unwrap();
            open(d.dev.image()).unwrap().check(6);
            count += 1;
        }
    }
    assert!(count > 100);
}
