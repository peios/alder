//! A checkpoint that leaves its second anchor to a later barrier.
//!
//! The first anchor is then the only durable name for the tree until the
//! next barrier on the data file. These tests check that nothing rewrites
//! the first anchor inside that time, that every power loss still recovers
//! the durable prefix, and that an older second anchor is never taken for
//! the current one once anything it needs has been reused.
use super::*;
use crate::fault::{Collateral, CrashPoint, Interruption};

fn deferring(image: Image) -> Result<Trial> {
    let mut t = open(image)?;
    t.disk.set_deferred(true);
    Ok(t)
}

/// Barriers on the data file, in order, since `from`.
fn data_barriers(t: &Trial, from: usize) -> usize {
    let calls = &t.dev.calls()[from..];
    calls.iter().filter(|&&c| c == (Call::Sync, Data)).count()
}

fn anchors(image: &Image) -> [Vec<u8>; 2] {
    [0, 1].map(|slot| image.read(Data, meta::header(slot), BLOCK_SIZE))
}

#[test]
fn a_deferring_checkpoint_spends_one_barrier_fewer_and_the_default_is_unchanged() -> Result<()> {
    for defer in [false, true] {
        let mut t = open(empty())?;
        t.disk.set_deferred(defer);
        for n in 1..=3 {
            t.append(&batch(n), n.into(), true)?;
            let from = t.dev.calls().len();
            t.seal()?;
            // Pages, the first anchor and, by default, the second.
            assert_eq!(data_barriers(&t, from), if defer { 2 } else { 3 });
            assert_eq!(t.disk.exposed, defer);
            let durable = t.dev.image().after_power_loss(Survivors::Nothing);
            let [first, second] = anchors(&durable);
            assert_eq!(first, anchors(&t.dev.image())[0]);
            assert_eq!(first == second, !defer, "checkpoint {n}");
        }
        // Settling costs one barrier once and nothing after that.
        let from = t.dev.calls().len();
        t.disk.settle()?;
        t.disk.settle()?;
        assert_eq!(data_barriers(&t, from), usize::from(defer));
        let [first, second] = anchors(&t.dev.image().after_power_loss(Survivors::Nothing));
        assert_eq!(first, second);
    }
    Ok(())
}

/// Calls `each` with the worst outcome of every cut at which a write to the
/// first anchor is unconfirmed: power takes all unconfirmed writes and
/// leaves that anchor torn. Only the second anchor as storage holds it can
/// then open the database. Returns the number of such cuts.
fn torn_first_anchors(dev: &FaultDevice, mut each: impl FnMut(usize, Image)) -> usize {
    let trace = dev.trace();
    let mut count = 0;
    for cut in 0..=trace.len() {
        let at = |interruption| trace.replay(CrashPoint { cut, interruption });
        let cached = at(Interruption::Process { applied: 0 });
        let mut lost = at(Interruption::Power(Survivors::Nothing));
        if anchors(&cached)[0] != anchors(&lost)[0] {
            lost.overwrite(Data, meta::header(0), &[0x5a; BLOCK_SIZE]);
            each(cut, lost);
            count += 1;
        }
    }
    count
}

/// Durable commits and checkpoints, some of them back to back, with the
/// position at which each commit was begun and acknowledged.
fn history(t: &mut Trial) -> Vec<(usize, usize)> {
    let mut milestones = vec![];
    for n in 1..=7 {
        let begun = t.dev.position();
        t.append(&batch(n), n.into(), true).unwrap();
        milestones.push((begun, t.dev.position()));
        if n != 2 && n != 5 {
            t.seal().unwrap();
        }
        if n == 4 {
            // Nothing is pending, so this must not touch an anchor.
            let calls = t.dev.calls().len();
            t.seal().unwrap();
            assert_eq!(t.dev.calls().len(), calls);
        }
    }
    milestones
}

fn recovered(milestones: &[(usize, usize)], cut: usize, image: Image, what: &dyn std::fmt::Debug) {
    let db = open(image).unwrap_or_else(|e| panic!("{what:?}: {e}"));
    let n = db.disk.seq();
    let lower = milestones.iter().filter(|m| m.1 <= cut).count() as u64;
    let upper = milestones.iter().filter(|m| m.0 <= cut).count() as u64;
    assert!(
        (lower..=upper).contains(&n),
        "{what:?}: got {n}, wanted {lower}..={upper}"
    );
    db.check(n as u8);
    db.disk.verify().unwrap_or_else(|e| panic!("{what:?}: {e}"));
}

#[test]
fn every_power_loss_recovers_the_durable_prefix() {
    let mut t = deferring(empty()).unwrap();
    let milestones = history(&mut t);
    let mut count = 0;
    for crash in t.dev.trace().crashes(cuts()) {
        recovered(&milestones, crash.point.cut, crash.image, &crash.point);
        count += 1;
    }
    assert!(count > 300, "{count}");
    let torn = torn_first_anchors(&t.dev, |cut, image| {
        recovered(&milestones, cut, image, &("torn first anchor", cut));
    });
    assert!(torn >= 5, "{torn}");
}

/// A deferred second anchor is unsynced from its checkpoint until the next
/// one, so storage that destroys the unit around an unsynced header write
/// takes it at every cut in between. Recovery then depends on the first
/// anchor alone, which fails if anything rewrote the first one in that time.
#[test]
fn the_first_anchor_is_never_rewritten_while_the_second_is_unconfirmed() {
    let mut t = deferring(empty()).unwrap();
    let milestones = history(&mut t);
    let damage = [16 << 10, 512 << 10].map(|unit| Collateral {
        unit,
        phase: 512,
        below: DATA_START,
    });
    let survivors = [
        Survivors::Nothing,
        Survivors::Everything,
        Survivors::Torn(5),
    ];
    let (mut count, mut between) = (0, 0);
    let trace = t.dev.trace();
    trace.collateral_losses(&survivors, &damage, |point, unit, image| {
        // The second anchor is gone whenever a checkpoint has deferred it.
        between += usize::from(anchors(&image)[1].iter().all(|b| *b != 0));
        recovered(&milestones, point.cut, image, &(point, unit));
        count += 1;
    });
    assert!(count > 200 && between > 100, "{count} {between}");
}

/// A failed barrier leaves every unconfirmed write stranded: no later
/// barrier covers it. The operator must discard the cache before the files
/// are opened again. Should they open with the cache intact instead, the
/// stranded second anchor reads as current, and nothing but its own
/// rewrite can ever make it durable.
#[test]
fn a_reopen_over_a_stranded_second_anchor_still_survives_power_loss() {
    for defer in [false, true] {
        let mut t = open(empty()).unwrap();
        t.disk.set_deferred(defer);
        t.append(&batch(1), 1, true).unwrap();
        t.seal().unwrap();
        t.append(&batch(2), 2, true).unwrap();
        // By default the second anchor's own barrier fails. A deferred one
        // is stranded by the page barrier of the following checkpoint.
        let skip = if defer { 0 } else { 2 };
        if defer {
            t.append(&batch(3), 3, true).unwrap();
        }
        let last = t.disk.seq();
        t.dev.inject(Fault::on(Call::Sync).file(Data).after(skip));
        assert!(matches!(t.seal(), Err(Error::Io(_))));
        assert!(t.disk.stopped());
        t.dev.clear_faults();

        let mut again = open(t.dev.image()).unwrap();
        assert_eq!(again.disk.seq(), last);
        again.disk.set_deferred(defer);
        let milestones = [(0, 0), (0, 0), (0, 0)];
        let milestones = &milestones[..last as usize];
        let begun = again.dev.position();
        again
            .append(&batch(last as u8 + 1), last + 1, true)
            .unwrap();
        let mut milestones = milestones.to_vec();
        milestones.push((begun, again.dev.position()));
        again.seal().unwrap();
        let mut count = 0;
        for crash in again.dev.trace().crashes(cuts()) {
            recovered(
                &milestones,
                crash.point.cut,
                crash.image,
                &(defer, crash.point),
            );
            count += 1;
        }
        assert!(count > 50, "{count}");
        let torn = torn_first_anchors(&again.dev, |cut, image| {
            recovered(&milestones, cut, image, &(defer, "torn first anchor", cut));
        });
        assert!(torn >= 2, "{torn}");
    }
}

/// Should the first anchor be lost while the second is still the older
/// one, the older tree must never be served as if it were current. Before
/// anything is reused it still leads to every durable commit through the
/// log. Afterwards the database is refused.
#[test]
fn an_older_second_anchor_is_used_only_while_it_still_reaches_every_commit() {
    let mut t = deferring(empty()).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    t.seal().unwrap();
    t.append(&batch(2), 2, true).unwrap();
    t.seal().unwrap();
    let mut refused = 0;
    for n in 2..=6u8 {
        // Power fails, the deferred anchor never reached storage and the
        // first is unreadable afterwards.
        let mut image = t.dev.image().after_power_loss(Survivors::Nothing);
        let [first, second] = anchors(&image);
        assert_ne!(first, second);
        image.overwrite(Data, meta::header(0), &[0x5a; BLOCK_SIZE]);
        match open(image) {
            Ok(db) => {
                assert_eq!(db.disk.seq(), u64::from(n));
                db.check(n);
                db.disk.verify().unwrap();
                assert_eq!(n, 2, "an older anchor opened after commit {n}");
            }
            Err(Error::Corrupt(_)) => refused += 1,
            Err(e) => panic!("after commit {n}: {e}"),
        }
        // The control: with the first anchor intact the same image opens.
        let db = open(t.dev.image().after_power_loss(Survivors::Nothing)).unwrap();
        db.check(n);
        t.append(&batch(n + 1), u64::from(n) + 1, true).unwrap();
    }
    assert!(refused >= 4, "{refused}");
}
