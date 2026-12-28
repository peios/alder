//! Cuts that send the log back to its start. The chain of frames then has
//! two runs: one from the anchor behind the cut up to the cut, and one from
//! the start of the file. [`Run`] checks after every call that no commit
//! writes over the first run while a crash can still need it.
use super::flight::{Run, STEPS, mixed, wide};
use super::shape::{Rows, scan};
use super::*;
use crate::Pressure;

/// Takes a store to a cut that sent the log back, with nothing committed
/// since. The first checkpoint cannot: its anchor sits at the start.
fn wrapped(limits: Limits, seed: &mut u64) -> Result<Run> {
    let mut run = Run::new(limits)?;
    for n in 0..5 {
        run.commit(&mixed(seed), n % 2 == 0)?;
    }
    assert!(run.cut()?);
    assert_eq!(run.wraps, 0);
    while run.step()? {}
    assert!(run.finish()?);
    for n in 0..4 {
        run.commit(&mixed(seed), n % 2 == 0)?;
    }
    assert!(run.cut()?);
    assert_eq!(run.wraps, 1);
    assert!(run.t.disk.log.at_start());
    Ok(run)
}

/// One row of about `bytes`, so that a test can choose the size of a frame.
fn row(n: u8, bytes: usize) -> Changes {
    Changes::from([(key(n), Some(vec![n; bytes].into()))])
}

#[test]
fn every_second_cut_sends_the_log_back_and_its_file_stops_growing() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x3c3c;
    let mut lengths = Vec::new();
    for round in 0..10 {
        for n in 0..12 {
            run.commit(&wide(&mut seed, 16, 900), n % 3 != 0)?;
        }
        assert!(run.cut()?);
        assert_eq!(run.t.disk.log.at_start(), round % 2 == 1, "round {round}");
        for step in 0..STEPS {
            run.commit(&wide(&mut seed, 4, 900), step % 2 == 0)?;
            assert_eq!(run.step()?, step + 1 != STEPS);
        }
        // Both anchors are durable, but until the finish the writer does
        // not know. A crash now recovers from the new one.
        let db = run.reopened()?;
        assert!(db.disk.seq() >= run.seq - 1);
        assert!(run.finish()?);
        run.t.disk.sync()?;
        let db = run.reopened()?;
        assert_eq!(db.disk.seq(), run.seq, "round {round}");
        assert_eq!(scan(&db), run.rows, "round {round}");
        lengths.push(run.t.disk.file_sizes().1);
    }
    assert_eq!(run.wraps, 5);
    assert_eq!(lengths[3], lengths[9], "{lengths:?}");
    Ok(())
}

/// Every cut of a schedule with a commit between any two steps, whose first
/// commit after the cut is durable or weak. Some of the stores recovered on
/// the way are themselves interrupted while they recover.
#[test]
fn power_loss_at_every_point_around_a_wrap_recovers_a_prefix() -> Result<()> {
    for (layout, first) in [
        (LogLayout::Compact, true),
        (LogLayout::Compact, false),
        (LogLayout::Extended, true),
        (LogLayout::Extended, false),
    ] {
        let limits = Limits {
            layout: Some(layout),
            ..LIMITS
        };
        let mut seed = 0x7a11_0000 + u64::from(first);
        let mut run = wrapped(limits, &mut seed)?;
        // Small rows, which the witness holds in full, and larger groups.
        let sizes = [60, 9000, 120, 700, 5000, 90, 2000, 80];
        for (n, size) in sizes.into_iter().enumerate() {
            let durable = (n % 2 == 0) == first;
            run.commit(&row(n as u8, size), durable)?;
            match n {
                0..STEPS => assert_eq!(run.step()?, n + 1 != STEPS),
                STEPS => assert!(run.finish()?),
                _ => (),
            }
        }
        let mut count = 0;
        for crash in run.t.dev.trace().crashes(cuts()) {
            let label = format!("{layout:?} {first} {:?}", crash.point);
            let bounds = legal(&run.versions, crash.point.cut);
            let db = start(FaultDevice::new(crash.image), limits)
                .unwrap_or_else(|e| panic!("{label}: {e}"));
            let seq = db.disk.seq() as usize;
            assert!(bounds.contains(&seq), "{label}: {seq} not in {bounds:?}");
            db.disk.verify()?;
            assert_eq!(scan(&db), run.versions[seq].2, "{label}");
            count += 1;
            if count % 41 != 0 {
                continue;
            }
            for again in db.dev.trace().crashes(Cuts {
                samples: 1,
                stride: 3,
                ..cuts()
            }) {
                let db = start(FaultDevice::new(again.image), limits)
                    .unwrap_or_else(|e| panic!("{label}, {:?}: {e}", again.point));
                // The first recovery may have found a weak commit that only
                // the system's cache still held.
                let then = db.disk.seq() as usize;
                assert!(
                    (*bounds.start()..=seq).contains(&then),
                    "{label}, {:?}: {then}",
                    again.point
                );
                assert_eq!(scan(&db), run.versions[then].2);
            }
        }
        assert!(count > 500, "{count} interruptions");
    }
    Ok(())
}

fn legal(versions: &[(usize, usize, Rows)], cut: usize) -> std::ops::RangeInclusive<usize> {
    let low = versions.iter().rposition(|v| v.1 <= cut).unwrap_or(0);
    let high = versions.iter().filter(|v| v.0 <= cut).count() - 1;
    low..=high
}

/// A recovery that has to checkpoint on its way names positions in either
/// run, and a second crash resumes from any of them.
#[test]
fn recovery_with_little_memory_follows_both_runs_through_a_second_crash() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    for n in 1..=4 {
        run.commit(&row(n, 6000), true)?;
    }
    assert!(run.cut()?);
    while run.step()? {}
    assert!(run.finish()?);
    for n in 5..=8 {
        run.commit(&row(n, 6000), true)?;
    }
    assert!(run.cut()?);
    assert_eq!(run.wraps, 1);
    for n in 9..=11 {
        run.commit(&row(n, 6000), true)?;
    }
    // Neither anchor has moved yet, so the chain starts in the first run.
    let limited = Limits {
        dirty: 12 * 1024,
        ..LIMITS
    };
    let reopen = |image: Image| {
        let d = FaultDevice::new(image);
        d.set_capacity(d.len(Data).unwrap() + d.len(Wal).unwrap());
        let trial = start(d, limited)?;
        assert_eq!(trial.disk.seq(), run.seq);
        assert_eq!(scan(&trial), run.rows);
        Ok::<Trial, Error>(trial)
    };
    let before = run.t.disk.anchor.generation;
    let first = reopen(run.t.dev.image().after_power_loss(Survivors::Nothing))?;
    let seals = first.disk.anchor.generation - before;
    assert!(seals >= 4, "{seals} checkpoints on the way");
    assert!(!first.dev.calls().iter().any(|(op, _)| *op == Call::Grow));
    let mut count = 0;
    for crash in first.dev.trace().crashes(cuts()) {
        reopen(crash.image).unwrap_or_else(|e| panic!("{:?}: {e}", crash.point));
        count += 1;
    }
    assert!(count > 100, "{count} interruptions");
    Ok(())
}

#[test]
fn a_frame_that_would_reach_the_run_still_needed_is_refused_until_the_finish() -> Result<()> {
    let mut seed = 0x99;
    let mut run = wrapped(LIMITS, &mut seed)?;
    let bound = run.t.disk.anchor.tip.offset;
    let room = bound - LOG_START;
    // The largest frame that fits ends exactly where the first run begins.
    let most = row(1, room as usize - BLOCK_SIZE);
    assert_eq!(redo::encoded_len(&most)? as u64, room);
    let more = row(1, room as usize);
    let position = run.t.dev.position();
    assert!(matches!(
        run.commit(&more, true),
        Err(Error::Pressure(Pressure::LogFile { required, limit }))
            if limit == bound && required == bound + BLOCK
    ));
    assert_eq!(run.t.dev.position(), position, "a refused commit wrote");
    run.commit(&most, true)?;
    assert_eq!(run.t.disk.log.tip.offset, bound);
    assert!(run.commit(&row(2, 10), true).is_err());
    let db = run.reopened()?;
    assert_eq!(db.disk.seq(), run.seq);
    assert_eq!(scan(&db), run.rows);
    while run.step()? {}
    assert!(run.commit(&row(2, 10), true).is_err());
    assert!(run.finish()?);
    run.commit(&more, true)?;
    let db = run.reopened()?;
    assert_eq!(db.disk.seq(), run.seq);
    assert_eq!(scan(&db), run.rows);
    Ok(())
}

/// The first frame after the wrap crossed one barrier together with its
/// copy in the witness. Either may be all that is left of it.
#[test]
fn the_witness_repairs_a_torn_frame_at_the_start_of_the_log() -> Result<()> {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        let limits = Limits {
            layout: Some(layout),
            ..LIMITS
        };
        let mut seed = 0x51;
        let mut run = wrapped(limits, &mut seed)?;
        let barriers = |run: &Run| {
            let calls = run.t.dev.calls();
            calls
                .iter()
                .filter(|call| **call == (Call::Sync, Wal))
                .count()
        };
        let before = barriers(&run);
        run.commit(&row(1, 100), true)?;
        assert_eq!(barriers(&run), before + 1);
        let mut image = run.t.dev.image().after_power_loss(Survivors::Nothing);
        image.overwrite(Wal, LOG_START, &[0; BLOCK_SIZE]);
        let db = start(FaultDevice::new(image.clone()), limits)?;
        assert_eq!(db.disk.seq(), run.seq);
        assert_eq!(scan(&db), run.rows);
        // With a frame of the first run gone as well nothing bridges the
        // gap, and the commits that were promised are missed.
        let last = run.t.disk.anchor.tip.offset;
        image.overwrite(Wal, last, &[0; BLOCK_SIZE]);
        assert!(matches!(
            start(FaultDevice::new(image), limits),
            Err(Error::Corrupt(_))
        ));
    }
    Ok(())
}

#[test]
fn restore_copies_both_runs_of_the_log() -> Result<()> {
    let mut seed = 0x1234;
    let mut run = wrapped(LIMITS, &mut seed)?;
    run.commit(&row(1, 100), true)?;
    run.commit(&row(2, 5000), true)?;
    run.commit(&row(3, 100), false)?;
    let restored = |image: &Image| -> Result<Trial> {
        let dst = FaultDevice::new(Image::empty());
        Storage::restore(&FaultDevice::new(image.clone()), &dst, LIMITS)?;
        open(dst.image().after_power_loss(Survivors::Nothing))
    };
    for steps in 0..=STEPS {
        // With no step taken recovery needs both runs. From the first
        // anchor on it needs only the second.
        let db = restored(&run.t.dev.image())?;
        assert_eq!(db.disk.seq(), run.seq, "after {steps} steps");
        assert_eq!(scan(&db), run.rows, "after {steps} steps");
        db.disk.verify()?;
        run.step()?;
    }
    Ok(())
}
