use super::*;

fn change(i: u32, value: u8) -> (Bytes, Option<Bytes>) {
    let mut k = vec![1; 16];
    k.extend_from_slice(&i.to_be_bytes());
    (k.into(), Some(vec![value; 512].into()))
}

fn base() -> Result<Trial> {
    let mut t = open(empty())?;
    let rows = (0..12_000).map(|i| change(i, 0)).collect();
    t.append(&rows, 1, true)?;
    t.seal()?;
    t.disk.set_dirty_budget(2 << 20);
    t.disk.set_reserve(SpaceReserve {
        data_bytes: 600 * BLOCK,
        log_bytes: 128 * BLOCK,
    })?;
    t.disk.set_reserve(SpaceReserve::default())?;
    t.dev.set_capacity(t.dev.len(Data)? + t.dev.len(Wal)?);
    Ok(t)
}

fn touch(t: &mut Trial, i: u32) -> Result<()> {
    let edits = (i * 4..i * 4 + 4).map(|j| change(8 * j, 1)).collect();
    t.append(&edits, t.disk.seq() + 1, true)
}

fn data_writes(t: &Trial) -> usize {
    t.dev
        .calls()
        .iter()
        .filter(|&&call| call == (Call::Write, Data))
        .count()
}

fn until_prewrite(t: &mut Trial) -> Result<u32> {
    let calls = data_writes(t);
    for i in 0..110 {
        touch(t, i)?;
        if data_writes(t) != calls {
            assert!(t.disk.prewrite.is_some());
            return Ok(i + 1);
        }
    }
    panic!("no early write");
}

fn verify(t: &Trial, last: u32, changed: bool) -> Result<()> {
    t.disk.verify()?;
    for i in 0..12_000 {
        let updated = i % 8 == 0 && i < 32 * last;
        let value = if changed && i == 0 {
            3
        } else {
            u8::from(updated)
        };
        let (key, expected) = change(i, value);
        assert_eq!(
            t.tree.get(&t.pager, &key)?.as_deref(),
            expected.as_deref(),
            "row {i}"
        );
    }
    Ok(())
}

#[test]
fn only_reachable_prepared_leaves_survive_the_switch() -> Result<()> {
    let mut t = base()?;
    let calls = data_writes(&t);
    let mut groups = until_prewrite(&mut t)?;
    let metadata = t.disk.prewrite.as_ref().unwrap().bytes();
    assert!(t.disk.overhead() >= metadata);
    assert!(metadata < (t.tree.dirty_count() as usize + 1) * 256);
    let old = t.tree.clone();
    let mut writes = data_writes(&t) - calls;
    assert!(writes > 0 && writes <= 64);
    // Keep an old root alive so the old first leaf's Weak still upgrades,
    // even though the current root must never reuse that preparation.
    t.append(&Changes::from([change(0, 3)]), t.disk.seq() + 1, true)?;
    for _ in 0..16 {
        touch(&mut t, groups)?;
        groups += 1;
        let next = data_writes(&t) - calls;
        assert!(next - writes <= 64);
        writes = next;
    }
    assert!(writes > 100);
    verify(&t, groups, true)?;
    let dirty = t.tree.dirty_count();
    let first = t.dev.image();
    assert!(first.has_unsynced(Data));
    for loss in [
        Survivors::Nothing,
        Survivors::Everything,
        Survivors::Torn(77),
    ] {
        let reopened = open(first.after_power_loss(loss))?;
        verify(&reopened, groups, true)?;
    }
    t.seal()?;
    // The first anchor write can reach storage before its own barrier.
    // Every reused page must already be stable then, just like the pages
    // emitted at the end. The old anchor still needs the complete redo.
    use crate::fault::{CrashPoint, Interruption::Power};
    let trace = t.dev.trace();
    for (distance, loss) in [
        (5, Survivors::Torn(717)),
        (4, Survivors::Nothing),
        (3, Survivors::Newest),
        (3, Survivors::Torn(174)),
        (2, Survivors::Nothing),
        (1, Survivors::Torn(25)),
    ] {
        let point = CrashPoint {
            cut: trace.len() - distance,
            interruption: Power(loss),
        };
        let restarted = open(trace.replay(point))?;
        assert_eq!(restarted.disk.seq(), t.disk.seq(), "{point:?}");
        verify(&restarted, groups, true)?;
    }
    let final_writes = data_writes(&t) - calls - writes;
    // The two anchors are in addition to the page writes.
    assert!(
        (final_writes as u64) < dirty / 2,
        "dirty {dirty}, final {final_writes}"
    );
    assert!(t.disk.prewrite.is_none());
    assert_eq!(
        old.get(&t.pager, &change(0, 1).0)?.as_deref(),
        Some([1; 512].as_slice())
    );
    drop(old);
    let stable = t.dev.image().after_power_loss(Survivors::Nothing);
    verify(&open(stable)?, groups, true)?;
    // A second switch can reuse unreachable early blocks.
    t.append(&Changes::from([change(0, 4)]), t.disk.seq() + 1, true)?;
    t.seal()?;
    t.disk.verify()?;
    Ok(())
}

#[test]
fn frequent_replacements_suspend_early_writes_then_allow_a_new_sample() -> Result<()> {
    let mut t = base()?;
    let groups = until_prewrite(&mut t)?;
    // Replace every candidate. Even an old root keeping all the Weak
    // references alive cannot make those pages current again.
    let held = t.tree.clone();
    let edits = (0..4 * groups).map(|i| change(8 * i, 2)).collect();
    t.append(&edits, t.disk.seq() + 1, true)?;
    t.seal()?;
    assert_eq!(t.disk.skip_prewrite, 4);
    assert_eq!(held.get(&t.pager, &change(0, 1).0)?.unwrap()[0], 1);
    drop(held);
    t.disk.verify()?;
    for j in (0..4).rev() {
        let calls = data_writes(&t);
        for i in 0..groups + 2 {
            touch(&mut t, i)?;
        }
        assert_eq!(data_writes(&t), calls);
        t.seal()?;
        assert_eq!(t.disk.skip_prewrite, j);
    }
    let last = until_prewrite(&mut t)?;
    t.seal()?;
    assert_eq!(t.disk.skip_prewrite, 0);
    verify(
        &open(t.dev.image().after_power_loss(Survivors::Nothing))?,
        last.max(groups + 2),
        false,
    )
}

#[test]
fn a_failed_data_or_anchor_flush_never_loses_the_durable_prefix() -> Result<()> {
    for barrier in 0..3 {
        let mut t = base()?;
        let groups = until_prewrite(&mut t)?;
        t.dev
            .inject(Fault::on(Call::Sync).file(Data).after(barrier));
        assert!(matches!(t.seal(), Err(Error::Io(_))));
        assert!(t.disk.stopped());
        let restart = open(t.dev.image().after_power_loss(Survivors::Nothing))?;
        assert_eq!(restart.disk.seq(), t.disk.seq());
        verify(&restart, groups, false)?;
    }
    Ok(())
}

#[test]
fn writeback_failure_stops_before_logging_the_next_group() -> Result<()> {
    let mut t = base()?;
    t.dev.inject(Fault::on(Call::Writeback).file(Data));
    for i in 0..110 {
        let seq = t.disk.seq();
        match touch(&mut t, i) {
            Ok(()) => continue,
            Err(Error::Io(_)) => {
                assert!(t.disk.stopped());
                assert_eq!(t.disk.seq(), seq);
                assert_eq!(t.dev.calls().last(), Some(&(Call::Writeback, Data)));
                assert!(t.dev.image().has_unsynced(Data));
                let image = t.dev.image();
                for loss in [Survivors::Nothing, Survivors::Everything] {
                    let restart = open(image.after_power_loss(loss))?;
                    assert_eq!(restart.disk.seq(), seq);
                    verify(&restart, i, false)?;
                }
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    }
    panic!("expected a writeback request");
}

#[test]
fn bulk_writeback_precedes_all_three_barriers_and_preserves_redo_on_failure() -> Result<()> {
    let mut base = open(empty())?;
    base.append(
        &Changes::from([(key(1), Some(vec![6; 8 << 20].into()))]),
        1,
        true,
    )?;
    let image = base.dev.image();
    let begin = base.dev.calls().len();
    base.seal()?;
    let calls = base.dev.calls();
    let data: Vec<_> = calls[begin..]
        .iter()
        .filter_map(|&(op, file)| (file == Data && op != Call::Write).then_some(op))
        .collect();
    assert_eq!(
        data,
        [
            Call::Writeback,
            Call::Writeback,
            Call::Sync,
            Call::Sync,
            Call::Sync
        ]
    );
    drop(base);
    let mut again = open(image.after_power_loss(Survivors::Nothing))?;
    drop(image);
    assert!(
        !again.dev.calls().contains(&(Call::Writeback, Data)),
        "replay"
    );
    let row: Bytes = vec![7; 8 << 20].into();
    again.append(&Changes::from([(key(1), Some(row.clone()))]), 2, true)?;
    again
        .dev
        .inject(Fault::on(Call::Writeback).file(Data).after(1));
    assert!(matches!(again.seal(), Err(Error::Io(_))));
    assert!(again.disk.stopped());
    assert_eq!(again.dev.calls().last(), Some(&(Call::Writeback, Data)));
    let restart = open(again.dev.image().after_power_loss(Survivors::Nothing))?;
    assert_eq!(restart.disk.seq(), 2);
    assert_eq!(
        restart.tree.get(&restart.pager, &key(1))?.as_deref(),
        Some(row.as_ref())
    );
    Ok(())
}

#[test]
#[ignore = "replay several interrupted large checkpoints and compare every payload byte"]
fn large_checkpoint_failures_preserve_the_confirmed_group() -> Result<()> {
    // Cross buffer and writeback boundaries. A partial write may have
    // reached disk even though its caller saw an error.
    let bytes: Bytes = (0..8 * 1024 * 1024 + 4097u32)
        .map(|n| (n ^ (n >> 12)) as u8)
        .collect();
    let changes = Changes::from([
        (key(19), Some(bytes.clone())),
        (key(20), Some(Arc::from([13]))),
    ]);
    for (call, skip) in [
        (Call::Write, 0),
        (Call::Write, 5),
        (Call::Write, 70),
        (Call::Writeback, 1),
        (Call::Sync, 0),
        (Call::Sync, 1),
        (Call::Sync, 2),
    ] {
        let mut t = open(empty())?;
        t.append(&changes, 1, true)?;
        t.dev
            .inject(Fault::on(call).file(Data).after(skip).partial(512));
        assert!(matches!(t.seal(), Err(Error::Io(_))));
        assert!(t.disk.stopped());
        assert_eq!(t.dev.calls().last(), Some(&(call, Data)));
        for survivors in [
            Survivors::Nothing,
            Survivors::Torn(19),
            Survivors::Everything,
        ] {
            let reopened = open(t.dev.image().after_power_loss(survivors))?;
            assert_eq!(reopened.disk.seq(), 1);
            for (k, v) in &changes {
                assert_eq!(
                    reopened.tree.get(&reopened.pager, k)?.as_deref(),
                    v.as_deref()
                );
            }
            reopened.disk.verify()?;
        }
    }
    Ok(())
}

#[test]
fn an_early_data_write_failure_precedes_the_new_frame() -> Result<()> {
    let mut t = base()?;
    t.dev
        .inject(Fault::on(Call::Write).file(Data).after(2).partial(700));
    for i in 0..110 {
        let seq = t.disk.seq();
        match touch(&mut t, i) {
            Ok(()) => continue,
            Err(Error::Io(_)) => {
                assert!(t.disk.stopped());
                assert_eq!(t.disk.seq(), seq);
                assert!(matches!(touch(&mut t, i), Err(Error::Stopped)));
                let image = t.dev.image();
                for loss in [
                    Survivors::Nothing,
                    Survivors::Torn(7),
                    Survivors::Everything,
                ] {
                    let db = open(image.after_power_loss(loss))?;
                    assert_eq!(db.disk.seq(), seq);
                    verify(&db, i, false)?;
                }
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    }
    panic!("no early write");
}

/// An exact checkpoint cannot claim a page written before its cut, so the
/// switch stops early writes: the data file is untouched until the checkpoint.
#[test]
fn exact_checkpoints_write_nothing_early() -> Result<()> {
    let mut usual = base()?;
    let groups = until_prewrite(&mut usual)?;
    let mut t = base()?;
    t.disk.set_exact(true);
    let calls = data_writes(&t);
    for i in 0..groups + 4 {
        touch(&mut t, i)?;
    }
    assert_eq!(data_writes(&t), calls);
    assert!(t.disk.prewrite.is_none());
    let live = t.disk.live();
    t.seal()?;
    assert!(data_writes(&t) > calls);
    assert_eq!(t.disk.live(), live);
    verify(&t, groups + 4, false)?;
    let db = open(t.dev.image().after_power_loss(Survivors::Nothing))?;
    verify(&db, groups + 4, false)
}

/// The job of a checkpoint in flight has the allocation map, and in the
/// writer's empty one every slot looks free. So no page is written early
/// before the finish, even if both modes that forbid it are off by then.
#[test]
fn no_page_is_written_early_while_a_checkpoint_in_flight_has_the_map() -> Result<()> {
    let mut t = base()?;
    t.disk.set_overlap(true);
    let mut next = 0;
    while !t.disk.cut_due() {
        touch(&mut t, next)?;
        next += 1;
        assert!(next < 110, "no cut became due");
    }
    assert!(t.disk.cut(&t.pager)?);
    t.disk.set_overlap(false);
    assert!(!t.disk.exact, "the mode kept exact checkpoints on");
    let (calls, cut) = (data_writes(&t), next);
    loop {
        match touch(&mut t, next) {
            Ok(()) => next += 1,
            Err(Error::Pressure(_)) => break,
            Err(e) => return Err(e),
        }
        assert!(t.disk.in_flight() && t.disk.prewrite.is_none());
        assert_eq!(data_writes(&t), calls, "a page was written beside the job");
    }
    assert!(
        next - cut >= 40,
        "too few groups for an early write to be due"
    );
    while t.disk.advance(&t.pager)? {}
    t.tree = t.disk.finish()?.unwrap().tree;
    verify(&t, next, false)?;
    // The ordinary path takes over again.
    t.seal()?;
    verify(&t, next, false)?;
    let db = open(t.dev.image().after_power_loss(Survivors::Nothing))?;
    verify(&db, next, false)
}
