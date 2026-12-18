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
