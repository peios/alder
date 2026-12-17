//! A physical move must be invisible even if interrupted between the
//! root switch and the final release of file space.
use super::*;

fn rows(version: u8) -> Changes {
    let mut changes: Changes = (1..=48)
        .map(|i| (key(i), Some(vec![i ^ version; 600].into())))
        .collect();
    for i in 0..2 {
        let mut k = vec![98; 1536];
        k.push(i);
        let n = if i == 0 { 0 } else { 8400 };
        changes.insert(k.into(), Some(vec![version; n].into()));
    }
    changes
}

fn fragmented(layout: LogLayout, checks: PageChecks) -> Result<Trial> {
    let limits = Limits {
        layout: Some(layout),
        checks,
        ..LIMITS
    };
    let dev = FaultDevice::new(Image::empty());
    Storage::create(Arc::new(dev.clone()), limits)?;
    let mut t = start(dev, limits)?;
    for i in 1..=2 {
        t.append(&rows(i), u64::from(i), true)?;
        assert!(matches!(t.disk.compact(), Err(Error::Busy)));
        t.seal()?;
    }
    t.disk.trim_files()?;
    start(
        FaultDevice::new(t.dev.image().after_power_loss(Survivors::Nothing)),
        limits,
    )
}

fn check(db: &Trial, expected: &Changes, seq: u64) -> Result<()> {
    assert_eq!(db.disk.seq(), seq);
    db.disk.verify()?;
    let cold = Pager::new(Some(Arc::new(db.dev.clone())), 0);
    for (key, value) in expected {
        assert_eq!(db.tree.get(&cold, key)?.as_deref(), value.as_deref());
    }
    Ok(())
}

#[test]
fn an_interrupted_move_never_exposes_a_half_moved_tree() -> Result<()> {
    for (layout, checks) in [
        (LogLayout::Compact, PageChecks::OnOpen),
        (LogLayout::Extended, PageChecks::OnRead),
    ] {
        let mut t = fragmented(layout, checks)?;
        let limits = t.disk.limits;
        let before = t.dev.len(Data)?;
        let id = t.disk.id();
        let live = t.disk.live();
        let initial = rows(2);
        t.dev.set_capacity(before + t.dev.len(Wal)?);
        let first = t.dev.position();
        let next = t.disk.compact()?.expect("high blocks moved");
        assert_ne!(next.clean_root(), t.tree.clean_root());
        // An in-flight reader may still hold the previous physical root.
        check(&t, &initial, 2)?;
        t.tree = next;
        assert!(t.disk.trim_files()? > 0);
        assert_eq!(t.disk.live(), live);
        assert!(t.dev.len(Data)? < before);
        assert!(t.disk.compact()?.is_none());
        assert_eq!(t.disk.trim_files()?, 0);
        check(&t, &initial, 2)?;
        assert!(!t.dev.calls().iter().any(|c| c.0 == Call::Grow));
        let mut count = 0usize;
        let mut nested = 0;
        for cut in t
            .dev
            .trace()
            .crashes(cuts())
            .filter(|c| c.point.cut >= first)
        {
            let db = start(FaultDevice::new(cut.image), limits)
                .unwrap_or_else(|e| panic!("{layout:?} {:?}: {e}", cut.point));
            assert_eq!(db.disk.id(), id);
            check(&db, &initial, 2)?;
            if count.is_multiple_of(5) {
                for again in db.dev.trace().crashes(Cuts {
                    samples: 0,
                    torn: false,
                    process: false,
                    ..cuts()
                }) {
                    let resumed = start(FaultDevice::new(again.image), limits)?;
                    check(&resumed, &initial, 2)?;
                    nested += 1;
                }
            }
            count += 1;
        }
        assert!(count > 40 && nested > 40);
        // Regrow and reuse slots after cutting off the old root.
        t.dev.set_capacity(limits.data + limits.log);
        let changed = rows(3);
        t.append(&changed, 3, true)?;
        let reopened = start(
            FaultDevice::new(t.dev.image().after_power_loss(Survivors::Nothing)),
            limits,
        )?;
        check(&reopened, &changed, 3)?;
    }
    Ok(())
}

#[test]
fn a_failed_move_stops_writes_and_can_be_recovered() -> Result<()> {
    let mut t = fragmented(LogLayout::Extended, PageChecks::OnRead)?;
    let source = t.dev.image();
    let start_at = t.dev.calls().len();
    assert!(t.disk.compact()?.is_some());
    let expected = rows(2);
    for (i, call) in t.dev.calls()[start_at..].iter().enumerate() {
        let mut trial = start(FaultDevice::new(source.clone()), t.disk.limits)?;
        trial.dev.inject(Fault::any().after(i).partial(1001));
        assert!(
            matches!(trial.disk.compact(), Err(Error::Io(_))),
            "{i} {call:?}"
        );
        assert!(trial.disk.stopped());
        assert!(matches!(trial.disk.trim_files(), Err(Error::Stopped)));
        for survivors in [Survivors::Nothing, Survivors::Torn(17)] {
            let db = open(trial.dev.image().after_power_loss(survivors))?;
            check(&db, &expected, 2)?;
        }
    }
    Ok(())
}

#[test]
fn never_allocate_from_a_map_that_disagrees_with_the_graph() -> Result<()> {
    let mut t = fragmented(LogLayout::Compact, PageChecks::OnRead)?;
    let mut leaf = None;
    t.tree.inventory(&t.pager, |at| {
        if at.height == 1 {
            leaf = Some(at.slot);
        }
        Ok(())
    })?;
    t.disk.arena.release(&[leaf.unwrap()])?;
    let first = t.dev.calls().len();
    assert!(matches!(t.disk.compact(), Err(Error::Corrupt(_))));
    assert!(t.disk.stopped());
    assert!(!t.dev.calls()[first..].iter().any(|c| c.0 == Call::Write));
    Ok(())
}

#[test]
fn a_dense_copy_fits_in_the_holes_below_a_large_overflow_value() -> Result<()> {
    let mut t = open(empty())?;
    for version in 1..=2 {
        let value = vec![version; 135 * 4072 + 1];
        t.append(
            &Changes::from([(key(1), Some(value.into()))]),
            u64::from(version),
            true,
        )?;
        t.seal()?;
    }
    let live = t.disk.live();
    t.disk.trim_files()?;
    assert_eq!(t.dev.len(Data)?, DATA_START + 2 * live * BLOCK);
    t.tree = t.disk.compact()?.unwrap();
    t.disk.trim_files()?;
    assert_eq!(t.dev.len(Data)?, DATA_START + (live + 1) * BLOCK);
    let db = open(t.dev.image().after_power_loss(Survivors::Nothing))?;
    let expected = Changes::from([(key(1), Some(vec![2; 135 * 4072 + 1].into()))]);
    check(&db, &expected, 2)
}

#[test]
fn moving_only_the_head_of_a_chain_preserves_the_tail_and_lower_pages() -> Result<()> {
    let mut t = open(empty())?;
    let mut initial: Changes = (1..=72)
        .map(|i| (key(i), Some(vec![i; 600].into())))
        .collect();
    initial.insert(key(80), Some(vec![1; 20 * 4072].into()));
    t.append(&initial, 1, true)?;
    t.seal()?;
    let mut change: Changes = (37..=72)
        .map(|i| (key(i), Some(vec![i + 1; 600].into())))
        .collect();
    change.insert(key(80), Some(vec![2; 20 * 4072].into()));
    t.append(&change, 2, true)?;
    t.seal()?;
    initial.extend(change);
    let chain = |tree: &Tree| -> Result<Vec<_>> {
        let mut blocks = Vec::new();
        tree.inventory(&t.pager, |at| {
            if at.height == 0 {
                blocks.push(at);
            }
            Ok(())
        })?;
        Ok(blocks)
    };
    let from = chain(&t.tree)?;
    let next = t.disk.compact()?.expect("room to move the head");
    let to = chain(&next)?;
    assert_eq!(from.len(), to.len());
    assert_ne!(from.first(), to.first());
    assert_eq!(from.last(), to.last());
    check(&t, &initial, 2)?;
    t.tree = next;
    t.disk.trim_files()?;
    check(&t, &initial, 2)?;
    let db = open(t.dev.image().after_power_loss(Survivors::Nothing))?;
    check(&db, &initial, 2)
}
