use super::*;

fn rows() -> Changes {
    (1..=48)
        .map(|i| (key(i), Some(vec![i; 600].into())))
        .collect()
}

#[cfg(target_os = "linux")]
#[test]
fn individual_block_writes_and_a_partial_last_block_recover_the_same_rows() -> Result<()> {
    let rows = Changes::from([(key(8), Some(vec![17; 256 * 4072].into()))]);
    for cut in [false, true] {
        let mut t = open(empty())?;
        t.append(&rows, 1, true)?;
        let pages = t.tree.dirty_count() as usize;
        let start = t.dev.calls().len();
        if cut {
            t.dev.inject(
                Fault::on(Call::Write)
                    .file(Data)
                    .after(pages - 1)
                    .partial(2017),
            );
            assert!(matches!(t.seal(), Err(Error::Io(_))));
        } else {
            t.seal()?;
        }
        let writes = t.dev.calls()[start..]
            .iter()
            .filter(|&&call| call == (Call::Write, Data))
            .count();
        assert_eq!(writes, pages + if cut { 0 } else { 2 });
        let db = open(t.dev.image().after_power_loss(Survivors::Torn(27)))?;
        assert_eq!(db.disk.seq(), 1);
        db.disk.verify()?;
        assert_eq!(
            db.tree.get(&db.pager, &key(8))?.as_deref(),
            rows[&key(8)].as_deref()
        );
    }
    Ok(())
}

#[test]
fn only_a_reset_can_change_the_reserved_shape() -> Result<()> {
    let mut t = open(empty())?;
    t.append(&rows(), 1, true)?;
    let expected = t.disk.live();
    let original = t.dev.image().after_power_loss(Survivors::Nothing);
    t.seal()?;
    assert!(t.disk.live() < expected);
    t.disk.verify()?;

    // A fresh recovery can still be following subsequent frames with
    // reservations calculated against the original group layout.
    let mut resumed = open(original)?;
    assert_eq!(resumed.disk.live(), expected);
    resumed.disk.verify()?;
    let mut more = rows();
    more.insert(key(35), None);
    resumed.append(&more, 2, true)?;
    let live = resumed.disk.live();
    let next = resumed.disk.seal(&resumed.tree, false, None)?;
    assert_eq!(resumed.disk.anchor.live, live);
    assert_eq!(next.height(), resumed.tree.height());
    Ok(())
}

#[test]
fn interruption_while_packing_and_reusing_the_log() -> Result<()> {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        pack_and_reuse(layout, false)?;
        pack_and_reuse(layout, true)?;
    }
    Ok(())
}

fn pack_and_reuse(layout: LogLayout, partial: bool) -> Result<()> {
    let limits = Limits {
        checks: PageChecks::OnRead,
        layout: Some(layout),
        ..LIMITS
    };
    let d = FaultDevice::new(Image::empty());
    Storage::create(Arc::new(d.clone()), limits)?;
    let mut t = start(d, limits)?;
    let mut initial = rows();
    t.append(&initial, 1, true)?;
    let base = if partial {
        // Thin several adjacent leaves, keeping both outer neighbours
        // clean. Exhaust the device before changing these pages.
        t.seal()?;
        t.disk.set_reserve(SpaceReserve {
            data_bytes: 16 * BLOCK,
            log_bytes: 8 * BLOCK,
        })?;
        t.disk.set_reserve(SpaceReserve::default())?;
        t.dev.set_capacity(t.dev.len(Data)? + t.dev.len(Wal)?);
        let deletions = (10..=37)
            .filter(|i| i % 5 != 0)
            .map(|i| (key(i), None))
            .collect();
        t.append(&deletions, 2, true)?;
        initial.extend(deletions);
        2
    } else {
        1
    };
    let first = t.dev.position();
    let old = t.disk.live();
    t.seal()?;
    assert!(t.disk.live() < old);
    let reused = t.dev.position();
    let changes = Changes::from([
        (key(3), None),
        (key(31), Some(vec![5; 2800].into())),
        (key(56), Some(vec![7; 4096].into())),
    ]);
    t.append(&changes, base + 1, true)?;
    let latest = t.dev.position();
    t.seal()?;
    let mut count = 0;
    for crash in t
        .dev
        .trace()
        .crashes(cuts())
        .filter(|cut| cut.point.cut >= first)
    {
        let dev = FaultDevice::new(crash.image);
        dev.set_capacity(0);
        let db = start(dev, limits)
            .unwrap_or_else(|e| panic!("{layout:?} partial={partial} {:?}: {e}", crash.point));
        let seq = db.disk.seq();
        let low = if crash.point.cut < latest {
            base
        } else {
            base + 1
        };
        let high = if crash.point.cut <= reused {
            base
        } else {
            base + 1
        };
        assert!((low..=high).contains(&seq));
        db.disk.verify()?;
        for id in 1..=56 {
            let k = key(id);
            let want = if seq == base + 1 && changes.contains_key(&k) {
                changes.get(&k)
            } else {
                initial.get(&k)
            };
            assert_eq!(
                db.tree.get(&db.pager, &k)?.as_deref(),
                want.and_then(|v| v.as_deref())
            );
        }
        count += 1;
    }
    assert!(count > 100);
    Ok(())
}
