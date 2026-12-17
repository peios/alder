use super::*;
use crate::LogLayout::{Compact, Extended};
use crate::PageChecks::{OnOpen, OnRead};

fn oversized(layout: LogLayout, checks: PageChecks) -> Result<Trial> {
    let d = FaultDevice::new(Image::empty());
    let limits = Limits {
        layout: Some(layout),
        checks,
        ..LIMITS
    };
    let mut disk = Storage::create(Arc::new(d.clone()), limits)?;
    disk.set_reserve(SpaceReserve {
        data_bytes: 11 * BLOCK,
        log_bytes: 8 * BLOCK,
    })?;
    disk.set_reserve(SpaceReserve::default())?;
    let pager = Pager::new(Some(Arc::new(d.clone())), 0);
    let mut t = Trial {
        disk,
        dev: d,
        pager,
        tree: Tree::default(),
    };
    t.append(&batch(1), 1, true)?;
    assert!(matches!(t.disk.trim_files(), Err(Error::Busy)));
    t.seal()?;
    Ok(t)
}

#[test]
fn no_interruption_of_trim_or_regrowth_can_strand_a_reservation() -> Result<()> {
    for (layout, checks) in [(Compact, OnOpen), (Extended, OnRead)] {
        let mut t = oversized(layout, checks)?;
        let limits = t.disk.limits;
        let id = t.disk.id();
        let first = t.dev.position();
        assert!(t.disk.trim_files()? > 0);
        let (data, log) = t.disk.file_sizes();
        assert_eq!(log, layout.start() + BLOCK);
        assert_eq!(data, DATA_START + (t.disk.live() + 1) * BLOCK);
        assert_eq!(t.dev.len(Wal)?, log);
        assert_eq!(t.dev.len(Data)?, data);
        for slot in 0..=1 {
            assert_eq!(Witness::read(&t.dev, slot)?, Some(t.disk.log.proof));
        }
        let grow = t.dev.position();
        t.append(&batch(2), 2, true)?;
        let durable = t.dev.position();
        assert!(t.disk.file_sizes().0 > data && t.disk.file_sizes().1 > log);
        let mut count = 0;
        for cut in t
            .dev
            .trace()
            .crashes(cuts())
            .filter(|c| c.point.cut >= first)
        {
            let db = start(FaultDevice::new(cut.image), limits)
                .unwrap_or_else(|e| panic!("{layout:?} {:?}: {e}", cut.point));
            assert_eq!(db.disk.id(), id);
            let low = if cut.point.cut >= durable { 2 } else { 1 };
            let high = if cut.point.cut <= grow { 1 } else { 2 };
            let n = db.disk.seq();
            assert!((low..=high).contains(&n));
            db.check(n as u8);
            db.disk.verify()?;
            // A process crash can expose a complete but unflushed new
            // frame. A second cut before recovery finishes can lose it.
            for again in db.dev.trace().crashes(Cuts {
                samples: 0,
                torn: false,
                process: false,
                ..cuts()
            }) {
                let final_db = start(FaultDevice::new(again.image), limits)?;
                let end = final_db.disk.seq();
                assert!((low..=n).contains(&end));
                final_db.check(end as u8);
                count += 1;
            }
        }
        assert!(count > 100);
    }
    Ok(())
}

#[test]
fn refusing_the_log_half_of_growth_can_leave_a_data_tail() -> Result<()> {
    let mut t = open(empty())?;
    t.dev.set_capacity(DATA_START + LOG_START + 4 * BLOCK);
    let target = SpaceReserve {
        data_bytes: 4 * BLOCK,
        log_bytes: BLOCK,
    };
    assert!(matches!(
        t.disk.set_reserve(target),
        Err(Error::Pressure(_))
    ));
    assert_eq!(t.disk.file_sizes(), (DATA_START, LOG_START));
    assert_eq!(t.dev.len(Data)?, DATA_START + 4 * BLOCK);
    assert_eq!(t.disk.trim_files()?, 4 * BLOCK);
    assert_eq!(t.dev.len(Data)?, DATA_START);
    assert_eq!(t.disk.trim_files()?, 0);
    t.disk.verify()
}

#[test]
fn a_failed_trim_stops_publication_and_preserves_the_durable_tree() -> Result<()> {
    for i in 0..10 {
        let mut t = oversized(Extended, OnRead)?;
        match i {
            0..=1 => t
                .dev
                .inject(Fault::on(Call::Write).file(Wal).after(i).partial(1101)),
            2..=4 => t.dev.inject(Fault::on(Call::Sync).file(Wal).after(i - 2)),
            5 => t.dev.inject(Fault::on(Call::Sync).file(Data)),
            6..=7 => t.dev.fail_recover_length(Wal, i == 7),
            _ => t.dev.fail_recover_length(Data, i == 9),
        }
        assert!(matches!(t.disk.trim_files(), Err(Error::Io(_))), "case {i}");
        assert!(t.disk.stopped());
        assert!(matches!(t.append(&batch(2), 2, true), Err(Error::Stopped)));
        let image = t.dev.image().after_power_loss(Survivors::Nothing);
        let db = open(image)?;
        db.check(1);
        db.disk.verify()?;
    }
    Ok(())
}

#[test]
fn the_highest_live_slot_and_the_cleanup_margin_both_survive() -> Result<()> {
    let mut t = oversized(Compact, OnRead)?;
    let reserve = SpaceReserve {
        data_bytes: 5 * BLOCK,
        log_bytes: 2 * BLOCK,
    };
    t.disk.set_reserve(reserve)?;
    t.disk.trim_files()?;
    assert_eq!(t.disk.available(), reserve);
    let bytes = t.dev.len(Data)? + t.dev.len(Wal)?;
    t.dev.set_capacity(bytes);
    t.append(&batch(2), 2, true)?;
    t.seal()?;
    // The new live blocks are above the old, now free, ones.
    t.disk.set_reserve(SpaceReserve::default())?;
    t.disk.trim_files()?;
    t.disk.verify()?;
    let db = open(t.dev.image().after_power_loss(Survivors::Nothing))?;
    db.check(2);
    Ok(())
}
