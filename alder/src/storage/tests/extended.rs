//! The two additional areas are part of their respective witnesses. An
//! older witness must remain complete while the other area is overwritten.
use super::*;
use crate::LogLayout::{Compact, Extended};
use crate::format::hash;

const AREA: u64 = 64 << 10;
const START: u64 = LOG_START + 2 * AREA;
const OPT: Limits = Limits {
    layout: Some(Extended),
    ..LIMITS
};

fn trial() -> Trial {
    let dev = FaultDevice::new(Image::empty());
    let disk = Storage::create(Arc::new(dev.clone()), OPT).unwrap();
    assert_eq!(dev.len(Wal).unwrap(), START);
    assert_eq!(disk.layout(), Extended);
    let mut t = open(dev.image()).unwrap();
    t.disk.log.ensure(&t.dev, OPT, 128, 96 * BLOCK).unwrap();
    t
}

fn value(tag: u8, n: usize) -> Changes {
    Changes::from([(key(1), Some(vec![tag; n].into()))])
}

fn offsets(slot: usize) -> (u64, u64) {
    let slot = slot as u64;
    (slot * BLOCK, LOG_START + slot * AREA)
}

fn cold(t: &Trial) -> Image {
    t.dev.image().after_power_loss(Survivors::Nothing)
}

#[test]
fn new_layout_is_explicit_and_mismatches_fail_before_recovery() {
    let mut t = trial();
    t.append(&batch(1), 1, true).unwrap();
    let image = cold(&t);
    for file in [Data, Wal] {
        for at in [0, BLOCK] {
            assert_eq!(image.read(file, at + 8, 4), 3u32.to_le_bytes());
            let mut bad = image.clone();
            let mut header = bad.read(file, at, BLOCK_SIZE);
            header[8..12].copy_from_slice(&4u32.to_le_bytes());
            let (body, seal) = header.split_at_mut(BLOCK_SIZE - 16);
            seal.copy_from_slice(&hash(body));
            bad.overwrite(file, at, &header);
            let d = FaultDevice::new(bad);
            assert!(matches!(
                start(d.clone(), LIMITS),
                Err(Error::UnsupportedFormat)
            ));
            assert_eq!(d.position(), 0);
        }
    }
    for (image, wanted) in [(image, Compact), (empty(), Extended)] {
        let d = FaultDevice::new(image);
        assert!(matches!(
            start(
                d.clone(),
                Limits {
                    layout: Some(wanted),
                    ..LIMITS
                }
            ),
            Err(Error::Invalid(_))
        ));
        assert_eq!(d.position(), 0);
    }
    let d = Arc::new(FaultDevice::new(Image::empty()));
    assert!(matches!(
        Storage::create(d.clone(), Limits { log: START, ..OPT }),
        Err(Error::Invalid(_))
    ));
    assert_eq!(d.position(), 0);
}

#[test]
fn layouts_choose_the_expected_barriers_and_never_share_an_area() {
    let mut t = trial();
    // 96 header, 16 digest, 16 key and 9 record bytes.
    let max = (AREA - BLOCK) as usize - 137;
    for (i, (n, durable, writes, syncs)) in [
        (3871, true, 2, 1),
        (3872, true, 3, 1),
        (12_000, true, 3, 1),
        (max, true, 3, 1),
        (max + 1, true, 2, 2),
        (6400, false, 1, 0),
        (6400, true, 2, 2),
        (6400, true, 3, 1),
    ]
    .into_iter()
    .enumerate()
    {
        let old = Witness::latest(&t.dev).unwrap().slot;
        let (_, area) = offsets(old);
        let original = t.dev.image().read(Wal, area, AREA as usize);
        let before = t.dev.calls().len();
        let seq = i as u64 + 1;
        t.append(&value(seq as u8, n), seq, durable).unwrap();
        let calls = t.dev.calls();
        let count = |c| calls[before..].iter().filter(|v| **v == (c, Wal)).count();
        assert_eq!(count(Call::Sync), syncs, "size {n}");
        assert_eq!(count(Call::Write), writes, "size {n}");
        assert_eq!(t.dev.image().read(Wal, area, AREA as usize), original);
        if writes == 3 {
            let (_, start) = offsets(1 - old);
            assert_eq!(
                t.dev.image().read(Wal, start + AREA - BLOCK, BLOCK_SIZE),
                [0; BLOCK_SIZE],
                "the gap must remain untouched"
            );
            assert_eq!(t.dev.image().read(Wal, start, 4), b"ALDR");
            assert_eq!(
                t.dev.image().read(Wal, start + 96 + 25, n),
                vec![seq as u8; n]
            );
        }
    }
    t.seal().unwrap();
    assert_eq!(t.disk.log_used(), 0);
    assert_eq!(t.disk.log.tip.offset, START);
    let recovered = open(cold(&t)).unwrap();
    assert_eq!(
        recovered
            .tree
            .get(&recovered.pager, &key(1))
            .unwrap()
            .unwrap(),
        vec![8; 6400]
    );
}

#[test]
fn primary_area_and_header_can_each_be_lost_alone() {
    let mut t = trial();
    t.append(&batch(1), 1, true).unwrap();
    let at = t.disk.log.tip.offset;
    let (header, area) = offsets(1 - Witness::latest(&t.dev).unwrap().slot);
    t.append(&batch(2), 2, true).unwrap();
    let image = cold(&t);
    for (start, len) in [(at, 2 * BLOCK), (header, BLOCK), (area, 2 * BLOCK)] {
        for i in (0..len).step_by(512) {
            let mut damaged = image.clone();
            let mut bytes = damaged.read(Wal, start + i, 512);
            bytes[0] ^= 1;
            damaged.overwrite(Wal, start + i, &bytes);
            let db = open(damaged).unwrap();
            db.check(2);
            db.disk.verify().unwrap();
        }
    }
    let mut damaged = image;
    damaged.overwrite(Wal, START, &[0; 512]);
    assert!(matches!(open(damaged), Err(Error::Corrupt(_))));
}

#[test]
fn torn_area_cannot_be_completed_by_a_later_epoch() {
    let mut t = trial();
    for n in 1..=2 {
        t.append(&value(n, 12_000), n.into(), true).unwrap();
    }
    let before = cold(&t);
    let (header, area) = offsets(1 - Witness::latest(&t.dev).unwrap().slot);
    t.append(&value(0, 12_000), 3, true).unwrap();
    let after = cold(&t);
    for lost in 0..24 {
        let offset = area + lost * 512;
        let mut first = before.clone();
        first.overwrite(Wal, header, &after.read(Wal, header, BLOCK_SIZE));
        first.overwrite(Wal, area, &after.read(Wal, area, 3 * BLOCK_SIZE));
        first.overwrite(Wal, offset, &before.read(Wal, offset, 512));
        let mut restarted = open(first).unwrap();
        assert_eq!(restarted.disk.seq(), 2);
        let mut second = cold(&restarted);
        restarted.append(&value(0, 12_000), 3, true).unwrap();
        // A later copy can complete a torn sector of the old one, especially
        // a sector of zeros. Its old header must already be gone.
        second.overwrite(Wal, offset, &cold(&restarted).read(Wal, offset, 512));
        assert_eq!(open(second).unwrap().disk.seq(), 2, "sector {lost}");
    }
}

#[test]
fn primary_repair_is_durable_before_a_scrub_can_revive_a_later_slot() {
    use crate::fault::{CrashPoint, Interruption};

    let mut t = trial();
    t.append(&value(1, 12_000), 1, true).unwrap();
    let second = t.disk.log.tip.offset;
    // The second and third frames have the same interior sectors but
    // different headers and seals. Lose the primary of the second.
    let change = value(0, 12_000);
    t.append(&change, 2, true).unwrap();
    let mut base = cold(&t);
    base.overwrite(Wal, second, &[0; 512]);
    let (header, area) = offsets(1 - Witness::latest(&t.dev).unwrap().slot);
    t.append(&change, 3, true).unwrap();
    let next = cold(&t);
    let mut revived = 0;
    for sector in 0..24 {
        // Only the third witness reached storage, with one torn sector.
        let offset = area + 512 * sector;
        let mut first = base.clone();
        first.overwrite(Wal, header, &next.read(Wal, header, BLOCK_SIZE));
        first.overwrite(Wal, area, &next.read(Wal, area, 3 * BLOCK_SIZE));
        first.overwrite(Wal, offset, &base.read(Wal, offset, 512));
        let recovered = open(first).unwrap();
        assert_eq!(recovered.disk.seq(), 2);
        let trace = recovered.dev.trace();
        for cut in 0..=trace.len() {
            // Let this sector of the scrub reach storage before any
            // other outstanding writes. It can complete the third copy.
            let live = trace.replay(CrashPoint {
                cut,
                interruption: Interruption::Process { applied: 0 },
            });
            let mut second = live.after_power_loss(Survivors::Nothing);
            second.overwrite(Wal, offset, &live.read(Wal, offset, 512));
            let db =
                open(second).unwrap_or_else(|e| panic!("sector {sector}, recovery cut {cut}: {e}"));
            assert!(matches!(db.disk.seq(), 2 | 3));
            revived += usize::from(db.disk.seq() == 3);
            assert_eq!(
                db.tree.get(&db.pager, &key(1)).unwrap(),
                Some(vec![0; 12_000])
            );
            db.disk.verify().unwrap();
        }
    }
    assert!(
        revived >= 22,
        "no revival of the third witness during repair"
    );
}

#[test]
fn repair_keeps_weak_successors_and_is_itself_restartable() {
    let mut t = trial();
    t.append(&batch(1), 1, true).unwrap();
    let durable = cold(&t);
    t.append(&value(2, 20), 2, false).unwrap();
    let mut both = t.dev.image();
    both.overwrite(Wal, START, &[0; 512]);
    let db = open(both.clone()).unwrap();
    assert_eq!(db.disk.seq(), 2);
    assert_eq!(
        db.tree.get(&db.pager, &key(1)).unwrap().unwrap(),
        vec![2; 20]
    );
    assert_eq!(
        db.tree.get(&db.pager, &key(2)).unwrap().unwrap(),
        vec![1; 4300]
    );
    #[cfg(target_os = "linux")]
    {
        let dst = FaultDevice::new(Image::empty());
        Storage::restore(&FaultDevice::new(both), &dst, OPT).unwrap();
        let copy = open(dst.image()).unwrap();
        assert_ne!(db.disk.id(), copy.disk.id());
        assert_eq!(copy.disk.seq(), 2);
        assert_eq!(copy.disk.layout(), Extended);
        assert_eq!(
            copy.tree.get(&copy.pager, &key(1)).unwrap().unwrap(),
            vec![2; 20]
        );
    }
    let mut lost = durable;
    lost.overwrite(Wal, START, &[0; 512]);
    let (other, _) = offsets(1 - Witness::latest(&t.dev).unwrap().slot);
    lost.overwrite(Wal, other, &[0; 512]);
    let repaired = open(lost).unwrap();
    for interrupted in repaired.dev.trace().crashes(cuts()) {
        let db = open(interrupted.image).unwrap();
        db.check(1);
        db.disk.verify().unwrap();
    }
}

#[test]
fn area_write_failures_stop_the_writer_and_read_errors_are_fatal() {
    for (call, skip) in [
        (Call::Write, 0),
        (Call::Write, 1),
        (Call::Write, 2),
        (Call::Sync, 0),
    ] {
        let mut t = trial();
        t.append(&batch(1), 1, true).unwrap();
        t.dev
            .inject(Fault::on(call).file(Wal).after(skip).partial(701));
        assert!(matches!(
            t.append(&batch(2), 2, true),
            Err(Error::Indeterminate(_))
        ));
        assert!(matches!(t.append(&batch(3), 3, true), Err(Error::Stopped)));
        open(cold(&t)).unwrap().check(1);
    }
    let mut t = trial();
    t.append(&batch(1), 1, true).unwrap();
    t.append(&batch(2), 2, true).unwrap();
    for i in [1, 3] {
        let d = FaultDevice::new(cold(&t));
        d.inject(Fault::on(Call::Read).file(Wal).after(i));
        assert!(matches!(start(d.clone(), OPT), Err(Error::Io(_))));
        assert_eq!(d.position(), 0);
    }
}

#[test]
fn checkpoint_map_and_replay_keep_the_copy_regions_outside_the_log() {
    let mut t = trial();
    t.disk.limits.checks = PageChecks::OnRead;
    t.append(&batch(1), 1, true).unwrap();
    t.append(&batch(2), 2, true).unwrap();
    let frozen = cold(&t).read(Wal, 0, START as usize);
    t.seal().unwrap();
    assert_eq!(cold(&t).read(Wal, 0, START as usize), frozen);
    let limits = Limits {
        checks: PageChecks::OnRead,
        ..LIMITS
    };
    // The optional map is not flushed. Test both the cold fallback
    // and a restart with the copy still in the OS cache.
    let fallback = start(FaultDevice::new(cold(&t)), limits).unwrap();
    fallback.check(2);
    assert!(!fallback.disk.used_index);
    let mut db = start(FaultDevice::new(t.dev.image()), limits).unwrap();
    assert!(db.disk.used_index);
    db.check(2);
    let marker = db.dev.position();
    db.append(&batch(3), 3, true).unwrap();
    let ack = db.dev.position();
    db.seal().unwrap();
    for cut in db
        .dev
        .trace()
        .crashes(cuts())
        .filter(|x| x.point.cut >= marker)
    {
        let next = start(FaultDevice::new(cut.image), limits).unwrap();
        let n = next.disk.seq() as u8;
        assert!(
            (if cut.point.cut >= ack { 3 } else { 2 }..=3).contains(&n),
            "{:?}",
            cut.point
        );
        next.check(n);
        next.disk.verify().unwrap();
    }
}
