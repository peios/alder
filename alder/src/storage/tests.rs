use super::*;
use crate::device::FileId::{Data, Log as Wal};
use crate::fault::{Call, Fault, FaultDevice, Image, Plan as Cuts, Survivors};
use crate::format::Bytes;

mod campaign;
mod compact;
mod deferred;
mod extended;
mod flight;
mod index;
mod overlap;
mod packing;
mod prewrite;
#[cfg(target_os = "linux")]
mod restore;
mod shape;
mod trim;
mod witness;
mod wrap;

const LIMITS: Limits = Limits {
    layout: None,
    checks: crate::PageChecks::OnOpen,
    data: 64 << 20,
    log: 64 << 20,
    dirty: 64 << 20,
};

fn empty() -> Image {
    let d = FaultDevice::new(Image::empty());
    Storage::create(Arc::new(d.clone()), LIMITS).unwrap();
    d.image().after_power_loss(Survivors::Nothing)
}

struct Trial {
    dev: FaultDevice,
    disk: Storage,
    pager: Pager,
    tree: Tree,
}

fn start(dev: FaultDevice, limits: Limits) -> Result<Trial> {
    let pager = Pager::new(Some(Arc::new(dev.clone())), 64 << 10);
    let (disk, tree) = Storage::open(Arc::new(dev.clone()), &pager, limits)?;
    Ok(Trial {
        dev,
        disk,
        pager,
        tree,
    })
}

fn open(image: Image) -> Result<Trial> {
    start(FaultDevice::new(image), LIMITS)
}

fn key(a: u8) -> Bytes {
    Arc::from([a; 16])
}
fn batch(n: u8) -> Changes {
    Changes::from([
        (key(1), Some(Arc::from([n]))),
        (key(2), Some(vec![n; 4300].into())),
        (
            key(3),
            if n.is_multiple_of(2) {
                None
            } else {
                Some(Arc::from([]))
            },
        ),
    ])
}

impl Trial {
    fn append(&mut self, changes: &Changes, last: u64, durable: bool) -> Result<()> {
        self.tree = self
            .disk
            .commit(&self.pager, changes, last, durable, false)?
            .0;
        Ok(())
    }

    fn seal(&mut self) -> Result<()> {
        self.tree = self.disk.checkpoint(&self.pager)?;
        Ok(())
    }

    fn check(&self, n: u8) {
        assert_eq!(self.disk.seq(), u64::from(n));
        for (k, v) in batch(n) {
            let expected = if n == 0 { None } else { v.as_deref() };
            let got = self.tree.get(&self.pager, &k).unwrap();
            assert_eq!(got.as_deref(), expected);
        }
    }
}

#[test]
fn a_full_log_rejects_before_reading_the_old_value() -> Result<()> {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        let limits = Limits {
            layout: Some(layout),
            log: layout.start() + 2 * BLOCK,
            ..LIMITS
        };
        let dev = FaultDevice::new(Image::empty());
        Storage::create(Arc::new(dev.clone()), limits)?;
        let mut t = start(dev, limits)?;
        t.append(&batch(1), 1, true)?;
        t.seal()?;
        // Fill the log but leave the first value's overflow chain on disk.
        let other = Changes::from([(key(4), Some(vec![4; 4500].into()))]);
        t.append(&other, 2, true)?;
        assert_eq!(t.disk.log.tip.offset, limits.log);
        let calls = t.dev.calls().len();
        assert!(matches!(
            t.append(&batch(3), 3, true),
            Err(Error::Pressure(crate::Pressure::LogFile { required, limit }))
                if limit == limits.log && required == limit + 2 * BLOCK
        ));
        assert_eq!(t.dev.calls().len(), calls);
        assert_eq!(t.disk.seq(), 2);
        t.seal()?;
        t.append(&batch(3), 3, true)?;
        let db = start(
            FaultDevice::new(t.dev.image().after_power_loss(Survivors::Nothing)),
            limits,
        )?;
        db.check(3);
        assert_eq!(
            db.tree.get(&db.pager, &key(4))?.as_deref(),
            other[&key(4)].as_deref()
        );
    }
    Ok(())
}

#[test]
fn interrupted_checkpoint_runs_never_publish_partial_pages() -> Result<()> {
    let value: Bytes = vec![0x86; 39 * 4072].into();
    let changes = Changes::from([(key(1), Some(value.clone()))]);
    let before = || -> Result<Trial> {
        let mut t = open(empty())?;
        t.append(&changes, 1, true)?;
        Ok(t)
    };
    let check = |image| -> Result<()> {
        let db = open(image)?;
        assert_eq!(db.disk.seq(), 1);
        assert_eq!(
            db.tree.get(&db.pager, &key(1))?.as_deref(),
            Some(value.as_ref())
        );
        db.disk.verify()
    };
    let mut t = before()?;
    let begin = t.dev.position();
    let calls = t.dev.calls().len();
    t.seal()?;
    // Forty contiguous pages form two full runs and one tail, followed
    // by the two separate anchors. Require this path to actually run.
    let writes = t.dev.calls()[calls..]
        .iter()
        .filter(|&&pair| pair == (Call::Write, Data))
        .count();
    assert_eq!(writes, 5);
    for cut in t
        .dev
        .trace()
        .crashes(cuts())
        .filter(|c| c.point.cut >= begin)
    {
        check(cut.image)?;
    }
    for skip in 0..3 {
        let mut t = before()?;
        t.dev.inject(
            Fault::on(Call::Write)
                .file(Data)
                .after(skip)
                .partial(13_777),
        );
        assert!(matches!(t.seal(), Err(Error::Io(_))));
        assert!(t.disk.stopped());
        check(t.dev.image().after_power_loss(Survivors::Nothing))?;
    }
    Ok(())
}

#[test]
fn encoder_is_bound_to_the_whole_group_and_never_publishes() -> Result<()> {
    use crate::commit::teams::with_helpers;
    use crate::tree::Buffers;
    let edits = Arc::new(
        (0..512u128)
            .map(|i| {
                (
                    Bytes::from(i.to_be_bytes()),
                    Some(Bytes::from([i as u8; 36])),
                )
            })
            .collect::<Changes>(),
    );
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        let limits = Limits {
            layout: Some(layout),
            ..LIMITS
        };
        let dev = FaultDevice::new(Image::empty());
        Storage::create(Arc::new(dev.clone()), limits)?;
        let mut t = start(dev, limits)?;
        let initial = t.dev.position();
        // A vanished encoder cannot append anything, even with a valid plan.
        let (failure, n) = with_helpers(&t.pager, &edits, 3, Some(2), |input| {
            t.disk
                .prepare(input, &edits, 3, false, usize::MAX, &mut Buffers::default())
                .map(|_| ())
        });
        assert_eq!(n, 1);
        assert!(matches!(failure, Err(Error::Io(_))));
        assert_eq!(initial, t.dev.position());
        t.append(&batch(1), 1, false)?;
        let previous = t.dev.position();
        let (result, n) = with_helpers(&t.pager, &edits, 3, None, |input| -> Result<()> {
            let (mut prepared, _) =
                t.disk
                    .prepare(input, &edits, 4, false, usize::MAX, &mut Buffers::default())?;
            assert!(prepared.encoded.is_some());
            assert_eq!(previous, t.dev.position());
            // The tight history path may need to confirm a prior weak group.
            prepared.sync()?;
            t.tree = prepared.commit(true)?.0;
            Ok(())
        });
        result?;
        assert_eq!(n, 1);
        let recovered = start(
            FaultDevice::new(t.dev.image().after_power_loss(Survivors::Nothing)),
            limits,
        )?;
        assert_eq!(recovered.disk.seq(), 4);
        for (k, v) in edits.iter() {
            assert_eq!(
                recovered.tree.get(&recovered.pager, k)?.as_deref(),
                v.as_deref()
            );
        }
        recovered.disk.verify()?;
    }
    Ok(())
}

#[test]
fn reject_an_old_split_policy_before_repair_or_replay() {
    for file in [Data, Wal] {
        for slot in [0, GUARD] {
            let mut image = empty();
            let mut raw = image.read(file, slot, BLOCK_SIZE);
            raw[12..16].copy_from_slice(&1u32.to_le_bytes());
            let (body, checksum) = raw.split_at_mut(BLOCK_SIZE - 16);
            checksum.copy_from_slice(&crate::format::hash(body));
            image.overwrite(file, slot, &raw);
            let dev = FaultDevice::new(image);
            assert!(matches!(
                start(dev.clone(), LIMITS),
                Err(Error::UnsupportedFormat)
            ));
            assert!(
                !dev.calls()
                    .iter()
                    .any(|(call, _)| matches!(call, Call::Write | Call::Grow))
            );
        }
    }
}

#[test]
fn across_checkpoint_and_reuse() {
    let mut t = open(empty()).unwrap();
    for n in 1..=32 {
        t.append(&batch(n), n.into(), n % 3 == 1).unwrap();
        t.check(n);
        if n % 4 == 0 {
            t.seal().unwrap();
            assert_eq!(t.disk.log_used(), 0);
            t.check(n);
        }
        let reopened = open(t.dev.image()).unwrap();
        assert_eq!(t.disk.id(), reopened.disk.id());
        reopened.check(n);
        open(reopened.dev.image().after_power_loss(Survivors::Nothing))
            .unwrap()
            .check(n);
    }
}

/// If both adjacent data headers revert together after log reuse, an
/// independent durable log witness must still prevent a silent rollback.
/// This is damage beyond a crash. No other pages or headers are changed.
#[test]
fn checkpoint_witness_detects_a_stale_anchor_pair_after_log_reuse() -> Result<()> {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        let limits = Limits {
            layout: Some(layout),
            ..LIMITS
        };
        let dev = FaultDevice::new(Image::empty());
        Storage::create(Arc::new(dev.clone()), limits)?;
        let mut t = start(dev, limits)?;
        t.disk.log.ensure(&t.dev, limits, 32, 8 * BLOCK)?;
        t.append(&batch(1), 1, true)?;
        t.seal()?;
        let old = t.dev.image().read(Data, 0, DATA_START as usize);
        t.append(&batch(2), 2, false)?;
        t.seal()?;
        let durable = t.dev.image().after_power_loss(Survivors::Nothing);
        open(durable)?.check(2);
        // A new unconfirmed group overwrites the frame for group 2.
        t.append(&batch(3), 3, false)?;
        let mut image = t.dev.image().after_power_loss(Survivors::Everything);
        open(image.clone())?.check(3);
        image.overwrite(Data, 0, &old);
        match open(image) {
            Err(Error::Corrupt(_)) => (),
            Err(error) => return Err(error),
            Ok(db) => panic!("{layout:?} opened a stale pair at {}", db.disk.seq()),
        }
    }
    Ok(())
}

fn cuts() -> Cuts {
    Cuts {
        samples: 3,
        seed: 719,
        ..Cuts::default()
    }
}

#[test]
fn power_loss_at_each_stage_including_log_reuse() {
    let mut t = open(empty()).unwrap();
    let mut milestones = vec![];
    for n in 1..=5 {
        let begun = t.dev.position();
        t.append(&batch(n), n.into(), n != 2 && n != 4).unwrap();
        let required = if n != 2 && n != 4 {
            t.dev.position()
        } else {
            usize::MAX
        };
        milestones.push((begun, required));
        if n == 3 {
            t.seal().unwrap();
        }
    }
    let mut count = 0;
    for crash in t.dev.trace().crashes(cuts()) {
        let recovered = open(crash.image).unwrap_or_else(|e| panic!("{:?}: {e}", crash.point));
        let n = recovered.disk.seq();
        let lower = milestones
            .iter()
            .rposition(|&(_, done)| done <= crash.point.cut)
            .map_or(0, |i| i + 1) as u64;
        let upper = milestones
            .iter()
            .filter(|&&(begin, _)| begin <= crash.point.cut)
            .count() as u64;
        assert!(
            (lower..=upper).contains(&n),
            "{:?}: got {n}, wanted {lower}..={upper}",
            crash.point
        );
        recovered.check(n as u8);
        count += 1;
    }
    assert!(count > 100);
    eprintln!("checked {count} commit and checkpoint interruptions");
}

#[test]
fn power_loss_during_process_crash_recovery() {
    let mut t = open(empty()).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    let first = t.dev.position();
    t.append(&batch(2), 2, false).unwrap();
    t.seal().unwrap();
    let second = t.dev.position();
    t.append(&batch(3), 3, true).unwrap();
    let third = t.dev.position();
    let mut count = 0;
    for crash in t.dev.trace().crashes(Cuts {
        samples: 0,
        torn: false,
        ..cuts()
    }) {
        if !crash.image.has_unsynced(Data) && !crash.image.has_unsynced(Wal) {
            continue;
        }
        let recovered = open(crash.image).unwrap();
        let hi = recovered.disk.seq();
        let lo = [first, second, third]
            .iter()
            .filter(|&&ack| ack <= crash.point.cut)
            .count() as u64;
        assert!(hi >= lo);
        for again in recovered.dev.trace().crashes(Cuts {
            samples: 0,
            ..cuts()
        }) {
            let third = open(again.image)
                .unwrap_or_else(|e| panic!("{:?} followed by {:?}: {e}", crash.point, again.point));
            let n = third.disk.seq();
            assert!(
                n <= hi && n >= lo,
                "{:?} then {:?}, got {n} instead of {lo}..={hi}",
                crash.point,
                again.point
            );
            third.check(n as u8);
            count += 1;
        }
    }
    eprintln!("checked {count} successive process and power interruptions");
    assert!(count > 50);
}

#[test]
fn bounded_replay_intermediate_checkpoints_and_two_crashes_on_full_disk() {
    let mut t = open(empty()).unwrap();
    for n in 1..=4 {
        let changes = Changes::from([(key(n), Some(vec![n; 6000].into()))]);
        t.append(&changes, n.into(), true).unwrap();
    }
    let cold = t.dev.image().after_power_loss(Survivors::Nothing);
    let limited = Limits {
        dirty: 12 * 1024,
        ..LIMITS
    };
    let reopen = |image: Image| {
        let d = FaultDevice::new(image);
        d.set_capacity(d.len(Data).unwrap() + d.len(Wal).unwrap());
        let trial = start(d, limited)?;
        assert_eq!(trial.disk.seq(), 4);
        for n in 1..=4 {
            assert_eq!(trial.tree.get(&trial.pager, &key(n))?, Some(vec![n; 6000]));
        }
        Ok::<Trial, Error>(trial)
    };
    let first = reopen(cold).unwrap();
    assert!(first.disk.anchor.generation >= 5);
    assert!(!first.dev.calls().iter().any(|(op, _)| *op == Call::Grow));
    let mut count = 0;
    for crash in first.dev.trace().crashes(cuts()) {
        let second = reopen(crash.image).unwrap_or_else(|e| panic!("{:?}: {e}", crash.point));
        if count % 23 == 0 {
            for again in second.dev.trace().crashes(Cuts {
                samples: 0,
                torn: false,
                stride: 7,
                ..cuts()
            }) {
                reopen(again.image)
                    .unwrap_or_else(|e| panic!("{:?}, {:?}: {e}", crash.point, again.point));
            }
        }
        count += 1;
    }
    assert!(count > 100);
    eprintln!("checked {count} interruptions during low-memory recovery");
}

/// Compact resident leaves still consume a full block in the recovery
/// reservation. A lower-budget recovery must be able to seal those blocks
/// at different cuts without claiming any new space.
#[test]
fn sparse_leaves_replay_at_other_cuts_without_growing_the_files() {
    let row = |i: u32| {
        let mut k = vec![7; 16];
        k.extend_from_slice(&i.to_be_bytes());
        Bytes::from(k)
    };
    let mut t = open(empty()).unwrap();
    let rows = (0..1200)
        .map(|i| (row(i), Some(vec![1; 500].into())))
        .collect();
    t.append(&rows, 1, true).unwrap();
    t.seal().unwrap();
    let kept = |i: u32| i >= 720 || i.is_multiple_of(6);
    for g in 0..12 {
        let deletes = (60 * g..60 * g + 60)
            .filter(|&i| !kept(i))
            .map(|i| (row(i), None))
            .collect();
        t.append(&deletes, u64::from(g) + 2, true).unwrap();
    }
    let pages = t.disk.current.dirty_count();
    let charge = t.disk.current.memory();
    assert!(pages > 100 && charge >= pages as usize * BLOCK_SIZE);
    // Enough for one group from a clean cut but not for the whole tail.
    let one = Tree::from_disk(t.disk.anchor.root)
        .edit(
            &t.pager,
            &(0..60)
                .filter(|&i| !kept(i))
                .map(|i| (row(i), None))
                .collect(),
        )
        .unwrap()
        .tree
        .memory();
    let limited = Limits {
        dirty: 2 * one,
        ..LIMITS
    };
    assert!(limited.dirty < charge);
    let reopen = |image: Image| {
        let d = FaultDevice::new(image);
        d.set_capacity(d.len(Data).unwrap() + d.len(Wal).unwrap());
        let trial = start(d, limited)?;
        assert_eq!(trial.disk.seq(), 13);
        for i in (0..1200).step_by(7) {
            let want = kept(i).then(|| vec![1; 500]);
            assert_eq!(trial.tree.get(&trial.pager, &row(i))?, want, "row {i}");
        }
        Ok::<Trial, Error>(trial)
    };
    let image = t.dev.image().after_power_loss(Survivors::Nothing);
    let first = reopen(image).unwrap();
    assert!(first.disk.anchor.generation >= 5);
    let mut count = 0;
    for crash in first.dev.trace().crashes(cuts()) {
        reopen(crash.image).unwrap_or_else(|e| panic!("{:?}: {e}", crash.point));
        count += 1;
    }
    assert!(count > 100);
    eprintln!("checked {count} interruptions while replaying sparse leaves");
}

#[test]
fn damage_inside_a_confirmed_prefix_is_fatal() {
    let mut t = open(empty()).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    let second = t.disk.log.tip.offset;
    t.append(&batch(2), 2, true).unwrap();
    let img = t.dev.image().after_power_loss(Survivors::Nothing);
    for offset in [LOG_START, LOG_START + 3000, second, second + 4600] {
        let mut damaged = img.clone();
        let b = damaged.read(Wal, offset, 1)[0];
        damaged.overwrite(Wal, offset, &[b ^ 8]);
        assert!(matches!(open(damaged), Err(Error::Corrupt(_))));
    }
    t.seal().unwrap();
    let mut img = t.dev.image();
    let offset = t.disk.anchor.root.unwrap().slot * BLOCK;
    img.overwrite(Data, offset, &[0; 8]);
    assert!(matches!(open(img), Err(Error::Corrupt(_))));
}

#[test]
fn distinct_file_pairs_and_invalid_reservations() {
    let mut a = empty();
    a.overwrite(Data, 0, &empty().read(Data, 0, DATA_START as usize));
    assert!(matches!(open(a), Err(Error::Corrupt(_))));
    let mut a = empty();
    a.overwrite(Data, 0, &[0; 8]);
    let recovered = open(a).unwrap();
    assert_eq!(
        Anchor::read(&recovered.dev, 0).unwrap(),
        Anchor::read(&recovered.dev, 1).unwrap()
    );
    let mut broken = empty();
    broken.overwrite(Data, 0, &vec![0; DATA_START as usize]);
    assert!(matches!(open(broken), Err(Error::Corrupt(_))));
}

#[test]
fn failed_growth_is_precommit_and_storage_can_continue() {
    let mut t = open(empty()).unwrap();
    t.dev.set_capacity(DATA_START + LOG_START);
    assert!(matches!(
        t.append(&batch(1), 1, true),
        Err(Error::Pressure(_))
    ));
    assert!(!t.disk.stopped());
    t.check(0);
    t.dev.set_capacity(DATA_START + LOG_START + (1 << 20));
    t.append(&batch(1), 1, true).unwrap();
    t.seal().unwrap();
    let d = t.dev.image();
    open(d).unwrap().check(1);
}

fn initial_database() -> Image {
    let mut t = open(empty()).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    t.seal().unwrap();
    t.dev.image().after_power_loss(Survivors::Nothing)
}

fn staged(t: &mut Trial) -> Private {
    let mut work = t.disk.begin_private(6 * BLOCK).unwrap();
    // Each private root occupies three blocks. Preserve all three original
    // blocks at every step, and restrict scratch to two private versions.
    for i in 2..=13 {
        t.disk.stage(&mut work, &t.pager, &batch(i)).unwrap();
        assert_eq!(work.extra_pages(), 3);
        assert_eq!(work.tree().get(&t.pager, &key(1)).unwrap(), Some(vec![i]));
        t.check(1);
    }
    work
}

#[test]
fn maintenance_reuses_only_unpublished_blocks() {
    let mut t = open(initial_database()).unwrap();
    drop(staged(&mut t));
    t.check(1);
    open(t.dev.image()).unwrap().check(1);
    let mut work = staged(&mut t);
    let begin = t.dev.position();
    t.tree = t.disk.finish_private(&mut work, 13, false).unwrap();
    let ack = t.dev.position();
    t.check(13);
    t.append(&batch(14), 14, true).unwrap();
    let mut count = 0;
    for cut in t.dev.trace().crashes(Cuts {
        stride: 7,
        ..cuts()
    }) {
        let after = open(cut.image).unwrap_or_else(|e| panic!("{:?}: {e}", cut.point));
        let n = after.disk.seq();
        assert!(matches!(n, 1 | 13 | 14));
        if cut.point.cut < begin {
            assert_eq!(n, 1)
        }
        if cut.point.cut >= ack {
            assert!(n >= 13)
        }
        if cut.point.cut >= t.dev.position() {
            assert_eq!(n, 14)
        }
        after.check(n as u8);
        count += 1;
    }
    assert!(count > 100);
    eprintln!("checked {count} interruptions across maintenance, abort and an ordinary commit");
}

/// A maintenance publication writes no frame. Its sequence must still reach
/// the log witness, or a stale pair of data headers would silently roll the
/// whole publication back. This is damage beyond a crash, as above.
#[test]
fn maintenance_witness_detects_a_stale_anchor_pair() {
    let mut t = open(initial_database()).unwrap();
    let old = t.dev.image().read(Data, 0, DATA_START as usize);
    let mut work = staged(&mut t);
    let begin = t.dev.position();
    t.tree = t.disk.finish_private(&mut work, 13, false).unwrap();
    let mut image = t.dev.image().after_power_loss(Survivors::Nothing);
    open(image.clone()).unwrap().check(13);
    image.overwrite(Data, 0, &old);
    match open(image) {
        Err(Error::Corrupt(_)) => (),
        Err(error) => panic!("{error}"),
        Ok(db) => panic!("opened a stale pair at {}", db.disk.seq()),
    }
    // The witness follows both anchors. Before it, a cut leaves either
    // publication intact and never a witness ahead of every anchor.
    let mut count = 0;
    for cut in t.dev.trace().crashes(cuts()) {
        if cut.point.cut < begin {
            continue;
        }
        let after = open(cut.image).unwrap_or_else(|e| panic!("{:?}: {e}", cut.point));
        assert!(matches!(after.disk.seq(), 1 | 13), "{:?}", cut.point);
        after.check(after.disk.seq() as u8);
        count += 1;
    }
    assert!(count > 20, "{count}");
}

#[test]
fn maintenance_pressure_preserves_the_original_and_private_view() {
    let mut t = open(initial_database()).unwrap();
    let mut work = t.disk.begin_private(5 * BLOCK).unwrap();
    t.disk.stage(&mut work, &t.pager, &batch(2)).unwrap();
    assert!(matches!(
        t.disk.stage(&mut work, &t.pager, &batch(3)),
        Err(Error::Pressure(_))
    ));
    assert_eq!(work.tree().get(&t.pager, &key(1)).unwrap(), Some(vec![2]));
    assert!(!t.disk.stopped());
    drop(work);
    t.check(1);
    t.append(&batch(3), 3, true).unwrap();
    t.seal().unwrap();
    open(t.dev.image()).unwrap().check(3);
}

#[test]
fn old_plans_cannot_be_submitted_across_commits_or_checkpoints() {
    let mut t = open(initial_database()).unwrap();
    let first = Changes::from([(key(8), Some(vec![9; 6020].into()))]);
    let second = Changes::from([(key(9), Some(vec![8; 30].into()))]);
    let obsolete = t.tree.edit(&t.pager, &second).unwrap();
    t.append(&first, 2, true).unwrap();
    t.seal().unwrap();
    // The public storage submission accepts only logical edits. Holding
    // an obsolete physical plan cannot cause it to be logged or installed.
    drop(obsolete);
    t.append(&second, 3, true).unwrap();
    t.seal().unwrap();
    let t = open(t.dev.image()).unwrap();
    assert_eq!(t.tree.get(&t.pager, &key(8)).unwrap(), Some(vec![9; 6020]));
    assert_eq!(t.tree.get(&t.pager, &key(9)).unwrap(), Some(vec![8; 30]));
}

#[test]
fn overlapping_private_writers_cannot_obtain_the_same_free_slots() {
    let image = initial_database();
    let mut a = open(image.clone()).unwrap();
    let mut b = open(image).unwrap();
    let mut first = a.disk.begin_private(16 * BLOCK).unwrap();
    assert!(matches!(a.disk.begin_private(16 * BLOCK), Err(Error::Busy)));
    assert!(matches!(a.append(&batch(2), 2, true), Err(Error::Busy)));
    assert!(matches!(a.seal(), Err(Error::Busy)));
    assert!(matches!(
        b.disk.stage(&mut first, &b.pager, &batch(2)),
        Err(Error::StaleHandle)
    ));
    a.disk.stage(&mut first, &a.pager, &batch(2)).unwrap();
    drop(first);
    let mut second = a.disk.begin_private(16 * BLOCK).unwrap();
    a.disk.stage(&mut second, &a.pager, &batch(3)).unwrap();
    a.tree = a.disk.finish_private(&mut second, 3, false).unwrap();
    open(a.dev.image()).unwrap().check(3);
}

#[test]
fn failed_internal_split_preserves_the_previous_private_tree() {
    let mut t = open(initial_database()).unwrap();
    t.disk.limits.dirty = 12000;
    let mut work = t.disk.begin_private(10 * BLOCK).unwrap();
    t.disk.stage(&mut work, &t.pager, &batch(2)).unwrap();
    let start = t.dev.position();
    let edits = (4..=18)
        .map(|n| (key(n), Some(vec![n; 5400].into())))
        .collect();
    assert!(matches!(
        t.disk.stage(&mut work, &t.pager, &edits),
        Err(Error::Pressure(crate::Pressure::Scratch { .. }))
    ));
    assert!(t.dev.position() > start);
    assert_eq!(
        work.tree().get(&t.pager, &key(2)).unwrap(),
        Some(vec![2; 4300])
    );
    for i in 4..=18 {
        assert!(work.tree().get(&t.pager, &key(i)).unwrap().is_none())
    }
    // Work is still usable after a rejected stage. Publish just the
    // previously successful batch plus the new change.
    t.disk.stage(&mut work, &t.pager, &batch(3)).unwrap();
    t.tree = t.disk.finish_private(&mut work, 3, false).unwrap();
    let db = open(t.dev.image()).unwrap();
    db.check(3);
    for i in 4..=18 {
        assert!(db.tree.get(&db.pager, &key(i)).unwrap().is_none())
    }
}

#[test]
fn recursive_private_staging_cannot_steal_old_or_committed_pages() {
    let mut t = open(initial_database()).unwrap();
    t.disk.limits.dirty = 12000;
    let mut work = t.disk.begin_private(256 * BLOCK).unwrap();
    for round in 1..=3 {
        let edits = (5..=28)
            .map(|n| (key(n), Some(vec![round; 4200].into())))
            .collect();
        t.disk.stage(&mut work, &t.pager, &edits).unwrap();
        for n in 5..=28 {
            assert_eq!(
                work.tree().get(&t.pager, &key(n)).unwrap(),
                Some(vec![round; 4200])
            );
            assert!(t.tree.get(&t.pager, &key(n)).unwrap().is_none());
        }
        assert!(work.extra_pages() < 55);
        open(t.dev.image()).unwrap().check(1);
    }
    t.tree = t.disk.finish_private(&mut work, 2, false).unwrap();
    let db = open(t.dev.image()).unwrap();
    for n in 5..=28 {
        assert_eq!(
            db.tree.get(&db.pager, &key(n)).unwrap(),
            Some(vec![3; 4200])
        )
    }
}

#[test]
fn previous_replay_cut_cannot_make_one_group_exceed_its_old_budget() {
    let mut t = open(empty()).unwrap();
    let mut updates = batch(1);
    let dirty = t.tree.edit(&t.pager, &updates).unwrap().tree.memory();
    t.disk.limits.dirty = dirty;
    t.append(&updates, 1, true).unwrap();
    let continuation = t.disk.log.tip;
    let after_first = t.tree.clone();
    updates = batch(3);
    t.append(&updates, 3, true).unwrap();
    let mut original = open(empty()).unwrap();
    original.append(&batch(1), 1, true).unwrap();
    original.seal().unwrap();
    assert!(
        original
            .disk
            .dirty_cost(&original.tree.edit(&original.pager, &updates).unwrap())
            > dirty
    );
    // Simulate a restart that has established the intermediate anchor,
    // retaining the still-verified suffix, then fails immediately.
    let dev = FaultDevice::new(t.dev.image());
    let mut storage = t.disk;
    storage.device = Arc::new(dev.clone());
    storage.log.tip = continuation;
    storage.seal(&after_first, false, None).unwrap();
    let too_small = FaultDevice::new(dev.image());
    assert!(
        matches!(start(too_small,Limits{dirty:dirty-1,..LIMITS}), Err(Error::RecoveryBudget{required}) if required==dirty)
    );
    start(dev, Limits { dirty, ..LIMITS }).unwrap().check(3);
}

#[test]
fn small_reopen_stops_building_oversized_groups_and_is_retryable() {
    let mut t = open(empty()).unwrap();
    let rows: Changes = (0..2048u128)
        .map(|n| (Arc::from(n.to_be_bytes()), Some(vec![1; 800].into())))
        .collect();
    t.append(&rows, 1, true).unwrap();
    t.seal().unwrap();
    let pages = t.disk.live();
    let edits: Changes = rows
        .keys()
        .step_by(3)
        .map(|k| (k.clone(), Some(vec![2; 800].into())))
        .collect();
    t.append(&edits, 2, true).unwrap();
    let dev = FaultDevice::new(t.dev.image().after_power_loss(Survivors::Nothing));
    let dirty = 8 << 10;
    assert!(matches!(start(dev.clone(), Limits { dirty, ..LIMITS }),
        Err(Error::RecoveryBudget { required }) if required > dirty));
    // Opening verifies the existing checkpoint once. Replay should read
    // only the first few affected leaves before refusing the small budget.
    let reads = dev
        .calls()
        .iter()
        .filter(|c| **c == (Call::Read, Data))
        .count();
    assert!(
        pages > 300 && reads < pages as usize + 16,
        "{reads} reads for {pages} pages"
    );
    let recovered = start(dev, LIMITS).unwrap();
    assert_eq!(recovered.disk.seq(), 2);
    for (k, value) in rows {
        assert_eq!(
            recovered.tree.get(&recovered.pager, &k).unwrap().as_deref(),
            edits.get(&k).unwrap_or(&value).as_deref()
        );
    }
}

#[test]
fn recovery_bounds_retirement_scratch_even_for_an_empty_result() {
    let mut t = open(empty()).unwrap();
    t.append(
        &Changes::from([(key(1), Some(vec![5; 2 << 20].into()))]),
        1,
        true,
    )
    .unwrap();
    t.seal().unwrap();
    t.append(&Changes::from([(key(1), None)]), 2, true).unwrap();
    let dev = FaultDevice::new(t.dev.image().after_power_loss(Survivors::Nothing));
    let dirty = 512;
    assert!(matches!(start(dev.clone(), Limits { dirty, ..LIMITS }),
        Err(Error::RecoveryBudget { required }) if required > dirty));
    let recovered = start(dev, LIMITS).unwrap();
    assert_eq!(recovered.disk.seq(), 2);
    assert_eq!(recovered.disk.live(), 0);
}

#[test]
fn bounded_durable_growth_leaves_space_for_a_delete() {
    let d = FaultDevice::new(empty());
    let mut t = start(
        d,
        Limits {
            data: DATA_START + 2 * BLOCK,
            ..LIMITS
        },
    )
    .unwrap();
    let inserts = Changes::from([
        (key(7), Some(vec![0; 20].into())),
        (key(8), Some(vec![1; 30].into())),
    ]);
    t.append(&inserts, 1, true).unwrap();
    t.seal().unwrap();
    let delete = Changes::from([(key(7), None)]);
    t.append(&delete, 2, true).unwrap();
    t.seal().unwrap();
    let after = open(t.dev.image()).unwrap();
    assert_eq!(after.tree.get(&after.pager, &key(7)).unwrap(), None);
    assert_eq!(
        after.tree.get(&after.pager, &key(8)).unwrap(),
        Some(vec![1; 30])
    );
}

#[test]
fn exact_paired_growth_precedes_speculation_and_invalid_sequences_do_no_io() {
    for budget in 3..=17 {
        let mut t = open(empty()).unwrap();
        let change = Changes::from([(key(7), Some(vec![0; 20].into()))]);
        t.dev.set_capacity(DATA_START + LOG_START + budget * BLOCK);
        let start = t.dev.position();
        assert!(matches!(t.append(&change, 0, true), Err(Error::Limit(_))));
        assert!(matches!(
            t.append(&change, u64::MAX, true),
            Err(Error::Limit(_))
        ));
        assert_eq!(start, t.dev.position());
        t.append(&change, 1, true).unwrap();
        t.seal().unwrap();
        let recovered = open(t.dev.image()).unwrap();
        assert_eq!(
            recovered.tree.get(&recovered.pager, &key(7)).unwrap(),
            Some(vec![0; 20])
        );
    }
}

#[test]
fn maintenance_publication_error_classification() {
    let image = initial_database();
    for (call, file, skip, unknown) in [
        (Call::Sync, Data, 0, false),
        (Call::Write, Data, 0, true),
        (Call::Sync, Data, 1, true),
        (Call::Write, Data, 1, true),
        (Call::Sync, Data, 2, true),
        // Both anchors are durable before the log witness is attempted.
        (Call::Write, Wal, 0, true),
        (Call::Sync, Wal, 0, true),
    ] {
        let mut t = open(image.clone()).unwrap();
        let mut work = staged(&mut t);
        t.dev
            .inject(Fault::on(call).file(file).after(skip).partial(109));
        let result = t.disk.finish_private(&mut work, 13, false);
        assert!(t.disk.stopped());
        assert_eq!(matches!(result, Err(Error::Indeterminate(_))), unknown);
        let recovered = open(t.dev.image().after_power_loss(Survivors::Nothing)).unwrap();
        if !unknown {
            recovered.check(1)
        }
        if file == Wal {
            recovered.check(13)
        }
        assert!(matches!(recovered.disk.seq(), 1 | 13));
    }
}

#[test]
fn ambiguous_failures_stop_the_writer() {
    let mut t = open(empty()).unwrap();
    // Inject the failure into append, never into a preceding reservation.
    t.disk
        .set_reserve(SpaceReserve {
            data_bytes: 8 * BLOCK,
            log_bytes: 4 * BLOCK,
        })
        .unwrap();
    t.disk.set_reserve(SpaceReserve::default()).unwrap();
    t.append(&batch(1), 1, true).unwrap();
    let good = t.dev.image();
    for kind in [Call::Write, Call::Sync] {
        for skip in [0, 1] {
            let mut t = open(good.clone()).unwrap();
            t.dev
                .inject(Fault::on(kind).file(Wal).after(skip).partial(631));
            assert!(matches!(
                t.append(&batch(2), 2, true),
                Err(Error::Indeterminate(_))
            ));
            assert!(t.disk.stopped());
            let cut = t.dev.position();
            assert!(matches!(t.append(&batch(2), 2, true), Err(Error::Stopped)));
            assert!(matches!(t.disk.sync(), Err(Error::Stopped)));
            assert!(matches!(t.seal(), Err(Error::Stopped)));
            assert_eq!(cut, t.dev.position());
        }
    }
}
