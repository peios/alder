use super::*;
use crate::device::FileId::{Data, Log as Wal};
use crate::fault::{Call, Fault, FaultDevice, Image, Plan as Cuts, Survivors};
use crate::format::Bytes;

const LIMITS: Limits = Limits {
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
        let plan = self.tree.edit(&self.pager, changes)?;
        self.disk.commit(&plan, changes, last, durable)?;
        self.tree = plan.tree;
        Ok(())
    }

    fn seal(&mut self) -> Result<()> {
        self.tree = self.disk.checkpoint(&self.tree)?;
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
    t.dev.set_capacity(1 << 20);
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
    let work = staged(&mut t);
    let begin = t.dev.position();
    t.tree = t.disk.finish_private(work, 13).unwrap();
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
fn maintenance_publication_error_classification() {
    let image = initial_database();
    for (call, skip, unknown) in [
        (Call::Sync, 0, false),
        (Call::Write, 0, true),
        (Call::Sync, 1, true),
        (Call::Write, 1, true),
        (Call::Sync, 2, true),
    ] {
        let mut t = open(image.clone()).unwrap();
        let work = staged(&mut t);
        t.dev
            .inject(Fault::on(call).file(Data).after(skip).partial(109));
        let result = t.disk.finish_private(work, 13);
        assert!(t.disk.stopped());
        assert_eq!(matches!(result, Err(Error::Indeterminate(_))), unknown);
        let recovered = open(t.dev.image().after_power_loss(Survivors::Nothing)).unwrap();
        if !unknown {
            recovered.check(1)
        }
        assert!(matches!(recovered.disk.seq(), 1 | 13));
    }
}

#[test]
fn ambiguous_failures_stop_the_writer() {
    let mut t = open(empty()).unwrap();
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
