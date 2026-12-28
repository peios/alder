//! Checkpoints that commits overlap: a cut, six steps that need no writer
//! position, and a finish. Here one thread takes the steps in a chosen
//! order among the commits, so that every schedule can be repeated and
//! interrupted at each device call.
use super::shape::{Rows, apply, changes, scan};
use super::*;
use crate::Pressure;

pub(super) const STEPS: usize = 6;

pub(super) struct Run {
    pub(super) t: Trial,
    pub(super) rows: Rows,
    pub(super) seq: u64,
    /// For each sequence: where its group began, where the caller could
    /// first rely on it, and the rows it leaves.
    pub(super) versions: Vec<(usize, usize, Rows)>,
    /// The most blocks in use at once since the last cut.
    high: u64,
    /// After a cut that sent the log back, the run from the anchor behind
    /// the cut up to the cut: where it begins, and its bytes.
    needed: Option<(u64, Vec<u8>)>,
    /// How many cuts sent the log back to its start.
    pub(super) wraps: usize,
}

impl Run {
    pub(super) fn new(limits: Limits) -> Result<Self> {
        let d = FaultDevice::new(Image::empty());
        Storage::create(Arc::new(d.clone()), limits)?;
        let created = d.image().after_power_loss(Survivors::Nothing);
        let mut t = start(FaultDevice::new(created), limits)?;
        t.disk.set_overlap(true);
        Ok(Self {
            t,
            rows: Rows::new(),
            seq: 0,
            versions: vec![(0, 0, Rows::new())],
            high: 0,
            needed: None,
            wraps: 0,
        })
    }

    pub(super) fn commit(&mut self, edits: &Changes, durable: bool) -> Result<()> {
        let begun = self.t.dev.position();
        self.t.append(edits, self.seq + 1, durable)?;
        self.keeps_what_a_crash_needs();
        self.seq += 1;
        self.high = self.high.max(self.t.disk.live());
        apply(&mut self.rows, edits);
        let promised = if durable {
            self.t.dev.position()
        } else {
            usize::MAX
        };
        self.versions.push((begun, promised, self.rows.clone()));
        Ok(())
    }

    /// Whatever confirmed the log has made the last commit reliable.
    fn promise(&mut self) {
        let last = self.versions.last_mut().unwrap();
        last.1 = last.1.min(self.t.dev.position());
    }

    fn log(&self, from: u64, to: u64) -> Vec<u8> {
        let mut bytes = vec![0; (to - from) as usize];
        self.t.dev.read(Wal, from, &mut bytes).unwrap();
        bytes
    }

    /// Until the checkpoint in flight is finished, no commit writes over
    /// the frames that recovery from the anchor behind it would replay.
    fn keeps_what_a_crash_needs(&self) {
        if let Some((from, bytes)) = &self.needed
            && self.t.disk.in_flight()
        {
            let now = self.log(*from, from + bytes.len() as u64);
            assert!(now == *bytes, "a frame landed on the log still needed");
        }
    }

    pub(super) fn cut(&mut self) -> Result<bool> {
        if self.t.disk.in_flight() {
            assert!(matches!(self.t.disk.cut(&self.t.pager), Err(Error::Busy)));
            return Ok(false);
        }
        let live = self.t.disk.live();
        let (from, to) = (self.t.disk.anchor.tip.offset, self.t.disk.log.tip.offset);
        let chain = self.t.disk.log_used();
        let cut = self.t.disk.cut(&self.t.pager)?;
        assert_eq!(self.t.disk.log_used(), chain, "a cut changed the chain");
        assert_eq!(cut, self.t.disk.in_flight());
        assert_eq!(self.t.disk.live(), live, "a cut changed the count");
        if cut {
            self.promise();
            self.high = live;
            let wrapped = self.t.disk.log.tip.offset < to;
            self.needed = wrapped.then(|| (from, self.log(from, to)));
            self.wraps += usize::from(wrapped);
        }
        Ok(cut)
    }

    pub(super) fn step(&mut self) -> Result<bool> {
        let more = self.t.disk.advance(&self.t.pager)?;
        self.keeps_what_a_crash_needs();
        Ok(more)
    }

    pub(super) fn finish(&mut self) -> Result<bool> {
        let live = self.t.disk.live();
        let Some(done) = self.t.disk.finish()? else {
            return Ok(false);
        };
        self.t.tree = done.tree;
        drop(done.spent);
        self.needed = None;
        assert!(!self.t.disk.in_flight());
        assert_eq!(self.t.disk.live(), live, "the finish changed the count");
        // Recovery from the new anchor counts its peak from the cut, and
        // the next commit must provision for exactly that.
        assert_eq!(self.t.disk.peak, self.high, "the peak since the cut");
        assert_eq!(self.t.tree.dirty_count(), self.t.tree.fresh_count());
        self.t.disk.verify()?;
        assert_eq!(scan(&self.t), self.rows);
        Ok(true)
    }

    pub(super) fn seal(&mut self) -> Result<()> {
        self.t.seal()?;
        self.needed = None;
        self.promise();
        assert!(!self.t.disk.in_flight());
        assert_eq!(self.t.disk.log_used(), 0);
        assert!(self.t.disk.log.at_start());
        assert_eq!(self.t.tree.dirty_count(), 0);
        self.t.disk.verify()?;
        assert_eq!(scan(&self.t), self.rows);
        Ok(())
    }

    pub(super) fn reopened(&self) -> Result<Trial> {
        let image = self.t.dev.image().after_power_loss(Survivors::Nothing);
        start(FaultDevice::new(image), self.t.disk.limits)
    }
}

fn pick(seed: &mut u64) -> usize {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (*seed >> 33) as usize
}

/// Enough short rows for several leaves under more than one branch, so
/// that a commit replaces frozen branches as well as frozen leaves.
pub(super) fn wide(seed: &mut u64, rows: usize, space: usize) -> Changes {
    let mut out = Changes::new();
    for _ in 0..rows {
        let mut key = [0x77; 16];
        key[8..].copy_from_slice(&(pick(seed) % space).to_be_bytes());
        let value = match pick(seed) % 9 {
            0 => None,
            n => Some(vec![n as u8; 150 + pick(seed) % 700].into()),
        };
        out.insert(key.into(), value);
    }
    out
}

pub(super) fn mixed(seed: &mut u64) -> Changes {
    if pick(seed).is_multiple_of(3) {
        wide(seed, 24, 900)
    } else {
        changes(seed)
    }
}

/// Values of two overflow blocks each under keys nothing else uses.
fn bulk(tag: u8, rows: u8) -> Changes {
    (0..rows)
        .map(|i| {
            let mut key = [tag; 16];
            key[15] = i;
            (key.into(), Some(vec![i; 9000].into()))
        })
        .collect()
}

#[test]
fn commits_fall_between_all_the_steps_of_a_checkpoint() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x0607_0809;
    for _ in 0..3 {
        for n in 0..10 {
            run.commit(&mixed(&mut seed), n % 4 != 0)?;
        }
        let before = run.seq;
        assert!(run.cut()?);
        assert!(matches!(run.t.disk.verify(), Err(Error::Busy)));
        for step in 1..=STEPS {
            assert!(!run.finish()?, "finished with a step left");
            assert_eq!(run.step()?, step != STEPS);
            run.commit(&mixed(&mut seed), step % 2 == 0)?;
            assert_eq!(scan(&run.t), run.rows);
        }
        assert!(!run.step()?);
        assert!(run.finish()?);
        assert!(!run.finish()?);
        // The anchor names the cut. The commits since are still in the log.
        assert_eq!(run.t.disk.checkpoint_seq(), before);
        assert!(run.t.disk.pending());
        let db = run.reopened()?;
        assert_eq!(db.disk.seq(), run.seq);
        assert_eq!(scan(&db), run.rows);
    }
    run.seal()?;
    let db = run.reopened()?;
    db.disk.verify()?;
    assert_eq!(scan(&db), run.rows);
    Ok(())
}

#[test]
fn any_order_of_commits_steps_and_checkpoints_keeps_the_rows_and_the_map() -> Result<()> {
    let (mut cuts, mut finishes, mut landings) = (0, 0, 0);
    let (mut wraps, mut full) = (0, 0);
    for round in 0..48u64 {
        let limits = Limits {
            checks: if round % 2 == 0 {
                PageChecks::OnRead
            } else {
                PageChecks::OnOpen
            },
            ..LIMITS
        };
        let mut run = Run::new(limits)?;
        let mut seed = 0x51ab_0000 + round;
        for _ in 0..90 {
            match pick(&mut seed) % 20 {
                0..=9 => {
                    let durable = !pick(&mut seed).is_multiple_of(4);
                    let edits = mixed(&mut seed);
                    match run.commit(&edits, durable) {
                        // The frames still needed begin too soon after the
                        // start of the log. They go with the checkpoint.
                        Err(Error::Pressure(Pressure::LogFile { limit, .. })) => {
                            assert_eq!(limit, run.t.disk.anchor.tip.offset);
                            while run.step()? {}
                            assert!(run.finish()?);
                            run.commit(&edits, durable)?;
                            full += 1;
                        }
                        result => result?,
                    }
                }
                10..=11 => cuts += usize::from(run.cut()?),
                12..=16 => {
                    for _ in 0..1 + pick(&mut seed) % 3 {
                        run.step()?;
                    }
                }
                17..=18 => finishes += usize::from(run.finish()?),
                _ if !pick(&mut seed).is_multiple_of(3) => finishes += usize::from(run.finish()?),
                _ => {
                    landings += usize::from(run.t.disk.in_flight());
                    run.seal()?;
                }
            }
            if pick(&mut seed).is_multiple_of(8) {
                assert_eq!(scan(&run.t), run.rows);
            }
        }
        run.t.disk.sync()?;
        let db = run.reopened()?;
        assert_eq!(db.disk.seq(), run.seq, "round {round}");
        assert_eq!(scan(&db), run.rows, "round {round}");
        run.seal()?;
        wraps += run.wraps;
    }
    assert!(wraps > 25, "{wraps} cuts sent the log back");
    assert!(full > 3, "{full} commits waited for log space");
    assert!(cuts > 120, "{cuts} cuts");
    assert!(finishes > 60, "{finishes} finishes away from a checkpoint");
    assert!(landings > 25, "{landings} checkpoints that landed another");
    Ok(())
}

/// One schedule with a commit after every step, a commit that grows the
/// data file between the page writes and their barrier, another between an
/// anchor and its barrier, and a blocking checkpoint that lands one in
/// flight.
fn schedule(layout: LogLayout) -> Result<Run> {
    let limits = Limits {
        checks: PageChecks::OnRead,
        layout: Some(layout),
        ..LIMITS
    };
    let mut run = Run::new(limits)?;
    let mut seed = 0x0f11_6874;
    for n in 1..=27u64 {
        match n {
            6 | 16 | 23 => assert!(run.cut()?),
            7..=12 => assert_eq!(run.step()?, n != 12),
            17..=19 => {
                assert!(run.step()?);
                assert_eq!(run.step()?, n != 19);
            }
            13 | 20 => assert!(run.finish()?),
            24 => assert!(run.step()?),
            26 => run.seal()?,
            _ => (),
        }
        let size = run.t.disk.file_sizes().0;
        let edits = match n {
            7 => bulk(0x10, 14),
            9 => bulk(0x20, 30),
            _ => mixed(&mut seed),
        };
        run.commit(&edits, n % 3 != 0)?;
        if matches!(n, 7 | 9) {
            assert!(run.t.disk.file_sizes().0 > size, "commit {n} grew nothing");
        }
    }
    Ok(run)
}

#[test]
fn power_loss_at_every_point_of_an_overlapped_checkpoint_recovers_a_prefix() -> Result<()> {
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        let run = schedule(layout)?;
        let limits = run.t.disk.limits;
        let versions = &run.versions;
        let mut count = 0;
        for crash in run.t.dev.trace().crashes(cuts()) {
            let cut = crash.point.cut;
            let mut db = start(FaultDevice::new(crash.image), limits)
                .unwrap_or_else(|e| panic!("{layout:?} {:?}: {e}", crash.point));
            let seq = db.disk.seq() as usize;
            let low = versions.iter().rposition(|v| v.1 <= cut).unwrap_or(0);
            let high = versions.iter().filter(|v| v.0 <= cut).count() - 1;
            assert!(
                (low..=high).contains(&seq),
                "{layout:?} {:?}: got {seq}, wanted {low}..={high}",
                crash.point
            );
            db.disk.verify()?;
            assert_eq!(scan(&db), versions[seq].2, "{layout:?} {:?}", crash.point);
            count += 1;
            // Whatever it recovered from, the store goes on to take
            // commits and another overlapped checkpoint.
            if count % 16 == 0 {
                db.disk.set_overlap(true);
                let mut rows = versions[seq].2.clone();
                let mut seed = count as u64;
                for n in 1..=4 {
                    let edits = mixed(&mut seed);
                    db.append(&edits, (seq + n) as u64, true)?;
                    apply(&mut rows, &edits);
                    if n == 2 {
                        assert!(db.disk.cut(&db.pager)?);
                        assert!(db.disk.advance(&db.pager)?);
                    }
                }
                db.tree = db.disk.land(&db.pager)?.unwrap().tree;
                db.disk.verify()?;
                assert_eq!(scan(&db), rows, "{layout:?} {:?}", crash.point);
            }
        }
        assert!(count > 900, "{count} interruptions");
    }
    Ok(())
}

#[test]
fn a_failed_step_stops_the_store_and_loses_no_commit() -> Result<()> {
    let calls = [
        Call::Write,
        Call::Sync,
        Call::Write,
        Call::Sync,
        Call::Write,
        Call::Sync,
    ];
    for (failing, call) in calls.into_iter().enumerate() {
        let mut run = Run::new(LIMITS)?;
        let mut seed = 0x77 + failing as u64;
        for _ in 0..8 {
            run.commit(&mixed(&mut seed), true)?;
        }
        assert!(run.cut()?);
        for _ in 0..failing {
            assert!(run.step()?);
            run.commit(&mixed(&mut seed), true)?;
        }
        run.t.dev.inject(Fault::on(call).file(Data));
        assert!(run.step().is_err(), "step {failing} hid its failure");
        run.t.dev.clear_faults();
        assert!(run.t.disk.stopped());
        assert!(matches!(run.step(), Err(Error::Stopped)));
        assert!(matches!(run.t.disk.finish(), Err(Error::Stopped)));
        let more = mixed(&mut seed);
        let refused = run
            .t
            .disk
            .commit(&run.t.pager, &more, run.seq + 1, true, false);
        assert!(matches!(refused, Err(Error::Stopped)));
        // Every commit was durable in the log before the step failed, and
        // whichever anchor survives starts a chain that reaches them all.
        let db = run.reopened()?;
        assert_eq!(db.disk.seq(), run.seq, "step {failing}");
        db.disk.verify()?;
        assert_eq!(scan(&db), run.rows, "step {failing}");
    }
    Ok(())
}

#[test]
fn a_failure_found_away_from_the_writer_reaches_its_next_call() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x99;
    for _ in 0..8 {
        run.commit(&mixed(&mut seed), true)?;
    }
    assert!(run.cut()?);
    let runner = run.t.disk.runner().unwrap();
    // The first barrier fails, so no anchor may follow the pages.
    run.t.dev.inject(Fault::on(Call::Sync).file(Data));
    runner.run(&run.t.pager);
    run.t.dev.clear_faults();
    let written = run.t.dev.position();
    runner.run(&run.t.pager);
    assert_eq!(
        run.t.dev.position(),
        written,
        "a step ran after the failure"
    );
    assert!(run.t.disk.stopped());
    // A commit needs only the log, but nothing may follow a lost write. The
    // first call to be refused learns the cause.
    let refused = run
        .t
        .disk
        .commit(&run.t.pager, &mixed(&mut seed), run.seq + 1, true, false);
    assert!(matches!(refused, Err(Error::Io(_))));
    assert!(matches!(run.t.disk.finish(), Err(Error::Stopped)));
    let db = run.reopened()?;
    assert_eq!(db.disk.seq(), run.seq);
    assert_eq!(scan(&db), run.rows);
    Ok(())
}

#[test]
fn a_failed_growth_of_the_data_file_fails_the_checkpoint_in_flight() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x31;
    for _ in 0..8 {
        run.commit(&mixed(&mut seed), true)?;
    }
    assert!(run.cut()?);
    assert!(run.step()?);
    let runner = run.t.disk.runner().unwrap();
    // The system reports a lost write to one caller only. Had the pages of
    // the checkpoint been lost, this barrier would be the one to hear it.
    run.t.dev.inject(Fault::on(Call::Sync).file(Data));
    let grown = run
        .t
        .disk
        .commit(&run.t.pager, &bulk(0x10, 80), run.seq + 1, true, false);
    assert!(
        matches!(grown, Err(Error::Io(_))),
        "the data file never grew"
    );
    run.t.dev.clear_faults();
    assert!(run.t.disk.stopped());
    let written = run.t.dev.position();
    runner.run(&run.t.pager);
    assert_eq!(
        run.t.dev.position(),
        written,
        "an anchor followed the failure"
    );
    let db = run.reopened()?;
    assert_eq!(db.disk.seq(), run.seq);
    assert_eq!(scan(&db), run.rows);
    Ok(())
}

#[test]
fn a_thread_runs_the_checkpoint_while_commits_continue() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x1f2e;
    for round in 0..6 {
        for _ in 0..20 {
            run.commit(&wide(&mut seed, 40, 4000), true)?;
        }
        assert!(run.cut()?);
        let runner = run.t.disk.runner().unwrap();
        let pager = Pager::new(Some(Arc::new(run.t.dev.clone())), 64 << 10);
        let job = std::thread::spawn(move || runner.run(&pager));
        // Larger groups from time to time, so that the data file grows
        // while the other thread is between two steps or inside one.
        for n in 0..30 {
            let edits = if n % 7 == 3 {
                bulk(0x40 + round as u8, 30 + n as u8)
            } else {
                wide(&mut seed, 12, 4000)
            };
            run.commit(&edits, n % 3 != 0)?;
        }
        if round % 2 == 0 {
            job.join().unwrap();
            assert!(run.finish()?);
        } else {
            // A blocking checkpoint waits for the step in progress and
            // takes the rest itself.
            run.seal()?;
            job.join().unwrap();
        }
        let db = run.reopened()?;
        assert_eq!(db.disk.seq(), run.seq);
        assert_eq!(scan(&db), run.rows);
    }
    Ok(())
}

#[test]
fn the_log_is_back_at_its_start_before_maintenance_or_trimming() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x4d;
    for _ in 0..6 {
        run.commit(&mixed(&mut seed), true)?;
    }
    assert!(run.cut()?);
    // In flight: the anchors are changing and the job has the map.
    assert!(matches!(run.t.disk.begin_private(0), Err(Error::Busy)));
    assert!(matches!(run.t.disk.compact(), Err(Error::Busy)));
    assert!(matches!(run.t.disk.trim_files(), Err(Error::Busy)));
    let done = run.t.disk.land(&run.t.pager)?.unwrap();
    run.t.tree = done.tree;
    // Landed with nothing committed since: the tree is clean and nothing
    // would be replayed, but the anchor sits inside the file.
    assert!(!run.t.disk.pending());
    assert_eq!(run.t.disk.log_used(), 0);
    assert!(!run.t.disk.log.at_start());
    assert!(run.t.disk.reclaimable());
    assert_eq!(run.t.tree.dirty_count(), 0);
    assert!(matches!(run.t.disk.begin_private(0), Err(Error::Busy)));
    assert!(matches!(run.t.disk.compact(), Err(Error::Busy)));
    assert!(matches!(run.t.disk.trim_files(), Err(Error::Busy)));
    // Nothing overlaps a cut with nothing to checkpoint.
    assert!(!run.cut()?);
    let generation = run.t.disk.anchor.generation;
    run.seal()?;
    assert_eq!(run.t.disk.anchor.generation, generation + 1);
    assert_eq!(run.t.disk.seq(), run.seq);
    run.t.disk.compact()?;
    run.t.disk.trim_files()?;
    drop(run.t.disk.begin_private(0)?);
    let db = run.reopened()?;
    db.disk.verify()?;
    assert_eq!(scan(&db), run.rows);
    Ok(())
}

#[test]
fn the_dirty_budget_pays_for_frozen_nodes_until_the_finish() -> Result<()> {
    let rows = |fill: u8, keys: std::ops::Range<u8>| -> Changes {
        keys.map(|i| {
            let mut key = [0x55; 16];
            key[15] = i;
            (key.into(), Some(vec![fill; 500].into()))
        })
        .collect()
    };
    let mut run = Run::new(LIMITS)?;
    run.commit(&rows(1, 0..200), true)?;
    let held = run.t.tree.memory();
    run.t.disk.limits.dirty = held * 7 / 4;
    assert!(run.cut()?);
    // Half the leaves are replaced. The tree that results is no larger
    // than the one before, but the frozen tree still holds the old half.
    run.commit(&rows(2, 0..100), true)?;
    // The other half: two whole trees are now in memory, the one that
    // takes commits and the one being written. Neither this group's
    // replaced leaves nor the earlier group's are free.
    let refused = run
        .t
        .disk
        .commit(&run.t.pager, &rows(2, 100..200), 3, true, false);
    let Err(Error::Pressure(Pressure::Dirty { required, limit })) = refused else {
        panic!("the frozen leaves were free");
    };
    assert_eq!(limit, held * 7 / 4);
    assert!(
        required > held * 19 / 10,
        "{required} for two trees of {held}"
    );
    // Landing settles the tree and lets go of the frozen one.
    run.t.tree = run.t.disk.land(&run.t.pager)?.unwrap().tree;
    run.commit(&rows(2, 100..200), true)?;
    run.seal()?;
    Ok(())
}

#[test]
fn a_full_log_during_a_flight_lands_it_and_starts_another_chain() -> Result<()> {
    let limits = Limits {
        log: LOG_START + 24 * BLOCK,
        ..LIMITS
    };
    let mut run = Run::new(limits)?;
    let mut seed = 0x2b;
    let (mut flights, mut landings) = (0, 0);
    for n in 0..200 {
        if n % 5 == 0 && !run.t.disk.in_flight() {
            flights += usize::from(run.cut()?);
        } else if n % 3 == 0 {
            run.step()?;
            run.finish()?;
        }
        let edits = changes(&mut seed);
        match run.commit(&edits, true) {
            Ok(()) => continue,
            Err(Error::Pressure(Pressure::LogFile { .. })) => (),
            Err(e) => return Err(e),
        }
        // No overlapped checkpoint moves the log back to its start. The
        // blocking one does, after it has landed whatever is in flight.
        landings += usize::from(run.t.disk.in_flight());
        run.seal()?;
        run.commit(&edits, true)?;
    }
    assert!(flights > 20, "{flights} flights");
    assert!(landings > 5, "{landings} flights met a full log");
    let db = run.reopened()?;
    assert_eq!(db.disk.seq(), run.seq);
    assert_eq!(scan(&db), run.rows);
    Ok(())
}

#[test]
fn a_full_disk_during_a_flight_refuses_the_commit_and_spares_the_checkpoint() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x8c;
    for _ in 0..8 {
        run.commit(&mixed(&mut seed), true)?;
    }
    assert!(run.cut()?);
    assert!(run.step()?);
    let (data, log) = run.t.disk.file_sizes();
    run.t.dev.set_capacity(data + log);
    let large = bulk(0x10, 80);
    let refused = run
        .t
        .disk
        .commit(&run.t.pager, &large, run.seq + 1, true, false);
    assert!(
        matches!(refused, Err(Error::Pressure(Pressure::StorageFull))),
        "the data file grew"
    );
    // Nothing was lost, so the checkpoint in flight goes on.
    assert!(!run.t.disk.stopped());
    run.t.tree = run.t.disk.land(&run.t.pager)?.unwrap().tree;
    run.t.disk.verify()?;
    assert_eq!(scan(&run.t), run.rows);
    run.t.dev.set_capacity(u64::MAX);
    run.commit(&large, true)?;
    run.seal()?;
    Ok(())
}

#[test]
fn a_cut_confirms_a_weak_tail_and_a_deferred_anchor_first() -> Result<()> {
    let mut run = Run::new(LIMITS)?;
    let mut seed = 0x63;
    run.t.disk.set_deferred(true);
    run.commit(&mixed(&mut seed), true)?;
    run.t.seal()?;
    assert!(run.t.disk.exposed);
    run.commit(&mixed(&mut seed), false)?;
    assert!(run.t.disk.log.unconfirmed());
    let earlier = run.t.dev.calls().len();
    assert!(run.cut()?);
    assert!(!run.t.disk.exposed);
    assert!(!run.t.disk.log.unconfirmed());
    let calls = run.t.dev.calls();
    let confirmed = &calls[earlier..];
    assert!(confirmed.contains(&(Call::Sync, Wal)), "{confirmed:?}");
    assert_eq!(confirmed.last(), Some(&(Call::Sync, Data)), "{confirmed:?}");
    // The cut itself wrote no page and no anchor.
    assert!(!confirmed.contains(&(Call::Write, Data)), "{confirmed:?}");
    // The anchor in flight names the confirmed tail, so the weak commit
    // survives a power cut at any step from here on.
    let db = run.reopened()?;
    assert_eq!(db.disk.seq(), run.seq);
    assert_eq!(scan(&db), run.rows);
    Ok(())
}
