//! Crash and I/O failure tests through the public interface.
//!
//! The storage tests check one redo chain at a time. These check what a caller can rely on:
//! every store and the catalog move together, acknowledged durable work stays, and an error says
//! whether the transaction may have happened. Expected contents come from [`step`], which edits a
//! plain map beside the transaction, and never from reading the database under test.
//!
//! After an injected failure, only power-loss images are reopened. The cache of a device that has
//! reported a failed sync is not evidence of what storage holds.
//!
//! Representative histories run in both log layouts. An extended history places medium durable
//! commits where they can use one barrier, and counts the external copies it actually wrote.

use crate::campaign::with_store_ids;
use crate::device::FileId;
use crate::device::FileId::{Data, Log};
use crate::fault::{
    Call, Collateral, CrashPoint, Fault, FaultDevice, Image, Interruption, Plan, Survivors, Trace,
};
use crate::{
    Database, DatabaseId, Durability, Error, HeaderFlush, LogLayout, MaintenanceOptions, Options,
    Position, ReadTransaction, Receipt, Result, Scan, StoreKind, Transaction,
};
use Durability::{Durable, Process, Volatile};
use LogLayout::{Compact, Extended};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

const PAGE: u64 = 4096;
/// Where the frames start in either layout.
const HEADERS: u64 = crate::storage::LOG_START;
/// The distance between the two copies of a header.
const APART: u64 = crate::storage::GUARD;
/// One extended copy area, as storage lays it out after the headers. A test that gives an extended
/// log less room than this fails at creation.
const AREA: u64 = 64 << 10;
/// Marks a witness slot whose frame copy lives in its area rather than inline.
const EXTERNAL: &[u8] = b"ALDX0001";
const COPY_START: usize = 88;
const OWNER: &str = "public-faults";

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Debug, PartialEq)]
struct Contents {
    generation: [u8; 16],
    kind: StoreKind,
    rows: Rows,
}

/// Every store by name, with all of its rows.
type State = BTreeMap<String, Contents>;

fn capture(view: &ReadTransaction) -> Result<State> {
    let names: Vec<_> = view
        .stores()?
        .map(|(name, kind)| (name.to_owned(), kind))
        .collect();
    names
        .into_iter()
        .map(|(name, kind)| {
            let store = match kind {
                StoreKind::Managed => view.managed_store(&name, OWNER)?,
                _ => view.store(&name)?,
            };
            let contents = Contents {
                generation: store.id(),
                kind,
                rows: view.scan(&store, Scan::all())?.into_iter().collect(),
            };
            Ok((name, contents))
        })
        .collect()
}

fn small() -> Options {
    Options {
        cache_bytes: 0,
        dirty_bytes: 1 << 20,
        ..Options::default()
    }
}

/// [`small`] in `layout`. Compact keeps the default, unset option.
fn sized(layout: LogLayout) -> Options {
    Options {
        log_layout: (layout == Extended).then_some(Extended),
        ..small()
    }
}

/// Room for three pages of log in either layout, so that ordinary commits force checkpoints.
fn tight(layout: LogLayout) -> Options {
    Options {
        log_file_bytes: HEADERS + 3 * PAGE,
        ..sized(layout)
    }
}

/// `options` with checkpoints that leave their second header copy to a later flush. Only a
/// checkpoint that Alder starts by itself defers, so pair this with [`tight`] or [`paced`].
fn deferring(options: Options) -> Options {
    Options {
        header_flush: HeaderFlush::Deferred,
        ..options
    }
}

fn layout(options: &Options) -> LogLayout {
    options.log_layout.unwrap_or_default()
}

/// Both witness slots. A slot rewritten with [`EXTERNAL`] has just written its own copy area.
fn witnesses(device: &FaultDevice) -> [Vec<u8>; 2] {
    let image = device.image();
    [0, 1].map(|slot| image.read(Log, slot * APART, PAGE as usize))
}

fn start(device: &FaultDevice, options: &Options) -> Result<Database> {
    Database::from_device(options.clone(), Some((Arc::new(device.clone()), false)))
}

/// Stores `rows`, its managed `index` and `journal`, checkpointed and wholly durable.
fn base(options: &Options) -> (Image, State) {
    let device = FaultDevice::new(Image::empty());
    let backend = Some((Arc::new(device.clone()) as _, true));
    let db = Database::from_device(options.clone(), backend).unwrap();
    let mut tx = db.write().unwrap();
    let stores = [
        tx.create_store("rows").unwrap(),
        tx.create_managed("index", OWNER).unwrap(),
        tx.create_journal("journal").unwrap(),
    ];
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    let state = stores
        .iter()
        .map(|store| {
            let contents = Contents {
                generation: store.id(),
                kind: store.kind(),
                rows: Rows::new(),
            };
            (store.name().to_owned(), contents)
        })
        .collect();
    (device.image().after_power_loss(Survivors::Nothing), state)
}

/// One application request. Replaces a row and its index entry, records the request identifier and
/// appends to the journal. Every fourth request also replaces the `extra` store under its name.
fn step<M>(tx: &mut Transaction<M>, state: &mut State, n: u8, sequence: u64) -> Result<()> {
    let rows = tx.store("rows")?;
    let index = tx.managed_store("index", OWNER)?;
    let journal = tx.store("journal")?;
    let key = [n % 5];
    let value = vec![n; if n.is_multiple_of(3) { 5000 } else { 40 }];
    if let Some(old) = tx.get(&rows, key)? {
        tx.remove(&index, &old[..1])?;
    }
    tx.put(&rows, key, &value)?;
    tx.put(&rows, [b'r', n], [])?;
    tx.put(&index, [n], key)?;
    let ordinal = tx.append(&journal, [n])?;

    let mut edit = |store: &str, key: &[u8], value: &[u8]| {
        let rows = &mut state.get_mut(store).unwrap().rows;
        rows.insert(key.to_vec(), value.to_vec())
    };
    let old = edit("rows", &key, &value);
    edit("rows", &[b'r', n], &[]);
    edit("index", &[n], &key);
    edit("journal", &stamp(sequence, ordinal), &[n]);
    if let Some(old) = old {
        state.get_mut("index").unwrap().rows.remove(&old[..1]);
    }

    if n.is_multiple_of(4) {
        if state.contains_key("extra") {
            let extra = tx.store("extra")?;
            tx.drop_store(&extra)?;
        }
        let extra = tx.create_store("extra")?;
        tx.put(&extra, [n], [n; 30])?;
        let contents = Contents {
            generation: extra.id(),
            kind: StoreKind::Bytes,
            rows: Rows::from([(vec![n], vec![n; 30])]),
        };
        state.insert("extra".to_owned(), contents);
    }
    Ok(())
}

/// What a maintenance view shows while its last `appends` wait to be staged. They have no key yet.
fn unstaged(state: &State, appends: usize) -> State {
    let mut state = state.clone();
    let journal = &mut state.get_mut("journal").unwrap().rows;
    (0..appends).for_each(|_| drop(journal.pop_last()));
    state
}

fn stamp(sequence: u64, ordinal: u32) -> Vec<u8> {
    [&sequence.to_be_bytes()[..], &ordinal.to_be_bytes()].concat()
}

#[derive(Clone, Copy, Debug)]
enum Op<'a> {
    Commit(u8, Durability),
    /// Durably write or delete one row of about a quarter page.
    Put(u8),
    Remove(u8),
    /// Durably write one row larger than an extended copy area.
    Wide(u8),
    /// Durably write 48 rows of about a quarter page, over the rows of the fill three before.
    /// They fill a dozen leaves that requests leave alone.
    Fill(u8),
    Sync,
    Checkpoint,
    /// Publish these requests together, staging after each.
    Maintain(&'a [u8]),
    /// Copy every live row into new pages and publish one additional request.
    Repack(u8),
    /// Stage these requests, then drop the transaction.
    Abandon(&'a [u8]),
}

/// One opening of a database, with what its caller has been promised so far. Each promise holds
/// the device position from which it applies.
struct Run {
    device: FaultDevice,
    db: Database,
    options: Options,
    id: DatabaseId,
    /// Expected contents at each sequence that may be recovered.
    states: BTreeMap<u64, State>,
    // Until open returns, interruption of a witness repair can complete a
    // previously torn commit. Keep those original contents separate because
    // a later writer can reuse the same sequence for different contents.
    opened: usize,
    prior_tail: BTreeMap<u64, State>,
    last: u64,
    durable: Vec<(usize, u64)>,
    /// Must survive a process crash. Excludes volatile commits until something stronger follows.
    accepted: Vec<(usize, u64)>,
    begun: Vec<(usize, u64)>,
    exported: Vec<(usize, Position)>,
    receipts: Vec<Receipt>,
    /// Skips checks that read, so that only the operations themselves make device calls.
    quiet: bool,
    /// Refused maintenance stages and publications that then succeeded in place.
    retried: Cell<usize>,
    /// Operations that rewrote a witness with an external frame copy.
    copies: usize,
}

/// The highest sequence promised by this point in the trace.
fn latest(promises: &[(usize, u64)], cut: usize) -> Option<u64> {
    let made = promises.iter().filter(|(from, _)| *from <= cut);
    made.map(|(_, sequence)| *sequence).max()
}

impl Run {
    fn new(options: &Options) -> Self {
        let (image, state) = base(options);
        Self::from_base(&image, &state, options)
    }

    fn from_base(image: &Image, state: &State, options: &Options) -> Self {
        let device = FaultDevice::new(image.clone());
        let db = start(&device, options).unwrap();
        let mut run = Self {
            id: db.id(),
            device,
            db,
            options: options.clone(),
            states: BTreeMap::from([(1, state.clone())]),
            opened: 0,
            prior_tail: BTreeMap::new(),
            last: 1,
            durable: vec![(0, 1)],
            accepted: vec![(0, 1)],
            begun: vec![(0, 1)],
            exported: vec![],
            receipts: vec![],
            quiet: false,
            retried: Cell::new(0),
            copies: 0,
        };
        run.settle();
        run
    }

    fn state(&self) -> &State {
        &self.states[&self.last]
    }

    /// Records what the database reports once a call has returned, and checks the visible state.
    fn settle(&mut self) {
        let at = self.device.position();
        let stats = self.db.stats();
        assert_eq!(stats.sequence, self.last);
        assert!(!stats.stopped);
        let durable = stats.durable_sequence.unwrap();
        self.durable.push((at, durable));
        let newest = self.receipts.last().map(|receipt| receipt.durability());
        if newest != Some(Volatile) || durable == self.last {
            self.accepted.push((at, self.last));
        }
        let view = self.db.read_durable().unwrap();
        let position = view.durable_position().unwrap();
        assert_eq!(Some(position.sequence()), stats.durable_sequence);
        self.exported.push((at, position));
        if self.quiet {
            return;
        }
        assert_eq!(
            capture(&view).unwrap(),
            self.states[&position.sequence()],
            "the durable view differs from its own sequence"
        );
        drop(view);
        let view = self.db.read().unwrap();
        assert_eq!(&capture(&view).unwrap(), self.state());
    }

    /// Runs one operation. A refused operation withdraws its expected state, so that finding it
    /// in storage later is a failure. An indeterminate one leaves it as permitted.
    fn apply(&mut self, op: Op) -> Result<()> {
        let next = self.last + 1;
        let mut state = self.state().clone();
        let before = self.device.position();
        let slots = witnesses(&self.device);
        let result = match op {
            Op::Sync => self.db.sync().map(|position| {
                assert_eq!(
                    (position.database(), position.sequence()),
                    (self.id, self.last)
                );
                None
            }),
            Op::Checkpoint => self.db.checkpoint().map(|()| None),
            Op::Commit(n, level) => self.db.write().and_then(|mut tx| {
                step(&mut tx, &mut state, n, next)?;
                let receipt = tx.commit_with(level)?;
                assert!(receipt.durability() >= level);
                Ok(Some(receipt))
            }),
            Op::Put(n) | Op::Remove(n) => self.db.write().and_then(|mut tx| {
                let rows = tx.store("rows")?;
                let model = &mut state.get_mut("rows").unwrap().rows;
                if matches!(op, Op::Put(_)) {
                    tx.put(&rows, [b'k', n], [n; 900])?;
                    model.insert(vec![b'k', n], vec![n; 900]);
                } else {
                    tx.remove(&rows, [b'k', n])?;
                    model.remove(&[b'k', n][..]);
                }
                tx.commit().map(Some)
            }),
            Op::Wide(n) => self.db.write().and_then(|mut tx| {
                let value = vec![n; AREA as usize + 6000];
                tx.put(&tx.store("rows")?, [b'w', n], &value)?;
                let model = &mut state.get_mut("rows").unwrap().rows;
                model.insert(vec![b'w', n], value);
                tx.commit_with(Durable).map(Some)
            }),
            Op::Fill(n) => self.db.write().and_then(|mut tx| {
                let rows = tx.store("rows")?;
                let model = &mut state.get_mut("rows").unwrap().rows;
                for i in 0..48 {
                    let key = [b'f', n % 3, i];
                    tx.put(&rows, key, [n; 900])?;
                    model.insert(key.to_vec(), vec![n; 900]);
                }
                tx.commit_with(Durable).map(Some)
            }),
            Op::Maintain(requests) => self.maintain(&mut state, requests, true),
            Op::Repack(n) => self
                .db
                .repack(MaintenanceOptions::default())
                .and_then(|mut tx| {
                    step(&mut tx, &mut state, n, next)?;
                    tx.publish().map(Some)
                }),
            Op::Abandon(requests) => self.maintain(&mut state, requests, false),
        };
        let external = witnesses(&self.device)
            .iter()
            .zip(&slots)
            .any(|(now, was)| now != was && &now[COPY_START..COPY_START + 8] == EXTERNAL);
        assert!(!external || layout(&self.options) == Extended, "{op:?}");
        assert!(
            !external || !matches!(op, Op::Wide(_)),
            "a copy area held a wide frame"
        );
        self.copies += usize::from(external);
        let published = match &result {
            Ok(receipt) => receipt.is_some(),
            Err(error) => matches!(error, Error::Indeterminate(_)),
        };
        if published {
            self.states.insert(next, state);
            self.begun.push((before, next));
        }
        if let Some(receipt) = result? {
            assert_eq!(receipt.sequence(), next);
            self.last = next;
            self.receipts.push(receipt);
            if receipt.durability() == Durable {
                self.durable.push((self.device.position(), next));
            }
        }
        self.settle();
        Ok(())
    }

    /// A pressure refusal must keep both views, so each is checked before retrying in place.
    fn maintain(
        &self,
        state: &mut State,
        requests: &[u8],
        publish: bool,
    ) -> Result<Option<Receipt>> {
        let mut tx = self.db.maintenance(MaintenanceOptions::default())?;
        for &n in requests {
            step(&mut tx, state, n, self.last + 1)?;
            match tx.stage() {
                Err(Error::Pressure(_)) => {
                    self.compare(&tx, &unstaged(state, 1));
                    self.retried.set(self.retried.get() + 1);
                    tx.stage()?;
                }
                result => result?,
            }
            if !self.quiet {
                self.compare(&tx, state);
            }
        }
        if !publish {
            return Ok(None);
        }
        match tx.publish() {
            Err(Error::Pressure(_)) => {
                self.compare(&tx, state);
                self.retried.set(self.retried.get() + 1);
                tx.publish().map(Some)
            }
            result => result.map(Some),
        }
    }

    /// Checks a private maintenance view against its requests, and that nothing else sees them.
    fn compare(&self, tx: &ReadTransaction, state: &State) {
        assert!(!self.db.stats().stopped);
        assert_eq!(&capture(tx).unwrap(), state);
        assert_eq!(&capture(&self.db.read().unwrap()).unwrap(), self.state());
    }

    /// Reopens one crash image and checks it against every promise made before the crash. The
    /// layout is left for recovery to find.
    fn recover(&self, point: CrashPoint, image: Image) -> Self {
        let device = FaultDevice::new(image);
        let found = Options {
            log_layout: None,
            ..self.options.clone()
        };
        let db = start(&device, &found).unwrap_or_else(|e| panic!("{point:?}: {e}"));
        let stats = db.stats();
        assert_eq!(stats.log_layout, Some(layout(&self.options)), "{point:?}");
        let sequence = stats.sequence;
        let durable = latest(&self.durable, point.cut).unwrap();
        // Pages dropped after a failed flush can take a weak commit with them, like a power loss.
        let low = match point.interruption {
            Interruption::Power(_) | Interruption::ProcessEvicted { .. } => durable,
            Interruption::Process { .. } => latest(&self.accepted, point.cut).unwrap(),
        };
        let high = latest(&self.begun, point.cut).unwrap();
        let mut possible: BTreeMap<_, _> = self
            .states
            .range(..=high)
            .map(|(n, state)| (*n, state.clone()))
            .collect();
        if point.cut < self.opened {
            possible.extend(self.prior_tail.clone());
        }
        let high = *possible.last_key_value().unwrap().0;
        assert!(
            (low..=high).contains(&sequence),
            "{point:?}: recovered {sequence}, wanted {low}..={high}"
        );
        assert_eq!(db.id(), self.id, "{point:?}");

        let view = db.read_durable().unwrap();
        let state = capture(&view).unwrap_or_else(|e| panic!("{point:?}: {e}"));
        assert_eq!(state, possible[&sequence], "{point:?}: at {sequence}");
        assert_eq!(view.durable_position().unwrap().sequence(), sequence);
        let journal = view.store("journal").unwrap();
        let exported = self.exported.iter().filter(|(at, _)| *at <= point.cut);
        let exported: Vec<_> = exported.map(|(_, position)| (0, *position)).collect();
        for (_, position) in &exported {
            let rest: Rows = view
                .since(&journal, *position)
                .unwrap_or_else(|e| panic!("{point:?}: resuming at {position:?}: {e}"))
                .collect::<Result<_>>()
                .unwrap();
            let first = stamp(position.sequence() + 1, 0);
            let wanted = state["journal"].rows.range(first..);
            assert!(wanted.eq(&rest), "{point:?}: resuming at {position:?}");
        }
        drop(view);

        let opened = device.position();
        Self {
            id: self.id,
            device,
            db,
            options: self.options.clone(),
            prior_tail: possible.split_off(&(sequence + 1)),
            opened,
            states: possible,
            last: sequence,
            durable: vec![(0, durable), (opened, sequence)],
            accepted: vec![(0, sequence)],
            begun: vec![(0, sequence)],
            exported,
            receipts: vec![],
            quiet: false,
            retried: Cell::new(0),
            copies: 0,
        }
    }

    fn sweep(&self, plan: Plan, mut each: impl FnMut(CrashPoint, Self)) -> usize {
        let trace: Trace = self.device.trace();
        let mut count = 0;
        for crash in trace.crashes(plan) {
            each(crash.point, self.recover(crash.point, crash.image));
            count += 1;
        }
        count
    }

    /// Reopens what storage might hold if power failed now.
    fn after_power_loss(&self, mut each: impl FnMut(Self)) {
        let image = self.device.image();
        let fixed = [
            Survivors::Nothing,
            Survivors::Everything,
            Survivors::Newest,
            Survivors::File(Data),
            Survivors::File(Log),
        ];
        let seeded = (0..4).flat_map(|seed| [Survivors::Sectors(seed), Survivors::Torn(seed)]);
        for survivors in fixed.into_iter().chain(seeded) {
            let point = CrashPoint {
                cut: self.device.position(),
                interruption: Interruption::Power(survivors),
            };
            each(self.recover(point, image.after_power_loss(survivors)));
        }
    }

    /// Reopens what a restarted process might read after the operating system has dropped the
    /// pages of a failed flush. An open that accepts the failure without a restart of the host
    /// can find this. Other cached changes are still unsynced, so the reopened files lose power
    /// as well.
    fn after_discarded_cache(&self, mut each: impl FnMut(Self)) {
        let trace = self.device.trace();
        for seed in 0..4 {
            let point = CrashPoint {
                cut: self.device.position(),
                interruption: Interruption::ProcessEvicted { seed },
            };
            let next = self.recover(point, trace.replay(point));
            next.after_power_loss(|_| ());
            each(next);
        }
    }

    /// Nothing may use the files again after a stop, even to read.
    fn assert_stopped(&mut self) {
        let calls = self.device.calls().len();
        let db = &self.db;
        let mut refused = vec![
            db.read().err(),
            db.read_durable().err(),
            db.write().err(),
            db.sync().err(),
            db.checkpoint().err(),
            db.maintenance(MaintenanceOptions::default()).err(),
            db.store("rows").err(),
            db.trim(0).err(),
        ];
        if let Some(receipt) = self.receipts.last() {
            refused.push(db.sync_through(*receipt).err());
        }
        for (i, error) in refused.into_iter().enumerate() {
            assert!(matches!(error, Some(Error::Stopped)), "call {i}: {error:?}");
        }
        assert!(db.stats().stopped);
        self.db = Database::memory().unwrap();
        assert_eq!(self.device.calls().len(), calls);
    }
}

#[test]
fn interruptions_keep_every_store_and_exported_position_together() {
    interruptions(Compact);
}

#[test]
fn extended_log_interruptions_keep_every_store_and_exported_position_together() {
    interruptions(Extended);
}

/// Requests divisible by three write a 5000 byte row. In the extended history the durable commit
/// straight after the checkpoint is such a medium frame, so it uses a copy area. The compact
/// history is unchanged.
fn interruptions(layout: LogLayout) {
    let medium = if layout == Extended { 21 } else { 5 };
    let mut run = Run::new(&sized(layout));
    for op in [
        Op::Commit(1, Durable),
        Op::Commit(3, Process),
        Op::Commit(4, Volatile),
        Op::Sync,
        Op::Commit(8, Process),
        Op::Checkpoint,
        Op::Commit(medium, Durable),
        Op::Commit(6, Process),
        Op::Abandon(&[9, 12]),
        Op::Commit(7, Process),
        Op::Maintain(&[10, 12, 15]),
        Op::Repack(18),
        Op::Commit(13, Process),
        Op::Commit(16, Durable),
    ] {
        run.apply(op).unwrap();
    }
    assert_eq!(run.copies > 0, layout == Extended);
    let old = run.receipts[0];
    let handle = run.db.store("rows").unwrap();
    let plan = Plan {
        samples: 4,
        ..Plan::default()
    };
    let light = Plan {
        samples: 0,
        torn: false,
        ..plan
    };
    let nested = Plan { samples: 6, ..plan };
    let (mut index, mut again, mut later) = (0, 0, 0);
    let first = run.sweep(plan, |point, mut next| {
        index += 1;
        assert!(matches!(next.db.sync_through(old), Err(Error::StaleHandle)));
        let stale = next.db.read().unwrap().get(&handle, [0]);
        assert!(matches!(stale, Err(Error::StaleHandle)));
        // After a process crash, recovery reads changes that a power loss can still remove.
        if !matches!(point.interruption, Interruption::Power(_)) {
            again += next.sweep(nested, |_, _| ());
        }
        // Sequences after the recovered one are reused with other contents. None of the
        // abandoned log may come back.
        if index % 29 == 0 {
            next.apply(Op::Commit(100, Process)).unwrap();
            next.apply(Op::Commit(102, Process)).unwrap();
            next.apply(Op::Commit(103, Durable)).unwrap();
            later += next.sweep(light, |_, _| ());
        }
    });
    eprintln!(
        "{layout:?}: {first} interruptions, {again} during recovery, {later} in a second history"
    );
    assert!(first > 300 && again > 1000 && later > 300);
}

/// Whether a checkpoint is in flight. Asking makes no device call.
fn in_flight(db: &Database) -> bool {
    let writer = db.inner.lock_writer().unwrap();
    writer.as_ref().unwrap().in_flight()
}

/// A dirty budget that two wide rows half fill, which is when a checkpoint that commits overlap
/// takes its cut.
fn overlapping(layout: LogLayout) -> Options {
    Options {
        dirty_bytes: 256 << 10,
        ..sized(layout)
    }
}

#[test]
fn interruptions_of_overlapped_checkpoints_keep_every_store_and_exported_position_together() {
    overlapped_interruptions(Compact);
}

#[test]
fn extended_log_interruptions_of_overlapped_checkpoints_keep_everything_together() {
    overlapped_interruptions(Extended);
}

/// The fault device takes calls from one thread, so the writer takes one step of the checkpoint
/// in flight at the start of each commit. Every interruption therefore falls at a known place:
/// inside a cut, inside a step, between two steps with commits in the log after the cut, or
/// inside a call that has to land the checkpoint first.
fn overlapped_interruptions(layout: LogLayout) {
    let medium = if layout == Extended { 21 } else { 5 };
    let mut run = Run::new(&overlapping(layout));
    run.db.overlapped_checkpoints(true).unwrap();
    // How each checkpoint in flight ended: over later commits, inside one call that needed it
    // finished, or inside a commit that the dirty budget could not hold beside it.
    let (mut cuts, mut lazy, mut landed, mut pressed) = (0, 0, 0, 0);
    let mut turns = 0;
    for op in [
        Op::Fill(1),
        Op::Fill(2),
        Op::Commit(1, Durable),
        Op::Commit(3, Process),
        Op::Commit(4, Volatile),
        Op::Sync,
        Op::Commit(8, Process),
        Op::Commit(medium, Durable),
        Op::Commit(6, Process),
        Op::Commit(7, Process),
        Op::Fill(3),
        Op::Fill(4),
        Op::Commit(11, Process),
        Op::Commit(13, Volatile),
        Op::Checkpoint,
        Op::Fill(5),
        Op::Fill(6),
        Op::Commit(14, Process),
        Op::Abandon(&[9, 12]),
        Op::Fill(7),
        Op::Fill(8),
        Op::Commit(16, Process),
        Op::Wide(1),
        Op::Maintain(&[10, 12, 15]),
        Op::Fill(9),
        Op::Fill(10),
        Op::Commit(17, Durable),
        Op::Repack(18),
        Op::Fill(11),
        Op::Fill(12),
        Op::Commit(19, Process),
        Op::Fill(13),
        Op::Fill(14),
        Op::Commit(20, Durable),
        Op::Commit(22, Process),
    ] {
        let before = (in_flight(&run.db), run.db.stats().checkpoint_sequence);
        run.apply(op).unwrap();
        let after = (in_flight(&run.db), run.db.stats().checkpoint_sequence);
        let whole = matches!(
            op,
            Op::Checkpoint | Op::Abandon(_) | Op::Maintain(_) | Op::Repack(_)
        );
        assert!(
            !whole || (before.0 && !after.0),
            "{op:?} found nothing to land"
        );
        // The cut takes the first step, and each commit after it one more.
        turns += usize::from(before.0 && !matches!(op, Op::Sync));
        match (before.0, after.0) {
            (false, true) => cuts += 1,
            (true, false) if whole => landed += 1,
            (true, false) if turns >= 5 => lazy += 1,
            (true, false) => pressed += 1,
            (true, true) if before.1 != after.1 => {
                pressed += 1;
                cuts += 1;
            }
            _ => {}
        }
        if !after.0 || before.1 != after.1 {
            turns = 0;
        }
    }
    assert!(in_flight(&run.db), "closing found nothing to land");
    assert_eq!(run.copies > 0, layout == Extended);
    // Closing lands the last checkpoint. Its calls promise nothing new.
    run.db = Database::memory().unwrap();
    assert!(
        cuts >= 6 && lazy >= 1 && landed == 4 && pressed >= 1,
        "{cuts} {lazy} {landed} {pressed}"
    );

    let plan = Plan {
        samples: 4,
        ..Plan::default()
    };
    let light = Plan {
        samples: 0,
        torn: false,
        ..plan
    };
    let nested = Plan { samples: 6, ..plan };
    let (mut index, mut again, mut later) = (0, 0, 0);
    let first = run.sweep(plan, |point, mut next| {
        index += 1;
        // The history is some five times as long as the one without overlap, so one recovery
        // in seven is itself interrupted.
        if index % 7 == 0 && !matches!(point.interruption, Interruption::Power(_)) {
            again += next.sweep(nested, |_, _| ());
        }
        // The recovered store takes cuts of its own, the first one from whichever anchor the
        // interrupted checkpoint left newest.
        if index % 61 == 0 {
            next.db.overlapped_checkpoints(true).unwrap();
            for op in [
                Op::Fill(100),
                Op::Fill(101),
                Op::Commit(100, Process),
                Op::Commit(102, Process),
                Op::Commit(103, Durable),
            ] {
                next.apply(op).unwrap();
            }
            assert!(in_flight(&next.db), "{point:?}");
            next.db.verify().unwrap();
            next.settle();
            later += next.sweep(light, |_, _| ());
        }
    });
    eprintln!(
        "{layout:?} overlapped: {cuts} cuts, {lazy} finished over commits, {first} \
         interruptions, {again} during recovery, {later} in a second history"
    );
    assert!(first > 1800 && again > 3000 && later > 3000);
}

/// Every device call of a history with three overlapped checkpoints fails in turn: inside a cut,
/// inside each step that a commit takes for the checkpoint, inside a commit between two steps,
/// and inside a call or a commit that has to land the checkpoint first. The commit whose turn
/// met the failure has written nothing, so it must be refused outright.
#[test]
fn failures_beside_an_overlapped_checkpoint_tell_the_truth_about_the_commit() {
    overlapped_failures(Compact);
}

#[test]
fn extended_log_failures_beside_an_overlapped_checkpoint_tell_the_truth() {
    overlapped_failures(Extended);
}

fn overlapped_failures(layout: LogLayout) {
    let seen = fail_each_call_in(
        &overlapping(layout),
        &[
            Op::Fill(1),
            Op::Fill(2),
            Op::Commit(1, Durable),
            Op::Commit(3, Process),
            Op::Commit(4, Volatile),
            Op::Commit(8, Process),
            Op::Commit(5, Durable),
            Op::Commit(6, Process),
            Op::Commit(7, Process),
            Op::Fill(3),
            Op::Fill(4),
            Op::Commit(11, Process),
            Op::Checkpoint,
            Op::Fill(5),
            Op::Fill(6),
            Op::Commit(13, Durable),
            Op::Fill(7),
            Op::Fill(8),
            Op::Commit(14, Durable),
        ],
        true,
    );
    assert!(seen.failed > 100 && seen.unknown > 20, "{seen:?}");
    assert!(
        seen.kept > 0 && seen.lost > 0 && seen.refused > 0,
        "{seen:?}"
    );
}

/// Names the case being checked if the check panics.
struct Checking<T: std::fmt::Debug>(T);

impl<T: std::fmt::Debug> Drop for Checking<T> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("while checking {:?}", self.0);
        }
    }
}

/// Some storage replaces a larger unit than the sectors it was given, and a power loss during
/// such a write can destroy the whole unit. The two copies of each header are far enough apart
/// that no unit of up to 512 KiB holds both, wherever units start. So a loss while one copy is
/// being written leaves the other, and recovery finds what an ordinary power loss would leave.
/// Reopening rewrites the destroyed copy, and losing power during that is checked the same way.
///
/// The second history runs with [`HeaderFlush::Deferred`] and a log small enough to force
/// checkpoints. Each leaves the second copy of the data header unflushed until the next, so that
/// copy is destroyed at every point in between. Recovery then rests on the first copy alone, and
/// fails if a checkpoint ever rewrote the first while the second was still at risk.
#[test]
fn a_header_write_that_destroys_its_surroundings_leaves_the_other_copy() {
    let damage: Vec<Collateral> = [16 << 10, 128 << 10, 512 << 10]
        .into_iter()
        .flat_map(|unit| {
            [0, 512, PAGE, unit / 2, unit - PAGE].map(|phase| Collateral {
                unit,
                phase,
                below: HEADERS,
            })
        })
        .collect();
    let survivors = [
        Survivors::Nothing,
        Survivors::Everything,
        Survivors::Torn(1),
        Survivors::Torn(2),
    ];
    for (layout, defer) in [Compact, Extended]
        .into_iter()
        .flat_map(|layout| [(layout, false), (layout, true)])
    {
        let medium = if layout == Extended { 21 } else { 5 };
        let explicit = [
            Op::Commit(1, Durable),
            Op::Commit(3, Process),
            Op::Checkpoint,
            Op::Commit(medium, Durable),
            Op::Commit(6, Process),
            Op::Maintain(&[10, 12, 15]),
            Op::Wide(2),
            Op::Commit(16, Durable),
            Op::Checkpoint,
            Op::Commit(7, Durable),
        ];
        let automatic = [
            Op::Commit(1, Process),
            Op::Commit(4, Process),
            Op::Commit(5, Durable),
            Op::Commit(7, Process),
            Op::Commit(3, Durable),
            Op::Maintain(&[10, 12]),
            Op::Commit(8, Durable),
            Op::Commit(13, Process),
            Op::Commit(16, Durable),
        ];
        let mut run = if defer {
            Run::new(&deferring(tight(layout)))
        } else {
            Run::new(&sized(layout))
        };
        let before = run.db.stats().checkpoint_sequence;
        let ops = if defer { &automatic[..] } else { &explicit[..] };
        ops.iter().for_each(|op| run.apply(*op).unwrap());
        if defer {
            assert!(run.db.stats().checkpoint_sequence > before);
        } else {
            assert_eq!(run.copies > 0, layout == Extended);
        }
        let (mut first, mut again) = (0, 0);
        let trace = run.device.trace();
        trace.collateral_losses(&survivors, &damage, |point, unit, image| {
            let _case = Checking((layout, defer, point, unit));
            let next = run.recover(point, image);
            first += 1;
            if first % 23 == 0 {
                let trace = next.device.trace();
                trace.collateral_losses(&survivors[..2], &damage, |point, unit, image| {
                    let _case = Checking(("during recovery", point, unit));
                    next.recover(point, image);
                    again += 1;
                });
            }
        });
        eprintln!("{layout:?}, deferring {defer}: {first} losses, {again} during recovery");
        assert!(first > 1000 && again > 3000);
    }
}

/// The ways one call can fail. Growth reports a full disk unless told otherwise.
fn failures(call: Call, index: usize) -> Vec<Fault> {
    let fault = Fault::any().after(index);
    match call {
        Call::Len | Call::Read | Call::Sync | Call::Writeback => vec![fault],
        Call::Write => vec![fault, fault.partial(700), fault.partial(u64::MAX)],
        Call::Grow => vec![
            fault,
            fault.partial(5000),
            fault.kind(ErrorKind::QuotaExceeded),
            fault.kind(ErrorKind::Other),
        ],
    }
}

#[derive(Default, Debug)]
struct Outcomes {
    retried: usize,
    refused: usize,
    failed: usize,
    unknown: usize,
    /// Unknown outcomes which a power loss kept and lost.
    kept: usize,
    lost: usize,
    /// External frame copies in the history without failures.
    copies: usize,
}

/// Fails each device call made by `ops` in turn. Every error is checked against what storage may
/// then hold, and a refusal which leaves the database running must be safe to retry.
fn fail_each_call(options: &Options, ops: &[Op]) -> Outcomes {
    fail_each_call_in(options, ops, false)
}

/// [`fail_each_call`], with commits overlapping checkpoints if `overlap`. The fault device takes
/// calls from one thread, so a failed step of such a checkpoint falls at the start of a commit.
fn fail_each_call_in(options: &Options, ops: &[Op], overlap: bool) -> Outcomes {
    let (image, state) = base(options);
    // Recreating `extra` changes key order and sometimes the number of pages.
    // Start a separate ID stream at the same point on every pass, even for
    // stores created inside abandoned work.
    let seed = crate::campaign::store_id().unwrap();
    let begin = || {
        let mut run = Run::from_base(&image, &state, options);
        run.db.overlapped_checkpoints(overlap).unwrap();
        run.quiet = true;
        run
    };
    let mut clean = begin();
    let from = clean.device.calls().len();
    with_store_ids(seed, || ops.iter().for_each(|op| clean.apply(*op).unwrap()));
    let calls = clean.device.calls().split_off(from);

    let mut seen = Outcomes {
        copies: clean.copies,
        ..Outcomes::default()
    };
    for (index, &(call, _)) in calls.iter().enumerate() {
        for fault in failures(call, index) {
            let mut run = begin();
            with_store_ids(seed, || {
                replay_fault(&mut run, ops, fault, &calls[..=index], &mut seen)
            });
            seen.retried += run.retried.get();
        }
    }
    eprintln!("{:?}: {seen:?}", layout(options));
    seen
}

fn replay_fault(
    run: &mut Run,
    ops: &[Op],
    fault: Fault,
    expected: &[(Call, FileId)],
    seen: &mut Outcomes,
) {
    let start = run.device.calls().len();
    run.device.inject(fault);
    let mut remaining = ops.iter().copied();
    let failure = remaining.find_map(|op| run.apply(op).err().map(|error| (op, error)));

    // Check even when the engine handled the fault internally. After the
    // injection the replay is allowed to diverge, including during retries.
    assert_target(&run.device, start, expected);
    run.quiet = false;
    if let Some((op, error)) = failure {
        let &(call, file) = expected.last().unwrap();
        let place = format!("{op:?}, {fault:?} on {file:?}: {error}");
        if run.db.stats().stopped {
            let unknown = match error {
                Error::Io(_) => false,
                Error::Indeterminate(_) => true,
                _ => panic!("{place}"),
            };
            assert!(!unknown || !matches!(op, Op::Sync | Op::Checkpoint | Op::Abandon(_)));
            run.assert_stopped();
            let last = run.last;
            run.after_power_loss(|mut next| {
                if unknown {
                    seen.kept += usize::from(next.last > last);
                    seen.lost += usize::from(next.last == last);
                }
                next.apply(Op::Commit(200, Durable)).unwrap();
            });
            run.after_discarded_cache(|mut next| {
                next.apply(Op::Commit(200, Durable)).unwrap();
            });
            if unknown {
                seen.unknown += 1;
            } else {
                seen.failed += 1;
            }
            return;
        }

        let safe = match error {
            Error::Pressure(_) => call == Call::Grow,
            Error::Io(_) => call == Call::Read,
            _ => false,
        };
        assert!(safe, "{place}");
        seen.refused += 1;
        run.settle();
        run.apply(op)
            .unwrap_or_else(|e| panic!("{place}, then {e}"));
        for op in remaining {
            run.apply(op).unwrap();
        }
    }
    run.settle();
    run.after_power_loss(|_| ());
}

fn assert_target(device: &FaultDevice, start: usize, expected: &[(Call, FileId)]) {
    let target = expected.len() - 1;
    assert_eq!(
        device.last_injected(),
        Some(start + target),
        "missed fault at call {target} {:?} after {start} setup calls",
        expected[target]
    );
    let actual = device.calls();
    let actual = &actual[start..];
    for (index, call) in expected.iter().enumerate() {
        assert_eq!(
            actual.get(index),
            Some(call),
            "I/O diverged at call {index} while targeting call {target} {:?}",
            expected[target]
        );
    }
}

// Endurance seed 4163149. A different ID for the store created in maintenance
// could turn a growth request during Abandon into a read on the next pass.
#[test]
fn replay_keeps_the_page_order_after_store_replacement() {
    let ops = [
        Op::Put(7),
        Op::Commit(1, Durable),
        Op::Commit(2, Durable),
        Op::Put(4),
        Op::Checkpoint,
        Op::Put(1),
        Op::Maintain(&[3, 4, 5]),
        Op::Put(2),
        Op::Abandon(&[6, 7]),
        Op::Commit(8, Durable),
        Op::Sync,
        Op::Commit(252, Durable),
    ];
    let ids = 4163149_u128.to_le_bytes();
    let seen = with_store_ids(ids, || fail_each_call(&tight(Extended), &ops));
    assert!(seen.refused > 0 && seen.failed > 0 && seen.unknown > 0);
    assert!(seen.kept > 0 && seen.lost > 0);
}

// Reduced from endurance seed 4162375. The new inline witness has a zero
// sector where the losing slot previously held data. A second power loss
// during repair can supply those zeros and complete the interrupted commit.
#[test]
fn interrupted_open_can_complete_an_unacknowledged_commit() {
    for layout in [Compact, Extended] {
        let mut run = Run::new(&sized(layout));
        // A reservation witness between the selected writes would
        // replace the very sector this interrupted repair must preserve.
        reserve_test_space(&run.db);
        run.apply(Op::Put(2)).unwrap();
        run.apply(Op::Commit(1, Process)).unwrap();
        run.apply(Op::Sync).unwrap();
        let old = witnesses(&run.device);
        run.apply(Op::Commit(2, Durable)).unwrap();
        let new = witnesses(&run.device);
        let slot = usize::from(new[0] == old[0]);
        let offset = slot as u64 * APART;
        let point = CrashPoint {
            cut: run.device.position() - 1,
            interruption: Interruption::Power(Survivors::Nothing),
        };
        // Take only the new witness, except for sector 2. Lose the primary.
        let mut first = run.device.trace().replay(point);
        assert_ne!(old[slot][1024..1536], new[slot][1024..1536]);
        first.overwrite(Log, offset, &new[slot]);
        first.overwrite(Log, offset + 1024, &old[slot][1024..1536]);
        let mut next = run.recover(point, first);
        assert_eq!(next.last, run.last - 1);
        let mut completed = false;
        let mut reused = false;
        let plan = Plan {
            samples: 32,
            ..Plan::default()
        };
        // Reuse the same sequence. Before open returns only the original
        // contents are possible. After it returns only this new write is.
        next.apply(Op::Commit(5, Durable)).unwrap();
        assert_ne!(next.state(), run.state());
        next.sweep(plan, |crash, recovered| {
            if recovered.last != run.last {
                return;
            }
            if crash.cut < next.opened {
                assert_eq!(recovered.state(), run.state());
                completed = true;
            } else {
                assert_eq!(recovered.state(), next.state());
                reused = true;
            }
        });
        assert!(completed, "missed interrupted repair in {layout:?}");
        assert!(reused, "missed sequence reuse in {layout:?}");
    }
}

/// Wider than needed on each change. Every seed and option set is reproducible from its message.
#[test]
#[ignore = "about nine minutes in a debug build; ALDER_SEED runs one seed"]
fn mixed_histories_survive_crashes_and_failures() {
    let mut requests = [0; 250];
    requests.iter_mut().zip(1..).for_each(|(id, n)| *id = n);
    let seeds = match std::env::var("ALDER_SEED") {
        Ok(raw) => {
            let seed = raw.parse::<u64>().expect("numeric ALDER_SEED");
            seed..=seed
        }
        Err(_) => 0..=23,
    };
    for seed in seeds {
        // Odd seeds use the extended layout.
        let layout = if seed % 2 == 0 { Compact } else { Extended };
        let options = match seed % 3 {
            0 => sized(layout),
            1 => tight(layout),
            _ => Options {
                history_bytes: 2000,
                ..sized(layout)
            },
        };
        // Seeds 7, 10, 19 and 22 are tight, so their automatic checkpoints defer.
        let options = if seed % 4 >= 2 {
            deferring(options)
        } else {
            options
        };
        // Half the seeds let commits overlap checkpoints. Their histories are longer and hold wide
        // rows, two of which half fill the dirty budget. A third of them have a log that two cuts
        // nearly fill.
        let overlap = seed % 8 >= 4;
        let options = match (overlap, seed % 3) {
            (false, _) => options,
            (true, 1) => Options {
                dirty_bytes: 256 << 10,
                log_file_bytes: HEADERS + 40 * PAGE,
                ..options
            },
            (true, _) => Options {
                dirty_bytes: 256 << 10,
                ..options
            },
        };
        let mut random = seed.wrapping_add(1).max(1);
        let mut below = |n: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % n
        };
        let mut unused = &requests[..];
        let mut take = |count: usize| {
            let (taken, rest) = unused.split_at(count);
            unused = rest;
            taken
        };
        let (length, kinds) = if overlap { (18, 24) } else { (10, 12) };
        let mut ops: Vec<_> = (0..length)
            .map(|_| match below(kinds) {
                0..4 => Op::Commit(take(1)[0], Process),
                4..6 => Op::Commit(take(1)[0], Durable),
                6 => Op::Put(below(8) as u8),
                7 => Op::Remove(below(8) as u8),
                8 => Op::Sync,
                9 => Op::Checkpoint,
                10 => Op::Abandon(take(2)),
                11 => Op::Maintain(take(1 + below(3) as usize)),
                _ => Op::Fill(1 + below(6) as u8),
            })
            .collect();
        if layout == Extended {
            // A witnessed tip, then a medium durable frame. Request 252 also replaces `extra`.
            ops.extend([Op::Sync, Op::Commit(252, Durable)]);
        }
        eprintln!("seed {seed}, {layout:?}, overlap {overlap}: {ops:?}");
        let ids = u128::from(seed).to_le_bytes();
        let mut flown = 0;
        let run = with_store_ids(ids, || {
            let mut run = Run::new(&options);
            run.db.overlapped_checkpoints(overlap).unwrap();
            for op in &ops {
                run.apply(*op).unwrap();
                flown += usize::from(in_flight(&run.db));
            }
            run
        });
        assert!(overlap || flown == 0, "seed {seed}");
        assert_eq!(run.copies > 0, layout == Extended, "seed {seed}");
        let plan = Plan {
            seed,
            samples: 8,
            ..Plan::default()
        };
        let mut index = 0;
        run.sweep(plan, |_, mut next| {
            index += 1;
            if index % 11 == 0 {
                let light = Plan { samples: 1, ..plan };
                next.sweep(light, |_, _| ());
            }
            // The recovered store lets commits overlap checkpoints of its own, the first of them
            // from whichever anchor the interruption left newest.
            if overlap && index % 101 == 0 {
                next.db.overlapped_checkpoints(true).unwrap();
                for n in 100..104 {
                    next.apply(Op::Fill(n)).unwrap();
                }
                next.settle();
                let light = Plan { samples: 0, ..plan };
                next.sweep(light, |_, _| ());
            }
        });
        eprintln!("seed {seed}: {index} interruptions, a checkpoint in flight after {flown} ops");
        with_store_ids(ids, || fail_each_call_in(&options, &ops, overlap));
    }
}

/// Request 6 is a medium frame right after a checkpoint, so the extended layout copies it. The
/// wide row that follows is too large for a copy area.
#[test]
fn ordinary_failures_tell_the_truth_about_the_commit() {
    for layout in [Compact, Extended] {
        let seen = fail_each_call(
            &sized(layout),
            &[
                Op::Commit(1, Durable),
                Op::Commit(3, Process),
                Op::Sync,
                Op::Commit(4, Volatile),
                Op::Checkpoint,
                Op::Commit(6, Durable),
                Op::Wide(2),
            ],
        );
        assert!(seen.refused > 0 && seen.failed > 0 && seen.unknown > 0);
        assert!(seen.kept > 0 && seen.lost > 0);
        assert_eq!(seen.copies > 0, layout == Extended);
    }
}

/// The extended layout resets its tip to the end of its copy areas.
#[test]
fn a_small_hot_set_recycles_the_log_without_losing_its_prefix() -> Result<()> {
    for (layout, blocks) in [(Compact, 1), (Extended, 1), (Compact, 2), (Extended, 2)] {
        let options = sized(layout);
        let (image, _) = base(&options);
        let dev = FaultDevice::new(image);
        let db = start(&dev, &options)?;
        if blocks == 2 {
            // Leave exactly one unused block before a two-block frame.
            db.set_space_reserve(crate::SpaceReserve {
                log_bytes: 65 * PAGE,
                ..Default::default()
            })?;
        }
        let rows = db.store("rows")?;
        let journal = db.store("journal")?;
        let reader = db.read()?;
        let mut found = false;
        for i in 0..256u32 {
            let before = db.stats();
            let first = dev.position();
            let mut w = db.write()?;
            w.put(&rows, b"n", i.to_le_bytes())?;
            if blocks == 2 {
                w.put(&rows, b"wide", vec![i as u8; PAGE as usize])?;
            }
            w.append(&journal, i.to_le_bytes())?;
            let receipt = w.commit()?;
            let after = db.stats();
            if after.checkpoint_sequence == before.checkpoint_sequence {
                continue;
            }
            found = true;
            assert!(before.log_used >= 64 * PAGE);
            assert!(before.log_file_bytes < options.log_file_bytes);
            assert_eq!(before.log_file_bytes, after.log_file_bytes);
            assert_eq!(after.checkpoint_sequence, Some(before.sequence));
            assert_eq!(after.log_used, blocks * PAGE);
            if blocks == 2 {
                assert_eq!(i, 32);
                assert_eq!(before.log_used, 64 * PAGE);
            }
            assert_eq!(reader.get(&rows, b"n")?, None);
            let trace = dev.trace();
            for cut in first..=trace.len() {
                for survivors in [
                    Survivors::Nothing,
                    Survivors::Everything,
                    Survivors::Sectors(413),
                    Survivors::Torn(23),
                ] {
                    let point = CrashPoint {
                        cut,
                        interruption: Interruption::Power(survivors),
                    };
                    let recovered = start(&FaultDevice::new(trace.replay(point)), &options)?;
                    let r = recovered.read_durable()?;
                    assert!((before.sequence..=receipt.sequence()).contains(&r.sequence()));
                    if cut == trace.len() {
                        assert_eq!(r.sequence(), receipt.sequence());
                    }
                    let value = (r.sequence() - 2) as u32;
                    if blocks == 2 {
                        assert_eq!(
                            r.get(&r.store("rows")?, b"wide")?.unwrap(),
                            vec![value as u8; PAGE as usize]
                        );
                    }
                    assert_eq!(
                        r.get(&r.store("rows")?, b"n")?.unwrap(),
                        value.to_le_bytes()
                    );
                    let journal = r.store("journal")?;
                    let events = r.scan(&journal, Scan::all())?;
                    assert_eq!(events.len(), value as usize + 1);
                    for (n, (k, v)) in events.iter().enumerate() {
                        assert_eq!(*k, stamp(n as u64 + 2, 0));
                        assert_eq!(*v, (n as u32).to_le_bytes());
                    }
                    recovered.verify()?;
                }
            }
            break;
        }
        assert!(
            found,
            "no early checkpoint in {layout:?} with {blocks}-block frames"
        );
    }
    Ok(())
}

#[test]
fn failures_inside_an_automatic_checkpoint_never_publish_the_waiting_commit() {
    for layout in [Compact, Extended] {
        automatic_checkpoint_failures(&tight(layout));
        automatic_checkpoint_failures(&deferring(tight(layout)));
        automatic_checkpoint_failures(&Options {
            cache_bytes: 128 << 10,
            share_page_budget: true,
            ..tight(layout)
        });
    }
}

fn automatic_checkpoint_failures(options: &Options) {
    let ops = [
        Op::Commit(1, Process),
        Op::Commit(4, Process),
        Op::Commit(5, Process),
        Op::Commit(7, Process),
        Op::Commit(3, Durable),
    ];
    let mut run = Run::new(options);
    ops.iter().for_each(|op| run.apply(*op).unwrap());
    assert!(run.db.stats().checkpoint_sequence > Some(1));
    run.sweep(
        Plan {
            samples: 4,
            ..Plan::default()
        },
        |_, _| (),
    );
    let seen = fail_each_call(options, &ops);
    assert!(seen.failed > 0 && seen.kept > 0 && seen.lost > 0);
}

/// An automatic checkpoint that defers leaves the second copy of the data header unflushed.
/// Closing the database flushes it, and so does a checkpoint that the caller asks for.
#[test]
fn closing_or_an_explicit_checkpoint_flushes_a_deferred_header_copy() {
    let copies = |device: &FaultDevice| {
        let durable = device.image().after_power_loss(Survivors::Nothing);
        [0, APART].map(|at| durable.read(Data, at, PAGE as usize))
    };
    for explicit in [false, true] {
        let mut run = Run::new(&deferring(tight(Compact)));
        let ops = [1, 4, 5, 7].map(|n| Op::Commit(n, Process));
        ops.iter().for_each(|op| run.apply(*op).unwrap());
        assert!(run.db.stats().checkpoint_sequence > Some(1));
        let device = run.device.clone();
        let [first, second] = copies(&device);
        assert_ne!(first, second, "no checkpoint deferred its second copy");
        let calls = device.calls().len();
        if explicit {
            run.apply(Op::Checkpoint).unwrap();
        } else {
            drop(run);
            assert_eq!(device.calls()[calls..], [(Call::Sync, Data)]);
        }
        let [first, second] = copies(&device);
        assert_eq!(first, second);
    }
}

/// A pause target of 100 µs asks for a checkpoint at the smallest size it considers, 64 dirty
/// pages, which four wide rows exceed. Nothing else in these histories forces a checkpoint.
fn paced(layout: LogLayout) -> Options {
    Options {
        checkpoint_pause: Some(Duration::from_micros(100)),
        ..sized(layout)
    }
}

const PACED: [Op; 8] = [
    Op::Wide(1),
    Op::Wide(2),
    Op::Commit(1, Process),
    Op::Wide(3),
    Op::Wide(4),
    Op::Commit(2, Process),
    Op::Commit(3, Durable),
    Op::Commit(4, Process),
];

#[test]
fn a_pause_target_checkpoints_before_any_budget_requires_it() {
    for layout in [Compact, Extended] {
        let mut unpaced = Run::new(&sized(layout));
        PACED.iter().for_each(|op| unpaced.apply(*op).unwrap());
        assert_eq!(unpaced.db.stats().checkpoint_sequence, Some(1));

        let mut run = Run::new(&paced(layout));
        // Each write takes long enough that 64 pages always exceed the target.
        run.device
            .set_costs(Duration::from_millis(1), Duration::ZERO);
        let mut checkpoints = Vec::new();
        let more = [
            Op::Wide(5),
            Op::Wide(6),
            Op::Wide(7),
            Op::Wide(8),
            Op::Commit(5, Process),
        ];
        for op in PACED.iter().chain(&more) {
            run.apply(*op).unwrap();
            let at = run.db.stats().checkpoint_sequence.unwrap();
            if checkpoints.last() != Some(&at) {
                checkpoints.push(at);
            }
        }
        // The commit that follows the fourth wide row starts each one, under the old sequence.
        assert_eq!(checkpoints, [1, 6, 13], "{layout:?}");
        // The weak commits before each checkpoint became durable with it.
        assert!(run.db.stats().durable_sequence >= Some(13));
        run.sweep(Plan::default(), |_, _| ());
    }
}

#[test]
fn failures_inside_a_paced_checkpoint_never_publish_the_waiting_commit() {
    for options in [Compact, Extended]
        .into_iter()
        .flat_map(|layout| [paced(layout), deferring(paced(layout))])
    {
        let mut run = Run::new(&options);
        PACED.iter().for_each(|op| run.apply(*op).unwrap());
        assert_eq!(run.db.stats().checkpoint_sequence, Some(6));
        run.sweep(
            Plan {
                samples: 4,
                ..Plan::default()
            },
            |_, _| (),
        );
        let seen = fail_each_call(&options, &PACED);
        assert!(seen.failed > 0 && seen.kept > 0 && seen.lost > 0);
    }
}

#[test]
fn failures_inside_a_flush_forced_by_history_never_publish_the_waiting_commit() {
    let options = Options {
        history_bytes: 2000,
        ..small()
    };
    let ops = [1, 2, 4, 5].map(|n| Op::Commit(n, Process));
    let mut run = Run::new(&options);
    ops.iter().for_each(|op| run.apply(*op).unwrap());
    let forced = run.receipts.iter().filter(|r| r.durability() == Durable);
    assert!(forced.count() > 0, "no commit was strengthened");
    run.sweep(
        Plan {
            samples: 4,
            ..Plan::default()
        },
        |_, _| (),
    );
    let seen = fail_each_call(&options, &ops);
    assert!(seen.failed > 0 && seen.kept > 0 && seen.lost > 0);
}

#[test]
fn maintenance_failures_tell_the_truth_about_the_whole_change() {
    let seen = fail_each_call(
        &small(),
        &[
            Op::Commit(1, Process),
            Op::Abandon(&[3]),
            Op::Maintain(&[4, 6, 9, 12]),
            Op::Commit(8, Durable),
        ],
    );
    assert!(seen.retried > 0 && seen.refused > 0 && seen.failed > 0);
    assert!(seen.kept > 0 && seen.lost > 0);
}

#[test]
fn repack_interruption_preserves_the_old_or_new_catalog_pages_and_journal() {
    let seen = fail_each_call(
        &small(),
        &[
            Op::Commit(3, Durable),
            Op::Commit(6, Process),
            Op::Repack(12),
            Op::Commit(18, Durable),
        ],
    );
    assert!(seen.failed > 0 && seen.refused > 0 && seen.unknown > 0);
    assert!(seen.kept > 0 && seen.lost > 0);
}

/// Request 6 is a medium frame at the start of the log, so extended recovery reads its copy area.
#[test]
fn failed_recovery_can_be_repeated() {
    for layout in [Compact, Extended] {
        repeat_failed_recovery(layout);
    }
}

fn repeat_failed_recovery(layout: LogLayout) {
    let mut run = Run::new(&sized(layout));
    for op in [
        Op::Commit(6, Durable),
        Op::Commit(3, Process),
        Op::Commit(4, Process),
    ] {
        run.apply(op).unwrap();
    }
    assert_eq!(run.copies > 0, layout == Extended);
    let cut = run.device.position();
    let image = run.device.image();
    let clean = FaultDevice::new(image.clone());
    start(&clean, &run.options).unwrap();
    let mut failed = 0;
    let calls = clean.calls();
    for (index, &(call, file)) in calls.iter().enumerate() {
        for fault in failures(call, index) {
            let device = FaultDevice::new(image.clone());
            device.inject(fault);
            let result = start(&device, &run.options);
            assert_target(&device, 0, &calls[..=index]);
            let error = result
                .err()
                .unwrap_or_else(|| panic!("ignored {fault:?} on {file:?}"));
            assert!(
                matches!(error, Error::Io(_)),
                "{fault:?} on {file:?}: {error}"
            );
            if matches!(call, Call::Len | Call::Read) {
                let interruption = Interruption::Process { applied: 0 };
                run.recover(CrashPoint { cut, interruption }, device.image());
            }
            let opening = Run {
                device,
                db: Database::memory().unwrap(),
                options: run.options.clone(),
                id: run.id,
                states: run.states.clone(),
                opened: 0,
                prior_tail: BTreeMap::new(),
                last: run.last,
                durable: vec![(0, latest(&run.durable, cut).unwrap())],
                accepted: vec![],
                begun: vec![(0, run.last)],
                exported: run.exported.iter().map(|(_, p)| (0, *p)).collect(),
                receipts: vec![],
                quiet: false,
                retried: Cell::new(0),
                copies: 0,
            };
            opening.after_power_loss(|_| ());
            failed += 1;
        }
    }
    assert!(failed > 20);
}

#[test]
fn a_stop_also_ends_transactions_already_open() {
    let mut run = Run::new(&small());
    run.apply(Op::Commit(1, Durable)).unwrap();
    let rows = run.db.store("rows").unwrap();
    let reader = run.db.read_durable().unwrap();
    let mut cursor = reader.cursor(&rows, Scan::all()).unwrap();
    cursor.next().unwrap().unwrap();
    let mut writer = run.db.write().unwrap();
    writer.put(&rows, b"late", b"never").unwrap();
    let mut other = run.db.write().unwrap();
    other.put(&rows, b"other", b"unknown").unwrap();

    run.device.inject(Fault::on(Call::Sync).file(Log));
    assert!(matches!(other.commit(), Err(Error::Indeterminate(_))));
    let calls = run.device.calls().len();
    assert!(matches!(cursor.next(), Some(Err(Error::Stopped))));
    assert!(matches!(reader.get(&rows, [1]), Err(Error::Stopped)));
    assert!(matches!(writer.get(&rows, [1]), Err(Error::Stopped)));
    assert!(matches!(writer.commit(), Err(Error::Stopped)));
    drop(reader);
    run.assert_stopped();
    assert_eq!(run.device.calls().len(), calls);
}

/// Frames that followed a lost commit must not become valid again behind an identical retry of it.
/// The extended retry is a medium frame, so its copy area can also hold the retry.
#[test]
fn retrying_a_lost_commit_cannot_revive_its_successors() {
    for (layout, order) in [(Compact, [2, 3, 5]), (Extended, [3, 2, 5])] {
        let mut run = Run::new(&sized(layout));
        run.apply(Op::Commit(1, Durable)).unwrap();
        for n in order {
            run.apply(Op::Commit(n, Process)).unwrap();
        }
        let plan = Plan {
            samples: 16,
            ..Plan::default()
        };
        let (mut retried, mut copies) = (0, 0);
        run.sweep(plan, |_, mut next| {
            if next.last == 2 {
                next.apply(Op::Commit(order[0], Durable)).unwrap();
                copies += next.copies;
                next.after_power_loss(|_| ());
                retried += 1;
            }
        });
        assert!(retried > 20, "{layout:?}");
        assert_eq!(copies > 0, layout == Extended);
    }
}

/// Making room for history flushes earlier weak commits before the new one is finally refused.
#[test]
fn a_history_refusal_keeps_the_prefix_it_made_durable() {
    let mut run = Run::new(&Options {
        history_bytes: 2000,
        ..small()
    });
    let held = run.db.read().unwrap();
    let before = run.state().clone();
    let mut n = 0;
    while let Ok(()) = run.apply(Op::Commit(n, Process)) {
        n += 1;
    }
    let stats = run.db.stats();
    assert!(!stats.stopped);
    assert_eq!(stats.durable_sequence, Some(run.last));
    assert!(stats.checkpoint_sequence < Some(run.last));
    run.settle();
    run.after_power_loss(|next| assert_eq!(next.last, run.last));
    assert_eq!(capture(&held).unwrap(), before);
    drop(held);
    run.apply(Op::Commit(n, Process)).unwrap();
    run.after_power_loss(|_| ());
}

fn reserve_test_space(db: &Database) {
    db.set_space_reserve(crate::SpaceReserve {
        data_bytes: 7 * PAGE,
        log_bytes: 8 * PAGE,
    })
    .unwrap();
    db.set_space_reserve(crate::SpaceReserve::default())
        .unwrap();
}

/// Storage reserves one tree path for this. It does not promise room for a delete which also
/// updates other stores.
#[test]
fn a_full_disk_still_allows_single_row_deletes_and_later_retries() {
    let mut run = Run::new(&small());
    reserve_test_space(&run.db);
    run.apply(Op::Put(0)).unwrap();
    let full = run.device.image();
    run.device.set_capacity(full.len(Data) + full.len(Log));
    let mut refused = 1;
    loop {
        match run.apply(Op::Put(refused)) {
            Ok(()) => refused += 1,
            Err(Error::Pressure(_)) => break,
            Err(error) => panic!("{error}"),
        }
    }
    assert!(refused > 4);
    run.settle();
    run.after_power_loss(|_| ());
    for n in (0..refused).rev() {
        run.apply(Op::Remove(n))
            .unwrap_or_else(|e| panic!("removing {n} of {refused}: {e}"));
    }
    for n in 0..refused {
        run.apply(Op::Put(n)).unwrap();
    }
    run.device.set_capacity(u64::MAX);
    run.apply(Op::Put(refused)).unwrap();
    run.after_power_loss(|_| ());
}

#[test]
fn maintenance_survives_gradual_space_beside_a_reader() {
    let mut run = Run::new(&small());
    run.apply(Op::Commit(1, Process)).unwrap();
    let held = run.db.read().unwrap();
    let before = run.state().clone();
    let mut capacity = run.device.image().len(Data) + run.device.image().len(Log);
    run.device.set_capacity(capacity);

    let next = run.last + 1;
    let mut state = before.clone();
    let mut tx = run.db.maintenance(MaintenanceOptions::default()).unwrap();
    // The checkpoint at the start published nothing but made the input durable.
    run.durable.push((run.device.position(), run.last));
    let mut short = 0;
    let requests = [3, 4, 6, 9, 12];
    for n in requests {
        step(&mut tx, &mut state, n, next).unwrap();
    }
    // Enough for a branch page, whose later replacement the switch also reserves.
    let rows = tx.store("rows").unwrap();
    for n in 0..12 {
        tx.put(&rows, [b'k', n], [n; 900]).unwrap();
        let rows = &mut state.get_mut("rows").unwrap().rows;
        rows.insert(vec![b'k', n], vec![n; 900]);
    }
    while let Err(error) = tx.stage() {
        assert!(matches!(error, Error::Pressure(_)), "{error}");
        run.compare(&tx, &unstaged(&state, requests.len()));
        short += 1;
        capacity += PAGE;
        run.device.set_capacity(capacity);
    }
    let begun = run.device.position();
    let mut late = 0;
    let receipt = loop {
        match tx.publish() {
            Ok(receipt) => break receipt,
            Err(Error::Pressure(_)) => {
                assert!(matches!(run.db.write(), Err(Error::Busy)));
                assert_eq!(capture(&held).unwrap(), before);
                run.compare(&tx, &state);
                late += 1;
                capacity += PAGE;
                run.device.set_capacity(capacity);
            }
            Err(error) => panic!("{error}"),
        }
    };
    assert!(
        short > 0 && late > 0,
        "{short} stage and {late} final refusals"
    );
    assert_eq!(receipt.sequence(), next);
    drop(tx);
    run.begun.push((begun, next));
    run.states.insert(next, state);
    run.last = next;
    run.settle();
    assert_eq!(capture(&held).unwrap(), before);
    run.sweep(
        Plan {
            samples: 3,
            stride: 7,
            ..Plan::default()
        },
        |_, _| (),
    );
}

/// Views hold the tree from before each publication while commits and
/// checkpoints go on, and give it up for the next one. Recovery knows
/// nothing of that tree. So power can fail with its blocks still held, or
/// just after they were written over.
#[test]
fn publications_beside_open_views_survive_every_interruption() {
    for (layout, overlap) in [(Compact, false), (Extended, false), (Compact, true)] {
        let mut options = overlapping(layout);
        if !overlap {
            // Room for one fill, so most commits checkpoint first.
            options.log_file_bytes = HEADERS + 20 * PAGE;
        }
        let mut run = Run::new(&options);
        run.db.overlapped_checkpoints(overlap).unwrap();
        let mut held = Vec::new();
        let mut most = 0;
        for round in 0..3u8 {
            let n = round * 8;
            run.apply(Op::Fill(round)).unwrap();
            run.apply(Op::Commit(n + 1, Process)).unwrap();
            held.push((run.db.read().unwrap(), run.state().clone()));
            run.apply(Op::Commit(n + 2, Process)).unwrap();
            held.push((run.db.read().unwrap(), run.state().clone()));
            let op = if round == 1 {
                Op::Repack(n + 3)
            } else {
                Op::Maintain(&[90, 91, 93])
            };
            run.apply(op).unwrap();
            for op in [
                Op::Commit(n + 4, Durable),
                Op::Fill(round + 1),
                Op::Fill(round),
                Op::Commit(n + 5, Process),
                Op::Checkpoint,
                Op::Commit(n + 6, Durable),
            ] {
                run.apply(op).unwrap();
                most = most.max(run.db.stats().held_pages);
                for (view, state) in &held {
                    assert_eq!(&capture(view).unwrap(), state);
                }
            }
            held.clear();
            run.apply(Op::Commit(n + 7, Durable)).unwrap();
            run.apply(Op::Checkpoint).unwrap();
            run.apply(Op::Fill(round + 2)).unwrap();
            if !overlap {
                assert_eq!(run.db.stats().held_pages, 0);
            }
        }
        assert!(most > 10, "{most} blocks held");
        let plan = Plan {
            samples: 2,
            torn: false,
            stride: 5,
            ..Plan::default()
        };
        let count = run.sweep(plan, |_, _| ());
        eprintln!("{layout:?} overlap {overlap}: {count} interruptions, {most} blocks held");
        assert!(count > 100);
    }
}

#[test]
fn old_views_and_conflicts_survive_automatic_checkpoints() {
    let mut run = Run::new(&Options {
        log_file_bytes: HEADERS + 3 * PAGE,
        ..small()
    });
    run.apply(Op::Commit(1, Durable)).unwrap();
    let mut reads = run.db.write().unwrap();
    let rows = reads.store("rows").unwrap();
    assert!(reads.get(&rows, [2]).unwrap().is_none());
    reads.put(&rows, b"stale", b"").unwrap();
    let mut views = Vec::new();
    for n in [4, 3, 5, 8, 6, 7, 12, 10] {
        views.push((run.db.read().unwrap(), run.state().clone()));
        views.push((run.db.read_durable().unwrap(), {
            let durable = run.db.stats().durable_sequence.unwrap();
            run.states[&durable].clone()
        }));
        run.apply(Op::Commit(n, Process)).unwrap();
        for (view, state) in &views {
            assert_eq!(
                &capture(view).unwrap(),
                state,
                "view at {}",
                view.sequence()
            );
        }
    }
    assert!(run.db.stats().checkpoint_sequence > Some(4));
    assert!(matches!(reads.commit(), Err(Error::Conflict)));
    run.settle();
}

/// Racing callers each add one request, an index entry for it and a journal record.
fn race(index: usize, fault: Fault, totals: &mut [usize; 4]) {
    const THREADS: u8 = 4;
    const REQUESTS: u8 = 4;
    let (image, _) = base(&small());
    let device = FaultDevice::new(image);
    let db = start(&device, &small()).unwrap();
    let view = db.read().unwrap();
    let rows = view.store("rows").unwrap();
    let managed = view.managed_store("index", OWNER).unwrap();
    let journal = view.store("journal").unwrap();
    drop(view);
    device.inject(fault);
    let barrier = Barrier::new(THREADS.into());
    let results = Mutex::new(BTreeMap::new());
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let (db, barrier, results) = (&db, &barrier, &results);
            let (rows, managed, journal) = (&rows, &managed, &journal);
            scope.spawn(move || {
                barrier.wait();
                for request in 0..REQUESTS {
                    let id = [thread, request];
                    let level = if request % 2 == 0 { Durable } else { Process };
                    let result = db.write().and_then(|mut tx| {
                        tx.put(rows, id, [])?;
                        tx.put(managed, id, [])?;
                        tx.append(journal, id)?;
                        tx.commit_with(level)
                    });
                    results.lock().unwrap().insert(id.to_vec(), result);
                }
            });
        }
    });
    let results = results.into_inner().unwrap();
    assert!(db.stats().stopped, "call {index} was never reached");
    drop(db);

    for survivors in [
        Survivors::Nothing,
        Survivors::Everything,
        Survivors::Newest,
        Survivors::Sectors(1),
        Survivors::Torn(2),
    ] {
        let restarted = FaultDevice::new(device.image().after_power_loss(survivors));
        let db = start(&restarted, &small()).unwrap();
        let state = capture(&db.read().unwrap()).unwrap();
        let end = db.stats().sequence;
        let journal = &state["journal"].rows;
        assert_eq!(state["rows"].rows, state["index"].rows);
        assert_eq!(journal.len(), state["rows"].rows.len());
        assert_eq!(journal.len() as u64, end - 1, "sequences have no gaps");
        for (id, result) in &results {
            let found = journal.iter().find(|(_, request)| *request == id);
            assert_eq!(found.is_some(), state["rows"].rows.contains_key(id));
            match result {
                Ok(receipt) => {
                    assert_eq!(found.is_some(), receipt.sequence() <= end);
                    assert!(found.is_some() || receipt.durability() != Durable);
                    if let Some((key, _)) = found {
                        assert_eq!(key[..], receipt.stamp(0).unwrap().encode());
                    }
                    totals[0] += 1;
                }
                Err(Error::Indeterminate(_)) => totals[1 + usize::from(found.is_some())] += 1,
                Err(Error::Io(_) | Error::Stopped) => {
                    assert!(found.is_none(), "{id:?} reported {result:?} but was kept");
                    totals[3] += 1;
                }
                Err(error) => panic!("{error}"),
            }
        }
    }
}

#[test]
fn racing_commits_learn_their_own_outcome_when_storage_fails() {
    let mut totals = [0; 4];
    for index in 0..4 {
        for call in [Call::Write, Call::Sync] {
            let fault = Fault::on(call).after(index).partial(u64::MAX);
            race(index, fault, &mut totals);
        }
    }
    eprintln!("committed, lost, kept, refused: {totals:?}");
    assert!(totals.iter().all(|count| *count > 0), "{totals:?}");
}
