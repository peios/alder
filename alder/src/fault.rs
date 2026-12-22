//! Deterministic storage crash and fault simulator for tests.
//!
//! [`FaultDevice`] is an in-memory [`Device`] that records every change made to the two files.
//! The resulting [`Trace`] is recorded once, then yields the states that storage could hold after
//! an interruption at each point. Each crash [`Image`] starts another `FaultDevice`, so recovery
//! can itself be recorded and interrupted.
//!
//! ```ignore
//! let device = FaultDevice::new(Image::empty());
//! let database = open(Arc::new(device.clone()))?;
//! let begun = device.position();
//! database.commit_durable(...)?;
//! let acknowledged = device.position();
//!
//! for crash in device.trace().crashes(Plan::default()) {
//!     // A commit is required when `acknowledged <= crash.point.cut`.
//!     // It is impossible when `begun > crash.point.cut`.
//!     let restarted = FaultDevice::new(crash.image);
//!     let recovered = open(Arc::new(restarted.clone()))
//!         .unwrap_or_else(|error| panic!("{:?}: {error}", crash.point));
//!     // Check `recovered`, then iterate `restarted.trace()` to interrupt recovery.
//! }
//! ```
//!
//! [`Trace::replay`] rebuilds the image for a printed [`CrashPoint`] without running the others.
//!
//! # Storage model
//!
//! * Reads see all earlier writes. Only a successful `sync` makes that file's earlier writes and
//!   growth durable. It says nothing about the other file.
//! * A successful `sync_contents` covers less. It makes durable only the sectors that lie inside
//!   every length the file has had since its length was last durable. Growth and truncation stay
//!   at risk, and so does anything written past them. This is the contract of
//!   [`Device::sync_contents`], which is narrower than `fdatasync` on Linux, so that an overwrite
//!   outside provisioned and synced space fails here first. A failed one counts as a failed `sync`.
//! * [`Device::recover_length`] also restores the reservation of a file that a copy left sparse.
//!   The simulator holds no sparse files, so it cannot tell where that happened. It treats the
//!   whole reservation as unconfirmed until the next successful `sync`, and a `sync_contents`
//!   before then covers nothing.
//! * A power loss keeps, for each 512-byte sector, any one of the contents it held since it was
//!   last durable. Sectors are independent, which covers reordering within and between files. Torn
//!   cases also splice two of those contents at an arbitrary byte.
//! * Unsynced growth may survive, vanish or survive in part. Anything past the surviving length is
//!   lost, and grown space which was never written reads as zeros.
//! * [`Device::recover_length`] hides everything past the new length at once, and space regrown
//!   there reads as zeros. Until a successful `sync` the truncation can be lost, which brings back
//!   the old length together with the old contents. It is never partial. Changes to one file's
//!   length survive in order, so later growth keeps the truncation before it. A regrown sector
//!   therefore holds only what was written since the truncation if that survived, and only what it
//!   held before otherwise.
//! * A process crash keeps the operating system cache, including the prefix of an interrupted
//!   write. **Cached changes stay unsynced in the new image**, so a later power loss can still
//!   remove something that recovery has already read.
//! * After a failed `sync` the affected changes stay visible but may or may not be durable. A later
//!   successful `sync` covers only sectors, or growth, changed again after the failure. This is the
//!   pessimistic reading of Linux writeback errors.
//! * Writing past the end is an error, because the engine must grow a file first. Growth provides
//!   exactly the requested length.
//!
//! # Faults
//!
//! [`FaultDevice::inject`] fails selected calls, and [`FaultDevice::set_capacity`] simulates a full
//! disk. Use [`FaultDevice::calls`] from a clean run to enumerate the calls worth failing. The
//! device keeps accepting calls after a fault, unlike the real file layer, so that it exposes an
//! engine which carries on. Use [`Fault::sticky`] to simulate a device that stays unavailable.
//!
//! [`Device::recover_length`] is not a [`Call`], so neither of these reaches it. Use
//! [`FaultDevice::fail_recover_length`] instead.
//!
//! # Limits
//!
//! Calls are serialised. The simulator cannot reveal code that wrongly relies on a `sync` covering
//! a write which had not yet returned, and traces are only reproducible when the calls arrive in
//! the same order. It does not model storage that lies about a successful `sync` or returns stale
//! bytes from newly grown space. Sectors that were not written change only under [`Collateral`],
//! which is not part of a [`Plan`]. Use [`Image::overwrite`] to damage an image deliberately. Crash
//! cases are samples, except where [`Plan::samples`] allows every subset of whole unsynced
//! operations.
//!
//! Files may only be truncated to a whole sector. Evicting the cache after a failed `sync` leaves
//! sectors past an unsynced truncation alone. Restoring the reservation of a sparse file, which the
//! real `recover_length` also does, changes no contents. Only its effect on `sync_contents` is
//! modelled.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::hash::{Hash, Hasher};
use std::io::{Error, ErrorKind, Result};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::device::{Device, FileId};

/// Unit which independently survives a power loss. Torn cases go below it.
pub(crate) const SECTOR: usize = 512;
/// Copy-on-write unit for durable contents.
const PAGE: usize = 4096;
const FILES: [FileId; 2] = [FileId::Data, FileId::Log];
/// Contents of the buffer after a failed read, to expose callers which ignore the error.
const FAILED_READ_FILL: u8 = 0xA5;

type Sector = [u8; SECTOR];

fn file_index(file: FileId) -> usize {
    match file {
        FileId::Data => 0,
        FileId::Log => 1,
    }
}

/// Derives a repeatable pseudorandom value from a seed and its context (SplitMix64 steps).
fn mix(seed: u64, context: &[u64]) -> u64 {
    let step = |value: u64| {
        let mut z = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    context
        .iter()
        .fold(step(seed), |state, value| step(state ^ step(*value)))
}

/// Sparse bytes with cheap clones. Absent pages are zero.
#[derive(Clone, Default)]
struct Pages(Vec<Option<Arc<[u8; PAGE]>>>);

impl Pages {
    fn read(&self, mut offset: u64, mut buf: &mut [u8]) {
        while !buf.is_empty() {
            let start = (offset % PAGE as u64) as usize;
            let count = buf.len().min(PAGE - start);
            let (head, tail) = buf.split_at_mut(count);
            match self.0.get((offset / PAGE as u64) as usize) {
                Some(Some(page)) => head.copy_from_slice(&page[start..start + count]),
                _ => head.fill(0),
            }
            buf = tail;
            offset += count as u64;
        }
    }

    fn write(&mut self, mut offset: u64, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let index = (offset / PAGE as u64) as usize;
            let start = (offset % PAGE as u64) as usize;
            let count = bytes.len().min(PAGE - start);
            if index >= self.0.len() {
                self.0.resize(index + 1, None);
            }
            let page = self.0[index].get_or_insert_with(|| Arc::new([0; PAGE]));
            Arc::make_mut(page)[start..start + count].copy_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
            offset += count as u64;
        }
    }

    fn is_zero(&self, sector: u64) -> bool {
        let offset = sector * SECTOR as u64;
        let start = (offset % PAGE as u64) as usize;
        match self.0.get((offset / PAGE as u64) as usize) {
            Some(Some(page)) => page[start..start + SECTOR].iter().all(|byte| *byte == 0),
            _ => true,
        }
    }

    fn truncate(&mut self, len: u64) {
        self.0.truncate(len.div_ceil(PAGE as u64) as usize);
        let used = (len % PAGE as u64) as usize;
        if used != 0
            && let Some(Some(page)) = self.0.get_mut((len / PAGE as u64) as usize)
        {
            Arc::make_mut(page)[used..].fill(0);
        }
    }
}

/// Contents a sector has held since it was last known to be durable.
#[derive(Clone)]
struct Unsynced {
    /// Operation and resulting full sector, oldest first. Never empty. The last is current.
    versions: Vec<(u64, Arc<Sector>)>,
    /// Whether the next successful sync covers this sector. Cleared by a failed sync.
    dirty: bool,
}

#[derive(Clone, Default)]
struct FileState {
    durable: Pages,
    durable_len: u64,
    /// Shared with crash images, which often never change it.
    sectors: Arc<BTreeMap<u64, Unsynced>>,
    /// Operation and resulting length for each growth or truncation which may not be durable,
    /// oldest first.
    lengths: Vec<(u64, u64)>,
    len_dirty: bool,
    /// The reservation was restored and no successful sync has confirmed it since.
    reserving: bool,
}

/// Truncations which may not be durable, as their operations and lengths, oldest first. They are
/// split by whether they took effect in one storage outcome.
#[derive(Default)]
struct Truncations {
    kept: Vec<(u64, u64)>,
    lost: Vec<(u64, u64)>,
}

impl Truncations {
    /// Returns the oldest and newest age that a sector can have. The truncation itself is the
    /// oldest where it survived, and nothing after it is possible where it did not.
    fn ages(&self, sector: u64, versions: &[(u64, Arc<Sector>)]) -> (usize, usize) {
        let covers = |&&(_, len): &&(u64, u64)| sector * SECTOR as u64 >= len;
        let oldest = self.kept.iter().rfind(covers).map_or(0, |(cut, _)| {
            // Without a version for the truncation there is none before it either.
            versions.partition_point(|(op, _)| op <= cut)
        });
        let newest = self.lost.iter().find(covers).map_or(versions.len(), |cut| {
            versions.partition_point(|(op, _)| *op < cut.0)
        });
        (oldest, newest)
    }
}

impl FileState {
    fn len(&self) -> u64 {
        self.lengths
            .last()
            .map_or(self.durable_len, |(_, len)| *len)
    }

    fn read(&self, offset: u64, buf: &mut [u8]) {
        self.durable.read(offset, buf);
        let end = offset + buf.len() as u64;
        let sectors = offset / SECTOR as u64..end.div_ceil(SECTOR as u64);
        for (sector, unsynced) in self.sectors.range(sectors) {
            let (_, bytes) = unsynced
                .versions
                .last()
                .expect("unsynced sector has a version");
            let base = sector * SECTOR as u64;
            let from = offset.max(base);
            let to = end.min(base + SECTOR as u64);
            buf[(from - offset) as usize..(to - offset) as usize]
                .copy_from_slice(&bytes[(from - base) as usize..(to - base) as usize]);
        }
    }

    /// Returns the full contents of each sector touched by a write.
    fn patched(&self, offset: u64, bytes: &[u8]) -> Vec<(u64, Sector)> {
        let end = offset + bytes.len() as u64;
        (offset / SECTOR as u64..end.div_ceil(SECTOR as u64))
            .map(|sector| {
                let base = sector * SECTOR as u64;
                let mut contents = [0; SECTOR];
                self.read(base, &mut contents);
                let from = offset.max(base);
                let to = end.min(base + SECTOR as u64);
                contents[(from - base) as usize..(to - base) as usize]
                    .copy_from_slice(&bytes[(from - offset) as usize..(to - offset) as usize]);
                (sector, contents)
            })
            .collect()
    }

    fn write(&mut self, op: u64, offset: u64, bytes: &[u8]) {
        let patched = self.patched(offset, bytes);
        let sectors = Arc::make_mut(&mut self.sectors);
        for (sector, contents) in patched {
            let unsynced = sectors.entry(sector).or_insert_with(|| Unsynced {
                versions: Vec::new(),
                dirty: true,
            });
            unsynced.versions.push((op, Arc::new(contents)));
            unsynced.dirty = true;
        }
    }

    /// Hides everything from `len` on. Sectors which may not be zero gain a zero version, while the
    /// contents before it stay available to a power loss which undoes the truncation.
    fn shorten(&mut self, op: u64, len: u64) {
        let covered = len / SECTOR as u64..self.len().div_ceil(SECTOR as u64);
        let sectors = Arc::make_mut(&mut self.sectors);
        for sector in covered {
            if self.durable.is_zero(sector) && !sectors.contains_key(&sector) {
                continue;
            }
            let unsynced = sectors.entry(sector).or_insert_with(|| Unsynced {
                versions: Vec::new(),
                dirty: true,
            });
            unsynced.versions.push((op, Arc::new([0; SECTOR])));
            unsynced.dirty = true;
        }
        self.lengths.push((op, len));
        self.len_dirty = true;
    }

    /// Splits the unsynced truncations, given how many length changes survive.
    fn truncations(&self, surviving: usize) -> Truncations {
        let mut found = Truncations::default();
        let mut before = self.durable_len;
        for (index, &(op, len)) in self.lengths.iter().enumerate() {
            if len < before {
                let side = if index < surviving {
                    &mut found.kept
                } else {
                    &mut found.lost
                };
                side.push((op, len));
            }
            before = len;
        }
        found
    }

    /// Sectors which may be read again from storage after a failed sync. A running system never
    /// returns what an unsynced truncation has hidden, so the sectors it covers stay cached.
    fn evictable(&self) -> impl Iterator<Item = u64> {
        let cut = self.truncations(self.lengths.len()).kept;
        let cut = cut.iter().map(|(_, len)| *len).min().unwrap_or(u64::MAX);
        self.sectors
            .iter()
            .filter(move |(sector, unsynced)| !unsynced.dirty && *sector * (SECTOR as u64) < cut)
            .map(|(sector, _)| *sector)
    }

    /// Makes durable only the sectors inside every length since the last durable one.
    fn sync_contents(&mut self) {
        if self.reserving {
            return;
        }
        let settled = self
            .lengths
            .iter()
            .fold(self.durable_len, |settled, (_, len)| settled.min(*len));
        let durable = &mut self.durable;
        Arc::make_mut(&mut self.sectors).retain(|sector, unsynced| {
            let covered = unsynced.dirty && (sector + 1) * SECTOR as u64 <= settled;
            if covered {
                let (_, bytes) = unsynced
                    .versions
                    .last()
                    .expect("unsynced sector has a version");
                durable.write(sector * SECTOR as u64, &bytes[..]);
            }
            !covered
        });
    }

    fn sync(&mut self, succeeded: bool) {
        let truncations = self.truncations(self.lengths.len());
        let sectors = Arc::make_mut(&mut self.sectors);
        if !succeeded {
            sectors.values_mut().for_each(|sector| sector.dirty = false);
            self.len_dirty = false;
            return;
        }
        let durable = &mut self.durable;
        if self.len_dirty && !truncations.kept.is_empty() {
            // Durable truncations discard what came before them, even in a sector whose later
            // contents are still at risk from a failed sync.
            sectors.retain(|sector, unsynced| {
                let (oldest, _) = truncations.ages(*sector, &unsynced.versions);
                if let Some((_, bytes)) = unsynced.versions.drain(..oldest).next_back() {
                    durable.write(sector * SECTOR as u64, &bytes[..]);
                }
                !unsynced.versions.is_empty()
            });
        }
        sectors.retain(|sector, unsynced| {
            if unsynced.dirty {
                let (_, bytes) = unsynced
                    .versions
                    .last()
                    .expect("unsynced sector has a version");
                durable.write(sector * SECTOR as u64, &bytes[..]);
            }
            !unsynced.dirty
        });
        if self.len_dirty {
            self.durable_len = self.len();
            self.lengths.clear();
            self.len_dirty = false;
        }
        self.reserving = false;
    }

    /// Returns sector contents by age, where zero is the last known durable contents.
    fn version(&self, sector: u64, age: usize) -> Sector {
        match age.checked_sub(1) {
            Some(index) => *self.sectors[&sector].versions[index].1,
            None => {
                let mut contents = [0; SECTOR];
                self.durable.read(sector * SECTOR as u64, &mut contents);
                contents
            }
        }
    }
}

/// Which unsynced changes survive a power loss. The numbers are seeds unless stated otherwise.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Survivors {
    Nothing,
    Everything,
    /// Everything in this file and nothing in the other.
    File(FileId),
    /// Only the most recent operation, as if it overtook all the others.
    Newest,
    /// Unsynced operations selected by a bit mask, oldest in the lowest bit.
    Subset(u64),
    One(u64),
    AllButOne(u64),
    /// Each operation survives whole or not at all.
    Operations(u64),
    /// Each sector and length is chosen independently.
    Sectors(u64),
    /// As `Sectors`, with some sectors spliced from two versions.
    Torn(u64),
}

/// Storage that replaces more than it was asked to write, such as flash that programs a larger
/// page or rewrites a whole stripe. A power loss then destroys the aligned unit around each
/// unsynced write, including sectors which were durable and which no one was writing.
///
/// This is only applied to writes that start below `below`, where the two copies of each file's
/// header live. No format can keep a page whose neighbour takes it along, so the rest of a file
/// follows the ordinary model.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Collateral {
    /// Bytes in a unit. A multiple of the sector size.
    pub(crate) unit: u64,
    /// Where a unit starts, modulo `unit`. A multiple of the sector size.
    pub(crate) phase: u64,
    pub(crate) below: u64,
}

impl Collateral {
    /// The unit holding `offset`, as its start and end.
    fn around(&self, offset: u64) -> (u64, u64) {
        let end = (offset + self.unit - self.phase) / self.unit * self.unit + self.phase;
        (end.saturating_sub(self.unit), end)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Interruption {
    Power(Survivors),
    /// The process stops and the cache survives, with `applied` bytes of the next operation.
    Process {
        applied: u64,
    },
    /// As `Process`, but the cache also drops sectors affected by a failed sync, so that reads
    /// return whatever storage holds.
    ProcessEvicted {
        seed: u64,
    },
}

/// Identifies one crash image of a trace. `cut` is the number of completed operations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CrashPoint {
    pub(crate) cut: usize,
    pub(crate) interruption: Interruption,
}

pub(crate) struct Crash {
    pub(crate) point: CrashPoint,
    pub(crate) image: Image,
}

#[derive(Hash)]
struct SectorChoice {
    sector: u64,
    age: usize,
    /// Another version and the byte at which it takes over.
    splice: Option<(usize, usize)>,
}

/// Storage outcome for one file after a power loss.
#[derive(Hash)]
struct Outcome {
    len: u64,
    sectors: Vec<SectorChoice>,
}

/// Contents of both files, including which changes are not yet durable. Clones are cheap.
#[derive(Clone, Default)]
pub(crate) struct Image {
    files: [FileState; 2],
    /// Next operation number. It continues across restarts because unsynced changes do too.
    next_op: u64,
}

impl Image {
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    /// Copies another device, treating all of its current contents as durable.
    pub(crate) fn from_device(device: &dyn Device) -> Result<Self> {
        let mut image = Self::empty();
        for file in FILES {
            let len = device.len(file)?;
            let state = &mut image.files[file_index(file)];
            state.durable_len = len;
            let mut buf = [0; PAGE];
            for offset in (0..len).step_by(PAGE) {
                let count = (len - offset).min(PAGE as u64) as usize;
                device.read(file, offset, &mut buf[..count])?;
                if buf[..count].iter().any(|byte| *byte != 0) {
                    state.durable.write(offset, &buf[..count]);
                }
            }
        }
        Ok(image)
    }

    pub(crate) fn len(&self, file: FileId) -> u64 {
        self.files[file_index(file)].len()
    }

    /// Reads the contents visible to a running process. Panics past the end.
    pub(crate) fn read(&self, file: FileId, offset: u64, len: usize) -> Vec<u8> {
        assert!(
            offset + len as u64 <= self.len(file),
            "image read past the end of {file:?}"
        );
        let mut bytes = vec![0; len];
        self.files[file_index(file)].read(offset, &mut bytes);
        bytes
    }

    /// Edits durable contents directly, such as to corrupt them. Panics past the end.
    pub(crate) fn overwrite(&mut self, file: FileId, offset: u64, bytes: &[u8]) {
        let end = offset + bytes.len() as u64;
        assert!(
            end <= self.len(file),
            "image write past the end of {file:?}"
        );
        let state = &mut self.files[file_index(file)];
        for (sector, contents) in state.patched(offset, bytes) {
            Arc::make_mut(&mut state.sectors).remove(&sector);
            state.durable.write(sector * SECTOR as u64, &contents);
        }
    }

    /// Whether a power loss could change what this file holds.
    pub(crate) fn has_unsynced(&self, file: FileId) -> bool {
        let state = &self.files[file_index(file)];
        !state.sectors.is_empty() || !state.lengths.is_empty()
    }

    /// Returns a fully durable image holding only the chosen unsynced changes.
    pub(crate) fn after_power_loss(&self, survivors: Survivors) -> Self {
        self.settle(&self.outcomes(survivors, &self.unsynced_ops()))
    }

    /// As [`Self::after_power_loss`], on storage that also destroys the unit around every unsynced
    /// write below `damage.below`. Returns `None` when there is no such write, because the result
    /// would be an ordinary power loss.
    pub(crate) fn after_collateral_loss(
        &self,
        survivors: Survivors,
        damage: Collateral,
    ) -> Option<Self> {
        let sector = SECTOR as u64;
        assert!(damage.unit > 0 && damage.unit.is_multiple_of(sector));
        assert!(damage.phase < damage.unit && damage.phase.is_multiple_of(sector));
        let mut settled = self.after_power_loss(survivors);
        let mut any = false;
        for (index, state) in self.files.iter().enumerate() {
            let written = state.sectors.keys().map(|n| n * sector);
            let units: BTreeSet<_> = written
                .take_while(|offset| *offset < damage.below)
                .map(|offset| damage.around(offset))
                .collect();
            let lost = &mut settled.files[index];
            for (start, end) in units {
                any = true;
                // Whatever a half-programmed unit reads as, it is not what either side wrote.
                for at in (start..end.min(lost.durable_len)).step_by(SECTOR) {
                    let fill = mix(damage.unit ^ damage.phase, &[index as u64, at]) as u8 | 1;
                    lost.durable.write(at, &[fill; SECTOR]);
                }
            }
        }
        any.then_some(settled)
    }

    fn apply(&mut self, change: &Change) {
        let op = self.next_op;
        self.next_op += 1;
        match change {
            Change::Write {
                file,
                offset,
                bytes,
            } => {
                self.files[file_index(*file)].write(op, *offset, bytes);
            }
            Change::Grow { file, len } => {
                let state = &mut self.files[file_index(*file)];
                state.lengths.push((op, *len));
                state.len_dirty = true;
            }
            Change::Truncate { file, len } => self.files[file_index(*file)].shorten(op, *len),
            Change::Reserve { file } => self.files[file_index(*file)].reserving = true,
            Change::Sync {
                file,
                succeeded,
                contents,
            } => {
                let state = &mut self.files[file_index(*file)];
                if *contents && *succeeded {
                    state.sync_contents();
                } else {
                    state.sync(*succeeded);
                }
            }
        }
    }

    /// Applies the part of a change completed before its process stopped.
    fn apply_prefix(&mut self, change: &Change, applied: u64) {
        match change {
            Change::Write {
                file,
                offset,
                bytes,
            } => {
                let bytes = bytes[..applied as usize].into();
                self.apply(&Change::Write {
                    file: *file,
                    offset: *offset,
                    bytes,
                });
            }
            Change::Grow { file, .. } => {
                let len = self.len(*file) + applied;
                self.apply(&Change::Grow { file: *file, len });
            }
            Change::Truncate { .. } | Change::Reserve { .. } | Change::Sync { .. } => {
                panic!("a truncation, reservation or sync has no partial process effect")
            }
        }
    }

    fn unsynced_ops(&self) -> Vec<u64> {
        let mut ops = BTreeSet::new();
        for state in &self.files {
            ops.extend(state.lengths.iter().map(|(op, _)| *op));
            for unsynced in state.sectors.values() {
                ops.extend(unsynced.versions.iter().map(|(op, _)| *op));
            }
        }
        ops.into_iter().collect()
    }

    /// Resolves the survivors to contents, given the result of `unsynced_ops`.
    fn outcomes(&self, survivors: Survivors, ops: &[u64]) -> [Outcome; 2] {
        // Distinguishes the length from every sector number in the seeded choices.
        const LENGTH_UNIT: u64 = u64::MAX;
        let chosen = |seed: u64| ops.get((mix(seed, &[]) % ops.len().max(1) as u64) as usize);
        // Varying the odds between seeds reaches both nearly complete and nearly empty outcomes.
        let likely = |seed: u64, context: &[u64]| mix(seed, context) % 8 <= mix(seed, &[]) % 7;
        let survives = |file: FileId, unit: u64, op: u64| match survivors {
            Survivors::Nothing => false,
            Survivors::Everything => true,
            Survivors::File(kept) => kept == file,
            Survivors::Newest => ops.last() == Some(&op),
            Survivors::Subset(mask) => {
                let bit = ops.binary_search(&op).expect("operation is unsynced");
                bit < 64 && mask >> bit & 1 == 1
            }
            Survivors::One(seed) => chosen(seed) == Some(&op),
            Survivors::AllButOne(seed) => chosen(seed) != Some(&op),
            Survivors::Operations(seed) => likely(seed, &[op]),
            Survivors::Sectors(seed) | Survivors::Torn(seed) => {
                likely(seed, &[file_index(file) as u64, unit, op])
            }
        };

        let sector_count: usize = self.files.iter().map(|state| state.sectors.len()).sum();
        let mut position = 0;
        FILES.map(|file| {
            let state = &self.files[file_index(file)];
            // A surviving length implies every change of length before it.
            let lengths = state
                .lengths
                .iter()
                .rposition(|(op, _)| survives(file, LENGTH_UNIT, *op))
                .map_or(0, |index| index + 1);
            let truncations = state.truncations(lengths);
            let sectors = state
                .sectors
                .iter()
                .map(|(&sector, unsynced)| {
                    let versions = &unsynced.versions;
                    let (oldest, newest) = truncations.ages(sector, versions);
                    let age = versions[oldest..newest]
                        .iter()
                        .rposition(|(op, _)| survives(file, sector, *op))
                        .map_or(oldest, |index| oldest + index + 1);
                    let splice = match survivors {
                        Survivors::Torn(seed) => {
                            let random = mix(seed, &[file_index(file) as u64, sector]);
                            // At least one sector is torn, however few there are, unless a
                            // truncation left the chosen one with a single possible content.
                            let forced = mix(seed, &[]) % sector_count as u64 == position;
                            let others = newest - oldest;
                            (others > 0 && (forced || random.is_multiple_of(8))).then(|| {
                                let distance = 1 + (random >> 8) as usize % others;
                                let other = oldest + (age - oldest + distance) % (others + 1);
                                (other, 1 + (random >> 32) as usize % (SECTOR - 1))
                            })
                        }
                        _ => None,
                    };
                    position += 1;
                    SectorChoice {
                        sector,
                        age,
                        splice,
                    }
                })
                .collect();
            let len = match lengths.checked_sub(1) {
                Some(index) => state.lengths[index].1,
                None => state.durable_len,
            };
            let len = match (survivors, state.lengths.get(lengths)) {
                // Only growth can survive in part.
                (Survivors::Sectors(seed) | Survivors::Torn(seed), Some((op, next)))
                    if *next > len =>
                {
                    let partial = mix(seed, &[LENGTH_UNIT, *op]) % (next - len + 1);
                    len.max((len + partial) / SECTOR as u64 * SECTOR as u64)
                }
                _ => len,
            };
            Outcome { len, sectors }
        })
    }

    fn settle(&self, outcomes: &[Outcome; 2]) -> Self {
        let files = FILES.map(|file| {
            let state = &self.files[file_index(file)];
            let outcome = &outcomes[file_index(file)];
            let mut durable = state.durable.clone();
            for choice in &outcome.sectors {
                if choice.age != 0 || choice.splice.is_some() {
                    durable.write(choice.sector * SECTOR as u64, &chosen_bytes(state, choice));
                }
            }
            durable.truncate(outcome.len);
            FileState {
                durable,
                durable_len: outcome.len,
                ..FileState::default()
            }
        });
        Self {
            files,
            next_op: self.next_op,
        }
    }

    fn can_evict(&self) -> bool {
        self.files
            .iter()
            .any(|state| state.evictable().next().is_some())
    }

    fn evict(&mut self, seed: u64) {
        let outcomes = self.outcomes(Survivors::Sectors(seed), &self.unsynced_ops());
        for (state, outcome) in self.files.iter_mut().zip(outcomes) {
            let evictable: BTreeSet<u64> = state.evictable().collect();
            for choice in outcome.sectors {
                if evictable.contains(&choice.sector) {
                    let contents = chosen_bytes(state, &choice);
                    state
                        .durable
                        .write(choice.sector * SECTOR as u64, &contents);
                    Arc::make_mut(&mut state.sectors).remove(&choice.sector);
                }
            }
        }
    }
}

fn chosen_bytes(state: &FileState, choice: &SectorChoice) -> Sector {
    let mut contents = state.version(choice.sector, choice.age);
    if let Some((other, split)) = choice.splice {
        contents[split..].copy_from_slice(&state.version(choice.sector, other)[split..]);
    }
    contents
}

/// A completed change to the simulated storage.
#[derive(Clone)]
enum Change {
    Write {
        file: FileId,
        offset: u64,
        bytes: Arc<[u8]>,
    },
    Grow {
        file: FileId,
        len: u64,
    },
    Truncate {
        file: FileId,
        len: u64,
    },
    /// The reservation up to the current length was restored, possibly in part.
    Reserve {
        file: FileId,
    },
    Sync {
        file: FileId,
        succeeded: bool,
        /// A contents-only barrier, which leaves changes of length at risk.
        contents: bool,
    },
}

/// Controls which crash images [`Trace::crashes`] produces.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Plan {
    pub(crate) seed: u64,
    /// Seeded power losses per cut, in addition to the fixed ones. Every subset of the unsynced
    /// operations is also produced when there are no more than this many subsets.
    pub(crate) samples: usize,
    /// Visit one in this many cuts. Cuts beside growth, a truncation or a sync, and both ends,
    /// always remain. A case costs time in proportion to the unsynced bytes, so raise this for
    /// long runs of writes between syncs, such as checkpoints.
    pub(crate) stride: usize,
    pub(crate) process: bool,
    pub(crate) torn: bool,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            seed: 0,
            samples: 16,
            stride: 1,
            process: true,
            torn: true,
        }
    }
}

/// Everything that happened to a device, starting from a known image.
#[derive(Clone)]
pub(crate) struct Trace {
    start: Image,
    changes: Vec<Change>,
}

impl Trace {
    /// Number of recorded changes, which is also the last cut.
    pub(crate) fn len(&self) -> usize {
        self.changes.len()
    }

    /// Iterates over distinct crash images in trace order. Images are built as they are requested.
    pub(crate) fn crashes(&self, plan: Plan) -> Crashes<'_> {
        assert!(plan.stride > 0, "stride must be positive");
        let mut crashes = Crashes {
            trace: self,
            plan,
            state: self.start.clone(),
            cut: 0,
            ops: Vec::new(),
            queue: Vec::new().into_iter(),
            seen: HashSet::new(),
        };
        crashes.fill_queue();
        crashes
    }

    /// Rebuilds the image of one crash point.
    pub(crate) fn replay(&self, point: CrashPoint) -> Image {
        let mut state = self.start.clone();
        self.changes[..point.cut]
            .iter()
            .for_each(|change| state.apply(change));
        self.interrupt(state, point)
    }

    /// Calls `each` with every image that [`Image::after_collateral_loss`] gives for one of
    /// `survivors` and one of `damage`, after each change in turn. The point names the ordinary
    /// power loss that the image extends.
    pub(crate) fn collateral_losses(
        &self,
        survivors: &[Survivors],
        damage: &[Collateral],
        mut each: impl FnMut(CrashPoint, Collateral, Image),
    ) {
        let mut state = self.start.clone();
        for cut in 0..=self.changes.len() {
            for (survivors, damage) in survivors
                .iter()
                .flat_map(|s| damage.iter().map(move |d| (*s, *d)))
            {
                if let Some(image) = state.after_collateral_loss(survivors, damage) {
                    let interruption = Interruption::Power(survivors);
                    each(CrashPoint { cut, interruption }, damage, image);
                }
            }
            if let Some(change) = self.changes.get(cut) {
                state.apply(change);
            }
        }
    }

    fn interrupt(&self, mut state: Image, point: CrashPoint) -> Image {
        match point.interruption {
            Interruption::Power(survivors) => return state.after_power_loss(survivors),
            Interruption::Process { applied: 0 } => {}
            Interruption::Process { applied } => {
                state.apply_prefix(&self.changes[point.cut], applied);
            }
            Interruption::ProcessEvicted { seed } => state.evict(seed),
        }
        state
    }
}

pub(crate) struct Crashes<'a> {
    trace: &'a Trace,
    plan: Plan,
    /// State after `cut` changes.
    state: Image,
    cut: usize,
    /// Unsynced operations in `state`.
    ops: Vec<u64>,
    queue: std::vec::IntoIter<Interruption>,
    /// Fingerprints of the power loss outcomes already produced at this cut.
    seen: HashSet<u64>,
}

impl Crashes<'_> {
    fn selected(&self) -> bool {
        let is_boundary = |change: Option<&Change>| !matches!(change, Some(Change::Write { .. }));
        self.cut.is_multiple_of(self.plan.stride)
            || is_boundary(
                self.cut
                    .checked_sub(1)
                    .map(|index| &self.trace.changes[index]),
            )
            || is_boundary(self.trace.changes.get(self.cut))
    }

    fn fill_queue(&mut self) {
        self.seen.clear();
        if !self.selected() {
            return;
        }
        let mut queue = Vec::new();
        let seed = |sample: usize| mix(self.plan.seed, &[self.cut as u64, sample as u64]);

        if self.plan.process {
            queue.push(Interruption::Process { applied: 0 });
            let size = match self.trace.changes.get(self.cut) {
                Some(Change::Write { bytes, .. }) => bytes.len() as u64,
                Some(Change::Grow { file, len }) => len - self.state.len(*file),
                Some(Change::Truncate { .. } | Change::Reserve { .. } | Change::Sync { .. })
                | None => 0,
            };
            if size > 1 {
                queue.push(Interruption::Process {
                    applied: 1 + seed(0) % (size - 1),
                });
            }
            if self.state.can_evict() {
                queue.push(Interruption::ProcessEvicted { seed: seed(0) });
            }
        }

        let mut survivors = vec![Survivors::Nothing];
        self.ops = self.state.unsynced_ops();
        let unsynced = self.ops.len();
        if unsynced > 0 {
            survivors.extend([Survivors::Everything, Survivors::Newest]);
            survivors.extend(FILES.map(Survivors::File));
            let subsets = u32::try_from(unsynced)
                .ok()
                .and_then(|bits| 1_u64.checked_shl(bits));
            let exhaustive = subsets.filter(|subsets| *subsets <= self.plan.samples as u64);
            survivors.extend((0..exhaustive.unwrap_or(0)).map(Survivors::Subset));

            let mut kinds: Vec<fn(u64) -> Survivors> = vec![Survivors::Sectors];
            if self.plan.torn {
                kinds.push(Survivors::Torn);
            }
            if exhaustive.is_none() {
                kinds.extend([
                    Survivors::AllButOne as fn(u64) -> Survivors,
                    Survivors::One,
                    Survivors::Operations,
                ]);
            }
            survivors.extend((0..self.plan.samples).map(|i| kinds[i % kinds.len()](seed(i))));
        }
        queue.extend(survivors.into_iter().map(Interruption::Power));
        self.queue = queue.into_iter();
    }
}

impl Iterator for Crashes<'_> {
    type Item = Crash;

    fn next(&mut self) -> Option<Crash> {
        loop {
            for interruption in self.queue.by_ref() {
                let point = CrashPoint {
                    cut: self.cut,
                    interruption,
                };
                let image = if let Interruption::Power(survivors) = interruption {
                    let outcomes = self.state.outcomes(survivors, &self.ops);
                    let mut hasher = DefaultHasher::new();
                    outcomes.hash(&mut hasher);
                    if !self.seen.insert(hasher.finish()) {
                        continue;
                    }
                    self.state.settle(&outcomes)
                } else {
                    self.trace.interrupt(self.state.clone(), point)
                };
                return Some(Crash { point, image });
            }
            let change = self.trace.changes.get(self.cut)?;
            self.state.apply(change);
            self.cut += 1;
            self.fill_queue();
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Call {
    Len,
    Read,
    Write,
    Grow,
    Sync,
    Writeback,
}

/// Selects device calls to fail. By default it fails the first matching call after injection.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Fault {
    call: Option<Call>,
    file: Option<FileId>,
    skip: usize,
    sticky: bool,
    partial: u64,
    kind: Option<ErrorKind>,
}

impl Fault {
    /// Matches every kind of call.
    pub(crate) fn any() -> Self {
        Self {
            call: None,
            file: None,
            skip: 0,
            sticky: false,
            partial: 0,
            kind: None,
        }
    }

    pub(crate) fn on(call: Call) -> Self {
        Self {
            call: Some(call),
            ..Self::any()
        }
    }

    pub(crate) fn file(self, file: FileId) -> Self {
        Self {
            file: Some(file),
            ..self
        }
    }

    /// Lets this many matching calls through first.
    pub(crate) fn after(self, skip: usize) -> Self {
        Self { skip, ..self }
    }

    /// Keeps failing matching calls, where the default is a transient fault.
    pub(crate) fn sticky(self) -> Self {
        Self {
            sticky: true,
            ..self
        }
    }

    /// Applies up to this many bytes of the failing write or growth before the error.
    pub(crate) fn partial(self, bytes: u64) -> Self {
        Self {
            partial: bytes,
            ..self
        }
    }

    /// Replaces the default error, which is `StorageFull` for growth and `Other` elsewhere.
    pub(crate) fn kind(self, kind: ErrorKind) -> Self {
        Self {
            kind: Some(kind),
            ..self
        }
    }

    fn matches(&self, call: Call, file: FileId) -> bool {
        self.call.is_none_or(|wanted| wanted == call)
            && self.file.is_none_or(|wanted| wanted == file)
    }
}

struct State {
    start: Image,
    current: Image,
    changes: Vec<Change>,
    calls: Vec<(Call, FileId)>,
    /// Each fault with the number of matching calls seen since it was injected.
    faults: Vec<(Fault, usize)>,
    /// Index in `calls` of the most recent injected failure.
    last_injected: Option<usize>,
    /// Files whose next `recover_length` fails, and whether it truncates first.
    recovery_faults: Vec<(FileId, bool)>,
    capacity: u64,
    /// Simulated time, and what each write and each barrier adds to it.
    clock: Duration,
    costs: (Duration, Duration),
}

impl State {
    fn begin(&mut self, call: Call, file: FileId) -> Option<(Error, u64)> {
        self.calls.push((call, file));
        self.clock += match call {
            Call::Write => self.costs.0,
            Call::Sync => self.costs.1,
            _ => Duration::ZERO,
        };
        let mut fired = None;
        for (fault, seen) in &mut self.faults {
            if !fault.matches(call, file) {
                continue;
            }
            if *seen == fault.skip || fault.sticky && *seen > fault.skip {
                fired.get_or_insert(*fault);
            }
            *seen += 1;
        }
        fired.map(|fault| {
            self.last_injected = Some(self.calls.len() - 1);
            let default = if call == Call::Grow {
                ErrorKind::StorageFull
            } else {
                ErrorKind::Other
            };
            let message = format!("injected {call:?} failure on {file:?}");
            (
                Error::new(fault.kind.unwrap_or(default), message),
                fault.partial,
            )
        })
    }

    fn record(&mut self, change: Change) {
        self.current.apply(&change);
        self.changes.push(change);
    }

    /// Checks that a range is inside the file.
    fn check(&self, file: FileId, offset: u64, len: usize, kind: ErrorKind) -> Result<()> {
        let file_len = self.current.len(file);
        match offset.checked_add(len as u64) {
            Some(end) if end <= file_len => Ok(()),
            _ => {
                let message = format!("{len} bytes at {offset} pass the {file_len} byte {file:?}");
                Err(Error::new(kind, message))
            }
        }
    }
}

/// Recording in-memory device. Clones share the same storage, trace and faults.
#[derive(Clone)]
pub(crate) struct FaultDevice(Arc<Mutex<State>>);

impl FaultDevice {
    pub(crate) fn new(image: Image) -> Self {
        Self(Arc::new(Mutex::new(State {
            start: image.clone(),
            current: image,
            changes: Vec::new(),
            calls: Vec::new(),
            faults: Vec::new(),
            last_injected: None,
            recovery_faults: Vec::new(),
            capacity: u64::MAX,
            clock: Duration::ZERO,
            costs: (Duration::ZERO, Duration::ZERO),
        })))
    }

    /// Define how long each write and each barrier takes from now on. The
    /// default is no time at all.
    pub(crate) fn set_costs(&self, write: Duration, barrier: Duration) {
        self.state().costs = (write, barrier);
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("fault device lock")
    }

    /// Number of changes so far. Record it around an operation to compare with a crash's cut.
    pub(crate) fn position(&self) -> usize {
        self.state().changes.len()
    }

    /// Copies the trace so far. Write payloads are shared.
    pub(crate) fn trace(&self) -> Trace {
        let state = self.state();
        Trace {
            start: state.start.clone(),
            changes: state.changes.clone(),
        }
    }

    /// Returns the current contents, including what is still unsynced.
    pub(crate) fn image(&self) -> Image {
        self.state().current.clone()
    }

    /// Every call so far, including reads and failed calls but not `recover_length`.
    pub(crate) fn calls(&self) -> Vec<(Call, FileId)> {
        self.state().calls.clone()
    }

    pub(crate) fn last_injected(&self) -> Option<usize> {
        self.state().last_injected
    }

    pub(crate) fn inject(&self, fault: Fault) {
        self.state().faults.push((fault, 0));
    }

    /// Fails the next `recover_length` of this file. The real one can fail before it truncates, or
    /// afterwards while it restores the reservation.
    pub(crate) fn fail_recover_length(&self, file: FileId, truncated: bool) {
        self.state().recovery_faults.push((file, truncated));
    }

    pub(crate) fn clear_faults(&self) {
        let mut state = self.state();
        state.faults.clear();
        state.recovery_faults.clear();
    }

    /// Refuses growth that takes the combined file lengths past this many bytes.
    pub(crate) fn set_capacity(&self, bytes: u64) {
        self.state().capacity = bytes;
    }

    /// Both barriers are a [`Call::Sync`], so a fault or a count covers either.
    fn barrier(&self, file: FileId, contents: bool) -> Result<()> {
        let mut state = self.state();
        let fault = state.begin(Call::Sync, file);
        state.record(Change::Sync {
            file,
            succeeded: fault.is_none(),
            contents,
        });
        fault.map_or(Ok(()), |(error, _)| Err(error))
    }
}

impl Device for FaultDevice {
    fn len(&self, file: FileId) -> Result<u64> {
        let mut state = self.state();
        if let Some((error, _)) = state.begin(Call::Len, file) {
            return Err(error);
        }
        Ok(state.current.len(file))
    }

    fn read(&self, file: FileId, offset: u64, buf: &mut [u8]) -> Result<()> {
        let mut state = self.state();
        if let Some((error, _)) = state.begin(Call::Read, file) {
            buf.fill(FAILED_READ_FILL);
            return Err(error);
        }
        state.check(file, offset, buf.len(), ErrorKind::UnexpectedEof)?;
        state.current.files[file_index(file)].read(offset, buf);
        Ok(())
    }

    fn write(&self, file: FileId, offset: u64, buf: &[u8]) -> Result<()> {
        let mut state = self.state();
        let fault = state.begin(Call::Write, file);
        state.check(file, offset, buf.len(), ErrorKind::InvalidInput)?;
        let applied = match &fault {
            Some((_, partial)) => buf
                .len()
                .min(usize::try_from(*partial).unwrap_or(usize::MAX)),
            None => buf.len(),
        };
        if applied > 0 {
            state.record(Change::Write {
                file,
                offset,
                bytes: buf[..applied].into(),
            });
        }
        fault.map_or(Ok(()), |(error, _)| Err(error))
    }

    fn grow(&self, file: FileId, minimum: u64) -> Result<()> {
        let mut state = self.state();
        let fault = state.begin(Call::Grow, file);
        let len = state.current.len(file);
        let used: u64 = FILES.iter().map(|file| state.current.len(*file)).sum();
        let added = minimum.saturating_sub(len);
        if fault.is_none() && added > state.capacity.saturating_sub(used) {
            return Err(Error::new(ErrorKind::StorageFull, "simulated disk is full"));
        }
        let applied = fault
            .as_ref()
            .map_or(added, |(_, partial)| added.min(*partial));
        if applied > 0 {
            state.record(Change::Grow {
                file,
                len: len + applied,
            });
        }
        fault.map_or(Ok(()), |(error, _)| Err(error))
    }

    fn recover_length(&self, file: FileId, through: u64) -> Result<()> {
        let mut state = self.state();
        let len = state.current.len(file);
        if len < through {
            let message = format!("{file:?} holds {len} of {through} reserved bytes");
            return Err(Error::new(ErrorKind::UnexpectedEof, message));
        }
        let fault = state
            .recovery_faults
            .iter()
            .position(|(failing, _)| *failing == file)
            .map(|index| state.recovery_faults.remove(index).1);
        if len > through && fault != Some(false) {
            assert!(
                through.is_multiple_of(SECTOR as u64),
                "truncation inside a sector is not modelled"
            );
            state.record(Change::Truncate { file, len: through });
        }
        if fault != Some(false) {
            state.record(Change::Reserve { file });
        }
        match fault {
            Some(_) => Err(Error::other(format!(
                "injected recover_length failure on {file:?}"
            ))),
            None => Ok(()),
        }
    }

    fn start_writeback(&self, offset: u64, bytes: usize) -> Result<()> {
        let file = FileId::Data;
        assert!(bytes > 0 && bytes <= 16 << 20);
        let mut state = self.state();
        let end = offset + bytes as u64;
        assert!(offset >= crate::storage::DATA_START && end <= state.current.len(file));
        // A successful hint carries no persistence guarantee.
        state
            .begin(Call::Writeback, file)
            .map_or(Ok(()), |(e, _)| Err(e))
    }

    fn sync(&self, file: FileId) -> Result<()> {
        self.barrier(file, false)
    }

    fn sync_contents(&self, file: FileId) -> Result<()> {
        self.barrier(file, true)
    }

    fn clock(&self) -> Duration {
        self.state().clock
    }
}

#[cfg(test)]
mod tests;
