//! File layer: a database directory holding a data file and a log file.
//!
//! This module owns only the host file mechanics. It knows nothing about the
//! byte format, anchors, identity or the log protocol. Its guarantees are:
//!
//! - **Names.** A database is a directory containing the files
//!   [`DATA_FILE_NAME`] and [`LOG_FILE_NAME`], and after an I/O failure a
//!   note beside them. `Files::create` makes a new
//!   directory under an existing parent and both files, exclusively, and makes
//!   those names durable before returning (on Unix). [`Files::open`] never
//!   creates anything, and removes nothing but a failure note.
//! - **Exclusive ownership.** Each open [`Files`] holds non-blocking exclusive
//!   locks on its open file descriptions: on Unix the directory and both
//!   files, on Windows both files. The locks are taken on the objects
//!   themselves, not on path strings, so a second open through any alias
//!   (another spelling, a symlink to the directory, a bind mount, a hard link
//!   to an internal file) conflicts with the first, whether it comes from the
//!   same thread, another thread, another instance or another process.
//!   Contention is reported as [`io::ErrorKind::WouldBlock`]. On Unix the
//!   locks belong to the open file descriptions, so a forked child shares
//!   them until it execs (descriptors are close-on-exec). A process spawned
//!   by another thread can therefore delay the release of a dropped
//!   instance briefly, and a child that forks without exec keeps it.
//! - **Internal files are never followed.** On Unix both files are opened
//!   relative to the directory descriptor with `O_NOFOLLOW`, must be regular
//!   files and must be distinct inodes. The directory path given by the
//!   caller may itself be a symlink.
//! - **Checked I/O.** Every read and write must lie entirely inside the
//!   provisioned length of its file. Reads are exact and writes are complete:
//!   short transfers and interruptions are retried, and an access outside the
//!   provisioned range is rejected rather than extending the file sparsely.
//! - **Provisioning.** [`Device::grow`] reserves space before the range
//!   becomes usable: `ftruncate` then `fallocate` on Linux and Android,
//!   explicit zero-filling where `fallocate` is unsupported, on NTFS and on
//!   other Unix systems. Nothing is usable until `grow` returns successfully.
//! - **Barriers.** [`Device::sync`] is a full `fsync` (`sync_all`), covering
//!   data and length changes. On Linux, log confirmations and checkpoint
//!   writes inside a previously synced allocation use `fdatasync`.
//! - **Fail closed.** After an ambiguous failure (a failed write, a failed
//!   sync, or a failed grow that could not be rolled back) the instance is
//!   poisoned: every later read, write, grow and sync fails. A retried sync can
//!   falsely report success after the kernel has dropped the failed pages, so
//!   stop and verify the storage outside this instance. Discard failed
//!   cached data before recovery. Reopening alone is unsafe.
//! - **Failure note.** On Unix the first such failure also leaves
//!   [`FAILURE_FILE_NAME`] in the directory, without a barrier. It names the
//!   boot of the host and the data file. While both still match, the
//!   operating system may cache data that never reached storage, and
//!   [`Files::open`] refuses the database unless told to accept it. A note
//!   from another boot or about other files is stale and is removed.
//!
//! Power cuts have been tested on eight Linux filesystems, and only ext4, XFS
//! and overlayfs on ext4 passed every part of that test. On copy-on-write
//! filesystems such as ZFS and btrfs a successful reservation does not
//! guarantee that a later overwrite succeeds: a full filesystem fails the
//! write and poisons the instance. Not qualified: network filesystems (lock
//! semantics and `fallocate` vary) and the Windows backend, which has been
//! cross-compiled but needs runtime and storage qualification. The Learn page
//! on file systems lists what `tools/powercut` and `tools/fsqual` found on
//! each one.

use std::fmt;
use std::fs::File;
use std::io;
use std::path::{Component, Path};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

#[cfg(any(target_os = "linux", target_os = "android"))]
mod allocation;

/// Name of the data file inside a database directory.
pub(crate) const DATA_FILE_NAME: &str = "data.alder";

/// Name of the log file inside a database directory.
pub(crate) const LOG_FILE_NAME: &str = "wal.alder";

/// Name of the note left beside the files after an I/O failure.
pub(crate) const FAILURE_FILE_NAME: &str = "failed.alder";

/// Reported through an [`io::Error`] when a failure note still applies.
#[derive(Debug)]
pub(crate) struct Unverified;

impl fmt::Display for Unverified {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("database stopped after a storage failure and has not been verified since")
    }
}

impl std::error::Error for Unverified {}

/// Identifies this boot of the host, where the platform can. File data
/// cached by an earlier boot is gone.
#[cfg(unix)]
fn boot_id() -> Option<String> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
        let id = id.trim();
        (!id.is_empty() && !id.contains(char::is_whitespace)).then(|| id.to_owned())
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        None
    }
}

/// The text of a failure note. A reader needs only the `boot` and `data` lines.
#[cfg(unix)]
fn failure_note(boot: Option<&str>, device: u64, inode: u64) -> String {
    format!(
        "Alder stopped using this database after a failed write or flush.\n\
         Resolve the storage fault and restart the host before opening it again.\n\
         boot {}\n\
         data {device} {inode}\n",
        boot.unwrap_or("unknown")
    )
}

/// Whether a note still describes cached data of these files. An unknown
/// boot never expires, and a note that cannot be read in full still applies.
/// A field counts only with its line ending, so a cut cannot shorten it.
#[cfg(unix)]
fn failure_applies(note: &str, boot: Option<&str>, device: u64, inode: u64) -> bool {
    let field = |name: &str| {
        note.split_inclusive('\n').find_map(|line| {
            line.strip_suffix('\n')?
                .strip_prefix(name)?
                .strip_prefix(' ')
        })
    };
    let (Some(noted_boot), Some(noted_data)) = (field("boot"), field("data")) else {
        return true;
    };
    if noted_data != format!("{device} {inode}") {
        return false;
    }
    noted_boot == "unknown" || boot.is_none_or(|current| current == noted_boot)
}

/// Largest length or end offset accepted; host APIs take signed 64-bit offsets.
const MAX_LEN: u64 = i64::MAX as u64;

/// One of the two files of a database.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FileId {
    Data,
    Log,
}

/// Positional access to the two files of an exclusively owned database.
///
/// `read` and `write` may be called concurrently from any thread. `grow` is
/// called serially, by the sole writer only. Before any writes on open,
/// only a proven reservation may be used from a previous lifetime.
pub(crate) trait Device: Send + Sync {
    /// Provisioned length of `file` as known to this instance.
    fn len(&self, file: FileId) -> io::Result<u64>;

    /// Fills `buf` exactly from `offset`; the whole range must be provisioned.
    fn read(&self, file: FileId, offset: u64, buf: &mut [u8]) -> io::Result<()>;

    /// Writes all of `buf` at `offset`; the whole range must be provisioned.
    fn write(&self, file: FileId, offset: u64, buf: &[u8]) -> io::Result<()>;

    /// Ensures `file` is provisioned to at least `minimum` bytes. The new range
    /// reads as zeros. Its length becomes durable only after [`Device::sync`].
    fn grow(&self, file: FileId, minimum: u64) -> io::Result<()>;

    /// Discard bytes beyond a durable reservation. Used during recovery
    /// and after publishing shorter lengths to both witnesses. Operations
    /// that could still access the discarded range must have drained.
    /// A crash before the next sync may still leave the old length intact.
    /// The simulator models interrupted trims but assumes no sparse holes.
    fn recover_length(&self, file: FileId, through: u64) -> io::Result<()>;

    /// Durability barrier for the data and length of `file`.
    fn sync(&self, file: FileId) -> io::Result<()>;

    /// Make file contents and any metadata needed to read them durable.
    /// Only for overwrites within fully provisioned and synced lengths.
    fn sync_contents(&self, file: FileId) -> io::Result<()> {
        self.sync(file)
    }

    /// Invite the OS to start writing data pages. It may do nothing. The
    /// checkpoint must still wait for all data before writing either anchor.
    fn start_writeback(&self, _offset: u64, _bytes: usize) -> io::Result<()> {
        Ok(())
    }

    /// Best effort only. The opening walk still reads and validates
    /// each referenced block through the ordinary device path.
    fn read_ahead(&self, _offset: u64, _bytes: usize) {}

    /// A complete checkpoint has retired the old log. This is only a hint
    /// about the OS cache. Correctness never depends on its effect.
    fn release_log_cache(&self) {}

    /// Monotonic time, for measuring what this device's own calls cost. A
    /// simulated device reports the time its calls are defined to take.
    fn clock(&self) -> Duration {
        static ORIGIN: OnceLock<Instant> = OnceLock::new();
        ORIGIN.get_or_init(Instant::now).elapsed()
    }

    /// Whether calls on different files may be in flight at once. A device
    /// that records a single ordered trace of its calls must refuse.
    fn concurrent(&self) -> bool {
        false
    }
}

/// The two files of a database directory, exclusively owned while this value
/// lives. Dropping it releases ownership.
pub(crate) struct Files {
    data: Handle,
    log: Handle,
    /// Holds the directory lock where the platform supports one.
    _directory: Option<File>,
    failed: AtomicBool,
}

struct Handle {
    file: File,
    /// Provisioned length, updated after successful growth or truncation.
    len: AtomicU64,
    /// Serialises `grow` defensively even though callers promise to.
    grow: Mutex<()>,
}

impl Handle {
    fn new(file: File) -> io::Result<Self> {
        let len = file.metadata()?.len();
        if len > MAX_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "database file is longer than the supported maximum",
            ));
        }
        Ok(Self {
            file,
            len: AtomicU64::new(len),
            grow: Mutex::new(()),
        })
    }
}

/// Files opened and locked by a platform backend.
struct Opened {
    directory: Option<File>,
    data: File,
    log: File,
}

impl Files {
    /// On Linux build both files under a temporary name and publish the
    /// populated directory without ever replacing a destination. A crash
    /// before publication can leave a hidden staging directory.
    pub(crate) fn build<T>(
        path: &Path,
        initialize: impl FnOnce(std::sync::Arc<dyn Device>) -> crate::Result<T>,
    ) -> crate::Result<T> {
        #[cfg(target_os = "linux")]
        {
            let (parent, name) = split_path(path)?;
            sys::build(parent, name, initialize)
        }
        #[cfg(not(target_os = "linux"))]
        {
            initialize(std::sync::Arc::new(
                Self::create(path).map_err(crate::Error::opening)?,
            ))
        }
    }

    /// Creates a new database directory at `path` with empty data and log
    /// files, exclusively owned by the returned value.
    ///
    /// The parent directory must exist and `path` must not. On Unix, the new
    /// files, the new directory and its entry in the parent are synced before
    /// this returns. If a later step fails while this call still owns the new
    /// directory, it makes a best-effort attempt to remove what it created and
    /// returns the original error.
    #[cfg(any(test, not(target_os = "linux")))]
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        let (parent, name) = split_path(path)?;
        Self::from_opened(sys::create(parent, name)?)
    }

    /// Opens an existing database directory at `path`, exclusively.
    ///
    /// Never creates or truncates anything. Fails with
    /// [`io::ErrorKind::WouldBlock`] if another instance owns the database,
    /// and with [`Unverified`] while a failure note applies, unless
    /// `accept_failure` is set. A stale or accepted note is removed.
    pub(crate) fn open(path: &Path, accept_failure: bool) -> io::Result<Self> {
        split_path(path)?;
        Self::from_opened(sys::open(path, accept_failure)?)
    }

    /// Lock a physical archive without acquiring write access. Recovery
    /// and every file change take place on a separate, unpublished pair.
    /// A failure note is checked as for [`Self::open`] but never removed.
    #[cfg(target_os = "linux")]
    pub(crate) fn archive(path: &Path, accept_failure: bool) -> io::Result<Self> {
        split_path(path)?;
        Self::from_opened(sys::archive(path, accept_failure)?)
    }

    fn from_opened(opened: Opened) -> io::Result<Self> {
        Ok(Self {
            data: Handle::new(opened.data)?,
            log: Handle::new(opened.log)?,
            _directory: opened.directory,
            failed: AtomicBool::new(false),
        })
    }

    fn handle(&self, file: FileId) -> &Handle {
        match file {
            FileId::Data => &self.data,
            FileId::Log => &self.log,
        }
    }

    fn check_usable(&self) -> io::Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(io::Error::other(
                "database stopped after I/O failure, verify storage and discard suspect cached data before recovery",
            ));
        }
        Ok(())
    }

    fn poison(&self) {
        if !self.failed.swap(true, Ordering::AcqRel) {
            #[cfg(unix)]
            if let Some(directory) = &self._directory {
                sys::note_failure(directory, &self.data.file);
            }
        }
    }

    /// Checks that `offset..offset + len` lies inside the provisioned length.
    fn check_range(
        &self,
        handle: &Handle,
        offset: u64,
        len: usize,
        kind: io::ErrorKind,
    ) -> io::Result<()> {
        let end = u64::try_from(len)
            .ok()
            .and_then(|len| offset.checked_add(len))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "file range overflows"))?;
        if end > handle.len.load(Ordering::Acquire) {
            return Err(io::Error::new(
                kind,
                "file range extends beyond the provisioned length",
            ));
        }
        Ok(())
    }
}

impl Device for Files {
    fn len(&self, file: FileId) -> io::Result<u64> {
        Ok(self.handle(file).len.load(Ordering::Acquire))
    }

    fn read(&self, file: FileId, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.check_usable()?;
        let handle = self.handle(file);
        self.check_range(handle, offset, buf.len(), io::ErrorKind::UnexpectedEof)?;
        sys::read_exact_at(&handle.file, buf, offset)
    }

    fn write(&self, file: FileId, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.check_usable()?;
        let handle = self.handle(file);
        self.check_range(handle, offset, buf.len(), io::ErrorKind::InvalidInput)?;
        sys::write_all_at(&handle.file, buf, offset).inspect_err(|_| self.poison())
    }

    fn grow(&self, file: FileId, minimum: u64) -> io::Result<()> {
        self.check_usable()?;
        let handle = self.handle(file);
        let _serial = handle
            .grow
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = handle.len.load(Ordering::Acquire);
        if minimum <= current {
            return Ok(());
        }
        if minimum > MAX_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "requested length exceeds the supported maximum",
            ));
        }
        // Only the log is synced after every small write. The data file is
        // synced once per checkpoint, so its first use of a range costs little.
        match sys::allocate(&handle.file, current, minimum, file == FileId::Log) {
            Ok(()) => {
                handle.len.store(minimum, Ordering::Release);
                Ok(())
            }
            Err(error) => {
                // A failed allocation may have extended the file partially.
                // Restore the previous length so the on-disk state stays known;
                // if even that fails, the state is ambiguous.
                if handle.file.set_len(current).is_err() {
                    self.poison();
                }
                Err(error)
            }
        }
    }

    fn recover_length(&self, file: FileId, through: u64) -> io::Result<()> {
        self.check_usable()?;
        let handle = self.handle(file);
        let actual = handle.len.load(Ordering::Acquire);
        if actual < through {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "lost file reservation",
            ));
        }
        if actual > through {
            handle
                .file
                .set_len(through)
                .inspect_err(|_| self.poison())?;
            handle.len.store(through, Ordering::Release);
        }
        // A byte-for-byte restore may have made reserved regions sparse.
        // On supported Linux filesystems reserve them without changing
        // contents. The zero-fill fallback must NEVER run over existing data.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        allocation::restore(&handle.file, through)?;
        Ok(())
    }

    fn sync(&self, file: FileId) -> io::Result<()> {
        self.check_usable()?;
        self.handle(file)
            .file
            .sync_all()
            .inspect_err(|_| self.poison())
    }

    #[cfg(target_os = "linux")]
    fn sync_contents(&self, file: FileId) -> io::Result<()> {
        self.check_usable()?;
        self.handle(file)
            .file
            .sync_data()
            .inspect_err(|_| self.poison())
    }

    #[cfg(all(
        target_os = "linux",
        target_pointer_width = "64",
        any(target_env = "gnu", target_env = "musl")
    ))]
    fn start_writeback(&self, offset: u64, bytes: usize) -> io::Result<()> {
        self.check_usable()?;
        self.check_range(&self.data, offset, bytes, io::ErrorKind::InvalidInput)?;
        if bytes == 0 {
            return Ok(());
        }
        writeback(&self.data.file, offset, bytes).inspect_err(|_| self.poison())
    }

    #[cfg(target_os = "linux")]
    fn read_ahead(&self, offset: u64, bytes: usize) {
        use rustix::fs::{Advice, fadvise};
        if let Some(len) = std::num::NonZeroU64::new(bytes as u64)
            && self
                .check_range(&self.data, offset, bytes, io::ErrorKind::InvalidInput)
                .is_ok()
        {
            let _ = fadvise(&self.data.file, offset, Some(len), Advice::WillNeed);
        }
    }

    #[cfg(target_os = "linux")]
    fn release_log_cache(&self) {
        // A large redo write can populate the cache with large folios.
        // Reusing them for short synchronous writes can dirty much more
        // than one block per write. Both witnesses and the log are clean
        // here and we only need to read them on a subsequent open.
        use rustix::fs::{Advice, fadvise};
        let _ = fadvise(&self.log.file, 0, None, Advice::DontNeed);
    }

    fn concurrent(&self) -> bool {
        true
    }
}

// rustix has no wrapper for sync_file_range. Use only the Linux libc ABI
// with signed 64-bit offsets. No pointers or kernel-owned state escape.
#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    any(target_env = "gnu", target_env = "musl")
))]
#[allow(unsafe_code)]
fn writeback(file: &File, offset: u64, bytes: usize) -> io::Result<()> {
    use rustix::io::Errno;
    use std::ffi::{c_int, c_uint};
    use std::os::fd::AsRawFd;

    unsafe extern "C" {
        fn sync_file_range(fd: c_int, offset: i64, len: i64, flags: c_uint) -> c_int;
    }
    // SYNC_FILE_RANGE_WRITE alone does not wait for completion or consume
    // errors from an earlier writeback. Never add WAIT_BEFORE or WAIT_AFTER.
    const WRITE: c_uint = 2;
    // SAFETY: the borrowed file keeps its descriptor open. check_range
    // bounded both scalars by MAX_LEN and the length is nonzero.
    if unsafe { sync_file_range(file.as_raw_fd(), offset as i64, bytes as i64, WRITE) } == 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    match Errno::from_io_error(&err) {
        // Unavailable, filtered, interrupted or would block. Let the
        // ordinary data barrier do all the work in these cases.
        Some(
            Errno::NOSYS
            | Errno::PERM
            | Errno::ACCESS
            | Errno::OPNOTSUPP
            | Errno::INVAL
            | Errno::INTR
            | Errno::AGAIN,
        ) => Ok(()),
        _ => Err(err),
    }
}

impl fmt::Debug for Files {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Files")
            .field("data_len", &self.data.len.load(Ordering::Relaxed))
            .field("log_len", &self.log.len.load(Ordering::Relaxed))
            .field("failed", &self.failed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// Splits a database path into its parent directory and final name.
///
/// The final component must be a normal name; `/`, `..` and the empty path
/// are rejected. An empty parent means the current directory.
fn split_path(path: &Path) -> io::Result<(&Path, &std::ffi::OsStr)> {
    let mut components = path.components();
    let Some(Component::Normal(name)) = components.next_back() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "database path must end in a directory name",
        ));
    };
    let parent = components.as_path();
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    Ok((parent, name))
}

/// Takes a non-blocking exclusive lock on `file`'s open file description.
fn lock(file: &File) -> io::Result<()> {
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => io::Error::new(
            io::ErrorKind::WouldBlock,
            "database is already open elsewhere",
        ),
        std::fs::TryLockError::Error(error) => error,
    })
}

#[cfg(unix)]
mod sys {
    use super::{DATA_FILE_NAME, FAILURE_FILE_NAME, LOG_FILE_NAME, Opened, lock};
    use rustix::fs::{AtFlags, FileType, Mode, OFlags};
    use std::ffi::OsStr;
    use std::fs::File;
    use std::io::{self, Read, Write};
    use std::os::unix::fs::FileExt;
    use std::path::Path;

    const DIR_FLAGS: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::CLOEXEC);
    const FILE_FLAGS: OFlags = OFlags::RDWR
        .union(OFlags::NOFOLLOW)
        .union(OFlags::NOCTTY)
        .union(OFlags::CLOEXEC);

    fn open_dir(path: &Path) -> io::Result<File> {
        Ok(File::from(rustix::fs::open(
            path,
            DIR_FLAGS,
            Mode::empty(),
        )?))
    }

    #[cfg(any(test, not(target_os = "linux")))]
    pub(super) fn create(parent: &Path, name: &OsStr) -> io::Result<Opened> {
        let parent = open_dir(parent)?;
        create_at(&parent, name)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn build<T>(
        parent: &Path,
        name: &OsStr,
        initialize: impl FnOnce(std::sync::Arc<dyn super::Device>) -> crate::Result<T>,
    ) -> crate::Result<T> {
        use crate::Error;
        use rustix::fs::{RenameFlags, renameat_with, statat};
        use std::sync::Arc;

        let parent = open_dir(parent)?;
        match statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => return Err(Error::AlreadyExists),
            Err(rustix::io::Errno::NOENT) => (),
            Err(e) => return Err(io::Error::from(e).into()),
        }
        let nonce = u128::from_le_bytes(crate::format::fresh_id()?);
        let temp = format!(".alder-build-{nonce:032x}");
        let temp = OsStr::new(&temp);
        let files = Arc::new(super::Files::from_opened(create_at(&parent, temp)?)?);
        let dir = files._directory.as_ref().unwrap();
        let source = rustix::fs::fstat(dir).map_err(io::Error::from)?;
        let made = initialize(files.clone());
        let current = statat(&parent, temp, AtFlags::SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
        if source.st_dev != current.st_dev || source.st_ino != current.st_ino {
            return Err(Error::Io(io::Error::other("staging directory changed")));
        }
        let published = made.and_then(|value| {
            renameat_with(&parent, temp, &parent, name, RenameFlags::NOREPLACE)
                .map_err(|e| Error::opening(e.into()))?;
            Ok(value)
        });
        match published {
            Ok(value) => {
                // A failed parent barrier cannot promise the final name
                // survived. Never remove a potentially published database.
                parent.sync_all().map_err(Error::Indeterminate)?;
                Ok(value)
            }
            Err(e) => {
                for f in [DATA_FILE_NAME, LOG_FILE_NAME, FAILURE_FILE_NAME] {
                    let _ = rustix::fs::unlinkat(dir, f, AtFlags::empty());
                }
                let _ = rustix::fs::unlinkat(&parent, temp, AtFlags::REMOVEDIR);
                Err(e)
            }
        }
    }

    fn create_at(parent: &File, name: &OsStr) -> io::Result<Opened> {
        rustix::fs::mkdirat(parent, name, Mode::RWXU)?;
        let directory = File::from(rustix::fs::openat(
            parent,
            name,
            DIR_FLAGS | OFlags::NOFOLLOW,
            Mode::empty(),
        )?);
        // Until this lock is held, a concurrent `open` of the same path may
        // win it; that `open` then fails because the files are missing, and
        // this call fails with `WouldBlock` after trying to remove the
        // directory, which succeeds only while it is still empty.
        if let Err(error) = lock(&directory) {
            let _ = rustix::fs::unlinkat(parent, name, AtFlags::REMOVEDIR);
            return Err(error);
        }

        let mut created = Vec::with_capacity(2);
        let result: io::Result<(File, File)> = (|| {
            let data = create_file(&directory, DATA_FILE_NAME, &mut created)?;
            let log = create_file(&directory, LOG_FILE_NAME, &mut created)?;
            data.sync_all()?;
            log.sync_all()?;
            directory.sync_all()?;
            parent.sync_all()?;
            Ok((data, log))
        })();
        match result {
            Ok((data, log)) => Ok(Opened {
                directory: Some(directory),
                data,
                log,
            }),
            Err(error) => {
                // Best effort: this call created and still owns the directory.
                for file in created {
                    let _ = rustix::fs::unlinkat(&directory, file, AtFlags::empty());
                }
                let _ = rustix::fs::unlinkat(parent, name, AtFlags::REMOVEDIR);
                Err(error)
            }
        }
    }

    fn create_file(
        directory: &File,
        name: &'static str,
        created: &mut Vec<&'static str>,
    ) -> io::Result<File> {
        let file = File::from(rustix::fs::openat(
            directory,
            name,
            FILE_FLAGS | OFlags::CREATE | OFlags::EXCL,
            Mode::RUSR | Mode::WUSR,
        )?);
        created.push(name);
        lock(&file)?;
        Ok(file)
    }

    pub(super) fn open(path: &Path, accept_failure: bool) -> io::Result<Opened> {
        open_pair(path, FILE_FLAGS, accept_failure)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn archive(path: &Path, accept_failure: bool) -> io::Result<Opened> {
        let flags = (FILE_FLAGS - OFlags::RDWR) | OFlags::RDONLY;
        open_pair(path, flags, accept_failure)
    }

    fn open_pair(path: &Path, flags: OFlags, accept_failure: bool) -> io::Result<Opened> {
        let directory = open_dir(path)?;
        lock(&directory)?;
        let data = open_file(&directory, DATA_FILE_NAME, flags)?;
        let log = open_file(&directory, LOG_FILE_NAME, flags)?;
        let (data_stat, log_stat) = (rustix::fs::fstat(&data)?, rustix::fs::fstat(&log)?);
        if (data_stat.st_dev, data_stat.st_ino) == (log_stat.st_dev, log_stat.st_ino) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "data and log names refer to the same file",
            ));
        }
        lock(&data)?;
        lock(&log)?;
        if let Some(note) = read_note(&directory)? {
            let (device, inode) = identity(&data_stat);
            let applies = super::failure_applies(&note, super::boot_id().as_deref(), device, inode);
            if applies && !accept_failure {
                return Err(io::Error::other(super::Unverified));
            }
            if flags.contains(OFlags::RDWR) {
                rustix::fs::unlinkat(&directory, FAILURE_FILE_NAME, AtFlags::empty())?;
            }
        }
        Ok(Opened {
            directory: Some(directory),
            data,
            log,
        })
    }

    /// The device and inode numbers of a file. Their widths vary by system.
    #[allow(clippy::unnecessary_cast)]
    fn identity(stat: &rustix::fs::Stat) -> (u64, u64) {
        (stat.st_dev as u64, stat.st_ino as u64)
    }

    /// Leaves the note without a barrier. The device is failing, and the
    /// note only has to last for as long as the cache it warns about.
    pub(super) fn note_failure(directory: &File, data: &File) {
        let Ok(stat) = rustix::fs::fstat(data) else {
            return;
        };
        let boot = super::boot_id();
        let (device, inode) = identity(&stat);
        let note = super::failure_note(boot.as_deref(), device, inode);
        let flags = OFlags::WRONLY
            | OFlags::CREATE
            | OFlags::TRUNC
            | OFlags::NOFOLLOW
            | OFlags::NOCTTY
            | OFlags::CLOEXEC;
        if let Ok(file) =
            rustix::fs::openat(directory, FAILURE_FILE_NAME, flags, Mode::RUSR | Mode::WUSR)
        {
            let _ = File::from(file).write_all(note.as_bytes());
        }
    }

    fn read_note(directory: &File) -> io::Result<Option<String>> {
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NOCTTY | OFlags::CLOEXEC;
        let file = match rustix::fs::openat(directory, FAILURE_FILE_NAME, flags, Mode::empty()) {
            Ok(file) => File::from(file),
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        // Anything unexpected still counts as a note that applies.
        let mut note = Vec::new();
        file.take(4096).read_to_end(&mut note)?;
        Ok(Some(String::from_utf8_lossy(&note).into_owned()))
    }

    fn open_file(directory: &File, name: &str, flags: OFlags) -> io::Result<File> {
        let file = File::from(rustix::fs::openat(directory, name, flags, Mode::empty())?);
        let stat = rustix::fs::fstat(&file)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "database file is not a regular file",
            ));
        }
        Ok(file)
    }

    pub(super) fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
        file.read_exact_at(buf, offset)
    }

    pub(super) fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
        file.write_all_at(buf, offset)
    }

    /// Reserves `from..to`, extending the file to `to`. With `written` the
    /// range is also filled with zeros.
    ///
    /// A filesystem that keeps extents marks a reserved range as unwritten.
    /// The first sync after a write into such a range must also commit the
    /// change of that mark, which costs a second flush of the device. The log
    /// is synced once per durable commit, so its space is written when it is
    /// reserved and each range pays that cost once instead.
    pub(super) fn allocate(file: &File, from: u64, to: u64, written: bool) -> io::Result<()> {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            // The length is set first, and by itself. ZFS keeps a length
            // through a power cut only if `ftruncate` set it: the one that
            // `fallocate` sets is not in its intent log, so the `fsync` that
            // follows a growth would not make it durable.
            file.set_len(to)?;
            loop {
                let reserve = rustix::fs::FallocateFlags::empty();
                match rustix::fs::fallocate(file, reserve, from, to - from) {
                    Ok(()) if written || written_when_reserved(file_system(file)?) => break,
                    Ok(()) => return Ok(()),
                    Err(rustix::io::Errno::INTR) => continue,
                    Err(rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::NOSYS) => break,
                    Err(error) => return Err(error.into()),
                }
            }
        }
        zero_fill(file, from, to)
    }

    /// The type of the filesystem that holds `file`, as `statfs` names it.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn file_system(file: &File) -> io::Result<u64> {
        // The width and sign of the field differ between targets.
        #[allow(clippy::unnecessary_cast)]
        Ok(rustix::fs::fstatfs(file)?.f_type as u64)
    }

    /// Whether a reserved range must also be written before it is used.
    ///
    /// NTFS records how far each file has been written and reads everything
    /// beyond that as zeros. The Linux driver can report a sync as done
    /// before that record is on the disk, so a power cut loses data which
    /// the sync covered. Writing the range when it is reserved moves the
    /// record to the end of the file before anything depends on it.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(super) fn written_when_reserved(file_system: u64) -> bool {
        // The `ntfs3` driver, which the power-cut rig tested, reports the
        // first. Other NTFS drivers in the kernel report the second.
        const NTFS3: u64 = 0x7366_746e;
        const NTFS: u64 = 0x5346_544e;
        matches!(file_system, NTFS3 | NTFS)
    }

    /// Writes zeros over `from..to`; allocates on filesystems that do not
    /// support `fallocate`, but reserves nothing on copy-on-write filesystems.
    pub(super) fn zero_fill(file: &File, from: u64, to: u64) -> io::Result<()> {
        const CHUNK: u64 = 64 * 1024;
        let zeros = [0u8; CHUNK as usize];
        let mut offset = from;
        while offset < to {
            let n = (to - offset).min(CHUNK);
            file.write_all_at(&zeros[..n as usize], offset)?;
            offset += n;
        }
        Ok(())
    }
}

#[cfg(windows)]
mod sys {
    // Uses std only. No runtime qualification on Windows yet.
    use super::{DATA_FILE_NAME, LOG_FILE_NAME, Opened, lock};
    use std::ffi::OsStr;
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::windows::fs::{FileExt, OpenOptionsExt};
    use std::path::Path;

    /// `FILE_FLAG_OPEN_REPARSE_POINT`: open a symlink itself, not its target.
    const OPEN_REPARSE_POINT: u32 = 0x0020_0000;

    pub(super) fn create(parent: &Path, name: &OsStr) -> io::Result<Opened> {
        // No directory handle or directory sync with std: the durability of
        // the new names relies on the filesystem's metadata journal.
        let path = parent.join(name);
        std::fs::create_dir(&path)?;
        let mut created = Vec::with_capacity(2);
        let result: io::Result<(File, File)> = (|| {
            let data = create_file(&path, DATA_FILE_NAME, &mut created)?;
            let log = create_file(&path, LOG_FILE_NAME, &mut created)?;
            data.sync_all()?;
            log.sync_all()?;
            Ok((data, log))
        })();
        match result {
            Ok((data, log)) => Ok(Opened {
                directory: None,
                data,
                log,
            }),
            Err(error) => {
                // Without a directory lock, a `WouldBlock` here means a
                // concurrent `open` holds a file: leave everything to it.
                if error.kind() != io::ErrorKind::WouldBlock {
                    for file in created {
                        let _ = std::fs::remove_file(path.join(file));
                    }
                    let _ = std::fs::remove_dir(&path);
                }
                Err(error)
            }
        }
    }

    fn create_file(
        directory: &Path,
        name: &'static str,
        created: &mut Vec<&'static str>,
    ) -> io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(directory.join(name))?;
        created.push(name);
        lock(&file)?;
        Ok(file)
    }

    /// No failure note without a directory handle.
    pub(super) fn open(path: &Path, _accept_failure: bool) -> io::Result<Opened> {
        let data = open_file(path, DATA_FILE_NAME)?;
        let log = open_file(path, LOG_FILE_NAME)?;
        lock(&data)?;
        lock(&log)?;
        Ok(Opened {
            directory: None,
            data,
            log,
        })
    }

    fn open_file(directory: &Path, name: &str) -> io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(OPEN_REPARSE_POINT)
            .open(directory.join(name))?;
        let file_type = file.metadata()?.file_type();
        if !file_type.is_file() || file_type.is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "database file is not a regular file",
            ));
        }
        Ok(file)
    }

    pub(super) fn read_exact_at(
        file: &File,
        mut buf: &mut [u8],
        mut offset: u64,
    ) -> io::Result<()> {
        while !buf.is_empty() {
            match file.seek_read(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub(super) fn write_all_at(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match file.seek_write(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    buf = &buf[n..];
                    offset += n as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Extends the file to `to`. On NTFS, extending a non-sparse file's end of
    /// file allocates its clusters; this is unverified here.
    pub(super) fn allocate(file: &File, _from: u64, to: u64, _written: bool) -> io::Result<()> {
        file.set_len(to)
    }
}

#[cfg(not(any(unix, windows)))]
mod sys {
    use super::Opened;
    use std::ffi::OsStr;
    use std::fs::File;
    use std::io;
    use std::path::Path;

    fn unsupported() -> io::Error {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "persistent databases are not supported on this platform",
        )
    }

    pub(super) fn create(_: &Path, _: &OsStr) -> io::Result<Opened> {
        Err(unsupported())
    }

    pub(super) fn open(_: &Path) -> io::Result<Opened> {
        Err(unsupported())
    }

    pub(super) fn read_exact_at(_: &File, _: &mut [u8], _: u64) -> io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn write_all_at(_: &File, _: &[u8], _: u64) -> io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn allocate(_: &File, _: u64, _: u64, _: bool) -> io::Result<()> {
        Err(unsupported())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::{Arc, Barrier, RwLock, RwLockReadGuard};
    use std::thread;

    const HELPER_ENV: &str = "ALDER_DEVICE_TEST_OPEN_PATH";
    const HELPER_CONTENDED: i32 = 42;

    /// Spawning a process forks this one; until the child execs, it shares
    /// every open file description, and so every lock. Tests that expect a
    /// lock to be released on drop hold this shared; spawning holds it
    /// exclusively.
    static SPAWN: RwLock<()> = RwLock::new(());

    struct Scratch {
        dir: tempfile::TempDir,
        _spawn: RwLockReadGuard<'static, ()>,
    }

    impl Scratch {
        fn path(&self) -> &Path {
            self.dir.path()
        }
    }

    pub(super) fn temp_dir() -> tempfile::TempDir {
        let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/device-tests");
        std::fs::create_dir_all(&base).unwrap();
        tempfile::Builder::new()
            .prefix("alder-device-")
            .tempdir_in(base)
            .unwrap()
    }

    fn scratch() -> Scratch {
        Scratch {
            _spawn: SPAWN
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            dir: temp_dir(),
        }
    }

    fn entries(path: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn assert_kind<T: fmt::Debug>(result: io::Result<T>, kind: io::ErrorKind) {
        assert_eq!(result.unwrap_err().kind(), kind);
    }

    #[test]
    fn device_is_send_and_sync() {
        fn check<T: Device + Send + Sync + 'static>() {}
        check::<Files>();
    }

    #[test]
    fn create_makes_directory_and_empty_files() {
        let dir = scratch();
        let path = dir.path().join("db");
        let files = Files::create(&path).unwrap();
        assert_eq!(entries(&path), [DATA_FILE_NAME, LOG_FILE_NAME]);
        assert_eq!(files.len(FileId::Data).unwrap(), 0);
        assert_eq!(files.len(FileId::Log).unwrap(), 0);
        assert_kind(Files::create(&path), io::ErrorKind::AlreadyExists);
    }

    #[test]
    fn create_requires_existing_parent_and_relative_paths_work() {
        let dir = scratch();
        assert_kind(
            Files::create(&dir.path().join("missing/db")),
            io::ErrorKind::NotFound,
        );
        assert!(!dir.path().join("missing").exists());
        // A trailing separator and `.` components name the same directory.
        Files::create(&dir.path().join("./db/")).unwrap();
        assert!(dir.path().join("db").join(DATA_FILE_NAME).is_file());
    }

    #[test]
    fn create_refuses_existing_empty_directory() {
        let dir = scratch();
        let path = dir.path().join("db");
        std::fs::create_dir(&path).unwrap();
        assert_kind(Files::create(&path), io::ErrorKind::AlreadyExists);
        assert!(entries(&path).is_empty());
    }

    #[test]
    fn create_through_symlink_name_is_refused() {
        let dir = scratch();
        let target = dir.path().join("elsewhere");
        std::fs::create_dir(&target).unwrap();
        let link = dir.path().join("db");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert_kind(Files::create(&link), io::ErrorKind::AlreadyExists);
        assert!(entries(&target).is_empty());
    }

    #[test]
    fn invalid_paths_are_rejected() {
        for path in ["", "/", "..", "a/.."] {
            assert_kind(Files::create(Path::new(path)), io::ErrorKind::InvalidInput);
            assert_kind(
                Files::open(Path::new(path), false),
                io::ErrorKind::InvalidInput,
            );
        }
    }

    #[test]
    fn racing_creates_have_one_winner() {
        let dir = scratch();
        let path = Arc::new(dir.path().join("db"));
        let barrier = Arc::new(Barrier::new(8));
        let results: Vec<_> = (0..8)
            .map(|_| {
                let (path, barrier) = (Arc::clone(&path), Arc::clone(&barrier));
                thread::spawn(move || {
                    barrier.wait();
                    Files::create(&path).map(drop)
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        for result in results.into_iter().filter_map(Result::err) {
            assert_eq!(result.kind(), io::ErrorKind::AlreadyExists);
        }
    }

    #[test]
    fn open_never_creates() {
        let dir = scratch();
        let path = dir.path().join("db");
        assert_kind(Files::open(&path, false), io::ErrorKind::NotFound);
        assert!(!path.exists());

        std::fs::create_dir(&path).unwrap();
        assert_kind(Files::open(&path, false), io::ErrorKind::NotFound);
        assert!(entries(&path).is_empty());

        std::fs::write(path.join(DATA_FILE_NAME), b"").unwrap();
        assert_kind(Files::open(&path, false), io::ErrorKind::NotFound);
        assert_eq!(entries(&path), [DATA_FILE_NAME]);
    }

    #[test]
    fn open_of_a_file_is_refused() {
        let dir = scratch();
        let path = dir.path().join("db");
        std::fs::write(&path, b"").unwrap();
        assert!(Files::open(&path, false).is_err());
    }

    #[test]
    fn second_open_contends_until_drop() {
        let dir = scratch();
        let path = dir.path().join("db");
        let first = Files::create(&path).unwrap();
        assert_kind(Files::open(&path, false), io::ErrorKind::WouldBlock);
        drop(first);
        let second = Files::open(&path, false).unwrap();
        assert_kind(Files::open(&path, false), io::ErrorKind::WouldBlock);
        drop(second);
        Files::open(&path, false).unwrap();
    }

    #[test]
    fn contention_across_threads() {
        let dir = scratch();
        let path = dir.path().join("db");
        let _owner = Files::create(&path).unwrap();
        let result = thread::spawn(move || Files::open(&path, false).map(drop))
            .join()
            .unwrap();
        assert_kind(result, io::ErrorKind::WouldBlock);
    }

    #[test]
    fn aliases_contend() {
        let dir = scratch();
        let path = dir.path().join("db");
        let _owner = Files::create(&path).unwrap();

        let spelled = dir.path().join("db/../db/./");
        assert_kind(Files::open(&spelled, false), io::ErrorKind::WouldBlock);

        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert_kind(Files::open(&link, false), io::ErrorKind::WouldBlock);

        // A second directory whose internal files are hard links.
        let twin = dir.path().join("twin");
        std::fs::create_dir(&twin).unwrap();
        std::fs::hard_link(path.join(DATA_FILE_NAME), twin.join(DATA_FILE_NAME)).unwrap();
        std::fs::write(twin.join(LOG_FILE_NAME), b"").unwrap();
        assert_kind(Files::open(&twin, false), io::ErrorKind::WouldBlock);
    }

    #[test]
    fn symlinked_internal_file_is_refused() {
        let dir = scratch();
        let path = dir.path().join("db");
        drop(Files::create(&path).unwrap());
        let real = dir.path().join("real-wal");
        std::fs::rename(path.join(LOG_FILE_NAME), &real).unwrap();
        std::os::unix::fs::symlink(&real, path.join(LOG_FILE_NAME)).unwrap();
        let error = Files::open(&path, false).unwrap_err();
        assert_ne!(error.kind(), io::ErrorKind::WouldBlock);
        assert_ne!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn zero_fill_fallback_extends_with_zeros() {
        let dir = scratch();
        let path = dir.path().join("file");
        std::fs::write(&path, b"keep").unwrap();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let to = 4 + 3 * 64 * 1024 + 17;
        sys::zero_fill(&file, 4, to).unwrap();
        let contents = std::fs::read(&path).unwrap();
        assert_eq!(contents.len() as u64, to);
        assert_eq!(&contents[..4], b"keep");
        assert!(contents[4..].iter().all(|&byte| byte == 0));
        sys::zero_fill(&file, to, to).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), to);
    }

    /// The log's new space is written when it is reserved, so the first
    /// commit into a range needs no change of its extents. The data file's
    /// stays a reservation. Checked only where an unwritten range is known to
    /// be reported as a hole.
    #[test]
    #[cfg(target_os = "linux")]
    fn new_log_space_is_written_and_new_data_space_is_only_reserved() {
        use rustix::fs::{SeekFrom, fstatfs, seek};
        let dir = scratch();
        let files = Files::create(&dir.path().join("db")).unwrap();
        let size = 1 << 20;
        for file in [FileId::Data, FileId::Log] {
            files.grow(file, size).unwrap();
            files.sync(file).unwrap();
        }
        #[allow(clippy::unnecessary_cast)]
        let magic = fstatfs(&files.log.file).unwrap().f_type as u64;
        // ext4, XFS and tmpfs.
        if !matches!(magic, 0xef53 | 0x5846_5342 | 0x0102_1994) {
            return;
        }
        assert_eq!(seek(&files.log.file, SeekFrom::Data(0)).unwrap(), 0);
        assert_eq!(seek(&files.log.file, SeekFrom::Hole(0)).unwrap(), size);
        assert!(seek(&files.data.file, SeekFrom::Data(0)).is_err());
    }

    /// Only NTFS has every reservation written. Elsewhere the data file's
    /// growth must stay a reservation, which costs no writes.
    #[test]
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn only_ntfs_reservations_are_written() {
        // What `statfs` gives for a mounted `ntfs3` volume on Linux 7.0.
        assert!(sys::written_when_reserved(0x7366_746e));
        assert!(sys::written_when_reserved(0x5346_544e));
        let others = [
            ("ext4", 0xef53),
            ("XFS", 0x5846_5342),
            ("btrfs", 0x9123_683e),
            ("tmpfs", 0x0102_1994),
            ("overlay", 0x794c_7630),
            ("ZFS", 0x2fc1_2fc1),
            ("f2fs", 0xf2f5_2010),
            ("exFAT", 0x2011_bab0),
            ("FUSE", 0x6573_5546),
        ];
        for (name, magic) in others {
            assert!(!sys::written_when_reserved(magic), "{name}");
        }
    }

    #[test]
    fn non_regular_internal_file_is_refused() {
        let dir = scratch();
        let path = dir.path().join("db");
        drop(Files::create(&path).unwrap());
        std::fs::remove_file(path.join(LOG_FILE_NAME)).unwrap();
        std::fs::create_dir(path.join(LOG_FILE_NAME)).unwrap();
        assert!(Files::open(&path, false).is_err());
    }

    #[test]
    fn same_inode_for_both_files_is_refused() {
        let dir = scratch();
        let path = dir.path().join("db");
        drop(Files::create(&path).unwrap());
        std::fs::remove_file(path.join(LOG_FILE_NAME)).unwrap();
        std::fs::hard_link(path.join(DATA_FILE_NAME), path.join(LOG_FILE_NAME)).unwrap();
        assert_kind(Files::open(&path, false), io::ErrorKind::InvalidData);
    }

    #[test]
    fn grow_provisions_zeroed_space_and_never_shrinks() {
        let dir = scratch();
        let path = dir.path().join("db");
        let files = Files::create(&path).unwrap();
        let size = 1 << 20;
        files.grow(FileId::Data, size).unwrap();
        files.sync(FileId::Data).unwrap();
        assert_eq!(files.len(FileId::Data).unwrap(), size);
        assert_eq!(files.len(FileId::Log).unwrap(), 0);

        let metadata = std::fs::metadata(path.join(DATA_FILE_NAME)).unwrap();
        assert_eq!(metadata.len(), size);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            assert!(metadata.blocks() * 512 >= size, "space was not reserved");
        }

        let mut buf = vec![1u8; size as usize];
        files.read(FileId::Data, 0, &mut buf).unwrap();
        assert!(buf.iter().all(|&byte| byte == 0));

        files.grow(FileId::Data, 10).unwrap();
        files.grow(FileId::Data, size).unwrap();
        assert_eq!(files.len(FileId::Data).unwrap(), size);
        assert_eq!(
            std::fs::metadata(path.join(DATA_FILE_NAME)).unwrap().len(),
            size
        );

        files.grow(FileId::Log, 4097).unwrap();
        assert_eq!(files.len(FileId::Log).unwrap(), 4097);
        assert_kind(
            files.grow(FileId::Log, u64::MAX),
            io::ErrorKind::InvalidInput,
        );
        assert_eq!(files.len(FileId::Log).unwrap(), 4097);
    }

    #[test]
    fn exact_io_round_trips_and_files_are_distinct() {
        let dir = scratch();
        let path = dir.path().join("db");
        let files = Files::create(&path).unwrap();
        files.grow(FileId::Data, 8192).unwrap();
        files.grow(FileId::Log, 8192).unwrap();

        files.write(FileId::Data, 4090, b"across-a-page").unwrap();
        files.write(FileId::Log, 4090, b"log-bytes----").unwrap();
        files.write(FileId::Data, 8192 - 3, b"end").unwrap();
        files.write(FileId::Data, 8192, b"").unwrap();

        let mut buf = [0u8; 13];
        files.read(FileId::Data, 4090, &mut buf).unwrap();
        assert_eq!(&buf, b"across-a-page");
        files.read(FileId::Log, 4090, &mut buf).unwrap();
        assert_eq!(&buf, b"log-bytes----");
        let mut end = [0u8; 3];
        files.read(FileId::Data, 8192 - 3, &mut end).unwrap();
        assert_eq!(&end, b"end");
        files.read(FileId::Data, 8192, &mut []).unwrap();

        files.sync(FileId::Data).unwrap();
        files.sync(FileId::Log).unwrap();
        drop(files);

        let files = Files::open(&path, false).unwrap();
        assert_eq!(files.len(FileId::Data).unwrap(), 8192);
        files.read(FileId::Data, 4090, &mut buf).unwrap();
        assert_eq!(&buf, b"across-a-page");
    }

    #[test]
    #[cfg(all(
        target_os = "linux",
        target_pointer_width = "64",
        any(target_env = "gnu", target_env = "musl")
    ))]
    fn writeback_only_covers_existing_data() -> io::Result<()> {
        let dir = scratch();
        let files = Files::create(&dir.path().join("db"))?;
        let data = FileId::Data;
        files.grow(data, 3 * 4096)?;
        files.sync(data)?;
        files.write(data, 8192, &[42; 4096])?;
        files.start_writeback(8192, 4096)?;
        files.start_writeback(8192, 0)?;
        assert_kind(
            files.start_writeback(8192, 4097),
            io::ErrorKind::InvalidInput,
        );
        assert_kind(
            files.start_writeback(u64::MAX, 1),
            io::ErrorKind::InvalidInput,
        );
        files.sync_contents(data)?;
        let mut read = [0; 4096];
        files.read(data, 8192, &mut read)?;
        assert_eq!(read, [42; 4096]);
        assert_eq!(files.len(data)?, 3 * 4096);
        assert_eq!(files.len(FileId::Log)?, 0);
        Ok(())
    }

    #[test]
    fn out_of_range_access_is_rejected_without_extending() {
        let dir = scratch();
        let path = dir.path().join("db");
        let files = Files::create(&path).unwrap();
        files.grow(FileId::Data, 100).unwrap();

        assert_kind(
            files.write(FileId::Data, 98, b"abc"),
            io::ErrorKind::InvalidInput,
        );
        assert_kind(
            files.write(FileId::Data, 101, b""),
            io::ErrorKind::InvalidInput,
        );
        assert_kind(
            files.write(FileId::Log, 0, b"a"),
            io::ErrorKind::InvalidInput,
        );
        assert_kind(
            files.read(FileId::Data, 98, &mut [0; 3]),
            io::ErrorKind::UnexpectedEof,
        );
        assert_kind(
            files.write(FileId::Data, u64::MAX, b"a"),
            io::ErrorKind::InvalidInput,
        );
        assert_kind(
            files.read(FileId::Data, u64::MAX, &mut [0; 1]),
            io::ErrorKind::InvalidInput,
        );

        assert_eq!(files.len(FileId::Data).unwrap(), 100);
        assert_eq!(
            std::fs::metadata(path.join(DATA_FILE_NAME)).unwrap().len(),
            100
        );
        assert_eq!(
            std::fs::metadata(path.join(LOG_FILE_NAME)).unwrap().len(),
            0
        );
        // Validation errors do not poison the instance.
        files.write(FileId::Data, 0, b"ok").unwrap();
        files.sync(FileId::Data).unwrap();
    }

    #[test]
    fn poisoned_instance_refuses_everything() {
        let dir = scratch();
        let files = Files::create(&dir.path().join("db")).unwrap();
        files.grow(FileId::Data, 10).unwrap();
        files.poison();
        assert!(files.read(FileId::Data, 0, &mut [0; 1]).is_err());
        assert!(files.write(FileId::Data, 0, b"a").is_err());
        assert!(files.grow(FileId::Data, 20).is_err());
        assert!(files.sync(FileId::Data).is_err());
        assert_eq!(files.len(FileId::Data).unwrap(), 10);
    }

    #[cfg(unix)]
    fn unverified<T: fmt::Debug>(result: io::Result<T>) {
        let error = result.unwrap_err();
        assert!(
            error.get_ref().is_some_and(|e| e.is::<Unverified>()),
            "{error:?}"
        );
    }

    #[cfg(unix)]
    fn identity(path: &Path) -> (u64, u64) {
        use std::os::unix::fs::MetadataExt;
        let stat = std::fs::metadata(path.join(DATA_FILE_NAME)).unwrap();
        (stat.dev(), stat.ino())
    }

    #[cfg(unix)]
    const NOTED: [&str; 3] = [DATA_FILE_NAME, FAILURE_FILE_NAME, LOG_FILE_NAME];

    #[test]
    #[cfg(unix)]
    fn a_failure_is_noted_and_refuses_the_next_open_until_accepted() {
        let dir = scratch();
        let path = dir.path().join("db");
        let files = Files::create(&path).unwrap();
        files.grow(FileId::Data, 10).unwrap();
        files.poison();
        assert_eq!(entries(&path), NOTED);
        let note = std::fs::read(path.join(FAILURE_FILE_NAME)).unwrap();
        // Later failures of the same instance leave the first note alone.
        std::fs::write(path.join(FAILURE_FILE_NAME), b"").unwrap();
        files.poison();
        assert!(
            std::fs::read(path.join(FAILURE_FILE_NAME))
                .unwrap()
                .is_empty()
        );
        std::fs::write(path.join(FAILURE_FILE_NAME), &note).unwrap();
        drop(files);

        for _ in 0..2 {
            unverified(Files::open(&path, false));
            assert_eq!(entries(&path), NOTED);
        }
        drop(Files::open(&path, true).unwrap());
        assert_eq!(entries(&path), [DATA_FILE_NAME, LOG_FILE_NAME]);
        drop(Files::open(&path, false).unwrap());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn an_archive_checks_a_failure_note_and_leaves_it() {
        let dir = scratch();
        let path = dir.path().join("db");
        let files = Files::create(&path).unwrap();
        files.poison();
        drop(files);
        unverified(Files::archive(&path, false));
        drop(Files::archive(&path, true).unwrap());
        assert_eq!(entries(&path), NOTED);
        unverified(Files::archive(&path, false));
    }

    #[test]
    #[cfg(unix)]
    fn a_failure_note_about_other_files_is_stale() {
        let dir = scratch();
        let path = dir.path().join("db");
        let files = Files::create(&path).unwrap();
        files.grow(FileId::Data, 4).unwrap();
        files.write(FileId::Data, 0, b"kept").unwrap();
        files.poison();
        drop(files);

        // A copy holds new files. Nothing the system still caches for the
        // failed ones can reach it.
        let copy = dir.path().join("copy");
        std::fs::create_dir(&copy).unwrap();
        for name in NOTED {
            std::fs::copy(path.join(name), copy.join(name)).unwrap();
        }
        drop(Files::open(&copy, false).unwrap());
        assert_eq!(entries(&copy), [DATA_FILE_NAME, LOG_FILE_NAME]);
        unverified(Files::open(&path, false));
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_failure_note_from_another_boot_is_stale() {
        let dir = scratch();
        let path = dir.path().join("db");
        drop(Files::create(&path).unwrap());
        let (device, inode) = identity(&path);
        let current = boot_id().expect("boot identifier");

        let earlier = failure_note(Some("00000000-0000-0000-0000-000000000000"), device, inode);
        std::fs::write(path.join(FAILURE_FILE_NAME), earlier).unwrap();
        drop(Files::open(&path, false).unwrap());
        assert_eq!(entries(&path), [DATA_FILE_NAME, LOG_FILE_NAME]);

        let same = failure_note(Some(&current), device, inode);
        std::fs::write(path.join(FAILURE_FILE_NAME), same).unwrap();
        unverified(Files::open(&path, false));
    }

    #[test]
    #[cfg(unix)]
    fn a_failure_note_that_cannot_be_read_in_full_still_applies() {
        let dir = scratch();
        let path = dir.path().join("db");
        drop(Files::create(&path).unwrap());
        let (device, inode) = identity(&path);
        let whole = failure_note(None, device, inode);
        // Another boot, so only a cut can make these apply.
        let earlier = failure_note(Some("earlier"), device, inode);
        let (boot, data) = (
            earlier.find("\nboot ").unwrap(),
            earlier.find("\ndata ").unwrap(),
        );
        let notes: [&[u8]; 8] = [
            b"",
            b"\xff\xfe not text",
            &earlier.as_bytes()[..boot],
            &earlier.as_bytes()[..boot + 8],
            &earlier.as_bytes()[..data],
            // Fewer digits would name another file.
            &earlier.as_bytes()[..earlier.len() - 2],
            &earlier.as_bytes()[..earlier.len() - 1],
            // A boot that was never identified cannot be told from this one.
            whole.as_bytes(),
        ];
        for note in notes {
            std::fs::write(path.join(FAILURE_FILE_NAME), note).unwrap();
            unverified(Files::open(&path, false));
            assert_eq!(entries(&path), NOTED);
        }
        drop(Files::open(&path, true).unwrap());
        assert_eq!(entries(&path), [DATA_FILE_NAME, LOG_FILE_NAME]);
    }

    #[test]
    #[cfg(unix)]
    fn failure_note_matching() {
        let note = failure_note(Some("a"), 7, 9);
        assert!(failure_applies(&note, Some("a"), 7, 9));
        assert!(failure_applies(&note, None, 7, 9));
        assert!(!failure_applies(&note, Some("b"), 7, 9));
        assert!(!failure_applies(&note, Some("a"), 7, 8));
        assert!(!failure_applies(&note, Some("a"), 6, 9));
        // Digits must match as written: `7 9` is not a prefix match of `7 90`.
        assert!(!failure_applies(
            &failure_note(Some("a"), 7, 90),
            Some("a"),
            7,
            9
        ));
        let unknown = failure_note(None, 7, 9);
        assert!(failure_applies(&unknown, Some("a"), 7, 9));
        assert!(!failure_applies(&unknown, Some("a"), 7, 8));
        // A cut note applies whatever the part that is left says.
        let other = failure_note(Some("b"), 7, 90);
        assert!(!failure_applies(&other, Some("a"), 7, 9));
        for cut in 0..other.len() {
            assert!(failure_applies(&other[..cut], Some("a"), 7, 9), "{cut}");
        }
    }

    #[test]
    fn concurrent_disjoint_io() {
        const THREADS: u64 = 8;
        const BLOCK: u64 = 4096;
        const ROUNDS: u64 = 64;
        let dir = scratch();
        let files = Arc::new(Files::create(&dir.path().join("db")).unwrap());
        files.grow(FileId::Data, THREADS * ROUNDS * BLOCK).unwrap();
        files.grow(FileId::Log, THREADS * ROUNDS * BLOCK).unwrap();

        let workers: Vec<_> = (0..THREADS)
            .map(|thread| {
                let files = Arc::clone(&files);
                thread::spawn(move || {
                    for round in 0..ROUNDS {
                        let offset = (round * THREADS + thread) * BLOCK;
                        let fill = (thread * ROUNDS + round) as u8;
                        let file = if round % 2 == 0 {
                            FileId::Data
                        } else {
                            FileId::Log
                        };
                        files.write(file, offset, &[fill; BLOCK as usize]).unwrap();
                        let mut back = [0u8; BLOCK as usize];
                        files.read(file, offset, &mut back).unwrap();
                        assert!(back.iter().all(|&byte| byte == fill));
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }
        files.sync(FileId::Data).unwrap();
        files.sync(FileId::Log).unwrap();

        for thread in 0..THREADS {
            for round in 0..ROUNDS {
                let offset = (round * THREADS + thread) * BLOCK;
                let fill = (thread * ROUNDS + round) as u8;
                let file = if round % 2 == 0 {
                    FileId::Data
                } else {
                    FileId::Log
                };
                let mut back = [0u8; BLOCK as usize];
                files.read(file, offset, &mut back).unwrap();
                assert!(back.iter().all(|&byte| byte == fill));
            }
        }
    }

    fn helper_test_name() -> String {
        let module = module_path!();
        let module = module.split_once("::").map_or(module, |(_, rest)| rest);
        format!("{module}::cross_process_open_helper")
    }

    fn open_in_child(path: &Path) -> i32 {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &helper_test_name(),
                "--ignored",
                "--test-threads=1",
            ])
            .env(HELPER_ENV, path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .code()
            .unwrap()
    }

    #[test]
    #[ignore = "helper run in a child process by cross_process_contention"]
    fn cross_process_open_helper() {
        let Some(path) = std::env::var_os(HELPER_ENV) else {
            return;
        };
        match Files::open(&PathBuf::from(path), false) {
            Ok(_) => std::process::exit(0),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                std::process::exit(HELPER_CONTENDED)
            }
            Err(_) => std::process::exit(1),
        }
    }

    #[test]
    fn cross_process_contention() {
        let _spawn = SPAWN
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let dir = temp_dir();
        let path = dir.path().join("db");
        let owner = Files::create(&path).unwrap();
        assert_eq!(open_in_child(&path), HELPER_CONTENDED);
        drop(owner);
        assert_eq!(open_in_child(&path), 0);
    }
}
