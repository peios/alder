//! Benchmark-only WiredTiger 3.2 reference engine for the Alder harness.
//!
//! One row-store table with raw byte keys and values, compared bytewise.
//! Every transaction runs at snapshot isolation on a pooled session that
//! owns one reused cursor. The log is enabled; durable commits sync it with
//! `fsync`, weak commits do not wait for it. Only [`Database::drain`] and
//! closing take checkpoints.
//!
//! WiredTiger reports a write-write conflict from the failing `put` or
//! `remove`, which cannot return an error through the harness interface.
//! The adapter unwinds out of the callback with a private payload, rolls
//! back and reports `false`, so a callback never continues after a failed
//! operation and never sees an invented value. This requires `panic=unwind`.
//! A rollback inside [`Database::read`] has no retry path and panics.
//!
//! Snapshot isolation only detects write-write conflicts. It suffices for
//! the harness rename because each transaction writes every key it reads.
//! A conflicting update aborts at once rather than waiting, so two writers
//! touching shared keys in different orders can both abort and retry.
//!
//! Environment: Linux, WiredTiger 3.2 (validated with Ubuntu's 3.2.1).
//! Build with `ALDER_WT_PREFIX` naming a prefix with `include/wiredtiger.h`
//! and `lib[/x86_64-linux-gnu]/libwiredtiger.a`; the library is linked
//! statically, so no `LD_LIBRARY_PATH` is needed. `path` is a directory.
//! The configuration ignores `WIREDTIGER_CONFIG`, writes no base config
//! file, uses stock page, eviction and compression settings, preallocates
//! log files and has no dirty budget separate from `cache`.
use std::cell::Cell;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::os::unix::ffi::OsStrExt;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::Path;
use std::ptr::{null, null_mut};
use std::sync::Mutex;

#[cfg(test)]
mod tests;

#[cfg(not(panic = "unwind"))]
compile_error!("WiredTiger write conflicts need panic=unwind");

const ROLLBACK: c_int = -31800;
const NOTFOUND: c_int = -31803;
const TABLE: &CStr = c"table:directory";
/// Room for every slot, as many spares as the harness has clients (256),
/// nested transactions and WiredTiger's internal threads.
const SESSIONS: usize = 1024;

#[repr(C)]
struct Conn([u8; 0]);
#[repr(C)]
struct Session([u8; 0]);
#[repr(C)]
struct Cursor([u8; 0]);

// Implemented in src/shim.c and libwiredtiger. All pointer arguments must
// be valid for the duration of the call; data returned through out
// pointers is valid until the next call on the same cursor.
unsafe extern "C" {
    fn wiredtiger_version(major: *mut c_int, minor: *mut c_int, patch: *mut c_int)
    -> *const c_char;
    fn wiredtiger_strerror(error: c_int) -> *const c_char;
    fn wtb_open(home: *const c_char, config: *const c_char, out: *mut *mut Conn) -> c_int;
    fn wtb_close(conn: *mut Conn) -> c_int;
    fn wtb_create(conn: *mut Conn, uri: *const c_char, config: *const c_char) -> c_int;
    fn wtb_session(
        conn: *mut Conn,
        uri: *const c_char,
        s: *mut *mut Session,
        c: *mut *mut Cursor,
    ) -> c_int;
    fn wtb_begin(s: *mut Session) -> c_int;
    fn wtb_commit(s: *mut Session, durable: c_int) -> c_int;
    fn wtb_rollback(s: *mut Session) -> c_int;
    fn wtb_reset(c: *mut Cursor) -> c_int;
    fn wtb_get(
        c: *mut Cursor,
        k: *const c_void,
        kn: usize,
        v: *mut *const c_void,
        vn: *mut usize,
    ) -> c_int;
    fn wtb_put(c: *mut Cursor, k: *const c_void, kn: usize, v: *const c_void, vn: usize) -> c_int;
    fn wtb_remove(c: *mut Cursor, k: *const c_void, kn: usize) -> c_int;
    fn wtb_seek(c: *mut Cursor, k: *const c_void, kn: usize) -> c_int;
    fn wtb_next(c: *mut Cursor) -> c_int;
    fn wtb_current(
        c: *mut Cursor,
        k: *mut *const c_void,
        kn: *mut usize,
        v: *mut *const c_void,
        vn: *mut usize,
    ) -> c_int;
    fn wtb_log_flush(s: *mut Session) -> c_int;
    fn wtb_checkpoint(s: *mut Session) -> c_int;
    fn wtb_compact(s: *mut Session, uri: *const c_char) -> c_int;
    #[cfg(test)]
    fn wtb_log_syncs(s: *mut Session, out: *mut i64) -> c_int;
}

fn fail(what: &str, code: c_int) -> ! {
    // SAFETY: WiredTiger returns a static NUL-terminated message for any
    // code; unknown codes use a buffer we only read before the next call.
    let text = unsafe { CStr::from_ptr(wiredtiger_strerror(code)) };
    panic!(
        "WiredTiger {what} failed: {} ({code})",
        text.to_string_lossy()
    )
}

fn check(what: &str, code: c_int) {
    if code != 0 {
        fail(what, code)
    }
}

/// Borrows `n` bytes WiredTiger lent us.
///
/// # Safety
/// When `n` is non-zero, `p` must be valid for reads of `n` bytes.
unsafe fn borrow<'a>(p: *const c_void, n: usize) -> &'a [u8] {
    if n == 0 {
        return &[];
    }
    // SAFETY: guaranteed by the caller; zero lengths never reach here, so
    // a null pointer is never turned into a slice.
    unsafe { std::slice::from_raw_parts(p.cast(), n) }
}

/// Unwind payload for a transaction WiredTiger has rolled back.
struct Retry;

fn retry() -> ! {
    // Skips the panic hook; caught in `Database::write`.
    resume_unwind(Box::new(Retry))
}

/// A session with one open cursor on the table. Used by one thread at a
/// time: it is moved out of its slot for the whole transaction.
struct Handle {
    session: *mut Session,
    cursor: *mut Cursor,
    active: Cell<bool>,
    doomed: Cell<bool>,
}

type Row = (Vec<u8>, Vec<u8>);

impl Handle {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, c_int> {
        let (mut v, mut n) = (null(), 0);
        // SAFETY: the cursor is live and exclusively ours; the key outlives
        // the call and WiredTiger copies it. On success v/n describe a
        // value valid until the next cursor call, which we copy at once.
        match unsafe { wtb_get(self.cursor, key.as_ptr().cast(), key.len(), &mut v, &mut n) } {
            0 => Ok(Some(unsafe { borrow(v, n) }.to_vec())),
            NOTFOUND => Ok(None),
            code => Err(code),
        }
    }

    fn scan(&self, start: &[u8], end: &[u8], rows: usize, keys: bool) -> Result<Vec<Row>, c_int> {
        let mut out = Vec::new();
        // SAFETY: as in `get`; borrowed key and value bytes are copied
        // before the cursor moves again.
        let mut code = unsafe { wtb_seek(self.cursor, start.as_ptr().cast(), start.len()) };
        while rows > out.len() {
            match code {
                0 => (),
                NOTFOUND => break,
                code => return Err(code),
            }
            let (mut k, mut kn, mut v, mut vn) = (null(), 0, null(), 0);
            let value = if keys { null_mut() } else { &raw mut v };
            code = unsafe { wtb_current(self.cursor, &mut k, &mut kn, value, &mut vn) };
            if code != 0 {
                return Err(code);
            }
            let key = unsafe { borrow(k, kn) };
            if key >= end {
                break;
            }
            let value = if keys {
                Vec::new()
            } else {
                unsafe { borrow(v, vn) }.to_vec()
            };
            out.push((key.to_vec(), value));
            if out.len() < rows {
                code = unsafe { wtb_next(self.cursor) };
            }
        }
        // Release the page this cursor pins. SAFETY: live cursor.
        check("cursor reset", unsafe { wtb_reset(self.cursor) });
        Ok(out)
    }

    /// Ends any transaction this handle still has open.
    fn rollback(&self) {
        if self.active.replace(false) {
            // SAFETY: live session and cursor, open transaction.
            check("cursor reset", unsafe { wtb_reset(self.cursor) });
            check("rollback", unsafe { wtb_rollback(self.session) });
        }
        self.doomed.set(false);
    }
}

/// A WiredTiger connection with reusable sessions. Each thread prefers its
/// own slot, so workers keep their session without sharing a lock. Spare
/// sessions, from collisions or nested transactions, go to `spare`.
pub struct Database {
    conn: *mut Conn,
    slots: Box<[Slot]>,
    spare: Mutex<Vec<Handle>>,
}

#[repr(align(128))]
struct Slot(Mutex<Option<Handle>>);

/// Slots are sized for the harness's 256 clients plus the main thread.
const SLOTS: usize = 260;

fn slot_index() -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local!(static INDEX: usize = NEXT.fetch_add(1, Ordering::Relaxed) % SLOTS);
    INDEX.with(|i| *i)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    // Handles are always consistent between operations.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

// SAFETY: WT_CONNECTION is thread-safe. A WT_SESSION may migrate between
// threads but must not be used concurrently; each handle is owned
// by exactly one lease while in use, and `Read`/`Write` borrow a handle
// so they are neither `Send` nor `Sync`.
unsafe impl Send for Database {}
unsafe impl Sync for Database {}

/// Returns its handle for reuse, rolling back anything left open.
struct Lease<'a> {
    db: &'a Database,
    handle: Option<Handle>,
}

impl Lease<'_> {
    fn handle(&self) -> &Handle {
        self.handle.as_ref().unwrap()
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let handle = self.handle.take().unwrap();
        if handle.active.get() && std::thread::panicking() {
            // A second panic here would abort; leave a failed rollback's
            // session to be closed with the connection.
            if catch_unwind(AssertUnwindSafe(|| handle.rollback())).is_err() {
                return;
            }
        }
        handle.rollback();
        let mut slot = lock(&self.db.slots[slot_index()].0);
        if slot.is_none() {
            *slot = Some(handle);
        } else {
            drop(slot);
            lock(&self.db.spare).push(handle);
        }
    }
}

impl Database {
    /// Opens `path` as a WiredTiger home directory, creating it if asked.
    /// `cache` is WiredTiger's `cache_size` in bytes (minimum 1 MiB).
    pub fn start(path: &Path, create: bool, cache: usize) -> Self {
        let (mut major, mut minor, mut patch) = (0, 0, 0);
        // SAFETY: valid out pointers; the result is a static string.
        unsafe { wiredtiger_version(&mut major, &mut minor, &mut patch) };
        assert_eq!(
            (major, minor),
            (3, 2),
            "adapter validated against 3.2 only, got {patch}"
        );
        let mut config = format!(
            "cache_size={cache},session_max={SESSIONS},use_environment=false,config_base=false,\
             log=(enabled=true),transaction_sync=(enabled=false,method=fsync)"
        );
        if create {
            std::fs::create_dir_all(path).unwrap();
            config += ",create,exclusive";
        }
        if cfg!(test) {
            config += ",statistics=(fast)";
        }
        let home = CString::new(path.as_os_str().as_bytes()).unwrap();
        let config = CString::new(config).unwrap();
        let mut conn = null_mut();
        // SAFETY: NUL-terminated strings and a valid out pointer.
        check("open", unsafe {
            wtb_open(home.as_ptr(), config.as_ptr(), &mut conn)
        });
        let db = Self {
            conn,
            slots: (0..SLOTS).map(|_| Slot(Mutex::new(None))).collect(),
            spare: Mutex::new(Vec::new()),
        };
        if create {
            let format = c"key_format=u,value_format=u";
            // SAFETY: live connection, NUL-terminated strings.
            check("create", unsafe {
                wtb_create(conn, TABLE.as_ptr(), format.as_ptr())
            });
        }
        db
    }

    fn lease(&self) -> Lease<'_> {
        let own = lock(&self.slots[slot_index()].0).take();
        let handle = own.or_else(|| lock(&self.spare).pop()).unwrap_or_else(|| {
            let (mut session, mut cursor) = (null_mut(), null_mut());
            // SAFETY: live connection and valid out pointers. The session
            // and cursor stay valid until the connection closes.
            let code = unsafe { wtb_session(self.conn, TABLE.as_ptr(), &mut session, &mut cursor) };
            check("open session", code);
            Handle {
                session,
                cursor,
                active: Cell::new(false),
                doomed: Cell::new(false),
            }
        });
        Lease {
            db: self,
            handle: Some(handle),
        }
    }

    fn begin(&self) -> Lease<'_> {
        let lease = self.lease();
        let handle = lease.handle();
        // SAFETY: live session with no open transaction.
        check("begin", unsafe { wtb_begin(handle.session) });
        handle.active.set(true);
        lease
    }

    /// Runs `f` against one snapshot. Panics if WiredTiger rolls the
    /// snapshot back, since the callback cannot be repeated.
    pub fn read<T>(&self, f: impl FnOnce(&Read<'_>) -> T) -> T {
        let lease = self.begin();
        f(&Read(lease.handle()))
    }

    /// Runs `f` in a snapshot transaction and commits it. False means
    /// WiredTiger rolled the transaction back, usually for a write
    /// conflict, and the caller must repeat it from a fresh snapshot.
    pub fn write(&self, durable: bool, f: impl FnOnce(&mut Write<'_>)) -> bool {
        let lease = self.begin();
        let handle = lease.handle();
        match catch_unwind(AssertUnwindSafe(|| f(&mut Write(handle)))) {
            Ok(()) if !handle.doomed.get() => (),
            Ok(()) => return false,
            Err(p) if p.is::<Retry>() => return false,
            Err(p) => resume_unwind(p),
        }
        // SAFETY: live session and cursor, open transaction. A failed
        // commit has rolled the transaction back.
        check("cursor reset", unsafe { wtb_reset(handle.cursor) });
        handle.active.set(false);
        match unsafe { wtb_commit(handle.session, durable.into()) } {
            0 => true,
            ROLLBACK => false,
            code => fail("commit", code),
        }
    }

    /// Syncs the log and takes a checkpoint, compacting first if asked.
    /// A checkpoint is durable whatever `durable` says.
    pub fn drain(&self, _durable: bool, compact: bool) {
        let lease = self.lease();
        let session = lease.handle().session;
        // SAFETY: live session with no open transaction.
        check("log flush", unsafe { wtb_log_flush(session) });
        if compact {
            check("compact", unsafe { wtb_compact(session, TABLE.as_ptr()) });
        }
        check("checkpoint", unsafe { wtb_checkpoint(session) });
    }

    #[cfg(test)]
    fn log_syncs(&self) -> i64 {
        let lease = self.lease();
        let mut n = 0;
        // SAFETY: live session; statistics are enabled under test.
        check("statistics", unsafe {
            wtb_log_syncs(lease.handle().session, &mut n)
        });
        n
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        // No lease can outlive `&self`, so every handle is pooled.
        // Forgetting one makes no WiredTiger call; closing the connection
        // closes their sessions and checkpoints.
        for slot in &mut self.slots {
            slot.0.get_mut().unwrap_or_else(|e| e.into_inner()).take();
        }
        self.spare
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        // SAFETY: live connection, closed exactly once.
        let code = unsafe { wtb_close(self.conn) };
        if !std::thread::panicking() {
            check("close", code);
        }
    }
}

/// A snapshot. Rows are copied out.
pub struct Read<'a>(&'a Handle);

impl Read<'_> {
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.0.get(key).unwrap_or_else(|code| read_failed(code))
    }

    /// At most `rows` rows with `start <= key < end`, in key order. When
    /// `keys` is true values are left empty and not read.
    pub fn scan(&self, start: &[u8], end: &[u8], rows: usize, keys: bool) -> Vec<Row> {
        self.0
            .scan(start, end, rows, keys)
            .unwrap_or_else(|code| read_failed(code))
    }
}

fn read_failed(code: c_int) -> ! {
    if code == ROLLBACK {
        panic!("WiredTiger rolled back a read snapshot, which the read interface cannot retry");
    }
    fail("read", code)
}

/// A write transaction. Every operation sees the transaction's snapshot
/// and its own earlier writes.
pub struct Write<'a>(&'a Handle);

impl Write<'_> {
    fn check<T>(&self, result: Result<T, c_int>, what: &str) -> T {
        match result {
            Ok(v) => v,
            Err(ROLLBACK) => {
                self.0.doomed.set(true);
                retry()
            }
            Err(code) => fail(what, code),
        }
    }

    fn live(&self) {
        // Refuse to continue if the callback caught our unwind.
        if self.0.doomed.get() {
            retry()
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.live();
        self.check(self.0.get(key), "read")
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        self.live();
        // SAFETY: live cursor; WiredTiger copies both buffers.
        let code = unsafe {
            wtb_put(
                self.0.cursor,
                key.as_ptr().cast(),
                key.len(),
                value.as_ptr().cast(),
                value.len(),
            )
        };
        self.check(if code == 0 { Ok(()) } else { Err(code) }, "put")
    }

    pub fn remove(&mut self, key: &[u8]) {
        self.live();
        // SAFETY: live cursor; WiredTiger copies the key.
        let code = unsafe { wtb_remove(self.0.cursor, key.as_ptr().cast(), key.len()) };
        // With overwrite=true a missing key succeeds, but accept NOTFOUND.
        self.check(
            if code == 0 || code == NOTFOUND {
                Ok(())
            } else {
                Err(code)
            },
            "remove",
        )
    }
}
