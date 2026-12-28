//! The two UD qualification sizes are explicit release tests. Temporary
//! databases live on the workspace filesystem and are removed on success.
use alder::{Database, Durability, MaintenanceOptions, Options, Scan, Stamp};
use std::path::Path;
use std::time::Instant;

const BATCH: usize = 4096;
const GROUP: [u8; 16] = [0x71; 16];

// An ordered identifier stream. Both logical directions are presented in
// key order, modelling an administrator consuming a sorted before/after set.
fn pair(i: usize) -> ([u8; 32], [u8; 32]) {
    let mut member = [0; 16];
    member[..8].copy_from_slice(&(i as u64).to_be_bytes());
    member[8..].copy_from_slice(&(i as u64).wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
    let mut a = [0; 32];
    a[..16].copy_from_slice(&GROUP);
    a[16..].copy_from_slice(&member);
    let mut b = [0; 32];
    b[..16].copy_from_slice(&member);
    b[16..].copy_from_slice(&GROUP);
    (a, b)
}

fn verify(db: &Database, n: usize, start: usize, note: &[u8]) {
    let r = db.read_durable().unwrap();
    for (i, name) in ["members", "groups"].into_iter().enumerate() {
        let store = r.store(name).unwrap();
        let mut rows = r.cursor(&store, Scan::all()).unwrap();
        for expected in start..start + n {
            let (k, v) = rows.next().unwrap().unwrap();
            let pair = pair(expected);
            assert_eq!(k, if i == 0 { pair.0 } else { pair.1 });
            assert!(v.is_empty());
        }
        assert!(rows.next().is_none());
    }
    let journal = r.store("changes").unwrap();
    let (key, body) = r.seek(&journal, Scan::all().reverse()).unwrap().unwrap();
    assert_eq!(body, note);
    assert_eq!(Stamp::decode(&key).unwrap().sequence(), r.sequence());
}

fn replace(db: &Database, n: usize, initial: bool, shuffled: bool) {
    let held = db.read_durable().unwrap();
    let position = held.durable_position().unwrap();
    let members = held.store("members").unwrap();
    let groups = held.store("groups").unwrap();
    let journal = held.store("changes").unwrap();
    let mut options = MaintenanceOptions::default();
    options.expected = Some(position);
    let mut tx = db.maintenance(options).unwrap();
    let start = Instant::now();
    let mut high = 0;
    let mut charge = 0;
    let mut order: Vec<usize> = if shuffled {
        (0..n).collect()
    } else {
        Vec::new()
    };
    if shuffled {
        let mut seed = 0xabc70965u64;
        for i in (1..n).rev() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            order.swap(i, ((seed >> 16) as usize) % (i + 1));
        }
    }
    let stream = (0..n).map(|idx| if shuffled { order[idx] } else { idx });
    for (idx, i) in stream.enumerate() {
        if !initial {
            let (a, b) = pair(i);
            tx.remove(&members, a).unwrap();
            tx.remove(&groups, b).unwrap();
        }
        let (a, b) = pair(if initial { i } else { n + i });
        tx.put(&members, a, []).unwrap();
        tx.put(&groups, b, []).unwrap();
        if (idx + 1).is_multiple_of(BATCH) || idx + 1 == n {
            charge = charge.max(tx.staged_bytes());
            tx.stage().unwrap();
            high = high.max(tx.scratch_bytes());
            assert!(tx.contains_key(&members, a).unwrap());
            assert!(tx.contains_key(&groups, b).unwrap());
            assert!(!held.contains_key(&members, a).unwrap());
            assert!(!held.contains_key(&groups, b).unwrap());
            if !initial {
                assert!(!tx.contains_key(&members, pair(i).0).unwrap());
                assert!(held.contains_key(&members, pair(i).0).unwrap());
            }
        }
    }
    let message = if initial { "created" } else { "replaced" };
    let ordinal = tx.append(&journal, message).unwrap();
    tx.stage().unwrap();
    let count = tx.staged_edits();
    assert_eq!(count, n as u64 * if initial { 2 } else { 4 } + 1);
    let stamp = tx.publish().unwrap();
    let kept = held.contains_key(&members, pair(0).0).unwrap();
    assert_eq!(kept, !initial);
    drop(held);
    assert_eq!(stamp.sequence(), position.sequence() + 1);
    assert_eq!(stamp.durability(), Durability::Durable);
    let r = db.read_durable().unwrap();
    let entries = r
        .since(&journal, position)
        .unwrap()
        .collect::<alder::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        entries,
        vec![(
            stamp.stamp(ordinal).unwrap().encode().to_vec(),
            message.as_bytes().to_vec()
        )]
    );
    let stats = db.stats();
    assert_eq!(stats.staging_bytes, 0);
    eprintln!(
        "{message} n={n} edits={count} elapsed_ms={} max_stage_charge={charge} max_live_scratch={high} data_bytes={} log_bytes={} live_pages={} cache={} bitmap={}",
        start.elapsed().as_millis(),
        stats.data_file_bytes,
        stats.log_file_bytes,
        stats.live_pages,
        stats.cache_bytes,
        stats.allocator_bytes
    );
}

/// Where the two 4096-byte copies of a file's header start.
#[cfg(target_os = "linux")]
const COPIES: [u64; 2] = [0, alder::FILE_HEADER_BYTES / 2];

/// Both copies of a file's header, the first followed by the second.
#[cfg(target_os = "linux")]
fn headers(path: &Path, name: &str) -> [u8; 8192] {
    use std::os::unix::fs::FileExt;
    let file = std::fs::File::open(path.join(name)).unwrap();
    let mut bytes = [0; 8192];
    for (copy, at) in bytes.chunks_exact_mut(4096).zip(COPIES) {
        file.read_exact_at(copy, at).unwrap();
    }
    bytes
}

/// Put back both copies of a header as [headers] returned them.
#[cfg(target_os = "linux")]
fn overwrite(path: &Path, name: &str, bytes: &[u8; 8192]) {
    use std::os::unix::fs::FileExt;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(path.join(name))
        .unwrap();
    for (copy, at) in bytes.chunks_exact(4096).zip(COPIES) {
        file.write_all_at(copy, at).unwrap();
    }
    file.sync_all().unwrap();
}

// Reconstruct the durable states around the root switch on this disposable
// database only. No data pages have been reused since the old anchor was live.
// The small simulator separately covers torn writes before the data barrier.
//
// The publication records its sequence in the log header that it writes
// last, after both data headers. An interruption before then leaves that
// header absent or torn, which destroying it reproduces. With it intact,
// old data headers are damage and not an interruption: the database must
// refuse them instead of returning to the earlier state.
#[cfg(target_os = "linux")]
fn interrupted_switch(path: &Path, options: &Options, n: usize, old: [u8; 8192]) {
    let new = headers(path, "data.alder");
    let log = headers(path, "wal.alder");
    assert_ne!(old, new);
    for cut in [0, 80, 512, 4096, 4253, 8192] {
        let mut torn = old;
        torn[..cut].copy_from_slice(&new[..cut]);
        let mut earlier = 0;
        for lost in [None, Some(0), Some(4096)] {
            let mut headers = log;
            if let Some(at) = lost {
                headers[at..at + 4096].fill(0);
            }
            overwrite(path, "data.alder", &torn);
            overwrite(path, "wal.alder", &headers);
            match options.open(path) {
                Ok(recovered) if cut < 4096 => {
                    assert!(
                        lost.is_some(),
                        "cut {cut} rolled back a recorded publication"
                    );
                    verify(&recovered, n, 0, b"created");
                    earlier += 1;
                }
                Ok(recovered) => verify(&recovered, n, n, b"replaced"),
                Err(alder::Error::Corrupt(_)) if cut < 4096 => (),
                Err(error) => panic!("cut {cut}, lost {lost:?}: {error}"),
            }
        }
        // Exactly one of the two log headers recorded the publication.
        assert_eq!(earlier, usize::from(cut < 4096), "cut {cut}");
    }
    overwrite(path, "data.alder", &new);
    overwrite(path, "wal.alder", &log);
}

fn exercise(n: usize, shuffled: bool) {
    let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../target");
    std::fs::create_dir_all(&target).unwrap();
    let dir = tempfile::tempdir_in(target).unwrap();
    let path = dir.path().join("source");
    let mut options = Options::default();
    options.cache_bytes = 8 << 20;
    options.dirty_bytes = 8 << 20;
    options.staging_bytes = 8 << 20;
    options.history_bytes = 8 << 20;
    let db = options.create(&path).unwrap();
    let mut tx = db.write().unwrap();
    tx.create_store("members").unwrap();
    tx.create_store("groups").unwrap();
    tx.create_journal("changes").unwrap();
    tx.commit().unwrap();
    replace(&db, n, true, false);
    verify(&db, n, 0, b"created");
    #[cfg(target_os = "linux")]
    let old = headers(&path, "data.alder");
    replace(&db, n, false, shuffled);
    let cut = db.read_durable().unwrap().durable_position().unwrap();
    drop(db);
    #[cfg(target_os = "linux")]
    interrupted_switch(&path, &options, n, old);
    let db = options.open(&path).unwrap();
    verify(&db, n, n, b"replaced");
    assert_eq!(db.read_durable().unwrap().durable_position().unwrap(), cut);
    #[cfg(target_os = "linux")]
    let copied = db.backup(dir.path().join("copy")).unwrap();
    #[cfg(target_os = "linux")]
    let instances = [db, copied];
    #[cfg(not(target_os = "linux"))]
    let instances = [db];
    for db in instances {
        let journal = db.store("changes").unwrap();
        let boundary = db.read_durable().unwrap().durable_position().unwrap();
        assert_eq!(boundary.sequence(), cut.sequence());
        let mut tx = db.write().unwrap();
        tx.append(&journal, "continued").unwrap();
        let published = tx.commit().unwrap();
        assert_eq!(published.sequence(), cut.sequence() + 1);
        let r = db.read_durable().unwrap();
        assert_eq!(
            r.since(&journal, boundary)
                .unwrap()
                .collect::<alder::Result<Vec<_>>>()
                .unwrap()
                .len(),
            1
        );
        verify(&db, n, n, b"continued");
    }
}

#[test]
fn bounded_batches() {
    exercise(513, false)
}

#[test]
#[ignore = "explicit large maintenance qualification"]
fn edit_count_boundary() {
    exercise(65_536, false)
}

#[test]
#[ignore = "scattered membership updates with a small cache"]
fn scattered_members() {
    exercise(65_536, true)
}

#[test]
#[ignore = "explicit million-member maintenance qualification"]
fn one_million_members() {
    exercise(1_000_000, false)
}
