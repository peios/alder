//! Both log layouts through the public interface on real Linux files.
//!
//! The layout is chosen once, when a database is created. Opening without a
//! layout accepts either one. An explicit or unsatisfiable request must fail
//! before recovery changes anything. Backup chooses the copy's layout from
//! its options, and physical restore keeps the source's layout.
//!
//! A few checks read the private file layout to prove that a commit really
//! used an extended copy area. They are coverage guards, not part of the
//! interface. The in-crate fault tests cover crashes and lost caches.
#![cfg(target_os = "linux")]

use alder::{
    Database, Durability, Error, LogLayout, MaintenanceOptions, Options, Result, Row, Scan,
};
use std::fs;
use std::path::Path;

const PAGE: u64 = 4096;
/// Space before the first frame in either layout.
const HEADERS: u64 = alder::FILE_HEADER_BYTES;
/// Where the two copies of the log header start.
const COPIES: [u64; 2] = [0, HEADERS / 2];
/// One extended copy area. One follows each copy of the header.
const AREA: u64 = 64 << 10;
const BOTH: [LogLayout; 2] = [LogLayout::Compact, LogLayout::Extended];

/// A private directory under this package's target directory.
fn scratch() -> tempfile::TempDir {
    let root =
        std::env::var_os("ALDER_TEST_DIR").unwrap_or_else(|| env!("CARGO_TARGET_TMPDIR").into());
    fs::create_dir_all(&root).unwrap();
    tempfile::Builder::new()
        .prefix("alder-layout-")
        .tempdir_in(root)
        .unwrap()
}

fn with(layout: Option<LogLayout>) -> Options {
    let mut options = Options::default();
    options.log_layout = layout;
    options
}

fn files(path: &Path) -> [Vec<u8>; 2] {
    ["data.alder", "wal.alder"].map(|name| fs::read(path.join(name)).unwrap())
}

fn copy_pair(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();
    for name in ["data.alder", "wal.alder"] {
        fs::copy(from.join(name), to.join(name)).unwrap();
    }
}

/// Both extended copy areas as the log file now holds them. Coverage guard.
fn copy_areas(path: &Path) -> Vec<u8> {
    let log = fs::read(path.join("wal.alder")).unwrap();
    COPIES
        .iter()
        .flat_map(|copy| &log[(copy + PAGE) as usize..(copy + PAGE + AREA) as usize])
        .copied()
        .collect()
}

fn value(len: usize, tag: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 253) as u8 ^ tag).collect()
}

/// Every row of every store, by name.
fn everything(db: &Database) -> Vec<(String, Vec<Row>)> {
    let view = db.read().unwrap();
    let names: Vec<String> = view.stores().unwrap().map(|(n, _)| n.to_owned()).collect();
    names
        .into_iter()
        .map(|n| {
            let rows = view.scan(&view.store(&n).unwrap(), Scan::all()).unwrap();
            (n, rows)
        })
        .collect()
}

/// A database with `rows`, a journal `feed` and one unconfirmed process
/// commit, so that opening it has a log to recover.
fn pending(options: &Options, path: &Path) -> Database {
    let db = options.create(path).unwrap();
    let mut tx = db.write().unwrap();
    let rows = tx.create_store("rows").unwrap();
    let feed = tx.create_journal("feed").unwrap();
    tx.put(&rows, "durable", value(20_000, 1)).unwrap();
    tx.append(&feed, "one").unwrap();
    tx.commit_with(Durability::Durable).unwrap();
    let mut tx = db.write().unwrap();
    tx.put(&rows, "process", "two").unwrap();
    tx.append(&feed, "two").unwrap();
    tx.commit_with(Durability::Process).unwrap();
    db
}

#[test]
fn layout_requests_are_checked_before_anything_changes() {
    let dir = scratch();
    for layout in BOTH {
        let mut tight = with(Some(layout));
        tight.log_file_bytes = HEADERS;
        assert!(matches!(
            tight.create(dir.path().join("tight")),
            Err(Error::Invalid(_))
        ));
        assert!(!dir.path().join("tight").exists());
        tight.log_file_bytes = HEADERS + PAGE;
        let db = tight
            .create(dir.path().join(format!("fits-{layout:?}")))
            .unwrap();
        assert_eq!(db.stats().log_layout, Some(layout));
        assert_eq!(db.stats().log_file_bytes, HEADERS);
    }

    // Memory-only databases have no layout and accept no request for one.
    assert_eq!(Database::memory().unwrap().stats().log_layout, None);
    for layout in BOTH {
        assert!(matches!(
            with(Some(layout)).memory(),
            Err(Error::MemoryOnly)
        ));
    }

    for layout in BOTH {
        let path = dir.path().join(format!("{layout:?}"));
        let db = pending(&with(Some(layout)), &path);
        assert_eq!(db.stats().log_layout, Some(layout));
        let wanted = everything(&db);
        drop(db);
        let before = files(&path);
        let other = if layout == LogLayout::Extended {
            LogLayout::Compact
        } else {
            LogLayout::Extended
        };
        assert!(matches!(
            with(Some(other)).open(&path),
            Err(Error::Invalid(_))
        ));
        assert_eq!(files(&path), before, "a refused open changed {layout:?}");
        // A limit below the log that is already there.
        let mut small = with(None);
        small.log_file_bytes = HEADERS + PAGE;
        assert!((before[1].len() as u64) > small.log_file_bytes);
        assert!(matches!(small.open(&path), Err(Error::Limit(_))));
        assert_eq!(files(&path), before);
        let db = with(Some(layout)).open(&path).unwrap();
        assert_eq!(db.stats().log_layout, Some(layout));
        assert_eq!(everything(&db), wanted);
        drop(db);
        let db = Database::open(&path).unwrap();
        assert_eq!(db.stats().log_layout, Some(layout));
        assert_eq!(everything(&db), wanted);
        db.verify().unwrap();
    }
}

#[test]
fn short_log_files_are_refused_without_repair() {
    let dir = scratch();
    for layout in BOTH {
        let source = dir.path().join(format!("{layout:?}"));
        drop(pending(&with(Some(layout)), &source));
        // Inside the first header, inside its copy area, between the two
        // headers, inside the second header and its copy area, just short
        // of the first frame and without any frame at all.
        let lengths = [
            0,
            PAGE,
            PAGE + AREA / 2,
            COPIES[1],
            COPIES[1] + PAGE,
            COPIES[1] + PAGE + AREA,
            HEADERS - 1,
            HEADERS,
        ];
        for len in lengths {
            let path = dir.path().join(format!("{layout:?}-{len}"));
            copy_pair(&source, &path);
            fs::File::options()
                .write(true)
                .open(path.join("wal.alder"))
                .unwrap()
                .set_len(len)
                .unwrap();
            let before = files(&path);
            for options in [with(None), with(Some(layout))] {
                let result = options.open(&path);
                assert!(
                    matches!(result, Err(Error::Corrupt(_))),
                    "{layout:?} log of {len} bytes: {:?}",
                    result.map(|db| db.stats())
                );
                assert_eq!(files(&path), before);
            }
            assert!(matches!(
                Database::restore(&path, dir.path().join("never")),
                Err(Error::Corrupt(_))
            ));
            assert!(!dir.path().join("never").exists());
        }
    }
}

/// Inline, medium and wide durable frames, each after a confirmed tip,
/// with process commits and a journal between them.
#[test]
fn durable_commits_of_every_size_survive_reopening() -> Result<()> {
    let dir = scratch();
    for layout in BOTH {
        let path = dir.path().join(format!("{layout:?}"));
        let db = with(Some(layout)).create(&path)?;
        let mut tx = db.write()?;
        let rows = tx.create_store("rows")?;
        let feed = tx.create_journal("feed")?;
        tx.commit()?;
        let extended = layout == LogLayout::Extended;
        let start = db.sync()?;
        let mut wanted = Vec::new();
        let mut copied = Vec::new();
        for (i, len) in [100, 3000, 20_000, 59_000, 70_000, 300_000, 40]
            .into_iter()
            .enumerate()
        {
            let tag = i as u8;
            let mut tx = db.write()?;
            tx.put(&rows, [tag], value(len, tag))?;
            tx.append(&feed, [tag])?;
            let areas = extended.then(|| copy_areas(&path));
            let receipt = tx.commit_with(Durability::Durable)?;
            assert_eq!(receipt.durability(), Durability::Durable);
            wanted.push(([tag].to_vec(), value(len, tag)));
            if let Some(areas) = areas {
                copied.push(copy_areas(&path) != areas);
            }
            let mut tx = db.write()?;
            tx.put(&rows, [b'p', tag], [tag])?;
            tx.append(&feed, [b'p', tag])?;
            let weak = tx.commit_with(Durability::Process)?;
            wanted.push(([b'p', tag].to_vec(), vec![tag]));
            let position = db.sync_through(weak)?;
            assert_eq!(position.sequence(), weak.sequence());
        }
        if extended {
            // Small frames fit their header. Frames above 60 KiB use two
            // barriers instead.
            let expected = [false, false, true, true, false, false, false];
            assert_eq!(copied, expected);
        }
        wanted.sort();
        drop(db);

        for options in [with(None), with(Some(layout))] {
            let db = options.open(&path)?;
            assert_eq!(db.stats().log_layout, Some(layout));
            let view = db.read_durable()?;
            let rows = view.store("rows")?;
            let feed = view.store("feed")?;
            assert_eq!(view.scan(&rows, Scan::all())?, wanted);
            let entries = view.since(&feed, start)?.collect::<Result<Vec<_>>>()?;
            assert_eq!(entries.len(), 14);
            assert_eq!(entries[13].1, [b'p', 6]);
            drop(view);
            db.verify()?;
        }
    }
    Ok(())
}

#[test]
fn maintenance_and_repack_keep_the_layout() -> Result<()> {
    let dir = scratch();
    for layout in BOTH {
        let path = dir.path().join(format!("{layout:?}"));
        let db = pending(&with(Some(layout)), &path);
        let position = db.sync()?;
        let rows = db.store("rows")?;
        let feed = db.store("feed")?;
        let mut m = db.maintenance(MaintenanceOptions::default())?;
        for i in 0..2000u32 {
            m.put(&rows, i.to_be_bytes(), value(300, i as u8))?;
            if i % 500 == 499 {
                m.stage()?;
            }
        }
        m.append(&feed, "maintained")?;
        m.try_publish()?;
        drop(m);
        let mut tx = db.write()?;
        tx.put(&rows, "medium", value(30_000, 9))?;
        tx.commit_with(Durability::Durable)?;
        db.checkpoint()?;
        let mut r = db.repack(MaintenanceOptions::default())?;
        r.remove(&rows, 7u32.to_be_bytes())?;
        r.append(&feed, "repacked")?;
        r.try_publish()?;
        drop(r);
        let mut tx = db.write()?;
        tx.put(&rows, "after", value(25_000, 3))?;
        tx.commit_with(Durability::Durable)?;
        let wanted = everything(&db);
        drop(db);

        let db = Database::open(&path)?;
        assert_eq!(db.stats().log_layout, Some(layout));
        assert_eq!(everything(&db), wanted);
        let view = db.read_durable()?;
        let tail: Vec<_> = view
            .since(&view.store("feed")?, position)?
            .map(|r| r.map(|(_, v)| v))
            .collect::<Result<_>>()?;
        assert_eq!(tail, [b"maintained".to_vec(), b"repacked".to_vec()]);
        drop(view);
        db.verify()?;
    }
    Ok(())
}

fn reopened(path: &Path, layout: LogLayout) -> Database {
    let db = Database::open(path).unwrap();
    assert_eq!(db.stats().log_layout, Some(layout));
    db
}

/// Write a medium durable commit to a copy and check that it survives.
fn extend(db: Database, path: &Path, layout: LogLayout) {
    let rows = db.store("rows").unwrap();
    let mut tx = db.write().unwrap();
    tx.put(&rows, "copy", value(20_000, 7)).unwrap();
    tx.commit_with(Durability::Durable).unwrap();
    let wanted = everything(&db);
    drop(db);
    let db = reopened(path, layout);
    assert_eq!(everything(&db), wanted);
    db.verify().unwrap();
}

#[test]
fn backup_keeps_the_source_layout_unless_told_otherwise() -> Result<()> {
    let dir = scratch();
    for layout in BOTH {
        let other = if layout == LogLayout::Extended {
            LogLayout::Compact
        } else {
            LogLayout::Extended
        };
        let source = dir.path().join(format!("{layout:?}"));
        drop(pending(&with(Some(layout)), &source));
        // Opened without a request, the source still knows its layout.
        let db = Database::open(&source)?;
        let wanted = everything(&db);
        let position = db.sync()?;
        let feed = db.store("feed")?;

        let same = dir.path().join(format!("{layout:?}-same"));
        let copy = db.backup(&same)?;
        assert_eq!(copy.stats().log_layout, Some(layout));
        assert_ne!(copy.id(), db.id());
        assert_eq!(everything(&copy), wanted);
        let view = copy.read()?;
        assert!(view.since(&view.store("feed")?, position).is_err());
        drop(view);
        extend(copy, &same, layout);

        let view = db.read_durable()?;
        for (target, name) in [(None, "default"), (Some(other), "other")] {
            let path = dir.path().join(format!("{layout:?}-{name}"));
            let copy = view.backup_with(&path, &with(target))?;
            let expected = target.unwrap_or_default();
            assert_eq!(copy.stats().log_layout, Some(expected));
            assert_eq!(everything(&copy), wanted);
            extend(copy, &path, expected);
        }

        let mut tight = with(Some(LogLayout::Extended));
        tight.log_file_bytes = HEADERS;
        let refused = dir.path().join(format!("{layout:?}-refused"));
        assert!(matches!(
            view.backup_with(&refused, &tight),
            Err(Error::Invalid(_))
        ));
        assert!(!refused.exists());
        drop(view);
        // The source is unchanged and still usable.
        assert_eq!(everything(&db), wanted);
        let mut tx = db.write()?;
        tx.append(&feed, "source")?;
        tx.commit()?;
    }
    Ok(())
}

#[test]
fn restore_keeps_the_layout_of_an_extended_copy() -> Result<()> {
    let dir = scratch();
    let archive = dir.path().join("archive");
    let db = pending(&with(Some(LogLayout::Extended)), &archive);
    // The newest witness confirms a medium frame through its copy area.
    // Confirm the process commit first, so the medium one has no weak prefix.
    db.sync()?;
    let before = copy_areas(&archive);
    let rows = db.store("rows")?;
    let mut tx = db.write()?;
    tx.put(&rows, "last", value(20_000, 5))?;
    tx.commit_with(Durability::Durable)?;
    let wanted = everything(&db);
    let position = db.read_durable()?.durable_position().unwrap();
    drop(db);
    let after = files(&archive);
    assert!(copy_areas(&archive) != before, "no copy was written");

    let refused = dir.path().join("refused");
    assert!(matches!(
        with(Some(LogLayout::Compact)).restore(&archive, &refused),
        Err(Error::Invalid(_))
    ));
    let mut small = with(None);
    small.log_file_bytes = HEADERS + PAGE;
    assert!(matches!(
        small.restore(&archive, &refused),
        Err(Error::Limit(_))
    ));
    assert!(!refused.exists());
    assert_eq!(files(&archive), after);

    for (options, name) in [
        (with(None), "found"),
        (with(Some(LogLayout::Extended)), "named"),
    ] {
        let dest = dir.path().join(name);
        let db = options.restore(&archive, &dest)?;
        assert_eq!(db.stats().log_layout, Some(LogLayout::Extended));
        assert_ne!(db.id(), position.database());
        assert_eq!(everything(&db), wanted);
        let view = db.read_durable()?;
        assert!(view.since(&view.store("feed")?, position).is_err());
        drop(view);
        extend(db, &dest, LogLayout::Extended);
    }
    assert_eq!(files(&archive), after);
    Ok(())
}
