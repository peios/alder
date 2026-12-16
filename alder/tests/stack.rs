//! Keep large page temporaries out of recursive key and branch traversal.
//! A stack overflow aborts the process, so run this check in its own binary.
#![cfg(target_os = "linux")]

use alder::{Database, MAX_KEY_SIZE, Options, Scan};
use std::{env, process::Command, thread};

#[test]
fn overwrite_segmented_key_on_small_stack() {
    const CHILD: &str = "ALDER_STACK_TEST_CHILD";
    if env::var_os(CHILD).is_none() {
        let status = Command::new("/proc/self/exe")
            .args([
                "--exact",
                "overwrite_segmented_key_on_small_stack",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success(), "small stack process exited with {status}");
        return;
    }
    let db = Database::memory().unwrap();
    let store = db.create_store("names").unwrap();
    let key = vec![7; MAX_KEY_SIZE];
    let mut write = db.write().unwrap();
    write.put(&store, &key, b"first").unwrap();
    write.commit().unwrap();

    let db2 = db.clone();
    thread::Builder::new()
        .stack_size(if cfg!(debug_assertions) {
            256 << 10
        } else {
            128 << 10
        })
        .spawn(move || {
            let mut write = db2.write().unwrap();
            write.put(&store, &key, b"second").unwrap();
            write.commit().unwrap();
            assert_eq!(
                db2.read().unwrap().get(&store, &key).unwrap().as_deref(),
                Some(b"second".as_slice())
            );
        })
        .unwrap()
        .join()
        .unwrap();
}

// Each 768-byte segment has its own little tree. Place siblings on one
// side of the common prefix so each segment needs several routing levels.
// Even a few thousand such rows can exceed 64 physical levels.
#[test]
fn deep_key_families_survive_checkpoint_recovery_and_root_collapse() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let path = dir.path().join("tree");
    let mut options = Options::default();
    options.cache_bytes = 0;
    let deepest = vec![240; MAX_KEY_SIZE];
    let near = |level: usize, i: u8| {
        let mut k = vec![240; (level + 1) * 768 - 17];
        k[(level * 768).saturating_sub(16)] = i;
        k
    };
    {
        let db = options.create(&path).unwrap();
        let s = db.create_store("long").unwrap();
        let mut tx = db.write().unwrap();
        tx.put(&s, &deepest, b"deep").unwrap();
        tx.commit().unwrap();
        for level in 0..21 {
            let mut tx = db.write().unwrap();
            for i in 0..128 {
                tx.put(&s, near(level, i), [i]).unwrap();
            }
            tx.commit().unwrap();
        }
        db.checkpoint().unwrap();
        let mut tx = db.write().unwrap();
        tx.put(&s, &deepest, b"after").unwrap();
        tx.commit().unwrap();
    }
    {
        let db = options.open(&path).unwrap();
        let s = db.store("long").unwrap();
        let view = db.read().unwrap();
        assert_eq!(
            view.seek(&s, Scan::all().reverse()).unwrap(),
            Some((deepest.clone(), b"after".to_vec()))
        );
        assert_eq!(
            view.key_cursor(&s, Scan::all())
                .unwrap()
                .last()
                .unwrap()
                .unwrap(),
            deepest
        );
        drop(view);
        for level in (0..21).rev() {
            let mut tx = db.write().unwrap();
            for i in 0..128 {
                tx.remove(&s, near(level, i)).unwrap();
            }
            tx.commit().unwrap();
        }
        db.checkpoint().unwrap();
    }
    let db = options.open(&path).unwrap();
    let s = db.store("long").unwrap();
    assert_eq!(
        db.read().unwrap().scan(&s, Scan::all()).unwrap(),
        [(deepest, b"after".to_vec())]
    );
}
