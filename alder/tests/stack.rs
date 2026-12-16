//! Keep large page temporaries out of recursive key and branch traversal.
//! A stack overflow aborts the process, so run this check in its own binary.
#![cfg(target_os = "linux")]

use alder::{Database, MAX_KEY_SIZE};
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
