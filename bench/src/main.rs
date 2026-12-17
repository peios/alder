#![forbid(unsafe_code)]

mod engines;
mod group;
mod measure;
mod workload;

use engines::{Backend, Engine};
use std::{path::Path, time::Instant};
use workload::{Config, run};

fn main() {
    if std::env::args().len() == 1 {
        eprintln!("usage: alder-bench ENGINE [name=value ...]");
        eprintln!(
            "ENGINE is alder, alder-extended, memory, redb, redb-group, fjall or fjall-group"
        );
        #[cfg(feature = "wiredtiger")]
        eprintln!("also available with this build are wiredtiger and wiredtiger-group");
        eprintln!("defaults: {}", Config::USAGE);
        return;
    }
    let config = Config::parse();
    let parent = Path::new("target").join("alder-bench");
    std::fs::create_dir_all(&parent).unwrap();
    let directory = tempfile::tempdir_in(&parent).unwrap();
    let path = directory.path().join("data");
    let start = Instant::now();
    let db = Backend::create(&path, &config);
    workload::seed(&db, &config);
    db.drain(false, config.aligned);
    let loaded = start.elapsed();
    let (db, close_seed, opened) = db.reopen(&path, &config);
    if config.evict {
        // Only on files belonging to this disposable database. A hint,
        // not a promise of physical reads. Report actual read_bytes too.
        use rustix::fs::{Advice, fadvise};
        measure::visit_files(&path, &mut |p, _| {
            let f = std::fs::File::open(p).unwrap();
            fadvise(f, 0, None, Advice::DontNeed).unwrap();
        });
    }
    if config.warm {
        workload::warm(&db, &config);
    }
    let mut result = run(&db, &config, &path);
    let (final_db, close, reopen) = db.reopen(&path, &config);
    workload::verify(&final_db, &config, &result);
    let used_map = final_db.stats().is_some_and(|s| s.used_checkpoint_map);
    result.print(
        &config,
        loaded,
        close_seed,
        opened,
        close,
        (reopen, used_map),
    );
}
