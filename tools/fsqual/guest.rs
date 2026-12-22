// Guest half of the filesystem triage. It uses only the public Alder API and
// reports each observation as a line "FSQ name value". An Alder error is an
// observation, not a failure of this program.
//   fsq copy DIR    copy a database's files two ways, then use every copy
//   fsq full DIR    fill the filesystem, then keep committing
//   fsq make PATH   create a database with rows and close it
//   fsq lower PATH  use a database that an overlay took from its lower layer
use alder::*;
use std::fmt::{Debug, Display};
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

const ROWS: u32 = 2048;
const BATCH: u32 = 64;
const FILES: [&str; 2] = ["data.alder", "wal.alder"];

fn say(name: &str, value: impl Display) {
    println!("FSQ {name} {value}");
}

fn outcome<T, E: Debug>(result: &std::result::Result<T, E>) -> String {
    match result {
        Ok(_) => "ok".into(),
        Err(e) => format!("error {e:?}"),
    }
}

/// Bytes that no filesystem can compress or share.
struct Noise(u64);
impl Noise {
    fn fill(&mut self, out: &mut [u8]) {
        for b in out {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            *b = (self.0 >> 24) as u8;
        }
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("key-{i:05}").into_bytes()
}

fn value(i: u32, round: u32) -> Vec<u8> {
    let mut v = vec![0; 4000];
    Noise(u64::from(i) << 32 | u64::from(round) | 1 << 63).fill(&mut v);
    v
}

/// The rounds each row may hold. A commit that failed leaves two.
type Rounds = Vec<Vec<u32>>;

fn fresh() -> Rounds {
    vec![vec![0]; ROWS as usize]
}

/// One durable commit that rewrites a batch of rows.
fn commit(db: &Database, rounds: &mut Rounds, round: u32) -> Result<()> {
    let kv = db.store("kv")?;
    let from = round * BATCH % ROWS;
    let mut w = db.write()?;
    for i in from..from + BATCH {
        w.put(&kv, key(i), value(i, round))?;
    }
    let result = w.commit_with(Durability::Durable);
    for i in from..from + BATCH {
        match result {
            Ok(_) => rounds[i as usize] = vec![round],
            Err(_) => rounds[i as usize].push(round),
        }
    }
    result.map(|_| ())
}

/// One durable commit of a batch of rows that did not exist before.
fn grow(db: &Database, n: u32) -> Result<()> {
    let kv = db.store("kv")?;
    let mut w = db.write()?;
    for i in 0..BATCH {
        w.put(&kv, format!("new-{n:05}-{i:02}"), value(i, 10_000 + n))?;
    }
    w.commit_with(Durability::Durable).map(|_| ())
}

fn make(path: &Path) {
    let db = Database::create(path).unwrap();
    db.create_store("kv").unwrap();
    let mut rounds = fresh();
    for round in 0..ROWS / BATCH {
        commit(&db, &mut rounds, round).unwrap();
    }
    db.checkpoint().unwrap();
    drop(db);
    rustix::fs::sync();
}

/// The state `make` leaves: every row holds the round that wrote it.
fn made() -> Rounds {
    (0..ROWS).map(|i| vec![i / BATCH]).collect()
}

fn check(db: &Database, rounds: &Rounds) -> std::result::Result<(), String> {
    db.verify().map_err(|e| format!("verify: {e:?}"))?;
    let kv = db.store("kv").map_err(|e| format!("store: {e:?}"))?;
    let r = db.read().map_err(|e| format!("read: {e:?}"))?;
    for i in 0..ROWS {
        let got = r.get(&kv, key(i)).map_err(|e| format!("get {i}: {e:?}"))?;
        if !rounds[i as usize]
            .iter()
            .any(|&round| got.as_deref() == Some(&value(i, round)[..]))
        {
            return Err(format!(
                "row {i} holds none of rounds {:?}",
                rounds[i as usize]
            ));
        }
    }
    Ok(())
}

/// Open, check, commit, checkpoint, close, open again and check.
fn exercise(path: &Path, mut rounds: Rounds) -> String {
    let mut run = || -> std::result::Result<(), String> {
        let db = Database::open(path).map_err(|e| format!("open: {e:?}"))?;
        check(&db, &rounds).map_err(|e| format!("first check: {e}"))?;
        commit(&db, &mut rounds, 1000).map_err(|e| format!("commit: {e:?}"))?;
        db.checkpoint().map_err(|e| format!("checkpoint: {e:?}"))?;
        drop(db);
        let db = Database::open(path).map_err(|e| format!("second open: {e:?}"))?;
        check(&db, &rounds).map_err(|e| format!("second check: {e}"))
    };
    match run() {
        Ok(()) => "ok".into(),
        Err(e) => format!("error at {e}"),
    }
}

fn free(dir: &Path) -> u64 {
    rustix::fs::sync();
    let s = rustix::fs::statvfs(dir).unwrap();
    s.f_bavail * s.f_frsize
}

fn describe(path: &Path) -> String {
    let m = fs::metadata(path).unwrap();
    format!(
        "dev {} ino {} bytes {} allocated {}",
        m.dev(),
        m.ino(),
        m.len(),
        m.blocks() * 512
    )
}

fn copy(dir: &Path) {
    let source = dir.join("source");
    make(&source);
    say("copy.free.start", free(dir));
    let plain = dir.join("plain");
    fs::create_dir(&plain).unwrap();
    for f in FILES {
        fs::copy(source.join(f), plain.join(f)).unwrap();
    }
    say("copy.free.after-plain-copy", free(dir));
    let clone = dir.join("clone");
    fs::create_dir(&clone).unwrap();
    let mut cloned = "ok".to_string();
    for f in FILES {
        let from = File::open(source.join(f)).unwrap();
        let to = File::create(clone.join(f)).unwrap();
        if let Err(e) = rustix::fs::ioctl_ficlone(&to, &from) {
            cloned = format!("error {e:?}");
            break;
        }
    }
    say("copy.clone", &cloned);
    say("copy.free.after-clone", free(dir));
    for (name, path, exists) in [
        ("plain", &plain, true),
        ("clone", &clone, cloned == "ok"),
        ("source", &source, true),
    ] {
        if exists {
            say(&format!("copy.use.{name}"), exercise(path, made()));
            say(&format!("copy.free.after-{name}"), free(dir));
        }
    }
}

fn full(dir: &Path) {
    let path = dir.join("db");
    make(&path);
    let db = Database::open(&path).unwrap();
    let mut rounds = made();
    let mut filler = File::create(dir.join("filler")).unwrap();
    let (mut noise, mut written) = (Noise(0x9e37_79b9_7f4a_7c15), 0u64);
    for _ in 0..2 {
        for chunk in [1 << 20, 4096] {
            let mut buf = vec![0; chunk];
            loop {
                noise.fill(&mut buf);
                if filler.write_all(&buf).is_err() {
                    break;
                }
                written += chunk as u64;
            }
        }
        say("full.filler.sync", outcome(&filler.sync_all()));
    }
    say("full.filler.bytes", written);
    say("full.free", free(dir));
    say("full.files", describe(&path.join("data.alder")));
    let mut round = 100;
    let mut stopped = None;
    while round < 500 && stopped.is_none() {
        round += 1;
        if let Err(e) = commit(&db, &mut rounds, round) {
            stopped = Some(format!("commit {}: {e:?}", round - 100));
        } else if round % 25 == 0
            && let Err(e) = db.checkpoint()
        {
            stopped = Some(format!("checkpoint after commit {}: {e:?}", round - 100));
        }
    }
    say(
        "full.overwrites",
        stopped.unwrap_or_else(|| "all 400 succeeded".into()),
    );
    // Those commits fit in the space the files already had. New rows need more.
    let mut grown = "all 300 succeeded".to_string();
    for n in 0..300 {
        if let Err(e) = grow(&db, n) {
            grown = format!("commit {}: {e:?}", n + 1);
            break;
        }
    }
    say("full.new-rows", grown);
    let kv = db.store("kv");
    say(
        "full.read-while-full",
        outcome(&kv.and_then(|kv| db.read()?.get(&kv, key(0)))),
    );
    say(
        "full.commit-while-full",
        outcome(&commit(&db, &mut rounds, 600)),
    );
    say(
        "full.failure-note",
        if path.join("failed.alder").exists() {
            "present"
        } else {
            "absent"
        },
    );
    drop(filler);
    fs::remove_file(dir.join("filler")).unwrap();
    // A filesystem that copies on write can take a while to give the space back.
    let mut waited = 0;
    while free(dir) < written / 2 && waited < 60 {
        std::thread::sleep(std::time::Duration::from_secs(1));
        waited += 1;
    }
    say("full.seconds-until-space-returned", waited);
    say("full.free-after-removing-filler", free(dir));
    say(
        "full.commit-after-freeing",
        outcome(&commit(&db, &mut rounds, 601)),
    );
    drop(db);
    let mut reopened = Database::open(&path);
    say("full.reopen", outcome(&reopened));
    if matches!(reopened, Err(Error::Unverified)) {
        let mut options = Options::default();
        options.accept_storage_failure = true;
        reopened = options.open(&path);
        say("full.reopen-accepting-failure", outcome(&reopened));
    }
    if let Ok(db) = reopened {
        say("full.check", outcome(&check(&db, &rounds)));
        say(
            "full.commit-after-reopen",
            outcome(&commit(&db, &mut rounds, 602)),
        );
    }
}

fn lower(path: &Path) {
    say("lower.before", describe(&path.join("data.alder")));
    say("lower.use", exercise(path, made()));
    say("lower.after", describe(&path.join("data.alder")));
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = Path::new(&args[2]);
    match args[1].as_str() {
        "copy" => copy(path),
        "full" => full(path),
        "make" => make(path),
        "lower" => lower(path),
        _ => panic!("unknown mode"),
    }
}
