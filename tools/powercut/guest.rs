// Guest half of the Alder power-cut rig. It uses only the public Alder API,
// apart from reading the log file to report frames and witness states.
//   pc run CASE LIMIT_KIB   record a scripted history, markers on /dev/vdb
//   pc check LIMIT_KIB      recover crash images, report, repeat
// LIMIT_KIB is the room for log frames, after the file's headers.
// CASE is a comma list: sN durable frame of N KiB (N! exactly full, N- one
// byte into the last block), wN weak frame, gNxK a small leader followed by a
// real group of K concurrent writers totalling N KiB, k checkpoint, y sync,
// t trim files, c compact files, mN maintenance publishing N KiB, pN repack
// publishing N KiB more, r close and reopen.
// A trailing *R repeats. /dev/vdb is an O_DIRECT mailbox outside the filesystem.
use alder::*;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::process::{Command, exit};
use std::sync::{Barrier, Mutex};

const DB: &str = "/m/db";
const WAL: &str = "/m/db/wal.alder";
fn layout() -> LogLayout {
    match std::env::var("layout").unwrap().as_str() {
        "compact" => LogLayout::Compact,
        "extended" => LogLayout::Extended,
        _ => panic!("bad layout"),
    }
}
/// Where the log's frames start.
const START: u64 = FILE_HEADER_BYTES;
/// Where copy `slot` of the log header starts. An extended copy area follows it.
fn header(slot: u64) -> u64 {
    slot * (FILE_HEADER_BYTES / 2)
}
#[repr(align(4096))]
struct Page([u8; 4096]);
struct Mail(Mutex<File>);
impl Mail {
    fn new() -> Self {
        Self(Mutex::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(0x4000)
                .open("/dev/vdb")
                .unwrap(),
        ))
    }
    fn say(&self, s: &str) {
        let mut p = Page([0; 4096]);
        assert!(s.len() < 4096);
        p.0[..s.len()].copy_from_slice(s.as_bytes());
        self.0.lock().unwrap().write_all_at(&p.0, 0).unwrap();
    }
    fn hear(&self) -> String {
        let mut p = Page([0; 4096]);
        self.0
            .lock()
            .unwrap()
            .read_exact_at(&mut p.0, 4096)
            .unwrap();
        String::from_utf8_lossy(&p.0)
            .trim_end_matches('\0')
            .to_string()
    }
}
fn mix(t: u64, epoch: u64, salt: u64) -> u64 {
    let mut x = (t << 20 ^ epoch << 8 ^ salt).wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ x >> 30).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ x >> 27).wrapping_mul(0x94d049bb133111eb);
    x ^ x >> 31
}
// One transaction. Its journal row describes it completely and is checked.
#[derive(Clone, Copy)]
struct Tx {
    t: u64,
    epoch: u64,
    len: u32,
    gone: bool,
}
impl Tx {
    fn content(&self) -> Vec<u8> {
        let mut x = mix(self.t, self.epoch, 1) | 1;
        (0..self.len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x >> 24) as u8 | 1
            })
            .collect()
    }
    fn key(&self) -> Vec<u8> {
        format!("key-{:03}", self.t % 37).into_bytes()
    }
    fn gone_key(&self) -> Vec<u8> {
        format!("key-{:03}", (self.t + 18) % 37).into_bytes()
    }
    fn row(&self) -> Vec<u8> {
        let mut v = self.t.to_le_bytes().to_vec();
        v.extend(self.epoch.to_le_bytes());
        v.extend(self.len.to_le_bytes());
        v.extend((self.gone as u32).to_le_bytes());
        v.extend(mix(self.t, self.epoch, self.len as u64 + 7).to_le_bytes());
        v
    }
    fn parse(v: &[u8]) -> Option<Self> {
        if v.len() != 32 {
            return None;
        }
        let n = |i: usize| u64::from_le_bytes(v[i..i + 8].try_into().unwrap());
        let x = Self {
            t: n(0),
            epoch: n(8),
            len: n(16) as u32,
            gone: n(16) >> 32 != 0,
        };
        (x.row() == v).then_some(x)
    }
}
const FRAME: u32 = 96 + 16;
const ROWS: u32 = (9 + 16 + 7) + (9 + 16 + 12 + 32);
/// A single transaction whose padded frame is exactly `kib` KiB.
fn single(t: u64, epoch: u64, kib: u32, shape: char) -> Tx {
    let gone = t % 5 == 0;
    let slack = match shape {
        '!' => 0,
        '-' => 4095,
        _ if kib == 4 => 400 + (mix(t, epoch, 2) % 3000) as u32,
        _ => (mix(t, epoch, 2) % 3900) as u32,
    };
    Tx {
        t,
        epoch,
        gone,
        len: kib * 1024 - FRAME - ROWS - 32 * gone as u32 - slack,
    }
}
fn options(limit_kib: u64) -> Options {
    let mut o = Options::default();
    o.log_layout = Some(layout());
    if std::env::var("map").unwrap() == "1" {
        o.page_checks = PageChecks::OnRead;
    }
    o.log_file_bytes = FILE_HEADER_BYTES + (limit_kib << 10);
    match std::env::var("flush").unwrap().as_str() {
        "both" | "overlap" => (),
        "deferred" => o.header_flush = HeaderFlush::Deferred,
        _ => panic!("bad flush"),
    }
    o
}
/// Whether commits overlap checkpoints in this case.
fn overlap() -> bool {
    std::env::var("flush").unwrap() == "overlap"
}
/// The case's settings that belong to an open database.
fn tuned(db: Database) -> Database {
    if overlap() {
        db.overlapped_checkpoints(true).unwrap();
    }
    db
}
/// Where the newest frame that a witness names ends in the log.
fn log_end() -> u64 {
    let wal = File::open(WAL).unwrap();
    let mut newest = (0, 0);
    for slot in 0..2 {
        let mut h = [0; 96];
        wal.read_exact_at(&mut h, header(slot)).unwrap();
        let n = |i: usize| u64::from_le_bytes(h[i..i + 8].try_into().unwrap());
        newest = newest.max((n(32), n(48)));
    }
    newest.1
}
fn fill<M>(db: &Database, w: &mut Transaction<M>, x: Tx) -> Result<()> {
    let (kv, log) = (db.store("kv")?, db.store("log")?);
    w.put(&kv, &x.key(), x.content())?;
    if x.gone {
        w.remove(&kv, x.gone_key())?;
    }
    w.append(&log, x.row())?;
    Ok(())
}
fn stage(db: &Database, x: Tx) -> Result<WriteTransaction> {
    let mut w = db.write()?;
    fill(db, &mut w, x)?;
    Ok(w)
}
/// Everything committed is durable, which the host may then rely on.
fn settled(db: &Database) {
    let stats = db.stats();
    assert_eq!(stats.durable_sequence, Some(stats.sequence));
}
fn commit(db: &Database, x: Tx, d: Durability) -> Result<Receipt> {
    let r = stage(db, x)?.commit_with(d)?;
    assert!(r.durability() >= d);
    Ok(r)
}
fn run(case: &str, limit: u64) {
    let m = Mail::new();
    // A large checkpoint hands its page writes to a helper thread only with a second processor.
    assert!(std::thread::available_parallelism().unwrap().get() > 1);
    m.say("X create");
    let mut db = tuned(options(limit).create(DB).unwrap());
    db.create_store("kv").unwrap();
    db.create_journal("log").unwrap();
    assert_eq!(db.stats().log_layout, Some(layout()));
    m.say("C");
    let (mut t, mut used, mut check) = (0, db.stats().log_used, db.stats().checkpoint_sequence);
    let (mut end, mut wraps) = (0, 0);
    let mut ops = Vec::new();
    for s in case.split(',') {
        let (s, n) = s
            .split_once('*')
            .map_or((s, 1), |(a, b)| (a, b.parse().unwrap()));
        ops.extend(std::iter::repeat_n(s, n));
    }
    for (i, s) in ops.iter().enumerate() {
        m.say(&format!("O {i} {s}"));
        let shape = s.chars().last().unwrap();
        let body = s[1..].trim_end_matches(['!', '-']);
        match &s[..1] {
            "s" | "w" => {
                t += 1;
                let x = single(t, 0, body.parse().unwrap(), shape);
                let weak = &s[..1] == "w";
                m.say(&format!("S {t}"));
                let r = commit(
                    &db,
                    x,
                    if weak {
                        Durability::Process
                    } else {
                        Durability::Durable
                    },
                )
                .unwrap();
                m.say(&format!("{} {t}", if weak { "W" } else { "A" }));
                m.say(&format!("R {t} {}", r.sequence()));
            }
            "g" => {
                let (n, k) = body.split_once('x').unwrap();
                let (n, k): (u32, u64) = (n.parse().unwrap(), k.parse().unwrap());
                let len = (n * 1024 - FRAME - 200) / k as u32 - ROWS;
                let first = t + 1;
                t += 1 + k;
                for t in first..=t {
                    m.say(&format!("S {t}"));
                }
                m.say("D 40"); // a slower disk keeps the leader busy while the group queues
                let ready = Barrier::new(k as usize + 1);
                std::thread::scope(|sc| {
                    for t in first + 1..=t {
                        let (db, m, ready) = (&db, &m, &ready);
                        sc.spawn(move || {
                            let w = stage(
                                db,
                                Tx {
                                    t,
                                    epoch: 0,
                                    len,
                                    gone: false,
                                },
                            )
                            .unwrap();
                            ready.wait();
                            while !db.stats().publishing {
                                std::thread::yield_now();
                            }
                            let r = w.commit_with(Durability::Durable).unwrap();
                            m.say(&format!("A {t}"));
                            m.say(&format!("R {t} {}", r.sequence()));
                        });
                    }
                    ready.wait();
                    let mut x = single(first, 0, 4, ' ');
                    x.gone = false;
                    let r = commit(&db, x, Durability::Durable).unwrap();
                    m.say(&format!("A {first}"));
                    m.say(&format!("R {first} {}", r.sequence()));
                });
                m.say("D 0");
            }
            "k" => {
                db.checkpoint().unwrap();
                let stats = db.stats();
                assert_eq!(stats.durable_sequence, Some(stats.sequence));
                assert_eq!(stats.checkpoint_sequence, Some(stats.sequence));
                m.say(&format!("A {t}"));
            }
            "y" => {
                db.sync().unwrap();
                m.say(&format!("A {t}"));
            }
            "t" | "c" => {
                let freed = if &s[..1] == "t" {
                    db.trim_files()
                } else {
                    db.compact_files()
                }
                .unwrap();
                settled(&db);
                m.say(&format!("A {t}"));
                m.say(&format!("N {i} freed {freed}"));
            }
            "m" | "p" => {
                // An exclusive writer whose whole tree is switched in by one publication.
                t += 1;
                let x = single(t, 0, body.parse().unwrap(), shape);
                m.say(&format!("S {t}"));
                let limits = MaintenanceOptions::default();
                let mut w = if &s[..1] == "m" {
                    db.maintenance(limits)
                } else {
                    db.repack(limits)
                }
                .unwrap();
                fill(&db, &mut w, x).unwrap();
                let r = w.try_publish().unwrap();
                drop(w);
                settled(&db);
                m.say(&format!("A {t}"));
                m.say(&format!("R {t} {}", r.sequence()));
            }
            "r" => {
                drop(db);
                db = tuned(options(limit).open(DB).unwrap());
                settled(&db);
                m.say(&format!("A {t}"));
            }
            _ => panic!("{s}"),
        }
        m.say(&format!("o {i}"));
        if overlap() {
            // Only a cut that wrapped sends a commit back, so count those.
            let now = log_end();
            wraps += usize::from(now < end && matches!(&s[..1], "s" | "w"));
            end = now;
            continue;
        }
        // Report the frames this step appended, read from the log itself.
        let s = db.stats();
        if s.log_used < used || s.checkpoint_sequence != check {
            used = 0;
            check = s.checkpoint_sequence;
        }
        let wal = File::open(WAL).unwrap();
        while used < s.log_used {
            let mut h = [0; 96];
            wal.read_exact_at(&mut h, START + used).unwrap();
            let n = |i: usize| u64::from_le_bytes(h[i..i + 8].try_into().unwrap());
            assert_eq!(&h[..4], b"ALDR");
            m.say(&format!("G {i} {} {}", n(24) - n(16) + 1, n(72) / 1024));
            used += n(72);
        }
    }
    // The case is there to cut the power around these.
    assert!(!overlap() || wraps >= 3, "{wraps} cuts sent the log back");
    m.say("END");
    loop {
        std::thread::park();
    }
}
/// Classify both witness slots without Alder's code, before it opens.
fn witnesses() -> String {
    let Ok(f) = File::open(WAL) else {
        return "nolog".into();
    };
    let sealed = |b: &[u8]| blake3::hash(&b[..b.len() - 16]).as_bytes()[..16] == b[b.len() - 16..];
    let mut out = Vec::new();
    for slot in 0..2u64 {
        let mut h = vec![0; 4096];
        if f.read_exact_at(&mut h, header(slot)).is_err() || !sealed(&h) {
            out.push((0, "torn".to_string()));
            continue;
        }
        let n = |i: usize| u64::from_le_bytes(h[i..i + 8].try_into().unwrap());
        assert_eq!(
            h[8],
            if layout() == LogLayout::Compact { 6 } else { 7 },
            "log format version"
        );
        let frame = |at: u64, len: u64| {
            let mut b = vec![0; len as usize];
            if f.read_exact_at(&mut b, at).is_err() {
                return "short";
            }
            if b[b.len() - 16..] == h[56..72] && sealed(&b) {
                "ok"
            } else if b.iter().all(|x| *x == 0) {
                "zero"
            } else if b.chunks(4096).any(|c| c.iter().all(|x| *x == 0)) {
                "holes"
            } else {
                "bad"
            }
        };
        let what = if &h[88..96] == b"ALDX0001" {
            let len = n(96);
            format!(
                "ext.area_{}.log_{}",
                frame(header(slot) + 4096, len),
                frame(n(48) - len, len)
            )
        } else if h[88..4080].iter().any(|b| *b != 0) {
            format!("inline.log_{}", frame(n(48) - 4096, 4096))
        } else {
            "plain".into()
        };
        out.push((n(32), what));
    }
    out.sort_by(|a, b| b.0.cmp(&a.0));
    format!("{} {}", out[0].1, out[1].1)
}
fn inspect(db: &Database) -> std::result::Result<Option<Vec<String>>, String> {
    let e = |what: &'static str| move |e: Error| format!("{what}: {e:?}");
    db.verify().map_err(e("verify"))?;
    let r = db.read().map_err(e("read"))?;
    let (kv, log) = match (r.store("kv"), r.store("log")) {
        (Ok(a), Ok(b)) => (a, b),
        _ => return Ok(None),
    };
    let rows = r.scan(&log, Scan::all()).map_err(e("journal"))?;
    let (mut model, mut seen, mut last) = (BTreeMap::new(), Vec::new(), None);
    for (i, row) in rows.iter().enumerate() {
        let (key, v): (&[u8], &[u8]) = (&row.0, &row.1);
        let x = Tx::parse(v).ok_or(format!("journal row {i} damaged"))?;
        let s = Stamp::decode(key).map_err(e("stamp"))?;
        if last.is_some_and(|l| l >= s.sequence()) {
            return Err(format!("journal order at {i}"));
        }
        last = Some(s.sequence());
        model.insert(x.key(), x.content());
        if x.gone {
            model.remove(&x.gone_key());
        }
        seen.push(format!("{}.{}", x.t, x.epoch));
    }
    let got: BTreeMap<Vec<u8>, Vec<u8>> = r
        .scan(&kv, Scan::all())
        .map_err(e("kv"))?
        .into_iter()
        .collect();
    if got != model {
        return Err(format!("kv differs from its journal of {}", seen.len()));
    }
    Ok(Some(seen))
}
fn check(limit: u64) {
    let m = Mail::new();
    loop {
        m.say("NEXT");
        let job = m.hear();
        let w: Vec<&str> = job.split(' ').collect();
        if w[0] == "STOP" {
            return;
        }
        // Buffered read: proves the previous image is not still in the page cache.
        let mut tag = [0u8; 32];
        {
            let f = File::open("/dev/vda").unwrap();
            let size: u64 = w[3].parse().unwrap();
            f.read_exact_at(&mut tag, size - 4096).unwrap();
        }
        if !tag.starts_with(format!("image {} ", w[1]).as_bytes()) {
            m.say("BAD RIG stale page cache");
            exit(1);
        }
        let o = Command::new("/fs").arg("up").output().unwrap();
        if !o.status.success() {
            m.say(&format!(
                "BAD mount: {}",
                String::from_utf8_lossy(&o.stderr)
            ));
            m.say("DONE");
            continue;
        }
        let out = std::panic::catch_unwind(|| -> std::result::Result<(), String> {
            if !Path::new(DB).exists() {
                m.say("ABSENT");
                return Ok(());
            }
            m.say(&format!("V {}", witnesses()));
            let db = options(limit)
                .open(DB)
                .map(tuned)
                .map_err(|e| format!("open: {e:?}"))?;
            let Some(had) = inspect(&db)? else {
                m.say("NOSTORE");
                return Ok(());
            };
            let r = had.len();
            m.say(&format!("OPEN {r} {}", had.join(",")));
            let epoch: u64 = w[2].parse().unwrap();
            if epoch == 0 {
                return Ok(());
            }
            // Both areas are rewritten after recovery, then a weak frame and a sync.
            let d = Durability::Durable;
            for (i, (kib, d)) in [(60, d), (12, d), (16, Durability::Process)]
                .into_iter()
                .enumerate()
            {
                let p = r + 1 + i;
                m.say(&format!("S {p}"));
                commit(&db, single(1001 + i as u64, epoch, kib, ' '), d)
                    .map_err(|e| format!("after recovery: {e:?}"))?;
                if d == Durability::Durable {
                    m.say(&format!("A {p}"));
                }
            }
            db.checkpoint()
                .map_err(|e| format!("checkpoint after recovery: {e:?}"))?;
            m.say(&format!("A {}", r + 3));
            match inspect(&db)? {
                Some(n) if n.len() == r + 3 => Ok(()),
                x => Err(format!("after new commits: {x:?}")),
            }
        });
        match out {
            Ok(Ok(())) => (),
            Ok(Err(e)) => m.say(&format!("BAD {e}")),
            Err(_) => m.say("BAD panic"),
        }
        let o = Command::new("/fs").arg("down").output().unwrap();
        if !o.status.success() {
            m.say("BAD RIG umount");
            exit(1);
        }
        m.say("DONE");
    }
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a[1].as_str() {
        "run" => run(&a[2], a[3].parse().unwrap()),
        "check" => check(a[2].parse().unwrap()),
        _ => panic!(),
    }
}
