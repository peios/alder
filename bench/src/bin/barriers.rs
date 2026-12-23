//! Measure a log barrier with and without a checkpoint's data barrier beside it.
//!
//! Alder holds its writer through a checkpoint, so its own log barriers never
//! overlap the data barrier. This program issues the two file patterns directly
//! to show what a durable commit would wait for if they did overlap. It uses no
//! Alder code and makes no claim about a design that overlaps them.
//!
//! One thread appends a frame and a witness block to a log file at a fixed
//! arrival rate and confirms both with one `fdatasync`. A second thread
//! writes `pages` blocks at random slots of a data file every `interval`
//! milliseconds, then issues the three barriers of a checkpoint.
//!
//! - `mode=alone` runs the log thread only.
//! - `mode=serial` makes each side wait for the other, as the writer lock does.
//! - `mode=overlap` lets both run at once.
//!
//! Both files are written in full and synced first, unless `fresh=true`
//! leaves the data file as unwritten reserved space. Latency is counted from
//! the planned arrival. Service time covers the log write and barrier alone.
//!
//! `group=N` lets one barrier confirm up to `N` commits that are already due,
//! as Alder's group commit does. Without it a log thread that falls behind
//! serves one commit per barrier, which overstates the queue. Each commit of
//! a group has its own latency and shares the group's service time.

#![forbid(unsafe_code)]

use rustix::fs::{FallocateFlags, fallocate, fdatasync};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const BLOCK: usize = 4096;

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn provision(file: &File, bytes: u64, written: bool) {
    fallocate(file, FallocateFlags::empty(), 0, bytes).unwrap();
    if written {
        let zeros = vec![0u8; 1 << 20];
        for offset in (0..bytes).step_by(zeros.len()) {
            file.write_all_at(&zeros, offset).unwrap();
        }
    }
    file.sync_all().unwrap();
}

fn rank(sorted: &[u64], per_mille: usize, need: usize) -> String {
    if sorted.len() < need {
        return String::new();
    }
    sorted[(sorted.len() * per_mille).div_ceil(1000).max(1) - 1].to_string()
}

fn spread(mut values: Vec<u64>) -> String {
    values.sort_unstable();
    format!(
        "{},{},{},{},{},{}",
        values.len(),
        rank(&values, 500, 1),
        rank(&values, 950, 20),
        rank(&values, 990, 100),
        rank(&values, 999, 1000),
        rank(&values, 1000, 1)
    )
}

fn main() {
    let mut seconds: u64 = 20;
    let mut rate: u64 = 1000;
    let mut frame: usize = 4096;
    let mut pages: u64 = 890;
    let mut interval: u64 = 250;
    let mut mode = String::from("overlap");
    let mut log_mib: u64 = 64;
    let mut data_mib: u64 = 512;
    let mut fresh = false;
    let mut seed: u64 = 1;
    let mut group: u64 = 1;
    for arg in std::env::args().skip(1) {
        let (key, raw) = arg.split_once('=').expect("expected name=value");
        match key {
            "seconds" => seconds = raw.parse().unwrap(),
            "rate" => rate = raw.parse().unwrap(),
            "frame" => frame = raw.parse().unwrap(),
            "pages" => pages = raw.parse().unwrap(),
            "interval" => interval = raw.parse().unwrap(),
            "mode" => mode = raw.into(),
            "log_mib" => log_mib = raw.parse().unwrap(),
            "data_mib" => data_mib = raw.parse().unwrap(),
            "fresh" => fresh = raw.parse().unwrap(),
            "seed" => seed = raw.parse().unwrap(),
            "group" => group = raw.parse().unwrap(),
            _ => panic!("unknown argument {key}"),
        }
    }
    assert!(matches!(mode.as_str(), "alone" | "serial" | "overlap"));
    assert!(seconds > 0 && rate > 0 && interval > 0 && pages > 0 && group > 0);
    assert!(frame.is_multiple_of(BLOCK) && frame > 0 && frame as u64 <= log_mib << 19);
    let slots = (data_mib << 20) / BLOCK as u64 - 2;
    assert!(pages <= slots);

    let parent = std::path::Path::new("target").join("alder-barriers");
    std::fs::create_dir_all(&parent).unwrap();
    let directory = tempfile::tempdir_in(&parent).unwrap();
    let open = |name: &str| {
        File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(directory.path().join(name))
            .unwrap()
    };
    let (log, data) = (open("wal"), open("data"));
    provision(&log, log_mib << 20, true);
    provision(&data, data_mib << 20, !fresh);
    File::open(directory.path()).unwrap().sync_all().unwrap();

    let turn = Arc::new(Mutex::new(()));
    let stop = Arc::new(AtomicBool::new(false));
    let start = Instant::now();
    let checkpoints = (mode != "alone").then(|| {
        let (turn, stop, serial) = (turn.clone(), stop.clone(), mode == "serial");
        std::thread::spawn(move || {
            let page = vec![0xa5u8; BLOCK];
            // Start, end of the writes, end of the data barrier, end.
            let mut spans = Vec::new();
            let mut next = start + Duration::from_millis(interval / 2);
            let mut round = 0u64;
            while !stop.load(Relaxed) {
                if let Some(delay) = next.checked_duration_since(Instant::now()) {
                    std::thread::sleep(delay.min(Duration::from_millis(20)));
                    continue;
                }
                next += Duration::from_millis(interval);
                let guard = serial.then(|| turn.lock().unwrap());
                let began = start.elapsed().as_nanos() as u64;
                // A stride coprime with the slot count visits distinct slots.
                let first = mix(seed ^ round) % slots;
                for i in 0..pages {
                    let slot = (first + i * 7919) % slots;
                    data.write_all_at(&page, (2 + slot) * BLOCK as u64).unwrap();
                }
                let wrote = start.elapsed().as_nanos() as u64;
                fdatasync(&data).unwrap();
                let synced = start.elapsed().as_nanos() as u64;
                for anchor in 0..2 {
                    data.write_all_at(&page, anchor * BLOCK as u64).unwrap();
                    fdatasync(&data).unwrap();
                }
                spans.push((began, wrote, synced, start.elapsed().as_nanos() as u64));
                drop(guard);
                round += 1;
            }
            spans
        })
    });

    let buffer = vec![0x5au8; frame];
    let witness = vec![0x3cu8; BLOCK];
    let area = (log_mib << 20) - 2 * BLOCK as u64;
    let total = seconds * rate;
    // Planned arrival, start of service and end, in nanoseconds from the start.
    let mut commits = Vec::with_capacity(total as usize);
    let planned = |i: u64| start + Duration::from_nanos(i * 1_000_000_000 / rate);
    let (mut next, mut barriers) = (0, 0u64);
    while next < total {
        while let Some(delay) = planned(next).checked_duration_since(Instant::now()) {
            std::thread::sleep(delay);
        }
        let guard = (mode == "serial").then(|| turn.lock().unwrap());
        // Everything due by now joins this barrier, up to the group limit.
        let now = Instant::now();
        let mut end = next + 1;
        while end < total && end - next < group && planned(end) <= now {
            end += 1;
        }
        let began = start.elapsed().as_nanos() as u64;
        for i in next..end {
            let offset = 2 * BLOCK as u64 + (i * frame as u64) % (area - frame as u64 + 1);
            log.write_all_at(&buffer, offset / BLOCK as u64 * BLOCK as u64)
                .unwrap();
        }
        log.write_all_at(&witness, (barriers % 2) * BLOCK as u64)
            .unwrap();
        fdatasync(&log).unwrap();
        let done = start.elapsed().as_nanos() as u64;
        drop(guard);
        for i in next..end {
            commits.push(((planned(i) - start).as_nanos() as u64, began, done));
        }
        next = end;
        barriers += 1;
    }
    stop.store(true, Relaxed);
    let spans = checkpoints.map_or_else(Vec::new, |thread| thread.join().unwrap());

    // A commit meets a checkpoint if any part of its service overlaps one.
    let meets = |began: u64, end: u64| spans.iter().any(|s| s.0 < end && began < s.3);
    let service = |keep: &dyn Fn(u64, u64) -> bool| {
        commits
            .iter()
            .filter(|c| keep(c.1, c.2))
            .map(|c| c.2 - c.1)
            .collect::<Vec<_>>()
    };
    let columns = "n,p50_ns,p95_ns,p99_ns,p999_ns,max_ns";
    let named = |prefix: &str| {
        columns
            .split(',')
            .map(|c| format!("{prefix}_{c}"))
            .collect::<Vec<_>>()
            .join(",")
    };
    println!(
        "mode,pages,interval_ms,rate,frame,fresh,seed,group,log_barriers,checkpoints,{},{},{},{},{},{}",
        named("latency"),
        named("service"),
        named("service_beside"),
        named("service_clear"),
        named("data_barrier"),
        named("checkpoint"),
    );
    println!(
        "{mode},{pages},{interval},{rate},{frame},{fresh},{seed},{group},{barriers},{},{},{},{},{},{},{}",
        spans.len(),
        spread(commits.iter().map(|c| c.2 - c.0).collect()),
        spread(service(&|_, _| true)),
        spread(service(&|began, end| meets(began, end))),
        spread(service(&|began, end| !meets(began, end))),
        spread(spans.iter().map(|s| s.2 - s.1).collect()),
        spread(spans.iter().map(|s| s.3 - s.0).collect()),
    );
}
