//! Measure checkpoint cost and first reads after rewriting a hot or
//! disjoint set. Each pass is a permutation of all keys in the hot half.
//! page_reads counts Alder reads, including OS cache hits.

#![forbid(unsafe_code)]

use alder::{Database, Durability, Options, Store};
use std::time::Instant;

const VALUE: usize = 512;

fn change(db: &Database, store: &Store, start: u64, n: u64, version: u8) {
    let mut value = [version; VALUE];
    for base in (start..start + n).step_by(1024) {
        let mut tx = db.write().unwrap();
        for key in base..(base + 1024).min(start + n) {
            value[..8].copy_from_slice(&key.to_be_bytes());
            tx.put(store, key.to_be_bytes(), value).unwrap();
        }
        tx.commit_with(Durability::Process).unwrap();
    }
}

fn pass(db: &Database, store: &Store, n: u64, seed: u64, expected: u8) -> (u128, u64) {
    let reads = db.stats().page_reads;
    let start = Instant::now();
    let view = db.read().unwrap();
    let mut value = [expected; VALUE];
    for i in 0..n {
        let key = i.wrapping_mul(2 * seed + 1).wrapping_add(seed) & (n - 1);
        value[..8].copy_from_slice(&key.to_be_bytes());
        assert_eq!(view.get(store, key.to_be_bytes()).unwrap().unwrap(), value);
    }
    (start.elapsed().as_micros(), db.stats().page_reads - reads)
}

fn main() {
    let mut rows: u64 = 16384;
    let mut cache: usize = 64;
    let mut rounds: u8 = 4;
    let mut seed: u64 = 41;
    let mut disjoint = false;
    for arg in std::env::args().skip(1) {
        let (key, raw) = arg.split_once('=').unwrap();
        match key {
            "rows" => rows = raw.parse().unwrap(),
            "cache" => cache = raw.parse().unwrap(),
            "rounds" => rounds = raw.parse().unwrap(),
            "seed" => seed = raw.parse().unwrap(),
            "disjoint" => disjoint = raw.parse().unwrap(),
            _ => panic!("unknown argument {key}"),
        }
    }
    assert!(rows.is_power_of_two() && rows <= 65536 && rounds > 0 && seed <= u32::MAX as u64);
    let mut options = Options::default();
    options.cache_bytes = cache << 20;
    options.dirty_bytes = 128 << 20;
    std::fs::create_dir_all("target").unwrap();
    let tmp = tempfile::tempdir_in("target").unwrap();
    let path = tmp.path().join("db");
    let db = options.create(&path).unwrap();
    let store = db.create_store("s").unwrap();
    change(&db, &store, 0, rows * 2, 0);
    db.checkpoint().unwrap();
    db.trim(0).unwrap();
    db.resize_cache(options.cache_bytes);
    let (_, initial_reads) = pass(&db, &store, rows, seed, 0);
    pass(&db, &store, rows, seed, 0);
    let mut checkpoint = 0;
    let mut first = 0;
    let mut second = 0;
    let mut first_reads = 0;
    let mut second_reads = 0;
    let mut edit = 0;
    let mut edit_reads = 0;
    for version in 1..=rounds {
        let before = db.stats();
        let start = Instant::now();
        change(&db, &store, if disjoint { rows } else { 0 }, rows, version);
        // Isolate data sealing from the outstanding redo barrier.
        db.sync().unwrap();
        edit += start.elapsed().as_micros();
        let staged = db.stats();
        assert_eq!(
            before.checkpoint_sequence, staged.checkpoint_sequence,
            "implicit checkpoint"
        );
        edit_reads += staged.page_reads - before.page_reads;
        let start = Instant::now();
        db.checkpoint().unwrap();
        checkpoint += start.elapsed().as_micros();
        let sealed = db.stats();
        assert_eq!(sealed.checkpoint_sequence, Some(staged.sequence));
        assert!(sealed.cache_bytes <= options.cache_bytes);
        let expected = if disjoint { 0 } else { version };
        let (us, reads) = pass(&db, &store, rows, seed, expected);
        first += us;
        first_reads += reads;
        let (us, reads) = pass(&db, &store, rows, seed, expected);
        second += us;
        second_reads += reads;
    }
    let pages = db.stats().live_pages;
    drop(db);
    let db = options.open(&path).unwrap();
    let view = db.read().unwrap();
    let store = view.store("s").unwrap();
    for key in 0..2 * rows {
        let expected = if (key >= rows) == disjoint { rounds } else { 0 };
        let mut value = [expected; VALUE];
        value[..8].copy_from_slice(&key.to_be_bytes());
        assert_eq!(view.get(&store, key.to_be_bytes()).unwrap().unwrap(), value);
    }
    println!(
        "seed,rows,disjoint,cache_mib,rounds,pages,initial_reads,edit_reads,edit_us,checkpoint_us,first_reads,first_us,second_reads,second_us,combined_us"
    );
    let combined = edit + checkpoint + first + second;
    println!(
        "{seed},{rows},{disjoint},{cache},{rounds},{pages},{initial_reads},{edit_reads},{edit},{checkpoint},{first_reads},{first},{second_reads},{second},{combined}"
    );
}
