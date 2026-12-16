//! Reproducible in-memory cost measurements for [`Tree`].
//!
//! Exercises the real safe in-memory path (`Pager::new(None, 0)`) without
//! assuming durability or weakening page invariants. Run single-threaded in
//! release mode for stable timings:
//!
//! `cargo test --release -p alder tree::costs::in_memory_tree_costs -- --ignored --nocapture --test-threads=1`

use super::*;
use crate::format::{Bytes, Changes};
use crate::pager::Pager;
use crate::range::Interval;
use std::hint::black_box;
use std::ops::Bound;
use std::time::Instant;

const WARMUP: usize = 1;
const TRIALS: usize = 5;

#[derive(Clone, Copy)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

#[derive(Clone, Copy)]
enum Shape {
    /// ~64B UD index: 48B key (16B store + 16B bucketed prefix + 16B id), 16B value.
    Ud64,
    /// ~512B record: 64B key (16B store + 24B bucketed prefix + 24B id), 448B value.
    Rec512,
    /// Long shared prefix below SEGMENT (768B): 384B key (360B shared prefix), 32B value.
    Prefix384,
    /// Multi-segment keys >= SEGMENT (768B): 1024B key (16 first-segment prefixes), 64B value.
    Suffix1024,
}

impl Shape {
    const ALL: [Self; 4] = [Self::Ud64, Self::Rec512, Self::Prefix384, Self::Suffix1024];

    fn name(self) -> &'static str {
        match self {
            Self::Ud64 => "ud64 (48B k + 16B v)",
            Self::Rec512 => "rec512 (64B k + 448B v)",
            Self::Prefix384 => "prefix384 (384B k, 360B pfx + 32B v)",
            Self::Suffix1024 => "suffix1024 (1024B k >= SEG + 64B v)",
        }
    }

    fn base_keys(self) -> usize {
        match self {
            Self::Ud64 => 32_768,
            Self::Rec512 => 16_384,
            Self::Prefix384 => 8_192,
            Self::Suffix1024 => 4_096,
        }
    }

    fn key_len(self) -> usize {
        match self {
            Self::Ud64 => 48,
            Self::Rec512 => 64,
            Self::Prefix384 => 384,
            Self::Suffix1024 => 1024,
        }
    }

    fn value_len(self) -> usize {
        match self {
            Self::Ud64 => 16,
            Self::Rec512 => 448,
            Self::Prefix384 => 32,
            Self::Suffix1024 => 64,
        }
    }

    fn make_key(self, id: u64, bucket_override: Option<u8>) -> Bytes {
        let len = self.key_len();
        let mut buf = vec![0u8; len];
        // 16B internal store identity prefix, matching Alder's internal key layout.
        buf[..16].copy_from_slice(b"alder-store-0001");
        let tail = id.to_be_bytes();
        match self {
            Self::Ud64 => {
                // 8 buckets with shared 16B structured index prefix, then 16B unique suffix.
                let bucket = bucket_override.unwrap_or(((id >> 8) % 8) as u8);
                buf[16..31].fill(0x30 + bucket);
                buf[31] = b'/';
                buf[32..40].copy_from_slice(&tail);
                buf[40..48].copy_from_slice(&tail.map(|b| b ^ 0x5a));
            }
            Self::Rec512 => {
                let bucket = bucket_override.unwrap_or(((id >> 8) % 16) as u8);
                buf[16..39].fill(0x41 + bucket);
                buf[39] = b':';
                buf[40..48].copy_from_slice(&tail);
                buf[48..56].copy_from_slice(&tail.map(|b| b.wrapping_add(1)));
                buf[56..64].copy_from_slice(&tail.map(|b| b ^ 0xa5));
            }
            Self::Prefix384 => {
                let bucket = bucket_override.unwrap_or(((id >> 8) % 4) as u8);
                buf[16..359].fill(0x61 + bucket);
                buf[359] = b'/';
                buf[360..368].copy_from_slice(&tail);
                buf[368..376].copy_from_slice(&tail.map(|b| b ^ 0x3c));
                buf[376..384].copy_from_slice(&tail);
            }
            Self::Suffix1024 => {
                // 16 distinct 768B first segments, each rooting a suffix subtree with
                // a long shared 232B second-segment prefix.
                let seg = bucket_override.unwrap_or(((id >> 8) % 16) as u8);
                buf[16..SEGMENT - 1].fill(0x50 + seg);
                buf[SEGMENT - 1] = b'/';
                buf[SEGMENT..1000].fill(0x70 + (seg & 3));
                buf[1000..1008].copy_from_slice(&tail);
                buf[1008..1016].copy_from_slice(&tail.map(|b| b ^ 0x69));
                buf[1016..1024].copy_from_slice(&tail);
            }
        }
        Bytes::from(buf)
    }

    fn make_value(self, tag: u64) -> Bytes {
        let len = self.value_len();
        let mut buf = vec![(tag as u8).wrapping_mul(31).wrapping_add(7); len];
        let stamp = tag.to_le_bytes();
        let copy = stamp.len().min(len);
        buf[..copy].copy_from_slice(&stamp[..copy]);
        Bytes::from(buf)
    }
}

struct Fixture {
    shape: Shape,
    pager: Pager,
    tree: Tree,
    keys: Vec<Bytes>,
}

impl Fixture {
    fn build(shape: Shape) -> Self {
        let pager = Pager::new(None, 0);
        let n = shape.base_keys();
        let mut rng = Rng(0x5eed_cafe_1234_5678 ^ (n as u64));
        let mut keys = Vec::with_capacity(n);
        let mut changes = Changes::new();
        for i in 0..n {
            // Mix bits so base keys are well distributed across buckets.
            let id = rng.next() & 0x0000_ffff_ffff_fffe;
            let k = shape.make_key(id, None);
            let v = shape.make_value(i as u64);
            if changes.insert(k.clone(), Some(v)).is_none() {
                keys.push(k);
            }
        }
        keys.sort();
        let plan = Tree::default().edit(&pager, &changes).unwrap();
        assert!(plan.retired.is_empty());
        Self {
            shape,
            pager,
            tree: plan.tree,
            keys,
        }
    }

    fn scattered_batches(&self, batch_size: usize, rounds: usize, seed: u64) -> Vec<Changes> {
        let mut rng = Rng(seed);
        let mut batches = Vec::with_capacity(rounds);
        let mut seq = 1u64 << 48;
        for r in 0..rounds {
            let mut changes = Changes::new();
            while changes.len() < batch_size {
                let k = if rng.below(2) == 0 {
                    // Existing key overwrite.
                    self.keys[rng.below(self.keys.len())].clone()
                } else {
                    // Fresh key insert in the same namespace.
                    seq += 2;
                    let id = (rng.next() & 0x0000_ffff_ffff_fffe) | 1;
                    self.shape.make_key(id, None)
                };
                changes.insert(k, Some(self.shape.make_value((r as u64) ^ seq)));
            }
            batches.push(changes);
        }
        batches
    }

    fn monotonic_batches(&self, batch_size: usize, rounds: usize) -> Vec<Changes> {
        let mut batches = Vec::with_capacity(rounds);
        // Append strictly beyond the highest existing bucket so edits hit the hot right edge.
        let mut next_id = 0x0100_0000_0000_0000u64;
        for r in 0..rounds {
            let mut changes = Changes::new();
            for _ in 0..batch_size {
                let k = self.shape.make_key(next_id, Some(0x1f));
                next_id += 1;
                changes.insert(k, Some(self.shape.make_value(next_id ^ r as u64)));
            }
            batches.push(changes);
        }
        batches
    }

    fn probe_keys(&self, count: usize, seed: u64) -> Vec<Bytes> {
        let mut rng = Rng(seed);
        (0..count)
            .map(|_| self.keys[rng.below(self.keys.len())].clone())
            .collect()
    }

    fn miss_keys(&self, count: usize, seed: u64) -> Vec<Bytes> {
        let mut rng = Rng(seed);
        (0..count)
            .map(|_| {
                // Odd low bit never appears in the base tree.
                let id = (rng.next() & 0x0000_ffff_ffff_fffe) | 1;
                self.shape.make_key(id, None)
            })
            .collect()
    }

    fn scan_ranges(&self, count: usize, rows: usize, seed: u64) -> Vec<Interval> {
        let mut rng = Rng(seed);
        let max_start = self.keys.len().saturating_sub(rows + 1).max(1);
        (0..count)
            .map(|_| Interval {
                low: Bound::Included(self.keys[rng.below(max_start)].clone()),
                high: Bound::Unbounded,
            })
            .collect()
    }
}

struct Summary {
    median_ns: u64,
    min_ns: u64,
    max_ns: u64,
    per_unit_ns: u64,
    checksum: u64,
}

fn measure(ops: usize, units: usize, mut f: impl FnMut() -> u64) -> Summary {
    let mut checksum = 0u64;
    for _ in 0..WARMUP {
        checksum ^= black_box(f());
    }
    let mut samples = Vec::with_capacity(TRIALS);
    for _ in 0..TRIALS {
        let t0 = Instant::now();
        checksum ^= black_box(f());
        samples.push(t0.elapsed().as_nanos() as u64);
    }
    samples.sort_unstable();
    let median = samples[samples.len() / 2];
    Summary {
        median_ns: median / ops.max(1) as u64,
        min_ns: samples[0] / ops.max(1) as u64,
        max_ns: samples[samples.len() - 1] / ops.max(1) as u64,
        per_unit_ns: median / units.max(1) as u64,
        checksum,
    }
}

fn print_row(label: &str, unit_name: &str, s: &Summary) {
    println!(
        "  {label:<28} {:>9} ns/op  ({:>8}..{:<8})  {:>7} ns/{unit_name}",
        s.median_ns, s.min_ns, s.max_ns, s.per_unit_ns
    );
}

fn run_profile(shape: Shape) -> u64 {
    let fx = Fixture::build(shape);
    let height = fx.tree.root.as_ref().map_or(0, Link::height);
    println!(
        "\n=== {} | base={} keys | height={} | dirty={} pages | mem={} KiB ===",
        shape.name(),
        fx.keys.len(),
        height,
        fx.tree.dirty_count(),
        fx.tree.memory() / 1024
    );

    let mut acc = 0u64;

    // 1. Write workloads: 1 / 32 / 256 edits, scattered and monotonic.
    let edit_cases = [(1usize, 256usize), (32, 48), (256, 16)];
    for (batch_size, rounds) in edit_cases {
        let scattered = fx.scattered_batches(batch_size, rounds, 0x1000 + batch_size as u64);
        let s = measure(rounds, rounds * batch_size, || {
            let mut tree = fx.tree.clone();
            for batch in &scattered {
                tree = tree.edit(&fx.pager, batch).unwrap().tree;
            }
            tree.dirty_count() ^ tree.memory() as u64
        });
        acc ^= s.checksum;
        print_row(&format!("edit scattered x{batch_size}"), "edit", &s);

        let monotonic = fx.monotonic_batches(batch_size, rounds);
        let m = measure(rounds, rounds * batch_size, || {
            let mut tree = fx.tree.clone();
            for batch in &monotonic {
                tree = tree.edit(&fx.pager, batch).unwrap().tree;
            }
            tree.dirty_count() ^ tree.memory() as u64
        });
        acc ^= m.checksum;
        print_row(&format!("edit monotonic x{batch_size}"), "edit", &m);
    }

    // 2. Point reads: get_into (reused buffer), get (allocating), and misses.
    let hits = fx.probe_keys(4096, 0x2000);
    let mut scratch = Vec::with_capacity(shape.value_len());
    let s_get_into = measure(hits.len(), hits.len(), || {
        let mut total = 0u64;
        for k in &hits {
            let found = fx.tree.get_into(&fx.pager, k, &mut scratch).unwrap();
            assert!(found);
            total = total.wrapping_add(scratch.len() as u64);
        }
        total
    });
    acc ^= s_get_into.checksum;
    print_row("get_into (hit, reused buf)", "get ", &s_get_into);

    let s_get = measure(hits.len(), hits.len(), || {
        let mut total = 0u64;
        for k in &hits {
            let val = fx.tree.get(&fx.pager, k).unwrap().unwrap();
            total = total.wrapping_add(val.len() as u64);
        }
        total
    });
    acc ^= s_get.checksum;
    print_row("get (hit, alloc Vec)", "get ", &s_get);

    let misses = fx.miss_keys(4096, 0x2001);
    let s_miss = measure(misses.len(), misses.len(), || {
        let mut total = 0u64;
        for k in &misses {
            let found = fx.tree.get_into(&fx.pager, k, &mut scratch).unwrap();
            assert!(!found);
            total += u64::from(found);
        }
        total
    });
    acc ^= s_miss.checksum;
    print_row("get_into (miss)", "get ", &s_miss);

    // 3. Ordered reads: forward scans of 16 and 128 rows, plus keys_only 128.
    for (rows, rounds) in [(16usize, 512usize), (128, 256)] {
        let ranges = fx.scan_ranges(rounds, rows, 0x3000 + rows as u64);
        let s_scan = measure(rounds, rounds * rows, || {
            let mut total = 0u64;
            for r in &ranges {
                let got = fx
                    .tree
                    .scan(
                        &fx.pager,
                        r,
                        Chunk {
                            reverse: false,
                            keys_only: false,
                            rows,
                            bytes: usize::MAX,
                        },
                    )
                    .unwrap();
                assert_eq!(got.len(), rows);
                total = total.wrapping_add(got.last().unwrap().0.len() as u64);
            }
            total
        });
        acc ^= s_scan.checksum;
        print_row(&format!("scan forward {rows} rows"), "row ", &s_scan);
    }

    let ranges128 = fx.scan_ranges(256, 128, 0x3080);
    let s_keys = measure(256, 256 * 128, || {
        let mut total = 0u64;
        for r in &ranges128 {
            let got = fx
                .tree
                .scan(
                    &fx.pager,
                    r,
                    Chunk {
                        reverse: false,
                        keys_only: true,
                        rows: 128,
                        bytes: usize::MAX,
                    },
                )
                .unwrap();
            assert_eq!(got.len(), 128);
            total = total.wrapping_add(got.last().unwrap().0.len() as u64);
        }
        total
    });
    acc ^= s_keys.checksum;
    print_row("scan keys_only 128 rows", "row ", &s_keys);

    acc
}

#[test]
#[ignore = "cost measurement benchmark; run in release mode with --ignored --nocapture --test-threads=1"]
fn in_memory_tree_costs() {
    let mut checksum = 0u64;
    for shape in Shape::ALL {
        checksum ^= run_profile(shape);
    }
    black_box(checksum);
}
