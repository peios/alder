//! A single barrier is safe only when the witness itself supplies the
//! one frame it could precede to disk.
use super::*;
use crate::format::hash;

fn change(n: u8, len: usize) -> Changes {
    Changes::from([(key(1), Some(vec![n; len].into()))])
}

fn provision() -> Trial {
    let mut t = open(empty()).unwrap();
    t.disk.log.ensure(&t.dev, LIMITS, 32, 32 * BLOCK).unwrap();
    t
}

fn result(t: &Trial, n: u8, len: usize) {
    assert_eq!(t.disk.seq(), n as u64);
    let value = t.tree.get(&t.pager, &key(1)).unwrap();
    assert_eq!(value, Some(vec![n; len]));
}

fn syncs(t: &mut Trial, n: u8, len: usize, durable: bool) -> usize {
    let before = t.dev.calls().len();
    t.append(&change(n, len), n as u64, durable).unwrap();
    t.dev.calls()[before..]
        .iter()
        .filter(|call| **call == (Call::Sync, Wal))
        .count()
}

#[test]
fn one_barrier_only_for_a_complete_copy_and_previously_proved_prefix() {
    let mut t = provision();
    // 3992 bytes available, minus 96 bytes header, 9 bytes framing and a 16-byte key.
    assert_eq!(syncs(&mut t, 1, 3871, true), 1);
    assert_eq!(syncs(&mut t, 2, 3872, true), 2);
    assert_eq!(syncs(&mut t, 3, 10_000, true), 2);
    assert_eq!(syncs(&mut t, 4, 5, false), 0);
    assert_eq!(syncs(&mut t, 5, 5, true), 2);
    assert_eq!(syncs(&mut t, 6, 0, true), 1);
    t.seal().unwrap();
    assert_eq!(syncs(&mut t, 7, 7, true), 1);
    result(
        &open(t.dev.image().after_power_loss(Survivors::Nothing)).unwrap(),
        7,
        7,
    );
}

#[test]
fn witness_recovers_every_subset_of_the_primary_sectors_and_reused_log() {
    let mut t = provision();
    t.append(&change(1, 3871), 1, true).unwrap();
    t.seal().unwrap();
    let stale = t.dev.image().read(Wal, LOG_START, BLOCK_SIZE);
    t.append(&change(2, 3871), 2, true).unwrap();
    let image = t.dev.image().after_power_loss(Survivors::Nothing);
    for mask in 0..256u16 {
        let mut torn = image.clone();
        for i in 0..8 {
            if mask & (1 << i) != 0 {
                torn.overwrite(
                    Wal,
                    LOG_START + (i * 512) as u64,
                    &stale[i * 512..(i + 1) * 512],
                );
            }
        }
        let recovered = open(torn).unwrap_or_else(|e| panic!("sector mask {mask:#x}: {e}"));
        result(&recovered, 2, 3871);
        if mask == 255 {
            let mut count = 0;
            for again in recovered.dev.trace().crashes(cuts()) {
                let db = open(again.image).unwrap_or_else(|e| panic!("{:?}: {e}", again.point));
                result(&db, 2, 3871);
                count += 1;
            }
            assert!(count > 20);
        }
    }
}

#[test]
fn no_gap_no_foreign_frame_and_no_ignored_read_error() {
    let mut t = provision();
    t.append(&change(1, 1), 1, true).unwrap();
    let previous = t.disk.log.tip;
    t.append(&change(2, 1), 2, true).unwrap();
    let image = t.dev.image().after_power_loss(Survivors::Nothing);
    let mut missing = image.clone();
    missing.overwrite(Wal, LOG_START, &[0; BLOCK_SIZE]);
    assert!(matches!(open(missing), Err(Error::Corrupt(_))));
    // A different well-formed primary linked to the same predecessor
    // contradicts the witness. Never overwrite it to make the check pass.
    let mut other = image.clone();
    let (bytes, _) = redo::encode(2, 2, previous.previous, &change(9, 1)).unwrap();
    other.overwrite(Wal, previous.offset, &bytes);
    assert!(matches!(open(other), Err(Error::Corrupt(_))));
    // A buggy writer with a good outer seal but a damaged copy.
    let mut broken = image.clone();
    let slot = Witness::latest(&t.dev).unwrap().slot;
    let offset = meta::header(slot);
    let mut raw = broken.read(Wal, offset, BLOCK_SIZE);
    raw[92] ^= 1;
    let seal = hash(&raw[..BLOCK_SIZE - 16]);
    raw[BLOCK_SIZE - 16..].copy_from_slice(&seal);
    broken.overwrite(Wal, offset, &raw);
    assert!(matches!(open(broken), Err(Error::Corrupt(_))));
    let err = FaultDevice::new(image);
    // The two metadata reads and one complete initial frame precede the final primary.
    err.inject(Fault::on(Call::Read).file(Wal).after(3));
    assert!(matches!(start(err.clone(), LIMITS), Err(Error::Io(_))));
    assert!(!err.calls().iter().any(|(call, _)| *call == Call::Write));
}

#[test]
fn complete_witness_only_torn_witness_and_weak_successors() {
    let mut t = provision();
    t.append(&change(1, 9), 1, true).unwrap();
    let begin = t.dev.position();
    t.append(&change(2, 9), 2, true).unwrap();
    let stable = t.dev.position();
    t.append(&change(3, 9), 3, false).unwrap();
    t.append(&change(4, 9), 4, true).unwrap();
    let all = t.dev.position();
    let mut count = 0;
    for crash in t.dev.trace().crashes(Cuts {
        samples: 16,
        ..cuts()
    }) {
        let cut = crash.point.cut;
        if cut < begin {
            continue;
        }
        let recovered = open(crash.image).unwrap_or_else(|e| panic!("{:?}: {e}", crash.point));
        let n = recovered.disk.seq() as u8;
        let lower = if cut >= all {
            4
        } else if cut >= stable {
            2
        } else {
            1
        };
        assert!((lower..=4).contains(&n), "{:?} -> {n}", crash.point);
        result(&recovered, n, 9);
        count += 1;
    }
    assert!(count > 20);
}

#[test]
fn failed_repair_cannot_destroy_the_only_good_copy() {
    let mut t = provision();
    t.append(&change(1, 95), 1, true).unwrap();
    let mut missing = t.dev.image().after_power_loss(Survivors::Nothing);
    missing.overwrite(Wal, LOG_START, &[0; BLOCK_SIZE]);
    let device = FaultDevice::new(missing);
    device.inject(Fault::on(Call::Write).file(Wal).partial(71));
    assert!(matches!(start(device.clone(), LIMITS), Err(Error::Io(_))));
    for survivor in [Survivors::Nothing, Survivors::Everything] {
        result(
            &open(device.image().after_power_loss(survivor)).unwrap(),
            1,
            95,
        );
    }
}

/// A torn header can become checksum-valid again when a later write
/// changes a sector containing only zeros, without replacing the header.
#[test]
fn a_torn_witness_cannot_be_completed_by_a_write_in_a_new_epoch() {
    let mut t = provision();
    t.append(&change(1, 3871), 1, true).unwrap();
    t.append(&change(2, 8), 2, true).unwrap();
    let mut first = t.dev.image().after_power_loss(Survivors::Nothing);
    let current = Witness::latest(&t.dev).unwrap().slot;
    let slot = meta::header(1 - current);
    t.append(&change(3, 8), 3, true).unwrap();
    let lost = t.dev.image().read(Wal, slot, BLOCK_SIZE);
    // Lose the entire primary. The alternate header survives, except
    // sector 3 still contains bytes of the first (large) witness.
    first.overwrite(Wal, slot, &lost[..1536]);
    first.overwrite(Wal, slot + 2048, &lost[2048..]);
    let mut reopened = open(first).unwrap();
    result(&reopened, 2, 8);
    let mut second = reopened.dev.image().after_power_loss(Survivors::Nothing);
    reopened.append(&change(3, 19), 3, true).unwrap();
    // This time only sector 3 lands. It used to resurrect the lost
    // epoch's witness with the higher generation and make open fail.
    let replaced = reopened.dev.image().read(Wal, slot + 1536, 512);
    second.overwrite(Wal, slot + 1536, &replaced);
    result(&open(second).unwrap(), 2, 8);
}

fn merge_sectors(old: &[u8], new: &[u8], mask: u8) -> [u8; BLOCK_SIZE] {
    let mut mixed = [0; BLOCK_SIZE];
    for (i, bytes) in mixed.chunks_exact_mut(512).enumerate() {
        let source = if mask & (1 << i) == 0 { old } else { new };
        bytes.copy_from_slice(&source[i * 512..(i + 1) * 512]);
    }
    mixed
}

#[test]
#[ignore = "exhaustive two-interruption qualification, run with --release"]
fn all_sector_subsets_across_a_recovery_and_another_interruption() {
    // Rewrite a large witness with a small one. Every sector of this
    // alternate slot changes, including the sectors which become zero.
    let mut t = provision();
    t.append(&change(1, 3871), 1, true).unwrap();
    t.append(&change(2, 8), 2, true).unwrap();
    let old = t.dev.image();
    let first_offset = meta::header(1 - Witness::latest(&t.dev).unwrap().slot);
    let a = old.read(Wal, first_offset, BLOCK_SIZE);
    t.append(&change(3, 8), 3, true).unwrap();
    let new = t.dev.image();
    let b = new.read(Wal, first_offset, BLOCK_SIZE);
    let mut checked = 0;
    for had_primary in [false, true] {
        for p in 0..=255u8 {
            let left = merge_sectors(&a, &b, p);
            let mut first = if had_primary {
                new.clone()
            } else {
                old.clone()
            };
            first.overwrite(Wal, first_offset, &left);
            let n = if had_primary || left[..] == b {
                3u8
            } else {
                2u8
            };
            // 0 = second small frame missing, 1 = second small frame
            // present, 2 = larger frame followed by plain witness,
            // 3 = file growth followed by plain witness.
            for mode in 0..4 {
                let mut restarted = open(first.clone()).unwrap();
                result(&restarted, n, 8);
                let before = restarted.dev.image();
                let width = if mode == 2 { 6400 } else { 13 };
                if mode == 3 {
                    let log = &mut restarted.disk.log;
                    log.ensure(&restarted.dev, LIMITS, log.slots() + 1, 0)
                        .unwrap();
                } else {
                    restarted
                        .append(&change(n + 1, width), u64::from(n) + 1, true)
                        .unwrap();
                }
                let second_offset = meta::header(Witness::latest(&restarted.dev).unwrap().slot);
                let after = restarted.dev.image();
                let c = before.read(Wal, second_offset, BLOCK_SIZE);
                let d = after.read(Wal, second_offset, BLOCK_SIZE);
                for q in 0..=255u8 {
                    let right = merge_sectors(&c, &d, q);
                    let mut second = if mode == 0 {
                        before.clone()
                    } else {
                        after.clone()
                    };
                    second.overwrite(Wal, second_offset, &right);
                    let advanced = (mode != 3) && (mode != 0 || right[..] == d);
                    let recovered = open(second).unwrap_or_else(|e| {
                        panic!("first {had_primary} / {p:#x}, next {mode} / {q:#x}: {e}")
                    });
                    if advanced {
                        result(&recovered, n + 1, width)
                    } else {
                        result(&recovered, n, 8)
                    }
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 524_288);
    eprintln!("{checked} combinations of interrupted witnesses");
}

/// Versions 1 to 3 kept both copies of each header in the first two blocks of files that could be
/// as short as two blocks. Versions 4 and 5 kept every chain of frames in one run. Such a database
/// is named as unsupported, and nothing is written.
#[test]
fn an_older_layout_is_refused_before_any_write() {
    let current = empty();
    for (anchor, witness) in [(1u32, 1u32), (1, 2), (3, 3), (4, 4), (5, 5)] {
        // Whether the files kept their short length or were copied into longer ones.
        for len in [4 * BLOCK, DATA_START + BLOCK] {
            let older = FaultDevice::new(Image::empty());
            for (file, version) in [(Data, anchor), (Wal, witness)] {
                let mut raw = current.read(file, 0, BLOCK_SIZE);
                raw[8..12].copy_from_slice(&version.to_le_bytes());
                let seal = hash(&raw[..BLOCK_SIZE - 16]);
                raw[BLOCK_SIZE - 16..].copy_from_slice(&seal);
                older.grow(file, len).unwrap();
                older.write(file, 0, &raw).unwrap();
                older.write(file, BLOCK, &raw).unwrap();
                older.sync(file).unwrap();
            }
            let d = FaultDevice::new(older.image().after_power_loss(Survivors::Nothing));
            assert!(matches!(
                start(d.clone(), LIMITS),
                Err(Error::UnsupportedFormat)
            ));
            assert_eq!(d.position(), 0);
        }
    }
}

#[test]
fn a_second_interruption_during_header_repair_cannot_poison_the_next_epoch() {
    let mut t = provision();
    t.append(&change(1, 3871), 1, true).unwrap();
    t.append(&change(2, 8), 2, true).unwrap();
    let mut lost = t.dev.image();
    let slot = meta::header(1 - Witness::latest(&t.dev).unwrap().slot);
    let old = lost.read(Wal, slot, BLOCK_SIZE);
    t.append(&change(3, 8), 3, true).unwrap();
    let new = t.dev.image().read(Wal, slot, BLOCK_SIZE);
    lost.overwrite(Wal, slot, &merge_sectors(&old, &new, 0xf7));
    let repaired = open(lost).unwrap();
    result(&repaired, 2, 8);
    let mut count = 0;
    for interrupted in repaired.dev.trace().crashes(cuts()) {
        let mut t =
            open(interrupted.image).unwrap_or_else(|e| panic!("{:?}: {e}", interrupted.point));
        let n = t.disk.seq() as u8;
        assert!((2..=3).contains(&n));
        result(&t, n, 8);
        let before = t.dev.position();
        t.append(&change(n + 1, 17), u64::from(n) + 1, true)
            .unwrap();
        let after = t.dev.position();
        for crash in t
            .dev
            .trace()
            .crashes(cuts())
            .filter(|c| c.point.cut >= before)
        {
            let db = open(crash.image)
                .unwrap_or_else(|e| panic!("{:?} then {:?}: {e}", interrupted.point, crash.point));
            if db.disk.seq() == u64::from(n) + 1 {
                result(&db, n + 1, 17)
            } else {
                assert!(crash.point.cut < after);
                result(&db, n, 8);
            }
            count += 1;
        }
    }
    assert!(count > 100);
}
