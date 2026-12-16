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
    let (_, slot) = Witness::latest(&t.dev).unwrap();
    let offset = slot as u64 * BLOCK;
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
