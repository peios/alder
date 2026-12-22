use std::collections::BTreeSet;
use std::io::{ErrorKind, Result};

use super::{
    Call, Collateral, CrashPoint, Fault, FaultDevice, Image, Interruption, Plan, SECTOR, Survivors,
    Trace,
};
use crate::device::FileId::{Data, Log};
use crate::device::{Device, FileId};

/// Returns a device whose files hold `len` durable zero bytes.
fn provisioned(len: u64) -> FaultDevice {
    let device = FaultDevice::new(Image::empty());
    for file in [Data, Log] {
        device.grow(file, len).unwrap();
        device.sync(file).unwrap();
    }
    FaultDevice::new(device.image())
}

fn contents(image: &Image) -> [Vec<u8>; 2] {
    [Data, Log].map(|file| image.read(file, 0, image.len(file) as usize))
}

fn lost(device: &FaultDevice) -> Image {
    device.image().after_power_loss(Survivors::Nothing)
}

fn plan(samples: usize) -> Plan {
    Plan {
        samples,
        ..Plan::default()
    }
}

#[test]
fn matches_flat_files_for_unaligned_operations() {
    const LEN: usize = 20_000;
    let device = provisioned(LEN as u64);
    let mut flat = [vec![0; LEN], vec![0; LEN]];
    let mut durable = flat.clone();
    for step in 0..2_000_u64 {
        let index = (super::mix(step, &[0]) % 2) as usize;
        let file = [Data, Log][index];
        let offset = super::mix(step, &[1]) as usize % LEN;
        let len = super::mix(step, &[2]) as usize % (LEN - offset).min(9_000);
        if step % 50 == 49 {
            device.sync(file).unwrap();
            durable[index] = flat[index].clone();
        } else {
            device
                .write(file, offset as u64, &vec![step as u8; len])
                .unwrap();
            flat[index][offset..offset + len].fill(step as u8);
        }
        let mut read = vec![0; len];
        device.read(file, offset as u64, &mut read).unwrap();
        assert!(
            read == flat[index][offset..offset + len],
            "read at step {step}"
        );
        if step % 25 == 24 {
            assert!(contents(&device.image()) == flat, "cache at step {step}");
            assert!(
                contents(&lost(&device)) == durable,
                "storage at step {step}"
            );
        }
    }
    assert!(
        contents(&device.trace().replay(CrashPoint {
            cut: device.position(),
            interruption: Interruption::Process { applied: 0 },
        })) == flat
    );
}

#[test]
fn sync_covers_only_its_own_file() {
    let device = provisioned(1024);
    device.write(Data, 0, b"data").unwrap();
    device.write(Log, 0, b"log").unwrap();
    device.sync(Log).unwrap();
    assert_eq!(lost(&device).read(Data, 0, 4), [0; 4]);
    assert_eq!(lost(&device).read(Log, 0, 3), b"log");
    assert!(device.image().has_unsynced(Data));
    assert!(!device.image().has_unsynced(Log));
}

#[test]
fn contents_sync_covers_overwrites_but_not_growth_or_what_lies_past_it() {
    let device = provisioned(1024);
    device.write(Data, 0, b"old").unwrap();
    device.grow(Data, 2048).unwrap();
    device.write(Data, 1024, b"new").unwrap();
    device.sync_contents(Data).unwrap();

    let survived = lost(&device);
    assert_eq!(survived.len(Data), 1024);
    assert_eq!(survived.read(Data, 0, 3), b"old");
    assert!(device.image().has_unsynced(Data));
    // The growth can still survive on its own, with or without the bytes written into it.
    let kept = device.image().after_power_loss(Survivors::Everything);
    assert_eq!(kept.read(Data, 1024, 3), b"new");

    device.sync(Data).unwrap();
    assert_eq!(lost(&device).read(Data, 1024, 3), b"new");
    assert!(!device.image().has_unsynced(Data));
}

#[test]
fn contents_sync_covers_nothing_until_a_sync_confirms_a_restored_reservation() {
    let device = provisioned(2048);
    device.write(Data, 1024, b"hidden").unwrap();
    device.sync(Data).unwrap();
    // Even without a truncation the reservation may have been restored.
    device.recover_length(Log, 2048).unwrap();
    device.write(Log, 0, b"log").unwrap();
    device.sync_contents(Log).unwrap();
    assert_eq!(lost(&device).read(Log, 0, 3), [0; 3]);

    device.recover_length(Data, 1024).unwrap();
    device.grow(Data, 2048).unwrap();
    device.write(Data, 512, b"below").unwrap();
    device.write(Data, 1024, b"regrown").unwrap();
    device.sync_contents(Data).unwrap();
    let survived = lost(&device);
    assert_eq!(survived.read(Data, 512, 5), [0; 5]);
    assert_eq!(survived.len(Data), 2048);
    assert_eq!(survived.read(Data, 1024, 6), b"hidden");

    for file in [Data, Log] {
        device.sync(file).unwrap();
    }
    device.write(Data, 512, b"after").unwrap();
    device.write(Log, 0, b"new").unwrap();
    device.sync_contents(Data).unwrap();
    device.sync_contents(Log).unwrap();
    assert_eq!(lost(&device).read(Data, 512, 5), b"after");
    assert_eq!(lost(&device).read(Data, 1024, 7), b"regrown");
    assert_eq!(lost(&device).read(Log, 0, 3), b"new");
}

#[test]
fn a_failed_contents_sync_leaves_its_writes_uncertain_like_a_failed_sync() {
    let device = provisioned(1024);
    device.write(Data, 0, b"lost").unwrap();
    device.inject(Fault::on(Call::Sync));
    device.sync_contents(Data).unwrap_err();
    device.sync_contents(Data).unwrap();
    device.sync(Data).unwrap();
    assert_eq!(lost(&device).read(Data, 0, 4), [0; 4]);
    assert_eq!(
        device
            .image()
            .after_power_loss(Survivors::Everything)
            .read(Data, 0, 4),
        b"lost"
    );
}

#[test]
fn unsynced_writes_can_reach_storage_in_any_combination() {
    let device = provisioned(4096);
    for (file, offset) in [(Data, 0), (Log, 0), (Data, 2048)] {
        device.write(file, offset, &[1]).unwrap();
    }
    let trace = device.trace();
    let combinations: BTreeSet<_> = trace
        .crashes(plan(8))
        .filter(|crash| crash.point.cut == trace.len())
        .map(|crash| [(Data, 0), (Log, 0), (Data, 2048)].map(|(f, o)| crash.image.read(f, o, 1)[0]))
        .collect();
    assert_eq!(combinations.len(), 8);
}

#[test]
fn power_loss_keeps_old_or_new_sectors_and_tears_within_one() {
    let device = provisioned(4096);
    device.write(Data, 0, &[1; 4096]).unwrap();
    device.sync(Data).unwrap();
    device.write(Data, 0, &[2; 4096]).unwrap();
    device.write(Data, 0, &[3; 4096]).unwrap();

    let image = device.image();
    let mut whole = BTreeSet::new();
    let mut torn = 0;
    for seed in 0..200 {
        let sectors = image
            .after_power_loss(Survivors::Sectors(seed))
            .read(Data, 0, 4096);
        for sector in sectors.chunks(SECTOR) {
            assert!(sector.iter().all(|byte| *byte == sector[0]));
            whole.insert(sector[0]);
        }
        let spliced = image
            .after_power_loss(Survivors::Torn(seed))
            .read(Data, 0, 4096);
        assert!(spliced.iter().all(|byte| (1..=3).contains(byte)));
        let is_torn = |sector: &[u8]| sector.windows(2).any(|pair| pair[0] != pair[1]);
        assert!(
            spliced.chunks(SECTOR).any(is_torn),
            "seed {seed} tore nothing"
        );
        torn += spliced
            .chunks(SECTOR)
            .filter(|sector| is_torn(sector))
            .count();
    }
    assert_eq!(whole, BTreeSet::from([1, 2, 3]));
    assert!(torn > 200);
}

#[test]
fn unsynced_growth_can_vanish_or_survive_in_part() {
    let device = provisioned(1000);
    device.grow(Data, 9000).unwrap();
    device.write(Data, 900, &[7; 8100]).unwrap();

    let without_growth = device.image().after_power_loss(Survivors::Newest);
    assert_eq!(without_growth.len(Data), 1000);
    assert_eq!(without_growth.read(Data, 900, 100), [7; 100]);

    // Space regained after a truncation must not reveal the bytes which were lost.
    let regrown = FaultDevice::new(without_growth);
    regrown.grow(Data, 9000).unwrap();
    assert_eq!(regrown.image().read(Data, 1000, 8000), [0; 8000]);

    let lengths: BTreeSet<u64> = (0..100)
        .map(|seed| {
            device
                .image()
                .after_power_loss(Survivors::Sectors(seed))
                .len(Data)
        })
        .collect();
    assert!(lengths.iter().all(|len| (1000..=9000).contains(len)));
    assert!(lengths.len() > 3, "{lengths:?}");

    device.sync(Data).unwrap();
    assert_eq!(lost(&device).read(Data, 900, 8100), [7; 8100]);
}

#[test]
fn matches_flat_files_across_truncation_and_regrowth() {
    const MAX: u64 = 40 * SECTOR as u64;
    for seed in 0..20 {
        let device = FaultDevice::new(Image::empty());
        let mut flat: Vec<u8> = Vec::new();
        let mut durable = flat.clone();
        for step in 0..300_u64 {
            let random = |unit: u64| super::mix(seed, &[step, unit]);
            let len = flat.len() as u64;
            match random(0) % 8 {
                0 => {
                    let through = random(1) % (len / SECTOR as u64 + 1) * SECTOR as u64;
                    device.recover_length(Data, through).unwrap();
                    flat.truncate(through as usize);
                }
                1 | 2 => {
                    let grown = len + random(1) % (MAX - len + 1);
                    device.grow(Data, grown).unwrap();
                    flat.resize(grown as usize, 0);
                }
                3 => {
                    device.sync(Data).unwrap();
                    durable = flat.clone();
                }
                _ if len > 0 => {
                    let offset = random(1) % len;
                    let count = random(2) % (len - offset).min(3000) + 1;
                    let bytes = vec![step as u8; count as usize];
                    device.write(Data, offset, &bytes).unwrap();
                    flat[offset as usize..(offset + count) as usize].fill(step as u8);
                }
                _ => {}
            }
            let image = device.image();
            let place = format!("seed {seed}, step {step}");
            assert!(contents(&image)[0] == flat, "cache, {place}");
            let kept = image.after_power_loss(Survivors::Everything);
            assert!(contents(&kept)[0] == flat, "everything kept, {place}");
            let lost = image.after_power_loss(Survivors::Nothing);
            assert!(contents(&lost)[0] == durable, "everything lost, {place}");
        }
    }
}

/// Holds one durable sector of each number from one to eight, truncated to two and regrown to
/// six. The third sector was then written again.
fn regrown() -> FaultDevice {
    let device = provisioned(4096);
    for sector in 0..8 {
        let bytes = [sector as u8 + 1; SECTOR];
        device.write(Data, sector * SECTOR as u64, &bytes).unwrap();
    }
    device.sync(Data).unwrap();
    device.recover_length(Data, 1024).unwrap();
    let error = device.read(Data, 1024, &mut [0]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    device.grow(Data, 3072).unwrap();
    assert_eq!(device.image().read(Data, 1024, 2048), [0; 2048]);
    device.write(Data, 1024, &[9; SECTOR]).unwrap();
    device
}

fn sectors(image: &Image) -> Vec<u8> {
    let bytes = image.read(Data, 0, image.len(Data) as usize);
    let whole = |sector: &[u8]| sector.iter().all(|byte| *byte == sector[0]);
    assert!(bytes.chunks(SECTOR).all(whole));
    bytes.chunks(SECTOR).map(|sector| sector[0]).collect()
}

#[test]
fn unsynced_truncation_is_kept_whole_or_undone_whole() {
    const OLD: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
    let device = regrown();
    let image = device.image();
    let survivors = (0..8)
        .map(Survivors::Subset)
        .chain((0..500).map(Survivors::Sectors));
    let seen: BTreeSet<Vec<u8>> = survivors
        .map(|survivors| sectors(&image.after_power_loss(survivors)))
        .collect();
    // Either every old sector returns or none does, whatever happened to the growth and write.
    let mut possible = BTreeSet::from([OLD.to_vec(), vec![1, 2]]);
    for len in 3..=6 {
        for third in [0, 9] {
            let mut contents = vec![0; len];
            contents[..3].copy_from_slice(&[1, 2, third]);
            possible.insert(contents);
        }
    }
    assert_eq!(seen, possible);

    for seed in 0..500 {
        let torn = image.after_power_loss(Survivors::Torn(seed));
        assert_eq!(torn.read(Data, 0, 1024), image.read(Data, 0, 1024));
        if torn.len(Data) == 4096 {
            assert_eq!(sectors(&torn), OLD);
        } else {
            let regrown = torn.read(Data, 1024, torn.len(Data) as usize - 1024);
            let (third, rest) = regrown.split_at(regrown.len().min(SECTOR));
            assert!(third.iter().all(|byte| [0, 9].contains(byte)));
            assert!(rest.iter().all(|byte| *byte == 0));
        }
    }

    // The choice stays open across a process crash until this file is synced.
    let restarted = FaultDevice::new(image);
    restarted.sync(Log).unwrap();
    assert_eq!(sectors(&restarted.image()), [1, 2, 9, 0, 0, 0]);
    assert_eq!(sectors(&lost(&restarted)), OLD);
    restarted.sync(Data).unwrap();
    assert!(!restarted.image().has_unsynced(Data));
    assert_eq!(sectors(&lost(&restarted)), [1, 2, 9, 0, 0, 0]);
}

#[test]
fn failed_sync_leaves_a_truncation_uncertain() {
    let device = regrown();
    device.inject(Fault::on(Call::Sync));
    device.sync(Data).unwrap_err();
    device.sync(Data).unwrap();
    let results: BTreeSet<_> = [Survivors::Nothing, Survivors::Everything]
        .map(|survivors| sectors(&device.image().after_power_loss(survivors)))
        .into();
    assert_eq!(
        results,
        BTreeSet::from([vec![1, 2, 3, 4, 5, 6, 7, 8], vec![1, 2, 9, 0, 0, 0]])
    );

    // A running system never shows what it has hidden, even once its cache is dropped.
    for seed in 0..20 {
        let evicted = device.trace().replay(CrashPoint {
            cut: device.position(),
            interruption: Interruption::ProcessEvicted { seed },
        });
        assert_eq!(sectors(&evicted), [1, 2, 9, 0, 0, 0]);
    }

    // Later growth which becomes durable settles the truncation before it, but not the write.
    device.grow(Data, 3584).unwrap();
    device.sync(Data).unwrap();
    let results: BTreeSet<_> = (0..20)
        .map(|seed| {
            let survivors = Survivors::Sectors(seed);
            sectors(&device.image().after_power_loss(survivors))
        })
        .collect();
    assert_eq!(
        results,
        BTreeSet::from([vec![1, 2, 0, 0, 0, 0, 0], vec![1, 2, 9, 0, 0, 0, 0]])
    );
}

#[test]
fn recover_length_checks_the_reservation_and_can_fail() {
    let device = provisioned(4096);
    let before = device.position();
    let error = device.recover_length(Data, 4608).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    assert_eq!(device.position(), before);
    // Each successful call may have restored the reservation, even at the same length.
    device.recover_length(Data, 4096).unwrap();
    device.fail_recover_length(Data, false);
    device.recover_length(Log, 4096).unwrap();
    let restored = device.position();
    assert_eq!(restored, before + 2);
    device.recover_length(Data, 1024).unwrap_err();
    assert_eq!(device.position(), restored);
    device.fail_recover_length(Data, true);
    device.recover_length(Data, 1024).unwrap_err();
    assert_eq!(device.len(Data).unwrap(), 1024);
    assert_eq!(lost(&device).len(Data), 4096);
    device.recover_length(Data, 512).unwrap();

    // A truncation has no partial process effect, and every crash of it replays exactly.
    let trace = device.trace();
    let mut lengths = BTreeSet::new();
    for crash in trace.crashes(plan(8)) {
        let replayed = trace.replay(crash.point);
        assert!(contents(&replayed) == contents(&crash.image));
        lengths.insert(crash.image.len(Data));
    }
    assert_eq!(lengths, BTreeSet::from([512, 1024, 4096]));
}

#[test]
fn process_crash_keeps_unsynced_changes_at_risk() {
    let device = provisioned(4096);
    device.write(Log, 0, b"cached").unwrap();
    let point = CrashPoint {
        cut: 1,
        interruption: Interruption::Process { applied: 0 },
    };
    let restarted = FaultDevice::new(device.trace().replay(point));
    let mut read = [0; 6];
    restarted.read(Log, 0, &mut read).unwrap();
    assert_eq!(&read, b"cached");
    assert_eq!(lost(&restarted).read(Log, 0, 6), [0; 6]);

    // Syncing an inherited change after the restart makes it durable.
    restarted.sync(Log).unwrap();
    assert_eq!(lost(&restarted).read(Log, 0, 6), b"cached");
}

#[test]
fn process_crash_can_interrupt_a_write() {
    let device = provisioned(4096);
    device.write(Data, 0, &[9; 4096]).unwrap();
    let prefixes: Vec<usize> = device
        .trace()
        .crashes(plan(0))
        .filter(|crash| crash.point.cut == 0)
        .map(|crash| crash.image.read(Data, 0, 4096))
        .map(|bytes| bytes.iter().take_while(|byte| **byte == 9).count())
        .collect();
    assert!(
        prefixes.iter().any(|len| (1..4096).contains(len)),
        "{prefixes:?}"
    );
}

#[test]
fn later_sync_does_not_repair_a_failed_one() {
    let device = provisioned(4096);
    device.write(Data, 0, &[1; SECTOR]).unwrap();
    device.write(Data, 2048, &[1; SECTOR]).unwrap();
    device.inject(Fault::on(Call::Sync));
    device.sync(Data).unwrap_err();
    device.write(Data, 2048, &[2; SECTOR]).unwrap();
    device.sync(Data).unwrap();

    let image = device.image();
    assert_eq!(image.read(Data, 0, 1), [1]);
    assert_eq!(lost(&device).read(Data, 0, 1), [0]);
    assert_eq!(
        image
            .after_power_loss(Survivors::Everything)
            .read(Data, 0, 1),
        [1]
    );
    assert_eq!(lost(&device).read(Data, 2048, 1), [2]);

    // Once evicted from the cache, the stored contents are what a restarted process reads.
    let evicted: BTreeSet<u8> = (0..20)
        .map(|seed| {
            let interruption = Interruption::ProcessEvicted { seed };
            let image = device.trace().replay(CrashPoint {
                cut: device.position(),
                interruption,
            });
            assert!(!image.has_unsynced(Data));
            image.read(Data, 0, 1)[0]
        })
        .collect();
    assert_eq!(evicted, BTreeSet::from([0, 1]));
}

#[test]
fn injected_faults_select_calls_and_apply_partial_effects() {
    let device = provisioned(4096);
    device.inject(Fault::on(Call::Write).file(Log).after(1).partial(700));
    device.write(Data, 0, &[1; 1024]).unwrap();
    device.write(Log, 0, &[1; 1024]).unwrap();
    device.write(Data, 0, &[2; 1024]).unwrap();
    assert_eq!(
        device.write(Log, 0, &[2; 1024]).unwrap_err().kind(),
        ErrorKind::Other
    );
    let written = device.image().read(Log, 0, 1024);
    assert!(written[..700].iter().all(|byte| *byte == 2));
    assert!(written[700..].iter().all(|byte| *byte == 1));
    device.write(Log, 0, &[3; 1024]).unwrap();

    device.inject(Fault::on(Call::Read));
    let mut buf = [0; 8];
    device.read(Data, 0, &mut buf).unwrap_err();
    assert_ne!(buf, [2; 8]);
    device.read(Data, 0, &mut buf).unwrap();
    assert_eq!(buf, [2; 8]);

    device.inject(Fault::any().sticky().kind(ErrorKind::NotConnected));
    for _ in 0..3 {
        assert_eq!(
            device.len(Data).unwrap_err().kind(),
            ErrorKind::NotConnected
        );
        assert_eq!(
            device.sync(Data).unwrap_err().kind(),
            ErrorKind::NotConnected
        );
    }
    device.clear_faults();
    assert_eq!(device.len(Data).unwrap(), 4096);
    assert_eq!(
        device
            .calls()
            .iter()
            .filter(|call| **call == (Call::Write, Log))
            .count(),
        3
    );
}

#[test]
fn full_disk_refuses_growth() {
    let device = provisioned(1000);
    device.set_capacity(3000);
    device.grow(Data, 2000).unwrap();
    assert_eq!(
        device.grow(Log, 1001).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    device.grow(Log, 500).unwrap();
    assert_eq!(device.len(Log).unwrap(), 1000);

    device.set_capacity(u64::MAX);
    device.inject(Fault::on(Call::Grow).partial(100));
    assert_eq!(
        device.grow(Log, 2000).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(device.len(Log).unwrap(), 1100);
}

#[test]
fn access_past_the_end_is_refused() {
    let device = provisioned(100);
    let before = device.position();
    assert_eq!(
        device.write(Data, 99, &[1; 2]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        device.write(Data, u64::MAX, &[1]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let error = device.read(Data, 99, &mut [0; 2]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    assert_eq!(device.position(), before);
}

#[test]
fn images_copy_devices_and_accept_deliberate_damage() {
    let device = provisioned(10_000);
    device.write(Data, 5000, b"kept").unwrap();
    let mut image = Image::from_device(&device).unwrap();
    assert!(contents(&image) == contents(&device.image()));
    assert!(!image.has_unsynced(Data));

    let original = image.clone();
    image.overwrite(Data, 5001, b"X");
    assert_eq!(image.read(Data, 5000, 4), b"kXpt");
    assert_eq!(original.read(Data, 5000, 4), b"kept");
}

#[test]
fn stride_keeps_sync_boundaries() {
    let device = provisioned(4096);
    for step in 0..40 {
        device.write(Data, step * 8, &[1]).unwrap();
        if step == 20 {
            device.sync(Data).unwrap();
        }
    }
    let trace = device.trace();
    let cuts: BTreeSet<usize> = trace
        .crashes(Plan {
            stride: 1000,
            ..plan(0)
        })
        .map(|crash| crash.point.cut)
        .collect();
    assert_eq!(cuts, BTreeSet::from([0, 21, 22, 41]));
}

#[test]
fn crash_points_replay_exactly() {
    let device = FaultDevice::new(Image::empty());
    let mut toy = Toy::recover(&device, Bug::None).unwrap();
    toy.commit().unwrap();
    device.inject(Fault::on(Call::Sync).file(Data));
    toy.commit().unwrap_err();
    let trace = device.trace();
    let first: Vec<_> = trace.crashes(plan(20)).collect();
    let second: Vec<_> = trace.crashes(plan(20)).map(|crash| crash.point).collect();
    assert_eq!(
        first.iter().map(|crash| crash.point).collect::<Vec<_>>(),
        second
    );
    for crash in &first {
        let replayed = trace.replay(crash.point);
        assert!(
            contents(&replayed) == contents(&crash.image),
            "{:?}",
            crash.point
        );
        for file in [Data, Log] {
            assert_eq!(replayed.has_unsynced(file), crash.image.has_unsynced(file));
        }
    }
    assert!(first.iter().any(|crash| {
        matches!(
            crash.point.interruption,
            Interruption::ProcessEvicted { .. }
        )
    }));
}

/// Smallest useful client: two alternating values in `Data`, each published by a checksummed
/// anchor in `Log`. It exists to show that the simulator notices real ordering mistakes.
struct Toy<'a> {
    device: &'a FaultDevice,
    bug: Bug,
    sequence: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Bug {
    None,
    SkipDataSync,
    SkipLogSync,
    PublishBeforeData,
    TrustCacheOnRestart,
    AcceptTornAnchor,
}

const VALUE: usize = 1500;
const SLOT: u64 = 4096;
const TOY_LEN: u64 = 2 * SLOT;

fn slot(sequence: u64) -> u64 {
    sequence % 2 * SLOT
}

fn value(sequence: u64) -> Vec<u8> {
    (0..VALUE as u64)
        .map(|index| super::mix(sequence, &[index]) as u8)
        .collect()
}

/// A sequence and the digest of its value, at opposite ends of one sector so that only a torn or
/// partial write separates them.
fn anchor(sequence: u64) -> Vec<u8> {
    let mut bytes = vec![0; SECTOR];
    bytes[..8].copy_from_slice(&sequence.to_le_bytes());
    bytes[SECTOR - 8..].copy_from_slice(&super::mix(sequence, &[]).to_le_bytes());
    bytes
}

impl<'a> Toy<'a> {
    fn recover(device: &'a FaultDevice, bug: Bug) -> Result<Self> {
        for file in [Data, Log] {
            device.grow(file, TOY_LEN)?;
            if bug != Bug::TrustCacheOnRestart {
                device.sync(file)?;
            }
        }
        let mut sequence = 0;
        let mut chosen = Vec::new();
        for offset in [0, SLOT] {
            let mut bytes = vec![0; SECTOR];
            device.read(Log, offset, &mut bytes)?;
            let found = u64::from_le_bytes(bytes[..8].try_into().unwrap());
            if found > sequence && (bug == Bug::AcceptTornAnchor || bytes == anchor(found)) {
                sequence = found;
                chosen = bytes;
            }
        }
        if sequence > 0 {
            let mut bytes = vec![0; VALUE];
            device.read(Data, slot(sequence), &mut bytes)?;
            if bytes != value(sequence) || chosen != anchor(sequence) {
                return Err(std::io::Error::other(format!(
                    "value {sequence} is damaged"
                )));
            }
        }
        Ok(Self {
            device,
            bug,
            sequence,
        })
    }

    fn commit(&mut self) -> Result<()> {
        let next = self.sequence + 1;
        if self.bug == Bug::PublishBeforeData {
            self.device.write(Log, slot(next), &anchor(next))?;
            self.device.sync(Log)?;
        }
        self.device.write(Data, slot(next), &value(next))?;
        if self.bug != Bug::SkipDataSync {
            self.device.sync(Data)?;
        }
        if self.bug != Bug::PublishBeforeData {
            self.device.write(Log, slot(next), &anchor(next))?;
            if self.bug != Bug::SkipLogSync {
                self.device.sync(Log)?;
            }
        }
        self.sequence = next;
        Ok(())
    }
}

struct Run {
    recovered: u64,
    /// Position at which recovery returned.
    opened: usize,
    trace: Trace,
    /// Each committed sequence, with the positions at which it began and was acknowledged.
    history: Vec<(u64, usize, usize)>,
}

/// Runs recovery and three commits.
fn run_toy(image: Image, bug: Bug) -> Result<Run> {
    let device = FaultDevice::new(image);
    let mut toy = Toy::recover(&device, bug)?;
    let recovered = toy.sequence;
    let opened = device.position();
    let mut history = Vec::new();
    for _ in 0..3 {
        let begun = device.position();
        toy.commit()?;
        history.push((toy.sequence, begun, device.position()));
    }
    Ok(Run {
        opened,
        recovered,
        trace: device.trace(),
        history,
    })
}

/// Interrupts a run, then interrupts each recovery. Returns the first broken guarantee.
fn explore_toy(bug: Bug) -> std::result::Result<usize, String> {
    let mut cases = 0;
    // Each entry holds an image and the bounds on the sequence it can recover.
    let mut pending = vec![(Image::empty(), 0, 0, 0, String::new())];
    while let Some((image, required, possible, depth, path)) = pending.pop() {
        cases += 1;
        let Run {
            opened,
            recovered,
            trace,
            history,
        } = run_toy(image, bug).map_err(|error| format!("{path}: {error}"))?;
        if !(required..=possible).contains(&recovered) {
            return Err(format!(
                "{path}: recovered {recovered}, not {required}..={possible}"
            ));
        }
        if depth == 2 {
            continue;
        }
        for crash in trace.crashes(plan(if depth == 0 { 16 } else { 4 })) {
            let cut = crash.point.cut;
            let acknowledged = history.iter().rfind(|(_, _, end)| *end <= cut);
            // An operation in progress can be partly applied, so its commit may be visible.
            let begun = history.iter().rfind(|(_, begin, _)| *begin <= cut);
            // A sequence that recovery has reported must not be lost afterwards.
            let required = if opened <= cut { recovered } else { required };
            let required = acknowledged.map_or(required, |(sequence, ..)| *sequence);
            let possible = begun.map_or(possible, |(sequence, ..)| *sequence);
            pending.push((
                crash.image,
                required,
                possible,
                depth + 1,
                format!("{path} {:?}", crash.point),
            ));
        }
    }
    Ok(cases)
}

#[test]
fn correct_client_survives_repeated_crashes() {
    let cases = explore_toy(Bug::None).unwrap();
    assert!(cases > 1_000, "only {cases} cases");
}

#[test]
fn planted_ordering_bugs_are_found() {
    for bug in [
        Bug::SkipDataSync,
        Bug::SkipLogSync,
        Bug::PublishBeforeData,
        Bug::TrustCacheOnRestart,
        Bug::AcceptTornAnchor,
    ] {
        let found = explore_toy(bug).expect_err("planted bug went unnoticed");
        assert!(
            found.contains("damaged") || found.contains("recovered"),
            "{bug:?} failed for another reason: {found}",
        );
    }
}

#[test]
fn every_failed_call_leaves_a_recoverable_client() {
    let clean = FaultDevice::new(Image::empty());
    let mut toy = Toy::recover(&clean, Bug::None).unwrap();
    toy.commit().unwrap();
    toy.commit().unwrap();
    for index in 0..clean.calls().len() {
        let device = FaultDevice::new(Image::empty());
        device.inject(Fault::any().after(index).partial(600));
        let mut acknowledged = 0;
        let outcome = Toy::recover(&device, Bug::None).and_then(|mut toy| {
            for _ in 0..2 {
                toy.commit()?;
                acknowledged = toy.sequence;
            }
            Ok(())
        });
        outcome.expect_err("the injected fault must surface");
        let cut = device.position();
        for crash in device
            .trace()
            .crashes(plan(16))
            .filter(|crash| crash.point.cut == cut)
        {
            let restarted = FaultDevice::new(crash.image);
            let recovered = Toy::recover(&restarted, Bug::None)
                .unwrap_or_else(|error| panic!("call {index}, {:?}: {error}", crash.point))
                .sequence;
            assert!(
                (acknowledged..=acknowledged + 1).contains(&recovered),
                "call {index}, {:?}: recovered {recovered} after {acknowledged}",
                crash.point,
            );
        }
    }
}

#[test]
fn sparse_large_devices_stay_cheap() {
    const LEN: u64 = 16 << 20;
    let device = provisioned(LEN);
    let file = |step: u64| -> FileId { if step % 4 == 3 { Log } else { Data } };
    for step in 0..400_u64 {
        device
            .write(
                file(step),
                super::mix(step, &[]) % (LEN / 4096) * 4096,
                &[1; 4096],
            )
            .unwrap();
        if step % 40 == 39 {
            device.sync(Data).unwrap();
            device.sync(Log).unwrap();
        }
    }
    let count = device.trace().crashes(plan(8)).count();
    assert!(count > 4_000, "only {count} cases");
}

/// Interruptions of a storage recovery which returns space reserved by an interrupted growth.
mod recovered_growth {
    use std::sync::Arc;

    use super::*;
    use crate::format::Changes;
    use crate::pager::Pager;
    use crate::storage::{BLOCK, Limits, Storage};
    use crate::tree::Tree;
    use crate::{Error, Options, SpaceReserve};

    const PAGE: usize = BLOCK as usize;
    /// The only sector of a page whose loss leaves the growth witness incomplete. It holds the end
    /// of the first commit's embedded frame, where every later witness has zeros.
    const STALE: usize = 1;
    /// A store identity, with nothing after it.
    const KEY: [u8; 16] = [7; 16];

    struct Opened {
        device: FaultDevice,
        storage: Storage,
        pager: Pager,
        tree: Tree,
    }

    fn limits() -> Limits {
        Options::default().limits().unwrap()
    }

    fn open(image: Image) -> crate::Result<Opened> {
        open_device(FaultDevice::new(image))
    }

    fn open_device(device: FaultDevice) -> crate::Result<Opened> {
        let shared: Arc<dyn Device> = Arc::new(device.clone());
        let pager = Pager::new(Some(shared.clone()), 64 << 10);
        let (storage, tree) = Storage::open(shared, &pager, limits())?;
        Ok(Opened {
            device,
            storage,
            pager,
            tree,
        })
    }

    /// Embedded in a witness, the first value reaches sector `STALE` and the others do not.
    fn row(sequence: u64) -> Vec<u8> {
        vec![sequence as u8; if sequence == 1 { 700 } else { 8 }]
    }

    impl Opened {
        fn commit(&mut self, sequence: u64) {
            let changes = Changes::from([(KEY[..].into(), Some(row(sequence).into()))]);
            self.tree = self
                .storage
                .commit(&self.pager, &changes, sequence, true, false)
                .unwrap()
                .0;
        }

        fn reserve(&mut self, blocks: (u64, u64)) {
            let reserve = SpaceReserve {
                data_bytes: blocks.0 * BLOCK,
                log_bytes: blocks.1 * BLOCK,
            };
            self.storage.set_reserve(reserve).unwrap();
        }

        /// Recovery must return the row of its sequence and keep exactly the proven space.
        fn check(&self, place: &str) -> u64 {
            let sequence = self.storage.seq();
            let found = self.tree.get(&self.pager, &KEY).unwrap();
            assert_eq!(found, Some(row(sequence)), "{place}");
            let lengths = [Data, Log].map(|file| self.device.image().len(file));
            assert_eq!(self.storage.file_sizes(), lengths.into(), "{place}");
            sequence
        }
    }

    /// Storage after a power loss during a growth, whose space is durable and whose witness lacks
    /// only sector `STALE`.
    struct Torn {
        image: Image,
        /// Offset and intended contents of the growth witness.
        witness: (u64, Vec<u8>),
        /// Proven file lengths before and after the growth.
        before: [u64; 2],
        after: [u64; 2],
    }

    fn torn_growth(blocks: (u64, u64)) -> Torn {
        let device = FaultDevice::new(Image::empty());
        Storage::create(Arc::new(device.clone()), limits()).unwrap();
        let mut database = open_device(device.clone()).unwrap();
        database.commit(1);
        database.commit(2);
        let old = device.image();
        database.reserve(blocks);
        let new = device.image();

        let page = |image: &Image, offset| image.read(Log, offset, PAGE);
        let changed: Vec<u64> = [0, crate::storage::GUARD]
            .into_iter()
            .filter(|offset| page(&old, *offset) != page(&new, *offset))
            .collect();
        let [offset] = changed[..] else {
            panic!("growth replaced {changed:?}")
        };
        let stale = page(&old, offset)[STALE * SECTOR..][..SECTOR].to_vec();
        let witness = page(&new, offset);
        assert!(stale.iter().any(|byte| *byte != 0));
        assert!(witness[STALE * SECTOR..][..SECTOR].iter().all(|b| *b == 0));

        let mut image = new.after_power_loss(Survivors::Nothing);
        image.overwrite(Log, offset + (STALE * SECTOR) as u64, &stale);
        Torn {
            image,
            witness: (offset, witness),
            before: [Data, Log].map(|file| old.len(file)),
            after: [Data, Log].map(|file| new.len(file)),
        }
    }

    /// Every combination of old and new sectors in the page being replaced at this cut, with the
    /// rest of the unsynced changes both lost and kept.
    fn mixtures(trace: &Trace, cut: usize, offset: u64) -> Vec<(String, Image)> {
        let power = |survivors| {
            trace.replay(CrashPoint {
                cut,
                interruption: Interruption::Power(survivors),
            })
        };
        let bases = [Survivors::Nothing, Survivors::Everything].map(|kept| (kept, power(kept)));
        let [old, new] = [&bases[0].1, &bases[1].1].map(|image| image.read(Log, offset, PAGE));
        if old == new {
            return Vec::new();
        }
        let mut images = Vec::new();
        for (kept, base) in &bases {
            for mask in 0..256_u32 {
                let mut image = base.clone();
                for sector in 0..PAGE / SECTOR {
                    let from = if mask >> sector & 1 == 1 { &new } else { &old };
                    let at = sector * SECTOR;
                    image.overwrite(Log, offset + at as u64, &from[at..at + SECTOR]);
                }
                let place = format!("cut {cut}, {kept:?}, witness sectors {mask:#04x}");
                images.push((place, image));
            }
        }
        images
    }

    /// Replacing the torn witness can complete it instead, if only the missing sector lands. It
    /// then proves the longer files, so they must still have that space. Returning the space first
    /// makes the database impossible to open.
    #[test]
    fn interrupted_witness_repair_never_proves_returned_space() {
        for blocks in [(60, 0), (0, 60), (60, 60)] {
            let torn = torn_growth(blocks);
            assert_ne!(torn.before, torn.after);
            let mut recovered = open(torn.image).unwrap();
            assert_eq!(recovered.check("torn growth"), 2);
            let lengths = [Data, Log].map(|file| recovered.device.image().len(file));
            assert_eq!(lengths, torn.before, "recovery returns the unproven space");

            // Grow into the returned space again, then use it.
            let opened = recovered.device.position();
            recovered.reserve((90, 90));
            let begun = recovered.device.position();
            recovered.commit(3);
            let acknowledged = recovered.device.position();

            let trace = recovered.device.trace();
            let (offset, witness) = &torn.witness;
            let mut completed = 0;
            let mut check = |cut: usize, place: String, image: Image| {
                let complete = image.read(Log, *offset, PAGE) == *witness;
                let opened = open(image).unwrap_or_else(|e| panic!("{blocks:?}, {place}: {e}"));
                let sequence = opened.check(&place);
                assert!(sequence == 3 || cut < acknowledged, "{place}");
                assert!(sequence == 2 || cut > begun, "{place}");
                if complete {
                    let lengths = opened.storage.file_sizes();
                    assert_eq!(lengths, torn.after.into(), "{place}");
                    completed += 1;
                }
            };
            for cut in 0..=opened {
                for (place, image) in mixtures(&trace, cut, *offset) {
                    check(cut, place, image);
                }
            }
            for crash in trace.crashes(plan(8)) {
                check(crash.point.cut, format!("{:?}", crash.point), crash.image);
            }
            assert!(completed > 0, "{blocks:?} never completed the torn witness");
        }
    }

    #[test]
    fn failure_to_return_space_is_reported_and_recoverable() {
        for file in [Data, Log] {
            for truncated in [false, true] {
                let device = FaultDevice::new(torn_growth((60, 60)).image);
                device.fail_recover_length(file, truncated);
                let result = open_device(device.clone());
                assert!(matches!(result, Err(Error::Io(_))), "{file:?} {truncated}");
                for crash in device.trace().crashes(plan(4)) {
                    let place = format!("{file:?} {truncated}, {:?}", crash.point);
                    let opened = open(crash.image).unwrap_or_else(|e| panic!("{place}: {e}"));
                    assert_eq!(opened.check(&place), 2);
                }
            }
        }
    }
}

#[test]
fn collateral_damage_takes_the_whole_unit_around_a_low_unsynced_write() {
    const UNIT: u64 = 16 << 10;
    let device = provisioned(8 * UNIT);
    for file in [Data, Log] {
        device.write(file, 0, &vec![8; 8 * UNIT as usize]).unwrap();
        device.sync(file).unwrap();
    }
    let damage = |phase| Collateral {
        unit: UNIT,
        phase,
        below: 4 * UNIT,
    };
    // Nothing unsynced, and then nothing unsynced below the bound.
    let lose = |damage| {
        device
            .image()
            .after_collateral_loss(Survivors::Everything, damage)
    };
    assert!(lose(damage(0)).is_none());
    device.write(Data, 5 * UNIT, &[9; 512]).unwrap();
    assert!(lose(damage(0)).is_none());

    // One sector in the second unit of the log. The data file has no such write.
    device.write(Log, UNIT + 1024, &[9; 512]).unwrap();
    let hit = |image: &Image, file| -> Vec<u64> {
        let bytes = image.read(file, 0, 8 * UNIT as usize);
        let sectors = bytes.chunks_exact(SECTOR).enumerate();
        let changed = sectors.filter(|(_, sector)| sector.iter().any(|byte| *byte != 8));
        changed.map(|(index, _)| (index * SECTOR) as u64).collect()
    };
    let whole = |start: u64| (start..start + UNIT).step_by(SECTOR).collect::<Vec<_>>();
    for survivors in [Survivors::Nothing, Survivors::Everything] {
        let kept = survivors == Survivors::Everything;
        let image = device
            .image()
            .after_collateral_loss(survivors, damage(0))
            .unwrap();
        assert_eq!(hit(&image, Log), whole(UNIT));
        assert_eq!(hit(&image, Data).len(), usize::from(kept));
        // A unit that starts elsewhere takes other neighbours.
        let image = device
            .image()
            .after_collateral_loss(survivors, damage(2048))
            .unwrap();
        assert_eq!(hit(&image, Log), whole(2048));
    }
    // A write across a boundary loses both units, cut off at the end of the file.
    device.write(Log, 2 * UNIT - 512, &[9; 1024]).unwrap();
    assert_eq!(
        hit(&lose(damage(0)).unwrap(), Log),
        [whole(UNIT), whole(2 * UNIT)].concat()
    );
    // This unit starts at 4096 and would end past the file.
    let long = Collateral {
        unit: 8 * UNIT,
        phase: 4096,
        below: 4 * UNIT,
    };
    let image = lose(long).unwrap();
    assert_eq!(image.len(Log), 8 * UNIT);
    let rest = (4096..8 * UNIT).step_by(SECTOR).collect::<Vec<_>>();
    assert_eq!(hit(&image, Log), rest);
}
