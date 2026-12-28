//! Each interruption becomes the ancestor of the next run. Retain a small
//! independent model of every group boundary that could have survived.
use super::*;
use crate::Pressure;
use crate::campaign::Rng;
use crate::fault::{CrashPoint, Interruption};
use crate::format::INTERNAL_KEY;
use crate::range::Interval;
use crate::tree::Chunk;
use std::collections::BTreeMap;

type Rows = BTreeMap<Bytes, Bytes>;

fn changes(rng: &mut Rng) -> Changes {
    let mut out = Changes::new();
    let count = 1 + rng.below(4);
    for _ in 0..count {
        let id = rng.below(24);
        let n = match id {
            16 => 767,
            17 => 768,
            18 => 769,
            19 => 1036,
            20 => 2821,
            21 => 4096,
            22 | 23 => INTERNAL_KEY,
            _ => 16,
        };
        let mut key = vec![0x7a; n];
        key[n - 1] = id as u8;
        // Boundary at the inline entry, blob, compact copy and extended
        // copy, including empty values, deletions and coincident zeros.
        let val = if rng.below(6) == 0 {
            None
        } else {
            let sizes = [
                0,
                1,
                120,
                2023,
                2024,
                3871,
                3872,
                4072,
                4073,
                12_000,
                60 * 1024 - 137,
                60 * 1024 - 136,
                rng.below(74_000),
            ];
            let len = sizes[rng.below(sizes.len())];
            let mut raw = vec![rng.next() as u8; len];
            if len >= 8 {
                raw[..8].copy_from_slice(&rng.next().to_le_bytes());
            }
            Some(raw.into())
        };
        out.insert(key.into(), val);
    }
    out
}

fn apply(rows: &mut Rows, edits: Changes) {
    for (k, v) in edits {
        if let Some(v) = v {
            rows.insert(k, v);
        } else {
            rows.remove(&k);
        }
    }
}

fn check(t: &Trial, expected: &Rows) {
    t.disk.verify().unwrap();
    let rows = t
        .tree
        .scan(
            &t.pager,
            &Interval::default(),
            Chunk {
                reverse: false,
                keys_only: false,
                rows: usize::MAX,
                bytes: usize::MAX,
            },
        )
        .unwrap();
    assert_eq!(rows.len(), expected.len());
    for (actual, (key, value)) in rows.into_iter().zip(expected) {
        assert!(
            actual.0 == **key && actual.1 == **value,
            "wrong row at sequence {}, key length {}, last byte {:?}",
            t.disk.seq(),
            key.len(),
            key.last()
        );
    }
}

fn interrupt(rng: &mut Rng, dev: &FaultDevice, cut: usize) -> Image {
    let seed = rng.next();
    let interruption = match rng.below(12) {
        0..=1 => Interruption::Process { applied: 0 },
        mode => Interruption::Power(match mode {
            2 => Survivors::Nothing,
            3 => Survivors::Everything,
            4 => Survivors::Newest,
            5 => Survivors::One(seed),
            6 => Survivors::AllButOne(seed),
            7 => Survivors::Operations(seed),
            8 => Survivors::File(if seed & 1 == 0 { Wal } else { Data }),
            9 => Survivors::Sectors(seed),
            _ => Survivors::Torn(seed),
        }),
    };
    let point = CrashPoint { cut, interruption };
    eprintln!("{point:?}");
    dev.trace().replay(point)
}

/// Starts a checkpoint that later commits overlap, or takes some steps of
/// the one in flight. True when a cut sent the log back to its start.
fn fly(rng: &mut Rng, t: &mut Trial, acks: &mut Vec<(usize, u64)>) -> bool {
    if t.disk.in_flight() {
        for _ in 0..rng.below(6) {
            t.disk.advance(&t.pager).unwrap();
        }
        if rng.below(3) != 0
            && let Some(done) = t.disk.finish().unwrap()
        {
            t.tree = done.tree;
        }
        return false;
    }
    if rng.below(2) != 0 || !t.disk.cut(&t.pager).unwrap() {
        return false;
    }
    // The cut confirmed the log before it returned.
    acks.push((t.dev.position(), t.disk.seq()));
    t.disk.log.at_start()
}

fn lineage(rng: &mut Rng, layout: LogLayout) {
    let mut limits = Limits {
        layout: Some(layout),
        ..LIMITS
    };
    let dev = FaultDevice::new(Image::empty());
    Storage::create(Arc::new(dev.clone()), limits).unwrap();
    let mut image = dev.image().after_power_loss(Survivors::Nothing);
    let (mut origin, mut rows) = (0, Rows::new());
    let (mut wraps, mut waits) = (0, 0);
    for round in 0..16 {
        limits.checks = if rng.below(2) == 0 {
            PageChecks::OnOpen
        } else {
            PageChecks::OnRead
        };
        eprintln!("{layout:?}, round {round} starts at {origin}");
        let mut t = start(FaultDevice::new(image), limits).unwrap();
        assert_eq!(t.disk.seq(), origin);
        check(&t, &rows);
        let first = t.dev.position();
        let mut acks = vec![(first, origin)];
        let mut versions = BTreeMap::from([(origin, (first, rows.clone()))]);
        // Half the rounds let commits overlap checkpoints. They are longer,
        // and more of their calls are commits, so that the log can wrap.
        let overlap = rng.below(2) == 0;
        t.disk.set_overlap(overlap);
        for _ in 0..if overlap { 24 } else { 4 } + rng.below(4) {
            if overlap {
                wraps += usize::from(fly(rng, &mut t, &mut acks));
            }
            let seq = t.disk.seq();
            let op = if overlap && rng.below(4) != 0 {
                5 + rng.below(7)
            } else {
                rng.below(12)
            };
            match op {
                0 | 1 => t.seal().unwrap(),
                2 => t.disk.sync().unwrap(),
                3 | 4 => {
                    t.seal().unwrap();
                    acks.push((t.dev.position(), seq));
                    let mut work = t.disk.begin_private(limits.data).unwrap();
                    let mut new = rows.clone();
                    if rng.below(3) == 0 {
                        t.disk.reset_private(&mut work).unwrap();
                        new.clear();
                    }
                    for _ in 0..1 + rng.below(3) {
                        let edits = changes(rng);
                        t.disk.stage(&mut work, &t.pager, &edits).unwrap();
                        apply(&mut new, edits);
                    }
                    if rng.below(3) == 0 {
                        continue; // abandon the private root
                    }
                    let at = t.dev.position();
                    t.tree = t.disk.finish_private(&mut work, seq + 1, false).unwrap();
                    rows = new;
                    versions.insert(seq + 1, (at, rows.clone()));
                }
                _ => {
                    let mut at = t.dev.position();
                    let edits = changes(rng);
                    let last = seq + 1 + rng.below(3) as u64;
                    let durable = op >= 8;
                    match t.append(&edits, last, durable) {
                        // The frames that a crash still needs are in the
                        // way. They go with the checkpoint in flight.
                        Err(Error::Pressure(Pressure::LogFile { .. })) if t.disk.in_flight() => {
                            while t.disk.advance(&t.pager).unwrap() {}
                            t.tree = t.disk.finish().unwrap().unwrap().tree;
                            waits += 1;
                            at = t.dev.position();
                            t.append(&edits, last, durable).unwrap();
                        }
                        result => result.unwrap(),
                    }
                    apply(&mut rows, edits);
                    versions.insert(last, (at, rows.clone()));
                    if !durable {
                        continue;
                    }
                }
            }
            acks.push((t.dev.position(), t.disk.seq()));
        }
        let cut = first + rng.below(t.dev.position() - first + 1);
        let floor = acks
            .iter()
            .filter(|(at, _)| *at <= cut)
            .map(|(_, s)| *s)
            .max()
            .unwrap();
        image = interrupt(rng, &t.dev, cut);
        // A process interruption can leave a longer prefix visible in
        // cache than a subsequent power cut. Keep the acknowledged floor
        // until recovery actually returns to an application.
        let retries = rng.below(4);
        for retry in 0..=retries {
            let d = FaultDevice::new(image);
            d.set_capacity(0); // no new allocation during recovery
            let mut test = limits;
            if retry < retries {
                test.dirty = 4096 << rng.below(6);
            }
            match start(d.clone(), test) {
                Ok(recovered) => {
                    let seq = recovered.disk.seq();
                    let (began, model) = &versions[&seq];
                    assert!(
                        seq >= floor && (seq == origin || *began < cut),
                        "impossible boundary {seq}, acknowledged {floor} at cut {cut}"
                    );
                    check(&recovered, model);
                    if retry == retries {
                        rows = model.clone();
                        origin = seq;
                        image = d.image().after_power_loss(Survivors::Nothing);
                        break;
                    }
                }
                Err(Error::RecoveryBudget { .. }) if retry < retries => (),
                Err(e) => panic!("retry {retry} of {retries}: {e}"),
            }
            let restart = rng.below(d.position() + 1);
            image = interrupt(rng, &d, restart);
        }
    }
    let db = start(FaultDevice::new(image), limits).unwrap();
    assert_eq!(db.disk.seq(), origin);
    check(&db, &rows);
    eprintln!("{layout:?}: {wraps} cuts sent the log back, {waits} commits waited for one");
}

#[test]
#[ignore = "use ALDER_SEED to vary the storage and recovery crash sequence"]
fn seeded_restarts() {
    let mut rng = Rng::from_env();
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        lineage(&mut rng, layout);
    }
}
