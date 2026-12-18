use super::*;
use crate::{Database, Isolation, Options, Scan, Store, WriteTransaction};

fn request(tx: WriteTransaction) -> Request {
    Request {
        tx: tx.read,
        prefetched: Prefetch::default(),
        queued: None,
        level: Durability::Durable,
        spend: false,
        result: None,
    }
}

fn key(j: usize) -> [u8; 16] {
    let n = (j as u64).wrapping_mul(0x94d049bb133111eb);
    let mut k = [0; 16];
    k[8..].copy_from_slice(&n.to_be_bytes());
    k[..8].copy_from_slice(&n.rotate_left(29).to_be_bytes());
    k
}

fn proposal(db: &Database, s: &Store, j: usize, n: usize) -> Result<WriteTransaction> {
    let mut tx = db.write()?;
    for i in 0..n {
        let k = key(j * n + i);
        if i % 4 != 3 {
            tx.get(s, k)?;
        }
        if i % 4 == 2 {
            tx.remove(s, k)?;
        } else {
            tx.put(s, k, [i as u8; 40])?;
        }
    }
    Ok(tx)
}

fn signature(jobs: &[Request]) -> Vec<Option<Receipt>> {
    jobs.iter()
        .map(|j| match j.result.as_ref().unwrap() {
            Ok(r) => Some(*r),
            Err(Error::Conflict) => None,
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn queued_sets_match_validation_in_receipt_order() -> Result<()> {
    for isolation in [Isolation::Serializable, Isolation::Snapshot] {
        let db = Options {
            isolation,
            ..Options::default()
        }
        .memory()?;
        let s = db.create_store("s")?;
        let journal = db.create_journal("j")?;
        let n = 256;
        for case in 0..13 {
            let mut jobs = Vec::new();
            for j in 0..7 {
                let mut t = proposal(&db, &s, j, n)?;
                let first = Stamp {
                    sequence: t.sequence() + 1,
                    ordinal: 0,
                }
                .encode();
                match (case, j) {
                    (1, 2) => {
                        t.get(&s, key(0))?;
                    }
                    (2, 2) => {
                        t.keys(&s, Scan::all().reverse())?;
                    }
                    (3, 2) | (3, 3) => {
                        t.put(&s, key(0), b"duplicate")?;
                    }
                    (3, 4) => {
                        t.put(&s, key(2 * n), b"independent")?;
                    }
                    (4, 0) => {
                        t.append(&journal, b"post")?;
                    }
                    (5, 4) => {
                        t.create_store("catalog")?;
                    }
                    (6, 4) => t.drop_store(&s)?,
                    (8, 6) => {
                        t.remove(&s, key(1))?;
                    }
                    (9, 6) => {
                        t.get(&s, b"absent beyond last")?;
                    }
                    // Earlier append against a later explicit delete, then the
                    // opposite order. A predicted stamp is only a test key here.
                    (10, 0) => {
                        t.append(&journal, b"event")?;
                    }
                    (10, 1) => t.remove(&journal, first)?,
                    (11, 0) => t.remove(
                        &journal,
                        Stamp {
                            sequence: t.sequence() + 2,
                            ordinal: 0,
                        }
                        .encode(),
                    )?,
                    (11, 1) => {
                        t.append(&journal, b"event")?;
                    }
                    (12, _) => {
                        t.append(&journal, [j as u8])?;
                        t.append(&journal, b"more")?;
                    }
                    _ => {}
                }
                let mut job = request(t);
                if j % 3 == 0 {
                    job.level = Durability::Process;
                }
                jobs.push(job);
            }
            let covered = jobs.iter().all(|j| j.pending().writes_cover_reads());
            let excluded = matches!(case, 5 | 6)
                || (isolation == Isolation::Serializable && matches!(case, 1 | 2 | 9));
            assert_eq!(covered, !excluded, "case {case}, {isolation:?}");
            if case == 7 || case == 8 {
                let mut concurrent = db.write()?;
                concurrent.put(&s, key(n + 4), b"other writer")?;
                concurrent.commit()?;
            }
            let view = db.inner.visible.read().unwrap();
            let total = jobs.iter().map(|j| j.pending().count()).sum();
            let exact = Group::validate(&view, &mut jobs, total, false)?;
            let admitted = signature(&jobs);
            let joint = Group::decide(&view, &mut jobs, true)?;
            assert_eq!(signature(&jobs), admitted, "case {case}");
            assert_eq!(joint.changes, exact.changes, "case {case}");
            assert_eq!(joint.accepted, exact.accepted);
            assert_eq!(joint.end, exact.end);
            assert_eq!(joint.level, exact.level);
            assert_eq!(joint.catalog.is_some(), exact.catalog.is_some());
            if case == 0 {
                assert_eq!(joint.accepted, 7);
            }
            if case == 3 {
                assert_eq!(joint.accepted, 5);
                assert!(admitted[4].is_some());
            }
            if case == 7 || case == 10 {
                assert_eq!(joint.accepted, 6);
            }
            if case == 12 {
                assert!(admitted.iter().all(|r| r.unwrap().stamp(1).is_some()));
            }
        }
    }
    Ok(())
}

#[test]
fn duplicate_targets_do_not_exhaust_sequences() -> Result<()> {
    let db = Database::memory()?;
    let store = db.create_store("rows")?;
    let mut jobs = (0..3)
        .map(|_| proposal(&db, &store, 0, 256).map(request))
        .collect::<Result<Vec<_>>>()?;
    let mut view = db.inner.visible.write().unwrap();
    let saved = view.seq;
    view.seq = u64::MAX - 2;
    let accepted = Group::decide(&view, &mut jobs, true);
    view.seq = saved;
    drop(view);
    assert_eq!(accepted?.accepted, 1);
    assert_eq!(signature(&jobs)[0].unwrap().sequence(), u64::MAX - 1);
    assert_eq!(signature(&jobs)[1..], [None, None]);
    Ok(())
}

#[test]
fn grouped_appends_recover_with_their_edits() -> Result<()> {
    use crate::LogLayout;
    use crate::fault::{FaultDevice, Image, Survivors};
    for layout in [LogLayout::Compact, LogLayout::Extended] {
        let dev = FaultDevice::new(Image::empty());
        let options = Options {
            log_layout: Some(layout),
            ..Options::default()
        };
        let db = Database::from_device(options, Some((Arc::new(dev.clone()), true)))?;
        db.set_space_reserve(crate::SpaceReserve {
            data_bytes: 4096,
            log_bytes: 4096,
        })?;
        let store = db.create_store("rows")?;
        let journal = db.create_journal("events")?;
        let snapshot = db.read()?;
        let first = snapshot.sequence() + 1;
        let groups = db.stats().groups;
        // Force one isolated reserve turn, then seven proposals with
        // disjoint targets in one group, without relying on timing.
        let mut batch = Vec::new();
        for j in 0..8 {
            let mut t = proposal(&db, &store, j, 256)?;
            t.append(&journal, [j as u8])?;
            batch.push(t);
        }
        for (i, result) in teams::queue_in_order(&db, batch).into_iter().enumerate() {
            let r = result?;
            assert_eq!(r.sequence(), first + i as u64);
            assert_eq!(r.stamp(0).unwrap().sequence(), r.sequence());
        }
        assert_eq!(db.stats().groups, groups + 2);
        assert!(snapshot.keys(&store, Scan::all())?.is_empty());
        assert!(snapshot.keys(&journal, Scan::all())?.is_empty());
        drop(snapshot);
        drop(db);
        let disk = dev.image().after_power_loss(Survivors::Nothing);
        let reopened = Database::from_device(
            Options::default(),
            Some((Arc::new(FaultDevice::new(disk)), false)),
        )?;
        let view = reopened.read_durable()?;
        let store = view.store("rows")?;
        let journal = view.store("events")?;
        assert_eq!(view.sequence(), first + 7);
        assert_eq!(view.keys(&journal, Scan::all())?.len(), 8);
        for j in 0..8 {
            let stamp = Stamp {
                sequence: first + j as u64,
                ordinal: 0,
            };
            assert_eq!(view.get(&journal, stamp.encode())?, Some(vec![j as u8]));
            for i in 0..256 {
                assert_eq!(
                    view.get(&store, key(j * 256 + i))?,
                    (i % 4 != 2).then(|| vec![i as u8; 40])
                );
            }
        }
        reopened.verify()?;
    }
    Ok(())
}
