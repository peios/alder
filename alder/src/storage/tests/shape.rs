//! The shape of what a checkpoint writes. One that commits overlap seals the
//! tree page for page as it stands in memory. One that blocks packs leaves,
//! whether or not others overlap commits.
use super::*;
use crate::range::Interval;
use crate::tree::Chunk;
use std::collections::BTreeMap;

pub(super) type Rows = BTreeMap<Bytes, Bytes>;

pub(super) fn scan(t: &Trial) -> Rows {
    let all = Chunk {
        reverse: false,
        keys_only: false,
        rows: usize::MAX,
        bytes: usize::MAX,
    };
    let rows = t.tree.scan(&t.pager, &Interval::default(), all).unwrap();
    rows.into_iter()
        .map(|(k, v)| (Bytes::from(k), Bytes::from(v)))
        .collect()
}

pub(super) fn apply(rows: &mut Rows, edits: &Changes) {
    for (k, v) in edits {
        match v {
            Some(v) => rows.insert(k.clone(), v.clone()),
            None => rows.remove(k),
        };
    }
}

/// Short keys, keys that end at and beyond one segment, and values on both
/// sides of the inline limit and of one overflow block.
pub(super) fn changes(seed: &mut u64) -> Changes {
    let mut next = || {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (*seed >> 33) as usize
    };
    let mut out = Changes::new();
    for _ in 0..1 + next() % 5 {
        let id = next() % 40;
        let len = match id {
            30..=32 => 767,
            33..=35 => 768,
            36..=37 => 1036,
            38..=39 => 2821,
            _ => 16,
        };
        let mut key = vec![0x6b; len];
        key[len - 1] = id as u8;
        let value = match next() % 7 {
            0 => None,
            n => {
                let sizes = [0, 120, 600, 2023, 2024, 4072, 4073, 12_000];
                Some(vec![next() as u8; sizes[(n + next()) % sizes.len()]].into())
            }
        };
        out.insert(key.into(), value);
    }
    out
}

#[test]
fn a_checkpoint_beside_commits_keeps_every_page_and_a_blocking_one_packs() -> Result<()> {
    let rows: Changes = (1..=48)
        .map(|i| (key(i), Some(vec![i; 600].into())))
        .collect();
    for (overlap, beside) in [(false, false), (true, false), (true, true)] {
        let mut t = open(empty())?;
        t.disk.set_overlap(overlap);
        t.append(&rows, 1, true)?;
        let expected = t.disk.live();
        assert_eq!(expected, t.tree.dirty_count());
        if beside {
            assert!(t.disk.cut(&t.pager)?);
            t.tree = t.disk.land(&t.pager)?.unwrap().tree;
        } else {
            t.seal()?;
        }
        assert_eq!(t.tree.dirty_count(), 0);
        assert_eq!(t.tree.fresh_count(), 0);
        assert!(t.tree.clean_root().is_some());
        if beside {
            assert_eq!(t.disk.live(), expected);
        } else {
            assert!(t.disk.live() < expected);
        }
        t.disk.verify()?;
        let mut more = rows.clone();
        more.insert(key(35), None);
        more.insert(key(60), Some(vec![9; 9000].into()));
        t.append(&more, 2, true)?;
        t.seal()?;
        t.disk.verify()?;
        let db = open(t.dev.image().after_power_loss(Survivors::Nothing))?;
        db.disk.verify()?;
        assert_eq!(db.disk.seq(), 2);
        assert_eq!(scan(&db), scan(&t));
        assert_eq!(scan(&db).len(), 48);
    }
    Ok(())
}

#[test]
fn interrupted_blocking_checkpoints_recover_a_complete_prefix() -> Result<()> {
    for (layout, overlap) in [(LogLayout::Compact, false), (LogLayout::Extended, true)] {
        let limits = Limits {
            checks: PageChecks::OnRead,
            layout: Some(layout),
            ..LIMITS
        };
        let d = FaultDevice::new(Image::empty());
        Storage::create(Arc::new(d.clone()), limits)?;
        let created = d.image().after_power_loss(Survivors::Nothing);
        let mut t = start(FaultDevice::new(created), limits)?;
        t.disk.set_overlap(overlap);
        let mut seed = 0x2026_1223;
        let mut rows = Rows::new();
        // For each sequence: where its group began, where the caller could
        // first rely on it, and the rows it leaves.
        let mut versions = vec![(0, 0, Rows::new())];
        for n in 1..=18u64 {
            let begun = t.dev.position();
            let edits = changes(&mut seed);
            let durable = n % 3 != 0;
            t.append(&edits, n, durable)?;
            apply(&mut rows, &edits);
            let mut promised = if durable {
                t.dev.position()
            } else {
                usize::MAX
            };
            if n % 4 == 0 {
                t.seal()?;
                assert_eq!(t.tree.dirty_count(), 0);
                promised = promised.min(t.dev.position());
            }
            versions.push((begun, promised, rows.clone()));
        }
        t.disk.verify()?;
        let mut count = 0;
        for crash in t.dev.trace().crashes(cuts()) {
            let cut = crash.point.cut;
            let db = start(FaultDevice::new(crash.image), limits)
                .unwrap_or_else(|e| panic!("{layout:?} {:?}: {e}", crash.point));
            let seq = db.disk.seq() as usize;
            let low = versions.iter().rposition(|v| v.1 <= cut).unwrap_or(0);
            let high = versions.iter().filter(|v| v.0 <= cut).count() - 1;
            assert!(
                (low..=high).contains(&seq),
                "{layout:?} {:?}: got {seq}, wanted {low}..={high}",
                crash.point
            );
            db.disk.verify()?;
            assert_eq!(scan(&db), versions[seq].2, "{layout:?} {:?}", crash.point);
            count += 1;
        }
        assert!(count > 400, "{count} interruptions");
    }
    Ok(())
}
