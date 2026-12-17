use super::*;
use crate::commit::teams::with_helpers;

fn key(i: u32) -> Bytes {
    let mut k = vec![3; 16];
    k.extend(i.to_be_bytes());
    if i.is_multiple_of(197) {
        k.resize(2821, 4);
    }
    Bytes::from(k)
}

fn base(n: u32, width: usize) -> Changes {
    (0..n)
        .map(|i| {
            let len = if i.is_multiple_of(179) { 8193 } else { width };
            (key(i * 2), Some(Bytes::from(vec![i as u8; len])))
        })
        .collect()
}

fn match_serial(
    tree: &Tree,
    pager: &Pager,
    changes: Arc<Changes>,
    workers: usize,
    buffers: &mut Buffers,
) -> Result<(Tree, usize)> {
    let (want, old) = tree.edit_recording(pager, &changes, usize::MAX, usize::MAX)?;
    let exact = old
        .as_ref()
        .unwrap()
        .values()
        .map(|v| crate::history::VERSION_COST + v.as_ref().map_or(0, |v| v.len()))
        .sum::<usize>();
    let mut started = 0;
    for (bytes, history) in [
        (usize::MAX, usize::MAX),
        (want.built, exact),
        (want.built, exact - 1),
        (want.built - 1, usize::MAX),
    ] {
        let (result, visits) = with_helpers(pager, &changes, workers, None, |input| {
            tree.edit_from(input, &changes, bytes, history, buffers)
        });
        started += visits;
        if bytes < want.built {
            assert!(matches!(
                result,
                Err(Error::Pressure(crate::Pressure::Planning { .. }))
            ));
            continue;
        }
        let (plan, captured) = result?;
        assert_plans_identical(&plan, &want);
        if history < exact {
            assert!(captured.is_none());
        } else {
            let captured = captured.unwrap();
            assert!(captured.iter().map(|(k, _)| k).eq(changes.keys()));
            assert_eq!(
                captured.into_iter().collect::<Changes>(),
                *old.as_ref().unwrap()
            );
        }
        buffers.collect(plan.tree, 32 << 20);
    }
    Ok((want.tree, started))
}

#[test]
fn cooperative_edits_match_serial_plans_and_exact_limits() -> Result<()> {
    let mut rng = Rng(570183);
    for (n, width) in [(3600, 55), (8800, 225)] {
        let mut disk = DiskFixture::new();
        let original = Tree::default().edit(&disk.pager, &base(n, width))?.tree;
        let mut tree = original.clone();
        let mut recycled = Buffers::default();
        let mut visits = 0;
        for phase in 0..6 {
            if phase == 3 {
                // Change distant rows after sealing, leaving most subtrees
                // as disk links while making the top levels resident again.
                tree = disk.seal(&tree);
                let edges =
                    Changes::from([(key(0), Some(Bytes::from(&b"x"[..]))), (key(n * 2), None)]);
                tree = tree.edit(&disk.pager, &edges)?.tree;
            }
            let mut edits = Changes::new();
            while edits.len() < 2350 {
                let i = rng.below(n as usize * 2) as u32;
                let len = match rng.below(70) {
                    0 => 0,
                    1 => 5700,
                    2 => 1690,
                    _ => rng.below(width * 2 + 1),
                };
                edits.insert(
                    key(i),
                    (i % 4 != phase % 4).then(|| Bytes::from(vec![phase as u8; len])),
                );
            }
            let (next, started) = match_serial(
                &tree,
                &disk.pager,
                Arc::new(edits),
                phase as usize + 1,
                &mut recycled,
            )?;
            visits += started;
            tree = next;
        }
        assert!(visits >= 24, "no real division of labour: {visits}");
        // Recycling may never overwrite a page held through another root.
        for (k, v) in base(n, width) {
            assert_eq!(original.get(&disk.pager, &k)?.map(Bytes::from), v);
        }
        let deleted = (0..=2 * n).map(|i| (key(i), None)).collect();
        let (empty, started) =
            match_serial(&tree, &disk.pager, Arc::new(deleted), 5, &mut recycled)?;
        assert!(empty.root.is_none());
        assert!(started >= 5);
    }
    Ok(())
}

#[test]
fn interrupted_helper_discards_the_entire_plan() -> Result<()> {
    let pager = Pager::new(None, 0);
    let edits = Arc::new(base(2400, 100));
    let tree = Tree::default().edit(&pager, &edits)?.tree;
    for slot in 0..5 {
        let (result, started) = with_helpers(&pager, &edits, 5, Some(slot), |input| {
            tree.edit_from(
                input,
                &edits,
                usize::MAX,
                usize::MAX,
                &mut Buffers::default(),
            )
        });
        assert_eq!(started, 5);
        assert!(matches!(result, Err(Error::Io(_))));
    }
    Ok(())
}
