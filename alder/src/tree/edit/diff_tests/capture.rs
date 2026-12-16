use super::*;

fn ref_before(
    tree: &Tree,
    src: &Pager,
    edits: &Changes,
    before_bytes: usize,
) -> Result<Option<Changes>> {
    let mut before = Changes::new();
    let mut total = 0usize;
    for key in edits.keys() {
        let old = tree.get(src, key)?.map(Bytes::from);
        let cost = 64usize.saturating_add(old.as_ref().map_or(0, |v| v.len()));
        total = total.saturating_add(cost);
        if total > before_bytes {
            return Ok(None);
        }
        before.insert(key.clone(), old);
    }
    Ok(Some(before))
}

fn exact_before_cost(before: &Changes) -> usize {
    before
        .values()
        .map(|v| 64 + v.as_ref().map_or(0, |b| b.len()))
        .sum()
}

fn find_exact_plan_budget(tree: &Tree, src: &Pager, edits: &Changes) -> usize {
    let mut lo = 0usize;
    let mut hi = 64usize;
    while matches!(
        tree.edit_bounded(src, edits, hi),
        Err(Error::Pressure(crate::Pressure::Planning { .. }))
    ) {
        lo = hi;
        hi = hi.saturating_mul(2);
    }
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match tree.edit_bounded(src, edits, mid) {
            Ok(_) => hi = mid,
            Err(Error::Pressure(crate::Pressure::Planning { .. })) => lo = mid + 1,
            Err(e) => panic!("unexpected error probing budget: {e:?}"),
        }
    }
    lo
}

impl DiskFixture {
    fn flush_cache(&self) {
        self.pager.resize(0);
        self.pager.resize(128 * 1024);
    }

    fn reads(&self) -> u64 {
        self.pager.stats().1
    }
}

fn check_recording_step(tree: &Tree, pager: &Pager, edits: &Changes) -> Plan {
    let want_plan = tree.edit_bounded(pager, edits, usize::MAX).unwrap();
    let want_before = ref_before(tree, pager, edits, usize::MAX).unwrap().unwrap();
    let exact = exact_before_cost(&want_before);

    // 1. Unbounded before_bytes matches oracle and plan bit-for-bit.
    let (got_plan, got_before) = tree
        .edit_recording(pager, edits, usize::MAX, usize::MAX)
        .unwrap();
    assert_plans_identical(&got_plan, &want_plan);
    assert_eq!(got_before.as_ref(), Some(&want_before));

    // 2. Exact before_bytes threshold succeeds.
    let (exact_plan, exact_before) = tree
        .edit_recording(pager, edits, usize::MAX, exact)
        .unwrap();
    assert_plans_identical(&exact_plan, &want_plan);
    assert_eq!(exact_before.as_ref(), Some(&want_before));

    // 3. One byte under exact threshold yields None while keeping identical plan.
    if exact > 0 {
        let (under_plan, under_before) = tree
            .edit_recording(pager, edits, usize::MAX, exact - 1)
            .unwrap();
        assert_plans_identical(&under_plan, &want_plan);
        assert_eq!(under_before, None);

        // 4. Mid-batch pressure yields None while keeping identical plan.
        let mid = exact / 2;
        let (mid_plan, mid_before) = tree.edit_recording(pager, edits, usize::MAX, mid).unwrap();
        assert_plans_identical(&mid_plan, &want_plan);
        assert_eq!(mid_before, None);

        // 5. Zero before_bytes yields None on non-empty edits.
        let (zero_plan, zero_before) = tree.edit_recording(pager, edits, usize::MAX, 0).unwrap();
        assert_plans_identical(&zero_plan, &want_plan);
        assert_eq!(zero_before, None);
    }

    got_plan
}

fn make_adversarial_key(rng: &mut Rng, id: u64) -> Bytes {
    match id % 12 {
        0 => Bytes::from(&b""[..]),
        1..=4 => {
            let mut k = vec![b'a' + ((id / 12) % 4) as u8; 16];
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        5 => {
            let mut k = vec![b'm'; 250];
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        6 => {
            let mut k = vec![b's'; SEGMENT - 9];
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        7 => {
            // Exact SEGMENT length (empty suffix in suffix subtree).
            let mut k = vec![b't'; SEGMENT];
            k[SEGMENT - 1] = (id % 4) as u8;
            Bytes::from(k)
        }
        8 => {
            // Shared SEGMENT prefix + short suffix.
            let mut k = vec![b't'; SEGMENT];
            k[SEGMENT - 1] = (id % 4) as u8;
            k.extend_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        9 => {
            // Exact 2 * SEGMENT length (nested empty suffix).
            let mut k = vec![b'u'; SEGMENT * 2];
            k[SEGMENT - 1] = (id % 2) as u8;
            k[SEGMENT * 2 - 1] = ((id / 12) % 2) as u8;
            Bytes::from(k)
        }
        10 => {
            // 2 * SEGMENT + suffix.
            let mut k = vec![b'u'; SEGMENT * 2 + 1 + rng.below(32)];
            k[SEGMENT - 1] = (id % 2) as u8;
            k[SEGMENT * 2 - 1] = ((id / 12) % 2) as u8;
            let len = k.len();
            k[len - 8..].copy_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
        _ => {
            // 3 * SEGMENT + suffix.
            let mut k = vec![b'w'; SEGMENT * 3 + 12];
            k[SEGMENT - 1] = (id % 2) as u8;
            k[SEGMENT * 2 - 1] = (id % 2) as u8;
            let len = k.len();
            k[len - 8..].copy_from_slice(&id.to_be_bytes());
            Bytes::from(k)
        }
    }
}

#[test]
fn differential_random_capture_dirty_disk_and_mixed() {
    let mut disk = DiskFixture::new();
    let mut tree = Tree::default();
    let mut rng = Rng(0x2026_1216_0041_beef);

    let key_pool: Vec<Bytes> = (0..480)
        .map(|id| make_adversarial_key(&mut rng, id))
        .collect();
    // Covers empty, short, inline boundary, 1-block blob, exact PAYLOAD (4072),
    // 2-block boundary (4073), and multi-block blobs.
    let val_lens = [
        0, 1, 15, 64, 512, 1270, 1271, 2023, 2024, 2500, 4072, 4073, 9000,
    ];

    for step in 0..110 {
        let batch_len = match step % 8 {
            0..=2 => 1, // single-edit fast paths (inline + resident suffix)
            3 => 2,
            4 => 8,
            5 => 24,
            6 => 64,
            _ => 110,
        };
        let mut batch = Changes::new();
        for _ in 0..batch_len {
            let k = key_pool[rng.below(key_pool.len())].clone();
            let v = match rng.below(5) {
                0 => None,
                // Deliberately include identical overwrites to verify no-op writes still capture.
                1 => tree.get(&disk.pager, &k).unwrap().map(Bytes::from),
                _ => {
                    let len = val_lens[rng.below(val_lens.len())];
                    Some(Bytes::from(vec![
                        (step as u8)
                            .wrapping_mul(13)
                            .wrapping_add(len as u8);
                        len
                    ]))
                }
            };
            batch.insert(k, v);
        }

        let plan = check_recording_step(&tree, &disk.pager, &batch);
        for slot in &plan.retired {
            assert!(disk.live.remove(slot), "retired unknown slot {slot}");
        }
        tree = plan.tree;

        if step % 8 == 3 {
            tree = disk.seal(&tree);
        }
    }

    // Drain every remaining key one by one, mixing dirty and sealed trees.
    let all_rows = tree
        .scan(
            &disk.pager,
            &crate::range::Interval::default(),
            crate::tree::Chunk {
                reverse: false,
                keys_only: true,
                rows: usize::MAX,
                bytes: usize::MAX,
            },
        )
        .unwrap();
    for (idx, (k, _)) in all_rows.into_iter().enumerate() {
        let batch: Changes = [(Bytes::from(k), None)].into();
        let plan = check_recording_step(&tree, &disk.pager, &batch);
        for slot in &plan.retired {
            assert!(disk.live.remove(slot));
        }
        tree = plan.tree;
        if idx % 20 == 0 && tree.root.is_some() {
            tree = disk.seal(&tree);
        }
    }
    assert!(tree.root.is_none());
    assert!(disk.live.is_empty());
}

#[test]
fn empty_edits_empty_values_absences_and_exact_boundaries() {
    let mut disk = DiskFixture::new();
    let mut tree = Tree::default();

    // Empty edits always capture Some(empty), even with 0 budgets.
    for before_bytes in [0, 1, 63, 64, usize::MAX] {
        let (plan, before) = tree
            .edit_recording(&disk.pager, &Changes::new(), 0, before_bytes)
            .unwrap();
        assert!(plan.retired.is_empty());
        assert_eq!(before, Some(Changes::new()));
    }

    // Absent key delete on empty tree: exact cost 64.
    let del_missing: Changes = [(Bytes::from(&b"missing"[..]), None)].into();
    let (p, b) = tree
        .edit_recording(&disk.pager, &del_missing, usize::MAX, 63)
        .unwrap();
    assert!(p.tree.root.is_none());
    assert_eq!(b, None);
    let (p, b) = tree
        .edit_recording(&disk.pager, &del_missing, usize::MAX, 64)
        .unwrap();
    assert!(p.tree.root.is_none());
    assert_eq!(b, Some([(Bytes::from(&b"missing"[..]), None)].into()));

    // Insert empty key with empty value, normal key with empty value, and suffix key with empty value.
    let mut exact_seg = vec![b'e'; SEGMENT];
    exact_seg[SEGMENT - 1] = 1;
    let init: Changes = [
        (Bytes::from(&b""[..]), Some(Bytes::from(&b""[..]))),
        (Bytes::from(&b"empty-val"[..]), Some(Bytes::from(&b""[..]))),
        (Bytes::from(exact_seg.clone()), Some(Bytes::from(&b""[..]))),
        (
            Bytes::from(&b"z-pad-1"[..]),
            Some(Bytes::from(&b"keep1"[..])),
        ),
        (
            Bytes::from(&b"z-pad-2"[..]),
            Some(Bytes::from(&b"keep2"[..])),
        ),
    ]
    .into();
    let plan = check_recording_step(&tree, &disk.pager, &init);
    tree = plan.tree;

    // Overwrite and delete empty values on both resident and disk trees, ensuring
    // Some(b"") is never confused with None (absent) and costs exactly 64 bytes.
    for round in 0..2 {
        if round == 1 {
            tree = disk.seal(&tree);
        }
        let check_empty_key: Changes =
            [(Bytes::from(&b""[..]), Some(Bytes::from(&b"now"[..])))].into();
        let (_, b_under) = tree
            .edit_recording(&disk.pager, &check_empty_key, usize::MAX, 63)
            .unwrap();
        assert_eq!(b_under, None);
        let (_, b_exact) = tree
            .edit_recording(&disk.pager, &check_empty_key, usize::MAX, 64)
            .unwrap();
        assert_eq!(
            b_exact,
            Some([(Bytes::from(&b""[..]), Some(Bytes::from(&b""[..])))].into())
        );

        let check_suffix_empty: Changes = [(Bytes::from(exact_seg.clone()), None)].into();
        let (_, b_suf) = tree
            .edit_recording(&disk.pager, &check_suffix_empty, usize::MAX, 64)
            .unwrap();
        assert_eq!(
            b_suf,
            Some([(Bytes::from(exact_seg.clone()), Some(Bytes::from(&b""[..])))].into())
        );
    }
}

#[test]
fn disk_blob_single_read_and_resident_blob_arc_reuse() {
    let mut disk = DiskFixture::new();

    // 1. Resident pending blob reuse: zero disk reads and Arc::ptr_eq.
    let key_res = Bytes::from(&b"resident-blob"[..]);
    let res_val = Bytes::from(vec![0x5au8; 6000]);
    let init: Changes = [
        (key_res.clone(), Some(res_val.clone())),
        (Bytes::from(&b"a-other"[..]), Some(Bytes::from(&b"1"[..]))),
    ]
    .into();
    let dirty_tree = Tree::default().edit(&disk.pager, &init).unwrap().tree;

    // Extract the Arc stored inside the resident leaf's pending slice.
    let stored_arc = match dirty_tree.root.as_ref().unwrap() {
        Link::Dirty(node) => match &node.kind {
            NodeKind::Leaf(leaf) => leaf.pending[0].clone(),
            NodeKind::Branch(_) => panic!("expected single leaf"),
        },
        Link::Disk(_) => panic!("expected dirty root"),
    };
    assert!(Arc::ptr_eq(&stored_arc, &res_val));

    let reads_before = disk.reads();
    let overwrite_res: Changes = [(key_res.clone(), Some(Bytes::from(&b"small"[..])))].into();
    let (_, captured) = dirty_tree
        .edit_recording(&disk.pager, &overwrite_res, usize::MAX, 64 + 6000)
        .unwrap();
    assert_eq!(disk.reads(), reads_before, "resident capture did disk I/O");
    let captured_val = captured.unwrap().remove(&key_res).unwrap().unwrap();
    assert!(
        Arc::ptr_eq(&captured_val, &stored_arc),
        "resident pending blob was copied instead of reused"
    );

    // One byte short of 64 + 6000 drops capture cleanly.
    let (_, under) = dirty_tree
        .edit_recording(&disk.pager, &overwrite_res, usize::MAX, 64 + 6000 - 1)
        .unwrap();
    assert_eq!(under, None);

    // 2. Disk blobs (1-block <= 4072, exact 4072, 2-block 4073, 5-block 20_000,
    // and nested suffix disk blob): edit_recording must perform the EXACT SAME
    // number of physical reads as edit_bounded (no double disk I/O).
    let mut suffix_blob_key = vec![b'q'; SEGMENT];
    suffix_blob_key.extend_from_slice(b"blob");
    let blob_cases: Vec<(Bytes, usize)> = vec![
        (Bytes::from(&b"b1-short"[..]), 2500),
        (Bytes::from(&b"b2-exact-1blk"[..]), 4072),
        (Bytes::from(&b"b3-two-blk"[..]), 4073),
        (Bytes::from(&b"b4-five-blk"[..]), 20_000),
        (Bytes::from(suffix_blob_key), 12_500),
    ];
    let mut seed = Changes::new();
    for (idx, (k, len)) in blob_cases.iter().enumerate() {
        seed.insert(k.clone(), Some(Bytes::from(vec![(idx as u8) + 1; *len])));
    }
    let dirty = Tree::default().edit(&disk.pager, &seed).unwrap().tree;
    let sealed = disk.seal(&dirty);

    for (k, len) in &blob_cases {
        let edit: Changes = [(k.clone(), Some(Bytes::from(&b"replaced"[..])))].into();

        // Baseline: edit_bounded from cold cache.
        disk.flush_cache();
        let r0 = disk.reads();
        let want_plan = sealed.edit_bounded(&disk.pager, &edit, usize::MAX).unwrap();
        let bounded_reads = disk.reads() - r0;

        // edit_recording with full budget from cold cache: exact same read count.
        disk.flush_cache();
        let r1 = disk.reads();
        let (rec_plan, rec_before) = sealed
            .edit_recording(&disk.pager, &edit, usize::MAX, 64 + *len)
            .unwrap();
        let recording_reads = disk.reads() - r1;
        assert_plans_identical(&rec_plan, &want_plan);
        assert_eq!(
            recording_reads, bounded_reads,
            "edit_recording did extra disk reads for {len}-byte blob"
        );
        let got_val = rec_before.unwrap().remove(k).unwrap().unwrap();
        assert_eq!(got_val.len(), *len);

        // Compare against old two-pass (tree.get + edit_bounded) from cold cache.
        disk.flush_cache();
        let r2 = disk.reads();
        let old_get = sealed.get(&disk.pager, k).unwrap().unwrap();
        let _ = sealed.edit_bounded(&disk.pager, &edit, usize::MAX).unwrap();
        let two_pass_reads = disk.reads() - r2;
        assert_eq!(got_val.as_ref(), old_get.as_slice());
        assert!(
            recording_reads < two_pass_reads,
            "expected fewer reads than two-pass ({recording_reads} vs {two_pass_reads}) for {len}-byte blob"
        );

        // Under before_bytes pressure (1 byte short): still exact same read count and None.
        disk.flush_cache();
        let r3 = disk.reads();
        let (under_plan, under_before) = sealed
            .edit_recording(&disk.pager, &edit, usize::MAX, 64 + *len - 1)
            .unwrap();
        let under_reads = disk.reads() - r3;
        assert_plans_identical(&under_plan, &want_plan);
        assert_eq!(under_before, None);
        assert_eq!(under_reads, bounded_reads);
    }
}

#[test]
fn fast_paths_fallbacks_and_multi_level_suffix_subtrees() {
    let mut disk = DiskFixture::new();
    let mut tree = Tree::default();

    let mut pfx_a = vec![b'p'; SEGMENT];
    pfx_a[SEGMENT - 1] = b'A';
    let mut pfx_b = vec![b'p'; SEGMENT];
    pfx_b[SEGMENT - 1] = b'B';
    let mut pfx_nested = pfx_a.clone();
    pfx_nested.extend_from_slice(&vec![b'n'; SEGMENT]);

    // Seed mixed leaf with inline, disk blob, resident blob, and nested suffix subtrees
    // large enough for internal branches inside the suffix subtree.
    let mut init = Changes::new();
    for i in 0..8u8 {
        init.insert(
            Bytes::from(format!("a-inline-{i:02}").into_bytes()),
            Some(Bytes::from(vec![i; 20])),
        );
    }
    init.insert(
        Bytes::from(&b"b-disk-blob"[..]),
        Some(Bytes::from(vec![0x11; 5000])),
    );
    // Exact pfx_a (empty suffix) + 60 children so suffix subtree splits to height >= 2.
    init.insert(
        Bytes::from(pfx_a.clone()),
        Some(Bytes::from(&b"root-empty-sfx"[..])),
    );
    for i in 0..60u32 {
        let mut k = pfx_a.clone();
        k.extend_from_slice(&i.to_be_bytes());
        let v = if i % 19 == 0 {
            vec![i as u8; 4500]
        } else {
            vec![i as u8; 120]
        };
        init.insert(Bytes::from(k), Some(Bytes::from(v)));
    }
    // Double-nested suffix keys (2*SEGMENT and 2*SEGMENT + tail).
    init.insert(
        Bytes::from(pfx_nested.clone()),
        Some(Bytes::from(&b"double-empty"[..])),
    );
    let mut deep_tail = pfx_nested.clone();
    deep_tail.extend_from_slice(b"tail");
    init.insert(
        Bytes::from(deep_tail.clone()),
        Some(Bytes::from(vec![0x77; 4200])),
    );

    let mut kb1 = pfx_b.clone();
    kb1.extend_from_slice(b"only");
    init.insert(Bytes::from(kb1.clone()), Some(Bytes::from(&b"only-b"[..])));
    init.insert(Bytes::from(&b"z-end"[..]), Some(Bytes::from(&b"end"[..])));

    let plan = check_recording_step(&tree, &disk.pager, &init);
    tree = disk.seal(&plan.tree);

    // Add a resident pending blob so leaf holds disk blob + pending blob + suffixes + inline.
    let add_pending: Changes = [(
        Bytes::from(&b"c-pending-blob"[..]),
        Some(Bytes::from(vec![0x22; 4500])),
    )]
    .into();
    let plan = check_recording_step(&tree, &disk.pager, &add_pending);
    for slot in &plan.retired {
        assert!(disk.live.remove(slot));
    }
    tree = plan.tree;

    // 1. Single-key inline replace, insert, delete, miss-delete on resident mixed leaf.
    let steps: Vec<Changes> = vec![
        [(
            Bytes::from(&b"a-inline-02"[..]),
            Some(Bytes::from(&b"updated"[..])),
        )]
        .into(),
        [(
            Bytes::from(&b"a-inline-02x"[..]),
            Some(Bytes::from(&b"inserted"[..])),
        )]
        .into(),
        [(Bytes::from(&b"a-inline-02x"[..]), None)].into(),
        [(Bytes::from(&b"a-inline-missing"[..]), None)].into(),
        // Prefix-changing insert (falls back from try_fast_inline to merge).
        [(Bytes::from(&b"\x00first"[..]), Some(Bytes::from(&b"p"[..])))].into(),
        // Overflow replace (falls back from try_fast_inline to merge).
        [(
            Bytes::from(&b"b-disk-blob"[..]),
            Some(Bytes::from(&b"tiny"[..])),
        )]
        .into(),
        // Single-key suffix edit (hits try_fast_resident_suffix -> try_fast_inline inside suffix).
        [(
            Bytes::from(pfx_a.clone()),
            Some(Bytes::from(&b"updated-empty-sfx"[..])),
        )]
        .into(),
        // Single-key double-nested suffix edit (hits nested suffix fast path).
        [(
            Bytes::from(deep_tail.clone()),
            Some(Bytes::from(&b"shrunk-deep"[..])),
        )]
        .into(),
        // Multi-key edit across < pfx_a, exact pfx_a, branched pfx_a keys, nested pfx_nested, and > pfx_b.
        [
            (
                Bytes::from(&b"a-inline-00"[..]),
                Some(Bytes::from(&b"m0"[..])),
            ),
            (Bytes::from(pfx_a.clone()), None),
            (
                Bytes::from({
                    let mut k = pfx_a.clone();
                    k.extend_from_slice(&0u32.to_be_bytes());
                    k
                }),
                Some(Bytes::from(&b"m-sfx-0"[..])),
            ),
            (
                Bytes::from({
                    let mut k = pfx_a.clone();
                    k.extend_from_slice(&59u32.to_be_bytes());
                    k
                }),
                None,
            ),
            (Bytes::from(pfx_nested.clone()), None),
            (Bytes::from(deep_tail), None),
            (Bytes::from(&b"z-end"[..]), Some(Bytes::from(&b"m-end"[..]))),
        ]
        .into(),
        // Delete only key in suffix B (triggers try_fast_resident_suffix -> empty repack).
        [(Bytes::from(kb1), None)].into(),
    ];

    for batch in &steps {
        let plan = check_recording_step(&tree, &disk.pager, batch);
        for slot in &plan.retired {
            assert!(disk.live.remove(slot));
        }
        tree = plan.tree;
    }

    // Seal and exercise fetched-leaf fast inline + fetched-leaf fallback.
    tree = disk.seal(&tree);
    let post_seal: Vec<Changes> = vec![
        [(
            Bytes::from(&b"a-inline-03"[..]),
            Some(Bytes::from(&b"post-seal"[..])),
        )]
        .into(),
        [(Bytes::from(&b"a-inline-03"[..]), None)].into(),
        [(Bytes::from(&b"a-absent"[..]), None)].into(),
    ];
    for batch in &post_seal {
        let plan = check_recording_step(&tree, &disk.pager, batch);
        for slot in &plan.retired {
            assert!(disk.live.remove(slot));
        }
        tree = plan.tree;
    }
}

#[test]
fn planning_memory_budget_matches_edit_bounded_exactly() {
    let mut disk = DiskFixture::new();
    let mut seed = Changes::new();
    for i in 0..160u64 {
        let mut k = b"k/".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        let v = if i % 40 == 0 {
            vec![i as u8; 5000]
        } else {
            vec![i as u8; 32]
        };
        seed.insert(Bytes::from(k), Some(Bytes::from(v)));
    }
    let mut sfx = vec![b'z'; SEGMENT];
    sfx.push(1);
    seed.insert(Bytes::from(sfx.clone()), Some(Bytes::from(vec![9u8; 40])));

    let mut tree = Tree::default().edit(&disk.pager, &seed).unwrap().tree;

    let batches: Vec<Changes> = vec![
        [(
            Bytes::from(&b"k/\0\0\0\0\0\0\0\x05"[..]),
            Some(Bytes::from(vec![1u8; 32])),
        )]
        .into(),
        [(
            Bytes::from(&b"k/\0\0\0\0\0\0\0\x00"[..]),
            Some(Bytes::from(vec![2u8; 16])),
        )]
        .into(),
        [(Bytes::from(sfx), Some(Bytes::from(vec![3u8; 40])))].into(),
        [
            (
                Bytes::from(&b"k/\0\0\0\0\0\0\0\x01"[..]),
                Some(Bytes::from(vec![4u8; 64])),
            ),
            (
                Bytes::from(&b"k/\0\0\0\0\0\0\0\x28"[..]),
                Some(Bytes::from(vec![5u8; 64])),
            ),
            (Bytes::from(&b"k/missing"[..]), None),
        ]
        .into(),
    ];

    for round in 0..2 {
        if round == 1 {
            tree = disk.seal(&tree);
        }
        for batch in &batches {
            let exact_plan = find_exact_plan_budget(&tree, &disk.pager, batch);
            let want_before = ref_before(&tree, &disk.pager, batch, usize::MAX)
                .unwrap()
                .unwrap();
            let exact_before = exact_before_cost(&want_before);

            for before_cap in [0, exact_before - 1, exact_before, usize::MAX] {
                assert!(matches!(
                    tree.edit_recording(&disk.pager, batch, exact_plan - 1, before_cap),
                    Err(Error::Pressure(crate::Pressure::Planning { .. }))
                ));
            }

            let want_plan = tree.edit_bounded(&disk.pager, batch, exact_plan).unwrap();
            for (before_cap, expect_some) in [
                (0, false),
                (exact_before - 1, false),
                (exact_before, true),
                (usize::MAX, true),
            ] {
                let (got_plan, got_before) = tree
                    .edit_recording(&disk.pager, batch, exact_plan, before_cap)
                    .unwrap();
                assert_plans_identical(&got_plan, &want_plan);
                if expect_some {
                    assert_eq!(got_before.as_ref(), Some(&want_before));
                } else {
                    assert_eq!(got_before, None);
                }
            }
        }
    }
}

#[test]
fn adverse_and_corrupt_inputs_match_edit_bounded() {
    let mut disk = DiskFixture::new();

    // 1. Entry size limits enforced regardless of before_bytes (including 0).
    let empty = Tree::default();
    let big_key: Changes = [(
        Bytes::from(vec![1u8; INTERNAL_KEY + 1]),
        Some(Bytes::from(&b"v"[..])),
    )]
    .into();
    let big_val: Changes = [(
        Bytes::from(&b"k"[..]),
        Some(Bytes::from(vec![1u8; MAX_VALUE + 1])),
    )]
    .into();
    for bad in [&big_key, &big_val] {
        for cap in [0, 64, usize::MAX] {
            assert!(matches!(
                empty.edit_recording(&disk.pager, bad, usize::MAX, cap),
                Err(Error::Limit("entry size"))
            ));
        }
    }

    // 2. Corrupt empty disk leaf: miss-delete and insert both capture None preimage.
    let empty_leaf = Page::pack(Kind::Leaf, &[]).unwrap();
    let empty_block = disk.write_raw_page(empty_leaf.bytes(), 1);
    let empty_leaf_tree = Tree::from_disk(Some(empty_block));
    let miss: Changes = [(Bytes::from(&b"absent"[..]), None)].into();
    check_recording_step(&empty_leaf_tree, &disk.pager, &miss);
    let ins: Changes = [(Bytes::from(&b"fresh"[..]), Some(Bytes::from(&b"v"[..])))].into();
    check_recording_step(&empty_leaf_tree, &disk.pager, &ins);

    // 3. Corrupt empty branch page rejected across all before_bytes values.
    let empty_branch = Page::pack(Kind::Branch, &[]).unwrap();
    let bad_branch = disk.write_raw_page(empty_branch.bytes(), 2);
    let bad_branch_tree = Tree::from_disk(Some(bad_branch));
    let one: Changes = [(Bytes::from(&b"a"[..]), Some(Bytes::from(&b"1"[..])))].into();
    for cap in [0, 64, usize::MAX] {
        assert!(matches!(
            bad_branch_tree.edit_recording(&disk.pager, &one, usize::MAX, cap),
            Err(Error::Corrupt(_))
        ));
    }

    // 4. Corrupt untouched overflow descriptor on disk leaf rejected on inline edit.
    let bad_ovf_leaf = Page::pack(
        Kind::Leaf,
        &[
            Entry {
                key: b"k1",
                value: b"ok",
                overflow: false,
            },
            Entry {
                key: b"k2",
                value: b"bad-desc",
                overflow: true,
            },
        ],
    )
    .unwrap();
    let bad_ovf_block = disk.write_raw_page(bad_ovf_leaf.bytes(), 1);
    let bad_ovf_tree = Tree::from_disk(Some(bad_ovf_block));
    let touch_k1: Changes = [(Bytes::from(&b"k1"[..]), Some(Bytes::from(&b"v2"[..])))].into();
    for cap in [0, 64, usize::MAX] {
        assert!(matches!(
            bad_ovf_tree.edit_recording(&disk.pager, &touch_k1, usize::MAX, cap),
            Err(Error::Corrupt(_))
        ));
    }

    // 5. Corrupt disk blob terminator on edited key rejected BOTH when before_bytes
    // would capture the blob AND when before_bytes overflows before reading it.
    let mut bad_blob_page = [0u8; SIZE];
    bad_blob_page[Block::WIDTH..Block::WIDTH + 10].fill(b'x');
    bad_blob_page[SIZE - 1] = 0xff; // non-zero trailing padding -> invalid blob terminator
    let bad_blob_block = disk.write_raw_page(&bad_blob_page, 0);
    let mut desc = [0u8; DESCRIPTOR];
    desc[..8].copy_from_slice(&10u64.to_le_bytes());
    desc[8..].copy_from_slice(&bad_blob_block.encode());
    let leaf_with_bad_blob = Page::pack(
        Kind::Leaf,
        &[Entry {
            key: b"corrupt-blob",
            value: &desc,
            overflow: true,
        }],
    )
    .unwrap();
    let leaf_block = disk.write_raw_page(leaf_with_bad_blob.bytes(), 1);
    let corrupt_blob_tree = Tree::from_disk(Some(leaf_block));
    let del_corrupt: Changes = [(Bytes::from(&b"corrupt-blob"[..]), None)].into();
    for cap in [0, 64, 73, 74, usize::MAX] {
        assert!(matches!(
            corrupt_blob_tree.edit_recording(&disk.pager, &del_corrupt, usize::MAX, cap),
            Err(Error::Corrupt(_))
        ));
    }

    // 6. Multi-blob batch where blob 1 fits before_bytes and blob 2 trips overflow:
    // blob 2 & 3 still retire with identical disk reads and zero excess capture.
    let mut multi_blob_seed = Changes::new();
    for i in 0..3u8 {
        let k = Bytes::from(format!("mb-{i}").into_bytes());
        multi_blob_seed.insert(k, Some(Bytes::from(vec![i + 1; 9000])));
    }
    let multi_dirty = Tree::default()
        .edit(&disk.pager, &multi_blob_seed)
        .unwrap()
        .tree;
    let multi_sealed = disk.seal(&multi_dirty);
    let del_all_three: Changes = (0..3u8)
        .map(|i| (Bytes::from(format!("mb-{i}").into_bytes()), None))
        .collect();
    disk.flush_cache();
    let r0 = disk.reads();
    let want_multi = multi_sealed
        .edit_bounded(&disk.pager, &del_all_three, usize::MAX)
        .unwrap();
    let bounded_reads = disk.reads() - r0;

    // Budget allows blob 0 (9064) + 100 bytes, tripping on blob 1.
    disk.flush_cache();
    let r1 = disk.reads();
    let (mid_plan, mid_before) = multi_sealed
        .edit_recording(&disk.pager, &del_all_three, usize::MAX, 9064 + 100)
        .unwrap();
    assert_eq!(disk.reads() - r1, bounded_reads);
    assert_plans_identical(&mid_plan, &want_multi);
    assert_eq!(mid_before, None);

    // Exact budget for all 3 blobs (3 * 9064) succeeds with identical read count.
    disk.flush_cache();
    let r2 = disk.reads();
    let (ok_plan, ok_before) = multi_sealed
        .edit_recording(&disk.pager, &del_all_three, usize::MAX, 3 * 9064)
        .unwrap();
    assert_eq!(disk.reads() - r2, bounded_reads);
    assert_plans_identical(&ok_plan, &want_multi);
    assert_eq!(ok_before.as_ref(), Some(&multi_blob_seed));

    // 7. Maximum-length INTERNAL_KEY (21 nested suffix levels) across insert,
    // overwrite, seal, and delete.
    let max_key = Bytes::from(vec![b'M'; INTERNAL_KEY]);
    let mut deep_tree = Tree::default();
    let ins_max: Changes = [(max_key.clone(), Some(Bytes::from(vec![0x33; 5000])))].into();
    let p1 = check_recording_step(&deep_tree, &disk.pager, &ins_max);
    deep_tree = disk.seal(&p1.tree);
    let upd_max: Changes = [(max_key.clone(), Some(Bytes::from(&b"short"[..])))].into();
    let p2 = check_recording_step(&deep_tree, &disk.pager, &upd_max);
    for slot in &p2.retired {
        assert!(disk.live.remove(slot));
    }
    deep_tree = p2.tree;
    let del_max: Changes = [(max_key, None)].into();
    let p3 = check_recording_step(&deep_tree, &disk.pager, &del_max);
    assert!(p3.tree.root.is_none());

    // 8. Tree exceeding MAX_DEPTH returns Error::Limit("tree depth") identically.
    let base_leaf = Page::pack(
        Kind::Leaf,
        &[Entry {
            key: b"a",
            value: b"1",
            overflow: false,
        }],
    )
    .unwrap();
    let mut cur = disk.write_raw_page(base_leaf.bytes(), 1);
    for h in 2..=(MAX_DEPTH as u8 + 1) {
        let ptr = cur.encode();
        let branch = Page::pack(
            Kind::Branch,
            &[Entry {
                key: b"a",
                value: &ptr,
                overflow: false,
            }],
        )
        .unwrap();
        cur = disk.write_raw_page(branch.bytes(), h);
    }
    let too_deep = Tree::from_disk(Some(cur));
    for cap in [0, 64, usize::MAX] {
        assert!(matches!(
            too_deep.edit_recording(&disk.pager, &one, usize::MAX, cap),
            Err(Error::Limit("tree depth"))
        ));
    }
}
