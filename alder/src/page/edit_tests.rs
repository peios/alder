use super::*;

type Owned = (Vec<u8>, Vec<u8>, bool);

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn bytes(&mut self, max: usize, alphabet: &[u8]) -> Vec<u8> {
        let len = self.below(max + 1);
        (0..len)
            .map(|_| alphabet[self.below(alphabet.len())])
            .collect()
    }
}

fn entries(owned: &[Owned]) -> Vec<Entry<'_>> {
    owned
        .iter()
        .map(|(k, v, o)| Entry {
            key: k,
            value: v,
            overflow: *o,
        })
        .collect()
}

fn pack_ref(kind: Kind, owned: &[Owned]) -> Option<Page> {
    Page::pack(kind, &entries(owned))
}

#[test]
fn batch_matches_pack_and_reports_the_original_slots() {
    use std::collections::BTreeMap;
    let mut rng = Rng(0x1244_beef_5467_abcd);
    let mut accepted = 0;
    let alphabet = &[0, 1, 2, 3, 255];
    for n in 0..2000 {
        let prefix = vec![255; rng.below(601)];
        let key = |r: &mut Rng| {
            let mut k = prefix.clone();
            k.extend(r.bytes(18, alphabet));
            k
        };
        let mut rows = BTreeMap::new();
        for _ in 0..rng.below(45) + 2 {
            rows.insert(key(&mut rng), rng.bytes(88, alphabet));
        }
        let old: Vec<_> = rows
            .iter()
            .map(|(k, v)| (k.clone(), v.clone(), false))
            .collect();
        let Some(source) = pack_ref(Kind::Leaf, &old) else {
            continue;
        };
        let mut ops = BTreeMap::new();
        for _ in 0..2 + rng.below(63) {
            let (k, v, _) = &old[rng.below(old.len())];
            let replace = n % 5 == 0;
            let k = if replace || rng.below(2) == 0 {
                k.clone()
            } else {
                key(&mut rng)
            };
            let v = if replace {
                Some(vec![n as u8; v.len()])
            } else if rng.below(4) == 0 {
                None
            } else {
                Some(rng.bytes(140, alphabet))
            };
            ops.insert(k, v);
        }
        let mut slots = vec![Err(usize::MAX); ops.len()];
        let result = source.batch(
            ops.iter().map(|(k, v)| (k.as_slice(), v.as_deref())),
            &mut slots,
        );
        let within = ops.keys().all(|k| k.starts_with(source.prefix()));
        for ((k, v), pos) in ops.into_iter().zip(slots) {
            if result.is_some() {
                assert_eq!(pos, old.binary_search_by(|(probe, _, _)| probe.cmp(&k)));
            }
            match v {
                Some(v) => {
                    rows.insert(k, v);
                }
                None => {
                    rows.remove(&k);
                }
            }
        }
        let new: Vec<_> = rows.into_iter().map(|(k, v)| (k, v, false)).collect();
        let expected = pack_ref(Kind::Leaf, &new)
            .filter(|p| within && p.len() >= 2 && p.prefix() == source.prefix());
        assert_eq!(result.is_some(), expected.is_some(), "round {n}");
        if let Some(page) = result {
            assert_eq!(page.bytes(), expected.unwrap().bytes());
            assert!(Page::parse(*page.bytes()).is_some());
            accepted += 1;
        }
    }
    assert!(
        (500..1950).contains(&accepted),
        "unexpected coverage {accepted}"
    );
}

#[test]
fn replace_value_matches_pack_across_boundaries_and_random_cases() {
    let mut rng = Rng(0x1111_2222_3333_4444);

    // Exact capacity boundary: grow to SIZE, then +1 must fail.
    let k1 = b"pfx/a".to_vec();
    let k2 = b"pfx/b".to_vec();
    let base: Vec<Owned> = vec![
        (k1.clone(), vec![1; 10], false),
        (k2.clone(), vec![2; 10], true),
    ];
    let page = pack_ref(Kind::Leaf, &base).unwrap();
    let slack = SIZE - page.used();
    let exact_val = vec![0xaa; 10 + slack];
    let grown = page.replace_value(0, &exact_val, false).unwrap();
    let mut expected = base.clone();
    expected[0].1 = exact_val.clone();
    assert_eq!(
        grown.bytes(),
        pack_ref(Kind::Leaf, &expected).unwrap().bytes()
    );
    assert_eq!(grown.used(), SIZE);
    assert!(Page::parse(*grown.bytes()).is_some());

    let over_val = vec![0xaa; 10 + slack + 1];
    assert!(page.replace_value(0, &over_val, false).is_none());

    // Out-of-range and branch overflow rejections.
    assert!(page.replace_value(2, b"x", false).is_none());
    let branch = pack_ref(Kind::Branch, &[(b"a".to_vec(), b"1".to_vec(), false)]).unwrap();
    assert!(branch.replace_value(0, b"2", true).is_none());
    let branch_ok = branch.replace_value(0, b"234", false).unwrap();
    assert_eq!(
        branch_ok.bytes(),
        pack_ref(Kind::Branch, &[(b"a".to_vec(), b"234".to_vec(), false)])
            .unwrap()
            .bytes()
    );

    // Randomized differential against Page::pack.
    for round in 0..400 {
        let kind = if round % 5 == 0 {
            Kind::Branch
        } else {
            Kind::Leaf
        };
        let count = rng.below(40) + 1;
        let shared = rng.bytes(16, b"abc");
        let mut owned: Vec<Owned> = (0..count)
            .map(|_| {
                let mut k = shared.clone();
                k.extend_from_slice(&rng.bytes(12, b"abcd\x00\xff"));
                let v = rng.bytes(40, b"xyz01");
                let o = kind == Kind::Leaf && rng.below(4) == 0;
                (k, v, o)
            })
            .collect();
        owned.sort_by(|a, b| a.0.cmp(&b.0));
        owned.dedup_by(|a, b| a.0 == b.0);
        while !Page::fits(&entries(&owned)) {
            owned.pop();
        }
        let page = pack_ref(kind, &owned).unwrap();
        for _ in 0..10 {
            let idx = rng.below(owned.len());
            let new_val = match rng.below(4) {
                0 => vec![0x5a; owned[idx].1.len()], // same len
                1 => Vec::new(),                     // shrink to empty
                2 => rng.bytes(120, b"0123456789"),  // variable len
                _ => vec![0x77; SIZE],               // guaranteed overflow
            };
            let new_overflow = rng.below(3) == 0;
            let got = page.replace_value(idx, &new_val, new_overflow);
            let mut want = owned.clone();
            want[idx].1 = new_val;
            want[idx].2 = new_overflow;
            let expected = pack_ref(kind, &want);
            assert_eq!(got.is_some(), expected.is_some());
            if let (Some(g), Some(e)) = (got, expected) {
                assert_eq!(g.bytes(), e.bytes());
                assert!(Page::parse(*g.bytes()).is_some());
            }
        }
    }
}

#[test]
fn insert_with_same_prefix_matches_pack_and_rejects_prefix_changes() {
    // Empty page must reject.
    let empty = Page::pack(Kind::Leaf, &[]).unwrap();
    assert!(
        empty
            .insert_with_same_prefix(0, b"a", b"1", false)
            .is_none()
    );

    // Single-entry page: extending prefix succeeds, anything else returns None.
    let single = pack_ref(Kind::Leaf, &[(b"abc".to_vec(), b"1".to_vec(), false)]).unwrap();
    assert!(
        single
            .insert_with_same_prefix(0, b"ab", b"0", false)
            .is_none()
    );
    assert!(
        single
            .insert_with_same_prefix(1, b"abd", b"2", false)
            .is_none()
    );
    let two = single
        .insert_with_same_prefix(1, b"abcd", b"2", true)
        .unwrap();
    assert_eq!(
        two.bytes(),
        pack_ref(
            Kind::Leaf,
            &[
                (b"abc".to_vec(), b"1".to_vec(), false),
                (b"abcd".to_vec(), b"2".to_vec(), true),
            ],
        )
        .unwrap()
        .bytes()
    );

    // Unsorted / duplicate / out-of-range / branch overflow rejections.
    assert!(
        two.insert_with_same_prefix(0, b"abcd", b"x", false)
            .is_none()
    );
    assert!(
        two.insert_with_same_prefix(1, b"abc", b"x", false)
            .is_none()
    );
    assert!(
        two.insert_with_same_prefix(1, b"abcd", b"x", false)
            .is_none()
    );
    assert!(
        two.insert_with_same_prefix(3, b"abce", b"x", false)
            .is_none()
    );
    let branch = pack_ref(Kind::Branch, &[(b"ab".to_vec(), b"1".to_vec(), false)]).unwrap();
    assert!(
        branch
            .insert_with_same_prefix(1, b"abc", b"2", true)
            .is_none()
    );

    // Exact capacity boundary on insert.
    let base: Vec<Owned> = vec![
        (b"pfx/a".to_vec(), b"1".to_vec(), false),
        (b"pfx/z".to_vec(), b"2".to_vec(), false),
    ];
    let page = pack_ref(Kind::Leaf, &base).unwrap();
    let new_key = b"pfx/m";
    let suffix_len = new_key.len() - page.prefix_len();
    let slack = SIZE - page.used() - SLOT - suffix_len;
    let fit_val = vec![0x33; slack];
    let fitted = page
        .insert_with_same_prefix(1, new_key, &fit_val, false)
        .unwrap();
    assert_eq!(fitted.used(), SIZE);
    assert_eq!(
        fitted.bytes(),
        pack_ref(
            Kind::Leaf,
            &[
                base[0].clone(),
                (new_key.to_vec(), fit_val, false),
                base[1].clone()
            ],
        )
        .unwrap()
        .bytes()
    );
    let too_big = vec![0x33; slack + 1];
    assert!(
        page.insert_with_same_prefix(1, new_key, &too_big, false)
            .is_none()
    );

    // Randomized differential against Page::pack.
    let mut rng = Rng(0x5555_6666_7777_8888);
    for round in 0..400 {
        let kind = if round % 5 == 0 {
            Kind::Branch
        } else {
            Kind::Leaf
        };
        let count = rng.below(40) + 1;
        let shared = rng.bytes(10, b"ab");
        let mut owned: Vec<Owned> = (0..count)
            .map(|_| {
                let mut k = shared.clone();
                k.extend_from_slice(&rng.bytes(8, b"abcd\x00\xff"));
                let v = rng.bytes(32, b"0123");
                let o = kind == Kind::Leaf && rng.below(4) == 0;
                (k, v, o)
            })
            .collect();
        owned.sort_by(|a, b| a.0.cmp(&b.0));
        owned.dedup_by(|a, b| a.0 == b.0);
        while !Page::fits(&entries(&owned)) {
            owned.pop();
        }
        let page = pack_ref(kind, &owned).unwrap();
        let old_prefix = page.prefix().to_vec();
        for _ in 0..12 {
            let mut key = if rng.below(4) == 0 {
                rng.bytes(12, b"abcd\x00\xff")
            } else {
                let mut k = old_prefix.clone();
                k.extend_from_slice(&rng.bytes(8, b"abcd\x00\xff"));
                k
            };
            if rng.below(10) == 0 {
                key.clear();
            }
            let val = rng.bytes(60, b"pqrs");
            let overflow = kind == Kind::Leaf && rng.below(4) == 0;
            let idx = match page.search(&key) {
                Ok(i) => {
                    assert!(
                        page.insert_with_same_prefix(i, &key, &val, overflow)
                            .is_none()
                    );
                    continue;
                }
                Err(i) => i,
            };
            let got = page.insert_with_same_prefix(idx, &key, &val, overflow);
            let mut want = owned.clone();
            want.insert(idx, (key.clone(), val.clone(), overflow));
            let expected = pack_ref(kind, &want);
            let same_prefix = expected
                .as_ref()
                .is_some_and(|p| p.prefix() == old_prefix.as_slice());
            if same_prefix {
                let g = got.expect("same-prefix insert that fits must take fast path");
                let e = expected.unwrap();
                assert_eq!(g.bytes(), e.bytes());
                assert!(Page::parse(*g.bytes()).is_some());
            } else {
                assert!(
                    got.is_none(),
                    "must reject non-fitting or prefix-changing insert"
                );
            }
        }
    }
}

#[test]
fn delete_with_same_prefix_matches_pack_and_rejects_prefix_growth() {
    // Rejects len < 3 and out of range.
    let empty = Page::pack(Kind::Leaf, &[]).unwrap();
    assert!(empty.delete_with_same_prefix(0).is_none());
    let one = pack_ref(Kind::Leaf, &[(b"a".to_vec(), b"1".to_vec(), false)]).unwrap();
    assert!(one.delete_with_same_prefix(0).is_none());
    let two = pack_ref(
        Kind::Leaf,
        &[
            (b"a".to_vec(), b"1".to_vec(), false),
            (b"b".to_vec(), b"2".to_vec(), false),
        ],
    )
    .unwrap();
    assert!(two.delete_with_same_prefix(0).is_none());
    assert!(two.delete_with_same_prefix(1).is_none());

    // Prefix would grow when deleting boundary outlier.
    let outlier_first = pack_ref(
        Kind::Leaf,
        &[
            (b"a".to_vec(), b"1".to_vec(), false),
            (b"ba".to_vec(), b"2".to_vec(), false),
            (b"bb".to_vec(), b"3".to_vec(), false),
        ],
    )
    .unwrap();
    assert!(outlier_first.delete_with_same_prefix(0).is_none());
    assert!(outlier_first.delete_with_same_prefix(3).is_none());
    let del_mid = outlier_first.delete_with_same_prefix(1).unwrap();
    assert_eq!(
        del_mid.bytes(),
        pack_ref(
            Kind::Leaf,
            &[
                (b"a".to_vec(), b"1".to_vec(), false),
                (b"bb".to_vec(), b"3".to_vec(), false),
            ],
        )
        .unwrap()
        .bytes()
    );

    // Randomized differential against Page::pack.
    let mut rng = Rng(0x9999_aaaa_bbbb_cccc);
    for round in 0..400 {
        let kind = if round % 5 == 0 {
            Kind::Branch
        } else {
            Kind::Leaf
        };
        let count = rng.below(40) + 1;
        let shared = rng.bytes(8, b"ab");
        let mut owned: Vec<Owned> = (0..count)
            .map(|_| {
                let mut k = shared.clone();
                k.extend_from_slice(&rng.bytes(8, b"abc\x00\xff"));
                let v = rng.bytes(24, b"0123");
                let o = kind == Kind::Leaf && rng.below(3) == 0;
                (k, v, o)
            })
            .collect();
        owned.sort_by(|a, b| a.0.cmp(&b.0));
        owned.dedup_by(|a, b| a.0 == b.0);
        while !Page::fits(&entries(&owned)) {
            owned.pop();
        }
        let page = pack_ref(kind, &owned).unwrap();
        let old_prefix = page.prefix().to_vec();
        for idx in 0..owned.len() {
            let got = page.delete_with_same_prefix(idx);
            let mut want = owned.clone();
            want.remove(idx);
            let expected = pack_ref(kind, &want).unwrap();
            let same_prefix = owned.len() >= 3 && expected.prefix() == old_prefix.as_slice();
            if same_prefix {
                let g = got.expect("same-prefix delete with len >= 3 must succeed");
                assert_eq!(g.bytes(), expected.bytes());
                assert!(Page::parse(*g.bytes()).is_some());
            } else {
                assert!(got.is_none());
            }
        }
    }
}

#[test]
fn fits_split_and_pack_split_match_canonical_pack() {
    let mut rng = Rng(0xfeed_face_cafe_babe);
    for round in 0..400 {
        let kind = if round % 4 == 0 {
            Kind::Branch
        } else {
            Kind::Leaf
        };
        let count = rng.below(50);
        let shared = rng.bytes(12, b"xy");
        let mut owned: Vec<Owned> = (0..count)
            .map(|_| {
                let mut k = shared.clone();
                k.extend_from_slice(&rng.bytes(12, b"abcd\x00\xff"));
                let v = rng.bytes(30, b"val");
                let o = kind == Kind::Leaf && rng.below(3) == 0;
                (k, v, o)
            })
            .collect();
        if round % 7 != 0 {
            owned.sort_by(|a, b| a.0.cmp(&b.0));
            owned.dedup_by(|a, b| a.0 == b.0);
        }
        let split_points: Vec<usize> = owned
            .iter()
            .map(|(k, _, _)| {
                if k.is_empty() {
                    0
                } else {
                    rng.below(k.len() + 1)
                }
            })
            .collect();
        let split_entries: Vec<SplitEntry<'_>> = owned
            .iter()
            .zip(&split_points)
            .map(|((k, v, o), &sp)| SplitEntry {
                key_head: &k[..sp],
                key_tail: &k[sp..],
                value: v,
                overflow: *o,
            })
            .collect();
        let flat = entries(&owned);
        assert_eq!(Page::fits_split(&split_entries), Page::fits(&flat));
        let got = Page::pack_split(kind, &split_entries);
        let want = Page::pack(kind, &flat);
        assert_eq!(got.is_some(), want.is_some());
        if let (Some(g), Some(w)) = (got, want) {
            assert_eq!(g.bytes(), w.bytes());
            assert!(Page::parse(*g.bytes()).is_some());
        }

        // Also test shared key_head pointer fast path (simulating page.key_parts).
        if let Some(page) = Page::pack(kind, &flat) {
            let from_page: Vec<SplitEntry<'_>> = (0..page.len())
                .map(|i| {
                    let (key_head, key_tail) = page.key_parts(i);
                    SplitEntry {
                        key_head,
                        key_tail,
                        value: page.value(i),
                        overflow: page.overflow(i),
                    }
                })
                .collect();
            assert!(Page::fits_split(&from_page));
            let repacked = Page::pack_split(kind, &from_page).unwrap();
            assert_eq!(repacked.bytes(), page.bytes());
        }
    }
}

#[test]
fn all_short_inline_checks_key_lengths_and_overflow_flags() {
    let empty = Page::pack(Kind::Leaf, &[]).unwrap();
    assert!(empty.all_short_inline(768));
    assert!(empty.all_short_inline(0));

    let short_ok = pack_ref(
        Kind::Leaf,
        &[
            (vec![1; 766], b"a".to_vec(), false),
            (vec![1; 767], b"b".to_vec(), false),
        ],
    )
    .unwrap();
    assert!(short_ok.all_short_inline(768));
    assert!(!short_ok.all_short_inline(767));
    assert!(!short_ok.all_short_inline(766));

    let with_segment = pack_ref(
        Kind::Leaf,
        &[
            (vec![1; 10], b"a".to_vec(), false),
            (vec![2; 768], vec![0; 24], false),
        ],
    )
    .unwrap();
    assert!(!with_segment.all_short_inline(768));
    assert!(with_segment.all_short_inline(769));

    let with_overflow = pack_ref(
        Kind::Leaf,
        &[
            (b"a".to_vec(), b"1".to_vec(), false),
            (b"b".to_vec(), vec![0; 32], true),
            (b"c".to_vec(), b"3".to_vec(), false),
        ],
    )
    .unwrap();
    assert!(!with_overflow.all_short_inline(768));
}

#[test]
fn split_key_part_helpers_cover_empty_and_boundary_splits() {
    type PartPair<'a> = (&'a [u8], &'a [u8], &'a [u8], &'a [u8]);
    let pairs: &[PartPair<'_>] = &[
        (b"", b"", b"", b""),
        (b"", b"", b"", b"a"),
        (b"a", b"", b"", b""),
        (b"", b"abc", b"ab", b"c"),
        (b"ab", b"cd", b"abc", b"d"),
        (b"ab", b"cd", b"abc", b"e"),
        (b"abc", b"", b"ab", b"d"),
        (b"", b"xyz", b"", b"xyw"),
    ];
    for &(a1, a2, b1, b2) in pairs {
        let a = [a1, a2].concat();
        let b = [b1, b2].concat();
        assert_eq!(cmp_parts(a1, a2, b1, b2), a.cmp(&b));
        assert_eq!(cmp_parts(b1, b2, a1, a2), b.cmp(&a));
        assert_eq!(common_prefix_parts(a1, a2, b1, b2), common_prefix(&a, &b));
        assert_eq!(common_prefix_parts(b1, b2, a1, a2), common_prefix(&b, &a));
    }

    // Prefix spanning across head/tail boundary in pack_split.
    let entries = [
        SplitEntry {
            key_head: b"ab",
            key_tail: b"cd1",
            value: b"v1",
            overflow: false,
        },
        SplitEntry {
            key_head: b"abc",
            key_tail: b"d2",
            value: b"v2",
            overflow: false,
        },
    ];
    let page = Page::pack_split(Kind::Leaf, &entries).unwrap();
    let expected = pack_ref(
        Kind::Leaf,
        &[
            (b"abcd1".to_vec(), b"v1".to_vec(), false),
            (b"abcd2".to_vec(), b"v2".to_vec(), false),
        ],
    )
    .unwrap();
    assert_eq!(page.bytes(), expected.bytes());
    assert_eq!(page.prefix(), b"abcd");
}

#[test]
#[should_panic(expected = "out of range")]
fn key_parts_out_of_range_panics() {
    let page = pack_ref(Kind::Leaf, &[(b"a".to_vec(), b"1".to_vec(), false)]).unwrap();
    let _ = page.key_parts(1);
}
