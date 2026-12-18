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

fn decode(page: &Page) -> Vec<Owned> {
    (0..page.len())
        .map(|i| (page.key(i), page.value(i).to_vec(), page.overflow(i)))
        .collect()
}

/// Accepted bytes must be exactly what `pack` would produce.
fn check_canonical(bytes: [u8; SIZE]) -> bool {
    match Page::parse(bytes) {
        None => false,
        Some(page) => {
            let owned = decode(&page);
            let repacked =
                Page::pack(page.kind(), &entries(&owned)).expect("an accepted page must repack");
            assert_eq!(repacked.bytes(), &bytes, "accepted non-canonical page");
            true
        }
    }
}

fn random_entries(rng: &mut Rng, kind: Kind, alphabet: &[u8], target: usize) -> Vec<Owned> {
    let mut owned: Vec<Owned> = (0..target)
        .map(|_| {
            let overflow = kind == Kind::Leaf && rng.below(4) == 0;
            (rng.bytes(12, alphabet), rng.bytes(8, alphabet), overflow)
        })
        .collect();
    owned.sort_by(|a, b| a.0.cmp(&b.0));
    owned.dedup_by(|a, b| a.0 == b.0);
    while !Page::fits(&entries(&owned)) {
        owned.pop();
    }
    owned
}

#[test]
#[ignore = "seeded page and slot mutations for the endurance kit"]
fn seeded_pages() {
    let mut rng = crate::campaign::Rng::from_env();
    let mut accepted = 0;
    for _ in 0..100 {
        let kind = if rng.below(2) == 0 {
            Kind::Leaf
        } else {
            Kind::Branch
        };
        let target = rng.below(200);
        let owned = random_entries(&mut Rng(rng.next().max(1)), kind, b"\0\xffabcdef", target);
        let page = Page::pack(kind, &entries(&owned)).unwrap();
        assert!(check_canonical(*page.bytes()));
        for i in 0..128 {
            let mut raw = *page.bytes();
            let size = match i % 4 {
                0 => HEADER + SLOT * page.len(),
                1 => SIZE,
                _ => page.used(),
            };
            rng.mutate(&mut raw[..size]);
            accepted += usize::from(check_canonical(raw));
        }
    }
    eprintln!("{accepted} of 12800 mutated page images were canonical");
}

fn sample_pages() -> Vec<Page> {
    let mut pages = vec![
        Page::pack(Kind::Leaf, &[]).unwrap(),
        Page::pack(Kind::Branch, &[]).unwrap(),
    ];
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for (kind, alphabet) in [
        (Kind::Leaf, &b"ab"[..]),
        (Kind::Branch, &b"\x00\xff"[..]),
        (Kind::Leaf, &b"abcdefgh\x00\xff"[..]),
    ] {
        for target in [1, 2, 5, 40] {
            let owned = random_entries(&mut rng, kind, alphabet, target);
            pages.push(Page::pack(kind, &entries(&owned)).unwrap());
        }
    }
    pages
}

#[test]
fn compact_images_recreate_every_byte_and_check_discarded_padding() {
    let payload = [0xa5; SIZE];
    for len in 0..=SIZE - HEADER - SLOT - 1 {
        let page = Page::pack(Kind::Leaf, &[e(b"x", &payload[..len])]).unwrap();
        let compact = Page::load::<()>(|bytes| {
            bytes.copy_from_slice(page.bytes());
            Ok(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(size_of_val(&*compact), page.allocation());
        assert!(size_of_val(&*compact) - page.used() < ALLOCATION_UNIT);
        assert_eq!(compact.expand().bytes(), page.bytes());
        assert_eq!(compact.value(0), &payload[..len]);
        if page.used() < SIZE {
            let invalid = Page::load::<()>(|bytes| {
                bytes.copy_from_slice(page.bytes());
                bytes[SIZE - 1] = 1;
                Ok(())
            })
            .unwrap();
            assert!(invalid.is_none());
        }
    }
    for page in sample_pages() {
        let compact = page.compact();
        assert_eq!(compact.expand().bytes(), page.bytes());
        for i in 0..page.len() {
            let key = page.key(i);
            assert_eq!(compact.search(&key), Ok(i));
            assert_eq!(compact.key_parts(i), page.key_parts(i));
            assert_eq!(compact.overflow(i), page.overflow(i));
            let row = compact.entry(i);
            assert_eq!((row.key_head, row.key_tail), page.key_parts(i));
            assert_eq!(row.overflow, page.overflow(i));
            assert_eq!(row.value, page.value(i));
            let a = compact.replace_value(i, &payload[..1024], false);
            let b = page.replace_value(i, &payload[..1024], false);
            assert_eq!(a.as_ref().map(Page::bytes), b.as_ref().map(Page::bytes));
        }
    }
}

fn e<'a>(key: &'a [u8], value: &'a [u8]) -> Entry<'a> {
    Entry {
        key,
        value,
        overflow: false,
    }
}

#[test]
fn empty_pages() {
    for kind in [Kind::Leaf, Kind::Branch] {
        let page = Page::pack(kind, &[]).unwrap();
        assert_eq!(page.kind(), kind);
        assert!(page.is_empty());
        assert_eq!(page.search(b""), Err(0));
        assert_eq!(page.search(b"\xff"), Err(0));
        assert!(page.bytes()[HEADER..].iter().all(|&b| b == 0));
        assert!(check_canonical(*page.bytes()));
    }
    assert!(Page::fits(&[]));
}

#[test]
fn round_trip_edge_keys_and_values() {
    let long = vec![0xffu8; 100];
    let input = [
        e(b"", b""),
        e(b"\x00", b""),
        e(b"\x00\x00", b"v"),
        Entry {
            key: b"\x7f",
            value: b"",
            overflow: true,
        },
        e(b"\xff", b"\x00\x00"),
        e(&long, &long),
    ];
    let page = Page::pack(Kind::Leaf, &input).unwrap();
    assert_eq!(page.len(), input.len());
    for (i, entry) in input.iter().enumerate() {
        assert_eq!(page.key(i), entry.key);
        assert_eq!(page.value(i), entry.value);
        assert_eq!(page.overflow(i), entry.overflow);
        assert_eq!(page.search(entry.key), Ok(i));
        assert_eq!(page.compare(i, entry.key), Ordering::Equal);
    }
    assert_eq!(page.search(b"\xff\x00"), Err(5));
    assert_eq!(page.search(&[0xff; 101]), Err(6));
    assert!(check_canonical(*page.bytes()));
}

#[test]
fn shared_prefix_is_maximal() {
    let page = Page::pack(Kind::Leaf, &[e(b"abcx", b"1"), e(b"abcy", b"2")]).unwrap();
    assert_eq!(page.prefix(), b"abc");
    assert_eq!(page.used(), HEADER + 2 * SLOT + 3 + 4);
    let single = Page::pack(Kind::Branch, &[e(b"whole", b"c")]).unwrap();
    assert_eq!(single.prefix(), b"whole");
    assert_eq!(single.key(0), b"whole");
    assert_eq!(single.search(b"whol"), Err(0));
    assert_eq!(single.search(b"wholf"), Err(1));
    assert_eq!(single.search(b"wholea"), Err(1));
    assert_eq!(single.compare(0, b"whol"), Ordering::Greater);
    assert_eq!(single.compare(0, b"wholea"), Ordering::Less);
    assert_eq!(single.compare(0, b"x"), Ordering::Less);
    // A key equal to the prefix forces an empty first suffix.
    let page = Page::pack(Kind::Leaf, &[e(b"ab", b""), e(b"abc", b"")]).unwrap();
    assert_eq!(page.prefix(), b"ab");
    assert_eq!(page.search(b"a"), Err(0));
    assert_eq!(page.search(b"ab\x00"), Err(1));
}

#[test]
fn pack_rejects_invalid_input() {
    assert!(Page::pack(Kind::Leaf, &[e(b"b", b""), e(b"a", b"")]).is_none());
    assert!(Page::pack(Kind::Leaf, &[e(b"a", b""), e(b"a", b"")]).is_none());
    let flagged = Entry {
        key: b"a",
        value: b"d",
        overflow: true,
    };
    assert!(Page::pack(Kind::Branch, &[flagged]).is_none());
    assert!(Page::pack(Kind::Leaf, &[flagged]).is_some());
    let huge = vec![0u8; SIZE];
    assert!(Page::pack(Kind::Leaf, &[e(&huge, b"")]).is_none());
    // fits may see unsorted input; it must not panic.
    let unsorted = [e(b"abcdef", b""), e(b"a", b""), e(b"abcdeg", b"")];
    assert!(Page::fits(&unsorted));
    assert!(Page::pack(Kind::Leaf, &unsorted).is_none());
}

#[test]
fn exact_capacity_boundary() {
    // One entry: header + slot + key + value = SIZE.
    let room = SIZE - HEADER - SLOT;
    let key = vec![7u8; 10];
    let value = vec![9u8; room - key.len()];
    let full = [e(&key, &value)];
    assert!(Page::fits(&full));
    let page = Page::pack(Kind::Leaf, &full).unwrap();
    assert_eq!(page.used(), SIZE);
    assert_eq!(page.value(0), &value[..]);
    assert!(check_canonical(*page.bytes()));
    let over = vec![9u8; room - key.len() + 1];
    assert!(!Page::fits(&[e(&key, &over)]));
    assert!(Page::pack(Kind::Leaf, &[e(&key, &over)]).is_none());

    // Many minimal entries: an empty key then one-byte keys.
    let keys: Vec<[u8; 1]> = (0..=255u8).map(|b| [b]).collect();
    let mut many = vec![e(b"", b"")];
    many.extend(keys.iter().map(|k| e(k, b"")));
    let page = Page::pack(Kind::Leaf, &many).unwrap();
    assert_eq!(page.used(), HEADER + SLOT * 257 + 256);
    assert!(check_canonical(*page.bytes()));
}

#[test]
fn fits_agrees_with_pack() {
    let mut rng = Rng(12345);
    for round in 0..2000 {
        let kind = if round % 3 == 0 {
            Kind::Branch
        } else {
            Kind::Leaf
        };
        let count = rng.below(400);
        let mut owned: Vec<Owned> = (0..count)
            .map(|_| {
                let value = vec![0xa5; rng.below(30)];
                (
                    rng.bytes(20, b"ab\xff"),
                    value,
                    kind == Kind::Leaf && rng.below(2) == 0,
                )
            })
            .collect();
        owned.sort_by(|a, b| a.0.cmp(&b.0));
        owned.dedup_by(|a, b| a.0 == b.0);
        let list = entries(&owned);
        let packed = Page::pack(kind, &list);
        assert_eq!(Page::fits(&list), packed.is_some());
        if let Some(page) = packed {
            assert!(check_canonical(*page.bytes()));
            assert_eq!(decode(&page), owned);
            assert_eq!(Some(page.used()), reference::encoded_len(&list));
        }
    }
}

#[test]
fn model_search_and_compare() {
    let mut rng = Rng(0xdead_beef);
    for round in 0..300 {
        let alphabet: &[u8] = match round % 3 {
            0 => b"\x00\xff",
            1 => b"abc",
            _ => b"\x00\x01\x7f\x80\xfe\xff",
        };
        let shared = rng.bytes(4, alphabet);
        let target = rng.below(120) + 1;
        let mut owned = random_entries(&mut rng, Kind::Leaf, alphabet, target);
        for item in &mut owned {
            let mut key = shared.clone();
            key.extend_from_slice(&item.0);
            item.0 = key;
        }
        let page = Page::pack(Kind::Leaf, &entries(&owned)).unwrap();
        assert!(check_canonical(*page.bytes()));
        let keys: Vec<&[u8]> = owned.iter().map(|o| o.0.as_slice()).collect();
        let mut buffer = vec![1, 2, 3];
        for (i, item) in owned.iter().enumerate() {
            page.key_into(i, &mut buffer);
            assert_eq!(buffer, item.0);
            assert_eq!(page.value(i), &item.1[..]);
            assert_eq!(page.overflow(i), item.2);
            let row = page.entry(i);
            assert_eq!([row.key_head, row.key_tail].concat(), item.0);
            assert_eq!(row.value, item.1.as_slice());
            assert_eq!(row.overflow, item.2);
        }
        for _ in 0..200 {
            let probe = if rng.below(2) == 0 {
                let mut p = keys[rng.below(keys.len())].to_vec();
                match rng.below(3) {
                    0 => {
                        p.truncate(rng.below(p.len() + 1));
                    }
                    1 => p.push(alphabet[rng.below(alphabet.len())]),
                    _ => {}
                }
                p
            } else {
                rng.bytes(8, alphabet)
            };
            assert_eq!(page.search(&probe), keys.binary_search(&probe.as_slice()));
            let i = rng.below(keys.len());
            assert_eq!(page.compare(i, &probe), keys[i].cmp(probe.as_slice()));
        }
    }
}

#[test]
fn pack_is_deterministic_and_canonical() {
    for page in sample_pages() {
        let owned = decode(&page);
        let again = Page::pack(page.kind(), &entries(&owned)).unwrap();
        assert_eq!(again.bytes(), page.bytes());
        assert!(check_canonical(*page.bytes()));
    }
}

#[test]
#[should_panic(expected = "out of range")]
fn out_of_range_index_panics() {
    let page = Page::pack(Kind::Leaf, &[e(b"a", b"")]).unwrap();
    page.value(1);
}

/// Builds raw bytes for adversarial cases.
fn raw(kind: u8, count: u16, prefix: &[u8], slots: &[(u16, u16)], body: &[u8]) -> [u8; SIZE] {
    let mut bytes = [0u8; SIZE];
    bytes[..4].copy_from_slice(&MAGIC);
    bytes[4] = VERSION;
    bytes[5] = kind;
    write_u16(&mut bytes, 6, count);
    write_u16(&mut bytes, 8, prefix.len() as u16);
    let mut at = HEADER;
    for &(k, v) in slots {
        write_u16(&mut bytes, at, k);
        write_u16(&mut bytes, at + 2, v);
        at += SLOT;
    }
    bytes[at..at + prefix.len()].copy_from_slice(prefix);
    at += prefix.len();
    bytes[at..at + body.len()].copy_from_slice(body);
    bytes
}

#[test]
fn rejects_malformed_pages() {
    // Two entries, records start at 10 + 8 = 18: suffix "a", value "1",
    // suffix "b", value "2".
    let good = raw(0, 2, b"", &[(19, 20), (21, 22)], b"a1b2");
    assert!(check_canonical(good));

    let mut bad = good;
    bad[0] = b'X';
    assert!(Page::parse(bad).is_none(), "magic");
    let mut bad = good;
    bad[4] = 2;
    assert!(Page::parse(bad).is_none(), "version");
    let mut bad = good;
    bad[5] = 2;
    assert!(Page::parse(bad).is_none(), "kind");
    let mut bad = good;
    bad[SIZE - 1] = 1;
    assert!(Page::parse(bad).is_none(), "trailing padding");
    let mut bad = good;
    bad[22] = 1;
    assert!(Page::parse(bad).is_none(), "padding after records");

    let cases: [(&str, [u8; SIZE]); 14] = [
        ("order", raw(0, 2, b"", &[(19, 20), (21, 22)], b"b1a2")),
        ("duplicate", raw(0, 2, b"", &[(19, 20), (21, 22)], b"a1a2")),
        (
            "key before start",
            raw(0, 2, b"", &[(17, 20), (21, 22)], b"a1b2"),
        ),
        (
            "key after value",
            raw(0, 2, b"", &[(21, 20), (21, 22)], b"a1b2"),
        ),
        ("overlap", raw(0, 2, b"", &[(19, 20), (19, 22)], b"a1b2")),
        ("value past end", raw(0, 1, b"", &[(14, 4097)], b"")),
        (
            "reserved key bits",
            raw(0, 1, b"", &[(14 | 0x2000, 15)], b"1"),
        ),
        (
            "reserved value bits",
            raw(0, 1, b"", &[(14, 15 | 0x4000)], b"1"),
        ),
        (
            "branch overflow",
            raw(1, 1, b"", &[(14, 15 | 0x8000)], b"1"),
        ),
        (
            "non-maximal prefix, one entry",
            raw(0, 1, b"", &[(15, 15)], b"a"),
        ),
        (
            "non-maximal prefix, two entries",
            raw(0, 2, b"", &[(20, 20), (22, 22)], b"aaab"),
        ),
        ("prefix on empty page", raw(0, 0, b"a", &[], b"")),
        ("count past page", raw(0, 1100, b"", &[], b"")),
        ("prefix past page", {
            let mut b = raw(0, 0, b"", &[], b"");
            write_u16(&mut b, 8, 5000);
            b
        }),
    ];
    for (name, bytes) in cases {
        assert!(Page::parse(bytes).is_none(), "{name}");
    }
    // The flagged leaf twin of the branch case is valid.
    assert!(check_canonical(raw(0, 1, b"", &[(14, 15 | 0x8000)], b"1")));
}

#[test]
fn bit_flips_never_yield_non_canonical_pages() {
    for page in sample_pages() {
        let used = page.used();
        // Every bit of the used region plus a margin of padding.
        for at in 0..(used + 16).min(SIZE) {
            for bit in 0..8 {
                let mut bytes = *page.bytes();
                bytes[at] ^= 1 << bit;
                check_canonical(bytes);
            }
        }
    }
}

#[test]
fn random_bodies_never_panic() {
    let mut rng = Rng(0x0123_4567_89ab_cdef);
    let mut accepted = 0;
    for round in 0..200_000 {
        let mut bytes = [0u8; SIZE];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4] = VERSION;
        bytes[5] = (round % 2) as u8;
        let count = rng.below(4) as u16;
        write_u16(&mut bytes, 6, count);
        write_u16(&mut bytes, 8, rng.below(3) as u16);
        let records = HEADER + SLOT * usize::from(count) + 2;
        // Plausible offsets so some pages pass the structural checks.
        let mut at = HEADER;
        for _ in 0..count {
            let mut k = (records + rng.below(6)) as u16;
            if rng.below(16) == 0 {
                k |= 0x2000;
            }
            let mut v = (records + rng.below(8)) as u16;
            if rng.below(4) == 0 {
                v |= 0x8000;
            }
            write_u16(&mut bytes, at, k);
            write_u16(&mut bytes, at + 2, v);
            at += SLOT;
        }
        for b in &mut bytes[at..at + 10] {
            *b = b"ab\x00"[rng.below(3)];
        }
        if check_canonical(bytes) {
            accepted += 1;
        }
    }
    assert!(accepted > 0, "fuzzer never produced a valid page");
}
