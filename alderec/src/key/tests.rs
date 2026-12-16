use super::{Key, KeyError, KeyReader};
use std::cmp::Ordering;

/// A component type, used to build and decode keys from a schema.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Bytes,
    Text,
    Id,
    U32,
    U64,
    I32,
    I64,
    Boolean,
    F64,
    DescBytes,
    DescText,
    DescI64,
    DescF64,
}

/// A decoded component, ordered the way its encoding should be.
#[derive(Clone, Debug)]
enum Value {
    Bytes(Vec<u8>),
    Text(String),
    Id([u8; 16]),
    U32(u32),
    U64(u64),
    I32(i32),
    I64(i64),
    Boolean(bool),
    F64(f64),
    Desc(Box<Value>),
}

impl Value {
    fn cmp_model(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Id(a), Self::Id(b)) => a.cmp(b),
            (Self::U32(a), Self::U32(b)) => a.cmp(b),
            (Self::U64(a), Self::U64(b)) => a.cmp(b),
            (Self::I32(a), Self::I32(b)) => a.cmp(b),
            (Self::I64(a), Self::I64(b)) => a.cmp(b),
            (Self::Boolean(a), Self::Boolean(b)) => a.cmp(b),
            (Self::F64(a), Self::F64(b)) => a.total_cmp(b),
            (Self::Desc(a), Self::Desc(b)) => b.cmp_model(a),
            _ => panic!("schema mismatch: {self:?} and {other:?}"),
        }
    }

    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::F64(a), Self::F64(b)) => a.to_bits() == b.to_bits(),
            (Self::Desc(a), Self::Desc(b)) => a.same(b),
            _ => self.cmp_model(other) == Ordering::Equal,
        }
    }
}

fn cmp_tuples(a: &[Value], b: &[Value]) -> Ordering {
    for (x, y) in a.iter().zip(b) {
        let order = x.cmp_model(y);
        if order != Ordering::Equal {
            return order;
        }
    }
    a.len().cmp(&b.len())
}

fn append(key: Key, value: &Value) -> Key {
    match value {
        Value::Bytes(v) => key.bytes(v),
        Value::Text(v) => key.text(v),
        Value::Id(v) => key.id(*v),
        Value::U32(v) => key.u32(*v),
        Value::U64(v) => key.u64(*v),
        Value::I32(v) => key.i32(*v),
        Value::I64(v) => key.i64(*v),
        Value::Boolean(v) => key.boolean(*v),
        Value::F64(v) => key.f64(*v),
        Value::Desc(v) => key.descending(|key| append(key, v)),
    }
}

fn encode(values: &[Value]) -> Key {
    values.iter().fold(Key::new(), append)
}

fn read(reader: &mut KeyReader<'_>, kind: Kind) -> Result<Value, KeyError> {
    Ok(match kind {
        Kind::Bytes => Value::Bytes(reader.bytes()?),
        Kind::Text => Value::Text(reader.text()?),
        Kind::Id => Value::Id(reader.id()?),
        Kind::U32 => Value::U32(reader.u32()?),
        Kind::U64 => Value::U64(reader.u64()?),
        Kind::I32 => Value::I32(reader.i32()?),
        Kind::I64 => Value::I64(reader.i64()?),
        Kind::Boolean => Value::Boolean(reader.boolean()?),
        Kind::F64 => Value::F64(reader.f64()?),
        Kind::DescBytes => desc(reader.descending(KeyReader::bytes).map(Value::Bytes)?),
        Kind::DescText => desc(reader.descending(KeyReader::text).map(Value::Text)?),
        Kind::DescI64 => desc(reader.descending(KeyReader::i64).map(Value::I64)?),
        Kind::DescF64 => desc(reader.descending(KeyReader::f64).map(Value::F64)?),
    })
}

fn desc(value: Value) -> Value {
    Value::Desc(Box::new(value))
}

fn decode(bytes: &[u8], schema: &[Kind]) -> Result<Vec<Value>, KeyError> {
    let mut reader = KeyReader::new(bytes);
    let values = schema
        .iter()
        .map(|&kind| read(&mut reader, kind))
        .collect::<Result<_, _>>()?;
    reader.finish()?;
    Ok(values)
}

/// A small deterministic generator so that failures are reproducible.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }
}

const BYTE_ALPHABET: &[u8] = &[0x00, 0x01, 0x61, 0x62, 0xFE, 0xFF];
const CHARS: &[char] = &['\0', 'a', 'b', 'é', 'z', '\u{FFFF}', '\u{10000}', '😀'];
const INTEGERS: &[i64] = &[
    i64::MIN,
    i64::MIN + 1,
    -256,
    -1,
    0,
    1,
    255,
    i64::MAX - 1,
    i64::MAX,
];

fn special_floats() -> Vec<f64> {
    vec![
        f64::NEG_INFINITY,
        f64::MIN,
        -1.5,
        -f64::MIN_POSITIVE,
        -f64::from_bits(1),
        -0.0,
        0.0,
        f64::from_bits(1),
        f64::MIN_POSITIVE,
        1.0,
        1.5,
        f64::MAX,
        f64::INFINITY,
        f64::NAN,
        -f64::NAN,
        f64::from_bits(0x7FF0_0000_0000_0001),
        f64::from_bits(0x7FFF_FFFF_FFFF_FFFF),
        f64::from_bits(0xFFF0_0000_0000_0001),
        f64::from_bits(0xFFFF_FFFF_FFFF_FFFF),
    ]
}

fn random_value(rng: &mut Rng, kind: Kind) -> Value {
    let bytes = |rng: &mut Rng| {
        let len = rng.below(5);
        (0..len)
            .map(|_| rng.pick(BYTE_ALPHABET))
            .collect::<Vec<_>>()
    };
    let text = |rng: &mut Rng| {
        let len = rng.below(4);
        (0..len).map(|_| rng.pick(CHARS)).collect::<String>()
    };
    let float = |rng: &mut Rng| rng.pick(&special_floats());
    match kind {
        Kind::Bytes => Value::Bytes(bytes(rng)),
        Kind::Text => Value::Text(text(rng)),
        Kind::Id => {
            let mut id = [0; 16];
            id[15] = rng.pick(BYTE_ALPHABET);
            id[0] = rng.pick(&[0x00, 0x80, 0xFF]);
            Value::Id(id)
        }
        Kind::U32 => Value::U32(rng.pick(&[0, 1, 0xFF, 0x100, u32::MAX - 1, u32::MAX])),
        Kind::U64 => Value::U64(rng.pick(INTEGERS).cast_unsigned()),
        Kind::I32 => Value::I32(rng.pick(&[i32::MIN, -1, 0, 1, i32::MAX])),
        Kind::I64 => Value::I64(rng.pick(INTEGERS)),
        Kind::Boolean => Value::Boolean(rng.below(2) == 1),
        Kind::F64 => Value::F64(float(rng)),
        Kind::DescBytes => desc(Value::Bytes(bytes(rng))),
        Kind::DescText => desc(Value::Text(text(rng))),
        Kind::DescI64 => desc(Value::I64(rng.pick(INTEGERS))),
        Kind::DescF64 => desc(Value::F64(float(rng))),
    }
}

const SCHEMA: &[Kind] = &[
    Kind::Bytes,
    Kind::DescBytes,
    Kind::I64,
    Kind::Text,
    Kind::DescText,
    Kind::Boolean,
    Kind::F64,
    Kind::DescI64,
    Kind::Id,
    Kind::U32,
    Kind::DescF64,
    Kind::I32,
    Kind::U64,
];

/// Random tuples of every length up to the full schema, with small alphabets so that many
/// share prefixes and boundaries.
fn random_tuples(seed: u64, count: usize) -> Vec<Vec<Value>> {
    let mut rng = Rng(seed);
    (0..count)
        .map(|_| {
            // Skew towards longer tuples while still producing every prefix length.
            let len = rng.below(SCHEMA.len() + 1).max(rng.below(SCHEMA.len() + 1));
            SCHEMA[..len]
                .iter()
                .map(|&kind| random_value(&mut rng, kind))
                .collect()
        })
        .collect()
}

#[test]
fn encoded_order_matches_tuple_order_for_random_tuples() {
    for seed in [1, 0x9E37_79B9_7F4A_7C15, 0xDEAD_BEEF] {
        let tuples = random_tuples(seed, 400);
        let keys: Vec<_> = tuples.iter().map(|tuple| encode(tuple)).collect();
        for (a, key_a) in tuples.iter().zip(&keys) {
            for (b, key_b) in tuples.iter().zip(&keys) {
                assert_eq!(
                    key_a.cmp(key_b),
                    cmp_tuples(a, b),
                    "seed {seed:#x}: {a:?} vs {b:?}"
                );
            }
        }
    }
}

#[test]
fn random_tuples_round_trip_exactly() {
    for tuple in random_tuples(7, 2000) {
        let key = encode(&tuple);
        let decoded = decode(key.as_slice(), &SCHEMA[..tuple.len()]).unwrap();
        assert!(
            tuple.iter().zip(&decoded).all(|(a, b)| a.same(b)),
            "{tuple:?} decoded as {decoded:?}"
        );
    }
}

#[test]
fn byte_strings_order_across_component_boundaries() {
    let pair = |a: &[u8], b: &[u8]| Key::new().bytes(a).bytes(b);
    let ordered = [
        pair(b"", b""),
        pair(b"", b"a"),
        pair(b"\0", b""),
        pair(b"\0", b"\0"),
        pair(b"\0\0", b""),
        pair(b"\0\x01", b""),
        pair(b"\x01", b""),
        pair(b"a", b""),
        pair(b"a", b"b"),
        pair(b"a\0", b""),
        pair(b"ab", b""),
        pair(b"a\xFF", b""),
        pair(b"\xFF", b""),
        pair(b"\xFF", b"\xFF"),
        pair(b"\xFF\xFF", b""),
    ];
    for window in ordered.windows(2) {
        assert!(window[0] < window[1], "{:?} !< {:?}", window[0], window[1]);
    }
}

#[test]
fn shorter_tuple_is_a_prefix_and_sorts_first() {
    let base = Key::new().id([3; 16]).text("alpha");
    let extensions = [
        base.clone().bytes(b""),
        base.clone().u64(0),
        base.clone().descending(|key| key.bytes(b"\xFF")),
        base.clone().descending(|key| key.u64(0)),
        base.clone().boolean(false),
    ];
    for extended in extensions {
        assert!(extended.as_slice().starts_with(base.as_slice()));
        assert!(base < extended);
    }
    assert!(Key::new() < Key::new().bytes(b""));
}

#[test]
fn text_orders_by_code_point_without_collation() {
    let ordered = [
        "",
        "\0",
        "A",
        "Z",
        "a",
        "a\0",
        "ab",
        "é",
        "\u{FFFF}",
        "\u{10000}",
        "😀",
    ];
    for window in ordered.windows(2) {
        assert!(
            Key::new().text(window[0]) < Key::new().text(window[1]),
            "{window:?}"
        );
    }
    // Canonically equivalent forms are distinct keys.
    assert_ne!(Key::new().text("\u{E9}"), Key::new().text("e\u{301}"));
}

#[test]
fn floats_order_by_total_cmp_and_keep_exact_bits() {
    let floats = special_floats();
    for &a in &floats {
        let key = Key::new().f64(a);
        let mut reader = KeyReader::new(key.as_slice());
        assert_eq!(reader.f64().unwrap().to_bits(), a.to_bits());
        reader.finish().unwrap();
        for &b in &floats {
            assert_eq!(
                key.cmp(&Key::new().f64(b)),
                a.total_cmp(&b),
                "{a:?} vs {b:?}"
            );
            let desc = |x: f64| Key::new().descending(|key| key.f64(x));
            assert_eq!(
                desc(a).cmp(&desc(b)),
                b.total_cmp(&a),
                "descending {a:?} vs {b:?}"
            );
        }
    }
}

#[test]
fn integers_order_numerically_at_fixed_width() {
    let signed = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX];
    for window in signed.windows(2) {
        assert!(Key::new().i64(window[0]) < Key::new().i64(window[1]));
    }
    let signed = [i32::MIN, -1, 0, 1, i32::MAX];
    for window in signed.windows(2) {
        assert!(Key::new().i32(window[0]) < Key::new().i32(window[1]));
    }
    assert!(Key::new().u32(0xFF) < Key::new().u32(0x100));
    assert!(Key::new().u64(u64::MAX - 1) < Key::new().u64(u64::MAX));
    assert_eq!(Key::new().u32(1).as_slice(), [0, 0, 0, 1]);
    assert_eq!(Key::new().i32(-1).as_slice(), [0x7F, 0xFF, 0xFF, 0xFF]);
    assert_eq!(Key::new().i64(0).as_slice().len(), 8);
    assert_eq!(Key::new().id([9; 16]).as_slice(), [9; 16]);
    assert_eq!(Key::new().boolean(true).as_slice(), [1]);
}

#[test]
fn byte_string_encoding_escapes_zero() {
    assert_eq!(Key::new().bytes(b"").as_slice(), [0, 0]);
    assert_eq!(
        Key::new().bytes([0, 0xFF, 7]).as_slice(),
        [0, 0xFF, 0xFF, 7, 0, 0]
    );
    assert_eq!(
        Key::new().descending(|key| key.bytes([0, 7])).as_slice(),
        [0xFF, 0x00, 0xF8, 0xFF, 0xFF]
    );
}

#[test]
fn nested_descending_restores_ascending_order() {
    let nested = |x: u64| Key::new().descending(|key| key.descending(|key| key.u64(x)));
    assert_eq!(nested(5), Key::new().u64(5));
    let key = Key::new().descending(|key| key.u64(1).descending(|key| key.text("x")));
    let mut reader = KeyReader::new(key.as_slice());
    let decoded = reader
        .descending(|reader| Ok((reader.u64()?, reader.descending(KeyReader::text)?)))
        .unwrap();
    assert_eq!(decoded, (1, "x".to_owned()));
    reader.finish().unwrap();
}

#[test]
fn text_rejects_invalid_utf8_that_bytes_accepts() {
    let key = Key::new().u32(4).bytes([b'a', 0xFF]);
    let mut reader = KeyReader::new(key.as_slice());
    reader.u32().unwrap();
    assert_eq!(reader.text(), Err(KeyError::InvalidUtf8 { offset: 4 }));
    assert_eq!(reader.bytes().unwrap(), [b'a', 0xFF]);
    reader.finish().unwrap();
}

#[test]
fn every_proper_prefix_is_truncated() {
    for tuple in random_tuples(11, 300) {
        let key = encode(&tuple);
        let schema = &SCHEMA[..tuple.len()];
        for len in 0..key.as_slice().len() {
            match decode(&key.as_slice()[..len], schema) {
                Err(KeyError::Truncated { .. }) => {}
                other => panic!("{tuple:?} prefix {len}: {other:?}"),
            }
        }
    }
}

#[test]
fn single_byte_changes_fail_or_decode_canonically() {
    for tuple in random_tuples(13, 60) {
        let key = encode(&tuple);
        let schema = &SCHEMA[..tuple.len()];
        let mut bytes = key.into_bytes();
        for index in 0..bytes.len() {
            let original = bytes[index];
            for byte in 0..=u8::MAX {
                bytes[index] = byte;
                if let Ok(values) = decode(&bytes, schema) {
                    assert_eq!(encode(&values).as_slice(), bytes, "{tuple:?} at {index}");
                }
            }
            bytes[index] = original;
        }
    }
}

#[test]
fn all_short_inputs_fail_or_decode_canonically() {
    let kinds = [
        Kind::Bytes,
        Kind::Text,
        Kind::Boolean,
        Kind::DescBytes,
        Kind::DescText,
        Kind::U32,
    ];
    let mut inputs = vec![vec![]];
    inputs.extend((0..=u8::MAX).map(|a| vec![a]));
    inputs.extend((0..=u16::MAX).map(|ab| ab.to_be_bytes().to_vec()));
    for kind in kinds {
        for input in &inputs {
            let mut reader = KeyReader::new(input);
            if let Ok(value) = read(&mut reader, kind) {
                let encoded = encode(&[value]);
                assert!(input.starts_with(encoded.as_slice()), "{kind:?} {input:?}");
                assert_eq!(reader.is_at_end(), encoded.as_slice().len() == input.len());
            }
        }
    }
}

#[test]
fn malformed_components_report_their_position() {
    let mut reader = KeyReader::new(&[0x00, 0x01]);
    assert_eq!(
        reader.bytes(),
        Err(KeyError::InvalidEscape {
            offset: 1,
            found: 1
        })
    );
    assert_eq!(
        KeyReader::new(&[0xFF, 0xFE]).descending(KeyReader::bytes),
        Err(KeyError::InvalidEscape {
            offset: 1,
            found: 1
        })
    );
    let mut reader = KeyReader::new(&[1, 2]);
    reader.boolean().unwrap();
    assert_eq!(
        reader.boolean(),
        Err(KeyError::InvalidBoolean {
            offset: 1,
            found: 2
        })
    );
    let mut reader = KeyReader::new(&[0, 0, 0, 1, 0, 0]);
    reader.u32().unwrap();
    assert_eq!(reader.u32(), Err(KeyError::Truncated { offset: 4 }));
    assert_eq!(reader.id(), Err(KeyError::Truncated { offset: 4 }));
    assert_eq!(
        reader.finish(),
        Err(KeyError::TrailingBytes {
            offset: 4,
            count: 2
        })
    );
}

#[test]
fn failed_reads_leave_the_reader_unchanged() {
    let key = Key::new().u32(1).bytes([b'a', 0xFF]);
    let mut reader = KeyReader::new(key.as_slice());
    reader.u32().unwrap();
    assert!(reader.text().is_err());
    assert!(reader.u64().is_err());
    assert!(reader.descending(|reader| reader.bytes()).is_err());
    assert!(
        reader
            .descending(|reader| {
                reader.u32()?;
                reader.u64()
            })
            .is_err()
    );
    assert_eq!(reader.bytes().unwrap(), [b'a', 0xFF]);
    reader.finish().unwrap();
}

#[test]
fn unterminated_long_input_fails_without_allocating_from_it() {
    let input = vec![0x61; 1 << 20];
    assert_eq!(
        KeyReader::new(&input).bytes(),
        Err(KeyError::Truncated { offset: 0 })
    );
    let mut escaped = [0x00, 0xFF].repeat(1 << 19);
    escaped.extend([0x00, 0x00]);
    assert_eq!(KeyReader::new(&escaped).bytes().unwrap().len(), 1 << 19);
}

#[test]
fn key_conversions_expose_the_encoding() {
    let key = Key::new().u32(258);
    assert_eq!(Key::default(), Key::new());
    assert_eq!(key.as_ref(), [0, 0, 1, 2]);
    assert_eq!(Vec::from(key.clone()), [0, 0, 1, 2]);
    assert_eq!(key.into_bytes(), [0, 0, 1, 2]);
    assert!(KeyReader::new(&[]).is_at_end());
    assert_eq!(
        KeyError::TrailingBytes {
            offset: 4,
            count: 2
        }
        .to_string(),
        "2 unread key bytes at offset 4"
    );
}

#[test]
fn descending_section_cannot_replace_the_prefix() {
    let key = Key::new().u32(1).descending(|_| Key::new().u32(2));
    assert_eq!(key.as_slice(), [0, 0, 0, 1, 0xFF, 0xFF, 0xFF, 0xFD]);
}

#[test]
fn every_byte_value_round_trips_in_both_directions() {
    let all: Vec<u8> = (0..=u8::MAX).chain((0..=u8::MAX).rev()).collect();
    let key = Key::new()
        .bytes(&all)
        .descending(|key| key.bytes(&all))
        .bytes(&all);
    let mut reader = KeyReader::new(key.as_slice());
    assert_eq!(reader.bytes().unwrap(), all);
    assert_eq!(reader.descending(KeyReader::bytes).unwrap(), all);
    assert_eq!(reader.bytes().unwrap(), all);
    reader.finish().unwrap();
}
