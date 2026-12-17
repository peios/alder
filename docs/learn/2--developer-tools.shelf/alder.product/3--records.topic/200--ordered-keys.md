---
title: Ordered Compound Keys
type: reference
description: Byte encodings, order, and size rules for compound keys built
  with alderec.
related:
  - alder/records/collections
  - alder/records/queries
  - alder/operations/memory
---

`Key` joins typed components so that byte order agrees with component order.
`KeyReader` decodes them. You can use both with plain Alder stores or [typed
collections](~alder/records/collections).

## Encoding

| Component | Representation |
| --- | --- |
| `id` | The original 16 bytes |
| `u32`, `u64` | Unsigned big-endian integer |
| `i32`, `i64` | Big-endian integer with its sign bit inverted |
| `boolean` | One byte. False is `00`. True is `01`. |
| `f64` | Big-endian bits with all bits inverted for a negative sign, or only the sign bit inverted otherwise |
| `bytes`, `text` | Each `00` becomes `00 FF`. A final `00 00` ends the component. Text uses UTF-8. |
| `descending` | The enclosed components with every byte inverted |

Components have no type tags. Use the same types, order, and directions for
every key in an ordering. A different decoder can accept bytes and produce a
meaningless result. Call `finish()` to reject trailing data.

Text sorts by Unicode code point. The application chooses any normalization,
case folding, or language-specific ordering. Floating-point keys follow
`f64::total_cmp`, including distinct signed zeros and NaN payloads.

## Prefixes

A tuple sorts before its extensions. For keys built with
`Key::new().id(parent).text(name)`, the shorter tuple `Key::new().id(parent)`
is the prefix for all children of that parent.

The terminator is part of an encoded text component. `text("Al")` selects a
complete component. It doesn't give a byte prefix for `text("Alex")`. To
search inside the text, define an appropriate ordering and bounds.

## Storage overhead

The [Core key limit](~alder/operations/memory) applies to the encoded key.
Count zero-byte escapes, terminators, and all fields.

| Collection ordering | Bytes in the stored key |
| --- | --- |
| Primary | Two bytes plus the primary key |
| Unique secondary | Two bytes plus the index key |
| Fixed-width nonunique secondary | Two bytes plus the index key and primary key |
| Variable-width nonunique secondary | Two bytes plus the escaped index key with its terminator, then the primary key |

For example, a fixed-width owner identifier and a primary identifier of 16
bytes each cost 34 bytes in a nonunique secondary key. A unique index keeps
the primary key in its value instead. A projection also consumes value space.
