---
title: Index Queries and Joins
type: reference
description: Which query returns keys, projected data, records, or pairs of
  matching index entries.
related:
  - alder/records/assignments
  - alder/records/collections
  - alder/records/ordered-keys
  - alder/transactions/snapshots
---

A `Query` selects one ordering. It holds its bounds and takes a transaction
when it runs. Reusing a query with a new transaction gives a new
[snapshot](~alder/transactions/snapshots).

## Selecting rows

`collection.primary()` orders records by primary key.
`collection.index(name)` orders by the named index key, then by primary key.
Both compare bytes. Use compatible [encodings](~alder/records/ordered-keys)
on the two sides of a join.

`equal(key)` selects all matches of one logical key. `select(scan)` sets
bounds, direction, and a limit. Either call replaces the earlier selection.
Excluding a key from a range excludes every record with that index key.

| Call | Result |
| --- | --- |
| `get_unique` on a collection | One record or none, using a unique secondary index |
| `entries` | Logical index keys, primary keys, and projection bytes |
| `keys` | The same entries with empty projections |
| `records` | Decoded records in query order |

The primary ordering has no projection. A unique index needs to read its
stored value to recover the primary key, even for a key query. A secondary
`records` query follows the primary key in the same snapshot.

## Joining by equal index keys

| Operation | When to use it |
| --- | --- |
| `matching` | Keep each left entry if any right entry has that key. |
| `without` | Keep each left entry if the right side lacks that key. |
| `merge_join` | Visit every matching pair from two broad ordered scans. |
| `lookup_join` | Probe the right index for each left entry. Useful for a short left side or a very large group of duplicates. |

`matching`, `without`, and `merge_join` require both inputs to run in the
same direction. Each limit applies before the join. `lookup_join` respects
the bounds and direction of the right input, but rejects a limit on that
input.

When three left entries and two right entries share a key, `matching` returns
three left entries. Both pair joins visit six pairs. `merge_join` buffers one
matching group on the right, subject to the byte budget you supply.
`lookup_join` avoids that buffer.

A visitor can receive pairs before a later error. Don't publish a partial
result as a complete answer. Iterators also report errors, including view
expiry.
