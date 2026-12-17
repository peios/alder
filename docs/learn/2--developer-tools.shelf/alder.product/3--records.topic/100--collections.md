---
title: Collections and Indexes
type: concept
description: How alderec maps records and secondary indexes onto the same
  transactions as ordinary Alder stores.
related:
  - alder/records/ordered-keys
  - alder/records/migration
  - alder/records/queries
  - alder/operations/maintenance
---

A collection stores one kind of Rust record. Its primary key locates the
record. A secondary index lets you find records in another order, such as
laptops by owner or people by name.

The `alderec` crate implements a collection inside one managed Alder store.
It uses your transaction for all reads and writes. An application can change
a collection, a hand-built index, and a
[journal](~alder/transactions/journals) in the same commit.

## What a record defines

An implementation of `Record` provides a primary key, an encoder, a decoder,
and a format identifier. Its `INDEXES` declaration lists the secondary
indexes. The decoder receives the primary key separately from the stored
value.

A primary key identifies one record. `put` inserts or replaces that key.
`insert` returns false if that primary key exists. `remove` reports whether
it found the record. To change a primary key, remove the old record and
insert the new one in the same transaction.

## What an index stores

`Index::new` selects one key from each record. Several records can have the
same index key. Their primary keys break ties. `unique()` rejects a second
claimant, and `fixed(16)` requires exactly 16 bytes per key.

`Index::many` can emit no entries, one entry, or several. A tag index can
include a document once per tag. A search across tags can therefore return
the same document more than once. `Entries::cover` adds bytes to an entry so
a [query](~alder/records/queries) can answer without loading the record.
Repeating an identical entry within a record is harmless. Giving one key two
different projections within the same record is an error.

An update compares the index entries generated from the old and new records.
When two records exchange unique names, `Collection::apply` lets the caller
submit both changes together. Each primary key can appear once in the batch.
A failed batch leaves earlier writes in the transaction intact. Its reads
still count toward [conflict detection](~alder/transactions/snapshots).

## Keeping a format readable

Use a versioned `FORMAT` identifier. Change it when a key encoding, record
encoding, extractor, or projection changes. Opening a collection checks the
identifier and the index declarations. Alder can't tell whether the code
behind an unchanged declaration has changed.

Test that decoding an encoded record recovers its primary key and produces
exactly the same index entries. A writer doesn't decode its own output.
Unreadable data can prevent a later update or deletion because maintaining
indexes needs the old record.

`collection.verify(&view)` decodes the rows and checks that every expected
entry and projection exists, with no extras. On disk, `rebuild_indexes` uses
a [maintenance transaction](~alder/operations/maintenance) to regenerate
indexes from readable records. Publish its result explicitly. Duplicate
unique keys or malformed records stop the rebuild.

A rebuild keeps the declared format. To change the format or the index
declarations, [migrate the collection](~alder/records/migration).
