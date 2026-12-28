---
title: Migrating a Collection
type: how-to
description: Add a unique email index to an existing collection and switch
  formats in one durable transaction.
related:
  - alder/records/collections
  - alder/operations/maintenance
  - alder/transactions/outcomes
  - alder/operations/backups
---

Use `Collection::migrate` to convert a collection under its existing name.
The example adds a unique email index to 1,000 contacts. Readers keep seeing
the original contacts while the conversion runs.

## Before you start

- Use a persistent development database on Linux. Take a
  [backup](~alder/operations/backups) before changing real data.
- Open `alderec/examples/migrate.rs` in the Alder checkout. The example uses
  Rust 1.96 or later.
- Allow time without other writers and space to hold both versions.

## Define the new format

1. Compare the two `Record` implementations. Keep the first decoder available
   to read existing contacts. Give the new type a different `FORMAT` and
   declare its `email` index as unique.
2. Check how the new key is encoded. The example uses the email's exact
   bytes. Decide how to resolve duplicates before attempting publication. A
   duplicate primary key or a unique index collision aborts the conversion.
3. Estimate the work. Count removal of every old primary and secondary entry,
   creation of every new entry, and the catalog changes. Include any related
   updates in the same [maintenance limits](~alder/operations/maintenance).

## Convert and publish

1. Find `contacts.migrate`. It takes the database, limits, a positive source
   batch size, and a conversion function. Alder reserves the maintenance
   writer and reads the original snapshot in primary key order.
2. Follow the conversion from `V1` to `V2`. The example requests at most 256
   source records per batch. Reduce this for large records or indexes with
   many entries. The original view must stay valid for the entire copy.
3. Open the new collection on the returned transaction if other changes
   depend on it. The method has verified the converted rows and indexes. It
   leaves references in other stores untouched. Update any stored collection
   identifiers or changed keys, and append an application journal entry if
   needed.
4. Call `publish()`. Views that are already open keep reading the original
   collection. See [old readers](~alder/operations/maintenance#old-readers).
   A `Busy` or `Pressure` result keeps the staged migration. Use a deadline
   if you retry. Drop the work to abort before publication. After an
   [uncertain result](~alder/transactions/outcomes), check the recovered
   request identifier before repeating the operation.
5. Drop the completed transaction. Open the collection as `V2` in a new read.
   Handles to the original collection are stale.

## Check the lookup

Run the example in the checkout.

```sh
cargo run --locked -p alderec --example migrate
```

The final lookup uses the new unique index. After the build messages, the
program prints the following line.

```text
Published at sequence 2. The ID for person42 is 42.
```
