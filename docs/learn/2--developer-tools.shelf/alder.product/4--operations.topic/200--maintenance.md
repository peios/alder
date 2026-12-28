---
title: Publishing a Large Change
type: how-to
description: Replace a membership list, its reverse index, and one journal
  entry in a single durable publication.
related:
  - alder/transactions/journals
  - alder/transactions/outcomes
  - alder/operations/memory
  - alder/operations/backups
---

Use maintenance when a change must appear all at once but exceeds ordinary
transaction limits. The example replaces 2,048 members while an existing
reader uses the original list.

## Before you start

- Use a Linux development machine and a local file system with space for a
  temporary database and a copy.
- Open a terminal in the Alder checkout with Rust 1.96 or later installed.
- For your own application, arrange a period without other writers. Readers
  can stay open throughout. Allow disk space for the old and the new data
  together.

## Stage the replacement

1. Open `alder/examples/maintenance.rs`. Find the durable snapshot named
   `original`. The example sets `MaintenanceOptions::expected` to its
   position. This prevents applying a plan to a database that changed after
   the plan was made.

2. Count the work. Each replacement removes two keys and adds two keys. The
   journal costs one more edit. The example allows 8,193 edits. Its extra
   page space limit is 8 MiB. Size your own limits for the total staged work
   and the peak number of private pages.

3. Find `db.maintenance(limits)`. This call checks the expected position,
   excludes other writers, and checkpoints the input. An active writer can
   cause `Busy`. A different position gives `Conflict`. An ordinary
   transaction never enters this mode automatically.

4. Follow the loop. Every 256 replacements, `stage()` moves the batch into a
   private tree. Each batch must fit the [transaction and memory
   limits](~alder/operations/memory). The next batch can read the earlier
   changes. Other readers still see the original data.

5. Find the call to `append`. The example puts the request identifier in the
   journal before publication. An application can use that identifier to
   check an uncertain outcome.

## Publish once

1. Follow `publish()`. It stages the final batch and switches to the new
   data at one sequence. It doesn't wait for readers. New reads and writes
   use the new data from then on. If there isn't enough space, the call
   returns `Pressure` before the switch and keeps the staged work, so you
   can try again.

2. Look at `original` after the publication. It still reads the old members.
   Alder keeps every block of the old data until the last view from before
   the publication ends. [Old readers](#old-readers) explains what that costs.

3. Drop the maintenance handle after success to release its reference to the
   database. Before publication, dropping the handle aborts the operation. A
   crash during staging discards the private work. After `Indeterminate`,
   follow the [recovery guidance](~alder/transactions/outcomes) and check the
   request identifier before trying again.

## Check the result

Run the example.

```sh
cargo run --locked -p alder --example maintenance
```

The program checks both directions of membership, reads the
[journal](~alder/transactions/journals) from the earlier boundary, and
verifies an independent backup. After Cargo's build messages it prints two
lines.

```text
Published 2048 memberships and one journal entry
Verified the original database and an independent backup
```

## Old readers

A view that was open at the publication keeps the old data on disk.
`db.stats().held_pages` counts the blocks that only such views still need.
The first write, trim, or maintenance after the last of them has ended frees
those blocks for reuse.

Writers can go on in the meantime. Their changes need space beside both
versions. If the data file has reached its limit or the disk is full, a write
gets `Pressure` until the old views have ended.

Alder keeps one old version at a time. If a view from before an earlier
publication is still open, `publish()` returns `Busy` and keeps the staged
work. Release that view, or call `db.revoke_before(sequence)` with the
sequence that the earlier publication returned, and publish again. Set a
[view lifetime](~alder/operations/memory) if you can't rely on readers to
finish.

Sometimes a change must not happen while anyone still reads the old state.
Maintenance doesn't promise that. Use an exclusive write and
[`commit_after_readers()`](~alder/transactions/snapshots) for it.

## Reclaim space after scattered deletions

Deleting most rows from a page can leave that page in use. At a checkpoint
or during maintenance, Alder can combine adjacent leaves that it has to
rewrite under the same parent. An unchanged leaf separates two such runs
and stays in place. This can free blocks for reuse even when only part of
the tree changes.

After a large deletion, run `db.checkpoint()` and check
`db.stats().live_pages`. If the tree still has many sparsely populated
pages, use `db.repack(limits)` to stage a dense copy in the same database.
Allow scratch space for the entire replacement tree. Every row, including
catalog entries, counts against the edit limit. The copy needs one reader
slot and must finish within its view lifetime.

Call `publish()` on the returned transaction to install it. The switch
advances the sequence. It frees the old pages for reuse once no view from
before it is open. The database keeps its
identity, store handles, and journal keys. Repacking adds no journal entry of
its own. The original pages stay protected during the copy. The replacement
can occupy higher blocks and leave a larger file even if it uses fewer pages.
After publication, use `db.trim_files()` to release unused space at
the ends of the files. If the replacement occupies higher blocks, use
`db.compact_files()` to move them down and trim the files in one call.
Allow extra time without other writers for this
[compaction](~alder/operations/memory#returning-space-to-the-filesystem).
To make a smaller independent database, use a
[backup](~alder/operations/backups).
