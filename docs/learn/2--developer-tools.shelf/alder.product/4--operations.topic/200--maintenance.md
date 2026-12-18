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
- For your own application, arrange a period without other writers. Allow
  time for existing readers to finish at publication.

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

1. Follow the first `try_publish()`. It stages the final batch, stops new
   readers from entering, and returns `Busy` because `original` is still
   open. The private changes remain available.

2. Drop `original` and call `try_publish()` again, as in the example. In a
   service, bound retries by a deadline. Call `resume_reads()` to admit
   readers again while you wait. A space refusal before the switch also
   preserves staged work. A closed reader gate stays closed until you resume,
   publish, or abort.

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

Call `try_publish()` on the returned transaction to install it. The switch
advances the sequence and frees old pages for reuse. The database keeps its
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
