---
title: Backups and Recovery
type: concept
description: How a backup preserves a snapshot, why its identity changes, and
  what Alder checks when it opens a database.
related:
  - alder/transactions/durability
  - alder/transactions/journals
  - alder/transactions/outcomes
  - alder/operations/memory
---

A backup is a separate, writable database containing one complete snapshot.
Use it to keep an independent copy while the original is open. Copying two
live files separately can mix different moments in the database's history.

## Choosing a boundary

On disk, `db.backup(path)` syncs the source and selects a durable snapshot.
Other commits can finish before it opens that snapshot. To pair an export
with an exact [journal boundary](~alder/transactions/journals), open
`db.read_durable()`, save its position, and call `backup(path)` on that same
view.

A memory database can also make a persistent backup. `backup_with` lets you
choose the destination's options. On disk, `backup` keeps the source [log
layout](~alder/transactions/durability). Passing default options to
`backup_with` creates a compact log even when the source uses the extended
layout.

The source snapshot stays open for the
export, so a long copy can cause [history pressure](~alder/operations/memory)
or reach a view lifetime limit.

Use a new destination directory under an existing parent on Linux. Alder
builds the copy separately and renames it into place without replacing an
existing destination. Keep the original until you have opened, verified, and
tested the copy.

## What the copy preserves

The copy includes the source's rows, store generations, journal keys, and
sequence at the chosen boundary. It has a new database identifier. Get fresh
store handles by name. A position from the original database can't resume a
feed on the copy.

The database returned from a backup is open. Drop its handles and
transactions before reopening the destination. To exercise a restore, open
the copy, check its contents and application indexes, and establish a fresh
durable position there.

## Restoring a physical image

A raw copy of a closed database retains its identity. Two copies can then
assign the same position to different journal entries. A consumer following a
saved position can silently skip a change. Use a fresh identity before
serving a separate or restored history.

On Linux, call `Database::restore(source, destination)` on a closed pair or a
consistent physical image. The source must be available for exclusive
locking. Alder reads it without changing it, verifies the complete
checkpoint, and recovers the copy before publishing the destination under a
new name. The result has a fresh identity. Establish new positions and reopen
the stores.

Physical restore keeps the log layout and copies unused data slots, which can
contain deleted values. Protect the copy accordingly. For custom limits use
`options.restore(source, destination)`. Allow for the provisioned file sizes
and recovery memory. An explicit layout must match the source.

## What opening can change

Opening a persistent database takes exclusive ownership of `data.alder` and
`wal.alder`. On Linux, a child process can inherit open file descriptions
across a fork. A concurrent process launch can briefly delay reopening after
the last handle is dropped.

Opening performs recovery. It can repair redundant headers, trim incomplete
growth, replay complete log groups, and write a checkpoint. Even a failed
open can have changed the files. Preserve the entire closed directory before
investigating a damaged database. After a failed write or flush, resolve the
[storage failure](~alder/transactions/outcomes) first. Until then, the
directory also holds a `failed.alder` note, and opening or restoring from it
fails with `Unverified`. Keep the note with any copy you preserve.

Recovery needs room for the largest group it must replay. Start with at least
the latest writer's dirty memory budget. A different build or platform can
have different memory costs. A `RecoveryBudget` error gives a lower bound for
another attempt. Allow separately for up to one eighth of the dirty budget in
extra retirement bookkeeping and for decoding a log group.

## When Alder checks pages

`PageChecks::OnOpen` is the default. It walks every page reachable from the
checkpoint before allowing writes. `PageChecks::OnRead` can use a saved
allocation map to skip that walk. Both modes check the log and the checksum
of each page loaded from storage.

On Linux, if the first reads are slow and scattered, Alder can ask the
kernel to fetch more pages while verification continues. For a file with
at least two thirds of its slots in use, this can bring up to 128 MiB
into the operating system's file cache, including gaps. On larger or
sparser files, Alder suggests addresses from the branches it visits.
These hints do not charge Alder's clean cache or skip any checks.

The map shares unused log space. A missing, damaged, or stale map causes a
full walk. A freshly copied database with a small log can lack space for a
map. An actual file read or write error still fails the operation.
`db.stats().used_checkpoint_map` tells you whether this opening used the
shortcut.

Deferred checks can leave damage undiscovered until the first access to a
page. A checksum failure stops the instance. An ordinary read can return an
I/O error without stopping the instance.

## What verification covers

`db.verify()` reads the checkpoint, allocation state, file headers, and
active log without using Alder's page cache. It can still read through the
operating system's cache. Readers can continue, ordinary writers wait, and
active maintenance gives `Busy`.

Verification reports integrity errors without repairing them. It doesn't
replay the log to compare every live value, check application rules, or
establish that hardware honors storage barriers. Check application data
separately. An integrity failure or I/O error during verification stops the
instance.
