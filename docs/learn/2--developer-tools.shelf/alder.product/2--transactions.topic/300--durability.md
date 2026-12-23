---
title: Commit Durability
type: concept
description: What a successful commit promises and how a checkpoint differs
  from a durable write.
related:
  - alder/transactions/journals
  - alder/transactions/outcomes
  - alder/operations/backups
---

Alder publishes whole groups of transactions. You choose how much work the
host must finish before the caller gets a successful receipt. The default for
persistent databases is `Durability::Durable`.

## What can survive an interruption

| Level | Guarantee when the call succeeds |
| --- | --- |
| `Volatile` | Readers can see the changes. A crash can lose them. |
| `Process` | The operating system has accepted the changes. They survive an application crash on a supported host, but a host crash can lose them. |
| `Durable` | The storage system has confirmed the changes and every earlier commit in local order. |

A memory database supports only `Volatile`. On disk, `commit_with` chooses a
level for one transaction. A group takes the strongest request in it, and
Alder can make a weak commit durable to free history. The receipt reports the
guarantee you obtained. Even committing a writer with no edits consumes a
sequence and requests its commit guarantee. Drop an unused writer to discard
it.

Leave `Options::durability` unset to use each mode's default. A memory
database rejects a request for `Process` or `Durable`.

A later durable commit covers earlier weak commits, even from other threads.
`db.sync()` makes the current prefix durable without writing a new
application record. `db.sync_through(receipt)` checks the receipt came from
this opening and returns a durable boundary that includes it. Dropping
handles gives no extra durability guarantee.

## Two ways to read

`db.read()` sees the latest published group. `db.read_durable()` sees the
latest complete group Alder offers as durable. The two views can differ after
a weak commit. Only a read snapshot known to be durable when it opened has a
[durable position](~alder/transactions/journals). A later sync doesn't change
an existing snapshot.

## What a checkpoint does

A normal persistent commit records the changes in a log. Recovery uses that
log to bring the last checkpoint up to date. A checkpoint writes changed
pages to free space, makes the new root durable, and allows Alder to reuse
old space. A checkpoint holds up other writers. Readers can continue, but a
disk read already in progress can delay the reuse of older pages and extend
the wait for writers.

On Linux, Alder uses `fdatasync` to confirm checkpoint writes inside space
it has already reserved. It confirms the pages first, then each copy of
the root separately. Creating or growing a file still requires `fsync`.

Alder can run a checkpoint when a write needs space. In a small database,
repeated changes to a few pages can fill the log. A durable write can then
trigger a checkpoint to reuse the log before it grows. Allow for the extra
latency on that write.

A large dirty budget makes each checkpoint long. Set a [pause
target](~alder/operations/memory#checkpoint-pauses) to have Alder checkpoint
earlier and keep each pause short.

Use `db.checkpoint()` to choose a convenient time to do the work. Calling it
after every commit increases the amount of data written. The log is private
to recovery. Applications that need a change feed use a journal.

If interactive reads slow down during a stream of writes, time requests
from arrival as well as from the start of the database call. A worker
waiting for a durable commit can delay unrelated reads in its queue.
Give independent reads a separate worker pool if that queue dominates
response time. A read that must see the result of a particular write
still has to wait for that write to succeed, then open a fresh snapshot.

## Choosing a log layout

Leave `Options::log_layout` unset to create a compact log or open either
layout. An explicit layout must match an existing database. Check
`db.stats().log_layout` to see which layout is in use. Memory databases have
no log.

`LogLayout::Compact` lets a small durable group complete with one storage
barrier when a copy fits in the confirming header. `LogLayout::Extended`
keeps a 64 KiB copy area beside each log header, inside the space every log
already reserves. It can write two copies of a padded group up to 60 KiB and
confirm both with one barrier. This can help when
medium writes spend most of their time waiting for flushes. It increases
write volume. Larger groups and groups following an unconfirmed prefix can
require two barriers. File growth and checkpoints cost extra in either
layout.

Use a [snapshot backup](~alder/operations/backups) to change layouts. Both
layouts rely on the same storage assumptions. Damage that destroys both a log
record and its confirming copy can go undetected.

## Storage assumptions

The storage stack must honor file locks, space reservations, and requests to
make writes durable. [File systems](~alder/operations/file-systems) lists
what has been tested on each one. Only ext4, XFS, and overlayfs over ext4
passed every part of the power-cut tests. File systems that copy blocks on
overwrite, such as ZFS and btrfs, don't honor a reservation. Network storage
and thinly provisioned disks haven't been tested. A checksum can detect
damage, but it can't force a device to honor a flush.

After a failed write or flush, follow the [failure
guidance](~alder/transactions/outcomes) before restarting.
