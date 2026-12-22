---
title: File Systems
type: reference
description: What Alder needs from a file system, which ones it has been
  tested on, and what to expect where a reservation doesn't hold.
related:
  - alder/transactions/durability
  - alder/transactions/outcomes
  - alder/operations/memory
  - alder/operations/backups
---

Alder keeps a database in two files inside one directory. It relies on the
file system below them for three things. This page lists what has been
tested on each file system and what hasn't.

## What Alder needs

- **Locks.** Alder locks the directory and both files while a database is
  open. A second open from any process fails.
- **Durable flushes.** A `Durable` commit returns after the file system
  reports that the data reached storage.
- **Reservations.** Alder reserves space before it uses it. On a file system
  that honors the reservation, a write inside reserved space can't fail for
  lack of space. Running out of space then stops growth with `StorageFull`,
  and the existing data stays readable and writable.

## What has been tested

The tests ran in a virtual machine on Linux 7.0 in December 2026, with
OpenZFS 2.4.1. Each file system was new and local.

| File system | Alder's tests | Power cuts | Full file system |
|---|---|---|---|
| ext4 | Pass | Tested | Growth stops with `StorageFull` |
| XFS | Pass | Tested | Growth stops with `StorageFull` |
| overlayfs over ext4 | Pass | Not tested | Growth stops with `StorageFull` |
| f2fs | Pass | Not tested | Growth stops with `StorageFull` |
| NTFS, with the `ntfs3` driver | Pass | Not tested | Growth stops with `StorageFull` |
| exFAT | Pass, except four that need links | Not tested | Growth stops with `StorageFull` |
| tmpfs | Pass | Nothing survives a restart | Growth stops with `StorageFull` |
| ZFS | Pass, except one that checks the reservation | Not tested | The database stops |
| btrfs | Pass | Not tested | The database stops |

- **Alder's tests** are the whole test suite, run with its files on that
  file system.
- **Power cuts** means a campaign that cuts power at recorded points, tears
  the last writes and recovers every resulting image. Only ext4 and XFS have
  been through it. Until another file system has, don't rely on it to keep
  committed data through a power failure.
- **Full file system** is what happens when the file system has no space
  left and the database keeps committing.

A file system that isn't listed hasn't been tested. That includes network
file systems such as NFS and SMB, and thinly provisioned disks below any
file system.

## ZFS and btrfs

ZFS and btrfs write an overwritten block to a new place. They accept a
reservation, but an overwrite still needs free space. A reservation
therefore doesn't hold on them.

When such a file system fills up, a commit can fail while it rewrites
existing data. Alder then stops the instance:

1. The commit returns `Indeterminate`.
2. Every later call on that instance returns `Stopped`.
3. After you free space, opening the database again recovers it. In the
   test every row was intact.

On btrfs the next open returned `Unverified`, as it does after any storage
failure. Follow the [failure guidance](~alder/transactions/outcomes). On
ZFS the note that causes `Unverified` could not be written, because the
file system was full, and the database opened without it. ZFS also took a
few seconds to return freed space.

Keep free space on these file systems and watch it. Snapshots and clones
hold on to old blocks, so a database that is rewritten often needs more
room beside them.

## Copies of a database

To copy an open database, use a [backup](~alder/operations/backups). You
can also copy the directory of a closed database. On every file system in
the table, the copy and the original both opened afterward.

On XFS and btrfs an ordinary copy shares its blocks with the original
until one of them changes.

- On XFS, Alder makes the shared blocks private when it opens the database,
  so that the reservation holds again. This needs free space for the shared
  part and takes longer for a large database.
- On btrfs, Alder can't, and opens the database as it is.

A file system snapshot of a database that is open hasn't been tested.

## Files in memory

tmpfs keeps files in memory. A `Durable` commit succeeds, but nothing
survives a restart of the host. Use it for tests and for data you can
rebuild.

## Layered file systems

overlayfs copies a file from its lower layer to its upper layer when the
file is first opened for writing. A database in the lower layer opened and
worked in the test. Both of its files are copied in full at that first
open.

Durability and reservations are those of the file system that holds the
upper layer. The test kept both layers on one ext4 file system. Don't mount
the overlay with the `volatile` option, which makes a flush do nothing.
