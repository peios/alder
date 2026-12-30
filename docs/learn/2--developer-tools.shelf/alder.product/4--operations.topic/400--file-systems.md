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

When the log grows, Alder also fills the new space with zeros. On ext4 a
`Durable` commit into space that is only reserved takes about twice as long,
because the file system has to record that the space is now in use. With the
zeros in place, only the commit that grows the log takes longer.

## What has been tested

The tests ran in a virtual machine on Linux 7.0 in December 2026, with
OpenZFS 2.4.1. Each file system was new and local.

| File system | Alder's tests | Power cuts | Full file system |
|---|---|---|---|
| ext4 | Pass | Passed | Growth stops with `StorageFull` |
| XFS | Pass | Passed | Growth stops with `StorageFull` |
| overlayfs over ext4 | Pass | Passed | Growth stops with `StorageFull` |
| ZFS | Pass, except one that checks the reservation | No loss found, with a gap | The database stops |
| btrfs | Pass | No loss found, with a gap | The database stops |
| NTFS, with the `ntfs3` driver | Pass | No loss found, but some images would not mount | Growth stops with `StorageFull` |
| f2fs | Pass | Failed: lost data | Growth stops with `StorageFull` |
| exFAT | Pass, except four that need links | Failed: I/O errors | Growth stops with `StorageFull` |
| ext3 | Pass | Not tested | Growth stops with `StorageFull` |
| ext2 | Pass | Not tested | Growth stops with `StorageFull` |
| JFS | Pass | Not tested | Growth stops with `StorageFull` |
| UDF | Pass | Not tested | Growth stops with `StorageFull` |
| FAT32 | Pass, except four that need links | Not tested | Growth stops with `StorageFull` |
| NILFS2 | Pass | Not tested | The database stops |
| tmpfs | Pass | Nothing survives a restart | Growth stops with `StorageFull` |

- **Alder's tests** are the whole test suite, run with its files on that
  file system.
- **Power cuts** is the result of the campaign that the next section
  describes.
- **Full file system** is what happens when the file system has no space
  left and the database keeps committing.

For data that must survive a power failure, use ext4, XFS, or overlayfs
over ext4.

A file system that isn't listed hasn't been tested. That includes NFS and
SMB, and thinly provisioned disks below any file system.

Three notes on the table:

- FAT32 can't hold a file of 4 GiB or more, so a database on it can't grow
  past that.
- NILFS2 frees space with a cleaner process, which wasn't running in the
  test. With it, a full file system may behave differently.
- 9p, which shares a directory of a host with a virtual machine, doesn't
  work. A second open of a database that was already open succeeded, so the
  lock protects nothing, and an existing database failed to open. Don't keep
  a database on it.

## Power cuts

The campaign records every write and flush that a workload sends to the
disk. It then builds the disk as a power cut could have left it and
recovers each of those images. It makes several kinds of image at each
point between two flushes:

- one that lost every write since the last flush
- one that kept them all
- several that kept only some of them, or only part of one write

An image fails when the file system mounts but Alder can't open the
database, or opens it without a commit that it had reported as durable.

| File system | Images | Failed | Would not mount |
|---|---|---|---|
| ext4 | 12,340 | 0 | 0 |
| overlayfs over ext4 | 11,696 | 0 | 0 |
| XFS | 10,789 | 0 | 15 |
| btrfs | 18,854 | 0 | 115 |
| ZFS | 9,844 | 0 | 0 |
| NTFS | 10,784 | 0 | 243 |
| f2fs | 8,784 | 156 | 0 |
| exFAT | 9,479 | 42 | 0 |

An image that would not mount is the file system's own loss, and Alder
never saw it. On XFS and btrfs every one of them had kept only some of the
last writes. The campaign allows a file system other than ext4 to refuse up
to 2% of its images.

An earlier run on NTFS, f2fs, and exFAT cut the power a second time, while
the database recovered from a first cut, and kept no partial writes at
either cut. The notes below call this two clean cuts.

The campaign also checks itself. It runs three builds of Alder that each
leave out one flush, and it must find a failure in every one of them.

- **ext4, XFS, and overlayfs over ext4** passed: no image failed, and all
  three checks found their failures.
- **ZFS and btrfs** had no failed image, but one of the three checks found
  nothing on them. The campaign therefore can't show on these two that the
  flush which that check leaves out does its work. The other two checks
  found their failures.
- **NTFS** had no failed image, but 2.3% of its images would not mount. That
  is slightly more than the campaign allows. Earlier campaigns found 1.9% and
  2.7%. After two clean cuts, 3 of 713 images would not mount. On NTFS Alder
  writes zeros to new space in both files, not only in the log, which makes
  growth slower there. Without that, a power cut lost committed data.
- **f2fs** failed. All but one of the failed images came from a cut that kept
  only some of the writes since the last flush. The other would not open after
  two clean cuts. In the earlier run, 1 of 400 images had lost data after two
  clean cuts. The cause hasn't been found. One of the eight workloads didn't
  finish, and the table leaves it out. The reason is the f2fs driver itself:
  on some images the kernel fails while it mounts the file system.
- **exFAT** failed. The file system returned I/O errors on the failed
  images, sometimes only when the database was written to after it had
  recovered. That happened after a single clean cut too, on 5 of 311
  images. exFAT has no journal.

## ZFS and btrfs

ZFS and btrfs write an overwritten block to a new place. They accept a
reservation, but an overwrite still needs free space. A reservation
therefore doesn't hold on them. That includes new log space, because Alder
has already filled it with zeros and a commit overwrites them.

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
