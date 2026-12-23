# Filesystem triage

This tool runs Alder's own tests and three probes on one filesystem after
another, in a QEMU guest. Use it to find out what Alder does on a filesystem
before anyone depends on it there. It needs no root access on the host and
mounts nothing there.

It answers two questions for each filesystem:

- **Does Alder work?** Every test program of the workspace runs with its
  files on that filesystem.
- **Does reserved space hold, and does a copy open?** The probes fill the
  filesystem and copy a database's files.

It doesn't cut power. A filesystem that passes here has not been shown to keep
committed data through a power cut. The [power-cut rig](../powercut/README.md)
tests that, on fewer filesystems.

## Run it

```sh
tools/fsqual/run packages   # once: download the guest's packages
tools/fsqual/run all        # build, run every filesystem, print the report
tools/fsqual/run one btrfs  # run one filesystem again
tools/fsqual/run report     # print the report again
```

- `packages` downloads and unpacks Ubuntu packages under
  `target/powercut/packages`, which the power-cut rig shares. Nothing is
  installed.
- The host needs QEMU with KVM, `busybox`, `zstd`, `sfdisk`, `mkfs.ext4`,
  `mkfs.ext2`, `mkfs.ext3`, `mkfs.vfat`, `mkntfs` and `mkfs.exfat`, a Rust
  toolchain with the `x86_64-unknown-linux-musl` target, and the modules of
  the running kernel under `/lib/modules`.
- `REV` names the commit under test and defaults to `HEAD`. `WORK` receives
  the source copy, builds, images and logs, and defaults to `target/fsqual`.
- One filesystem takes one to two minutes.

## Filesystems

`ext4`, `xfs`, `tmpfs`, `overlay` (overlayfs over ext4), `zfs`, `ntfs3`,
`btrfs`, `f2fs`, `exfat`, `vfat` (FAT32), `ext2`, `ext3`, `jfs`, `nilfs2`,
`udf` and `9p`. Each gets a new 4 GiB filesystem for the tests and a new
512 MiB one for the probes. Host tools make them, except ZFS, whose tools run
in the guest.

`9p` is a directory of the host that QEMU serves to the guest, as a shared
folder of a virtual machine is. Only the tests run there. The `full` probe
would fill the host's own filesystem.

## What the probes do

Each probe prints lines that start with `FSQ`. An Alder error is a finding,
not a failure of the probe.

| Probe | Steps | What to read |
|---|---|---|
| `copy` | Copies a closed database's two files with an ordinary copy and with a reflink, then opens, checks, changes and reopens each copy and the original. | Whether a copy opens. The free space after each step shows whether the copy shared blocks with the original. |
| `full` | Fills the filesystem with a file, then rewrites existing rows 400 times, then adds new rows until a commit fails. Removes the file, commits again, reopens and checks every row. | Whether a full filesystem stops only growth, with `StorageFull`, or also stops rewrites inside the space the files already have. |
| `lower` | For `overlay` only: creates the database in the lower layer, then opens it through the overlay. | Whether a database that the overlay copies up on first open works. |

ext4, XFS and tmpfs give the reference result for `full`: all 400 rewrites
succeed, new rows stop with `StorageFull`, and commits work again once space
is free, without reopening.

## Read the report

The first table has one row per filesystem: test programs run, tests passed,
failed and ignored, and whether the guest reached its end. The failed tests
and the probe lines follow. The report judges nothing and always exits with
status 0. The guest's whole console is in `logs/console-<filesystem>.log`.

## When the source changes

- The test programs are built from a copy of the source at
  `WORK/src`, and they keep their files below that copy's `target`
  directory. The guest mounts the filesystem under test at that same path.
  A test that keeps files anywhere else isn't covered.
- `guest.rs` is the probe program. It uses only the public Alder API and is
  built as an example of the `alder` package.
