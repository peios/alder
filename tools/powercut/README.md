# Alder power-cut rig

The in-process simulator in `alder/src/fault.rs` models one file at a time.
It cannot show what a real filesystem does with extents, directory entries
and its own journal when the power fails. This rig can. It runs Alder on a
filesystem in a QEMU guest whose disk is an in-memory server on the host,
cuts the power at chosen points, and requires every crash image to recover
to a legal history. It runs on ext4 and XFS unless told otherwise.

Nothing here needs root, a network connection after the packages are
fetched, or a host block device.

## Run a campaign

Run these from any directory in the repository. A full campaign takes about
an hour and about 1 GiB under `target/powercut`.

```sh
tools/powercut/run packages
tools/powercut/run all
```

`packages` downloads the guest kernel, the tools that make XFS, btrfs and
f2fs images and the ZFS tools with `apt-get download` and unpacks them under
`target/powercut/packages`. Nothing is installed. The host needs
`qemu-system-x86_64`, a static `busybox`, `mkfs.ext4`, `mkntfs`,
`mkfs.exfat`, `sfdisk`, `cpio`, `zstd` and the `x86_64-unknown-linux-musl`
Rust target.
The guest runs the host's kernel release, because it loads the host's
filesystem modules.

`all` prepares the campaign, then runs the pilot, the controls, the main plan
and the report. Each stage also runs alone:

| Mode | What it does |
|---|---|
| `prep` | Copy the commit, build the guest program for it and for each control, and make an image of every filesystem. A short guest makes the ZFS pool |
| `pilot` | Every case with one image per flush interval. A quick check that the rig works |
| `controls` | Each control on one to three cases. Every run must fail |
| `head` | Every case with the main plan |
| `report` | Summarise the logs. Exits with an error unless every expectation is met |
| `one VARIANT FILESYSTEM CASE CONFIG` | One run. `CONFIG` is the inside of a JSON object, such as `'"plan":{"lost":1}'` |
| `main-case CASE` | One case with the main plan, on every chosen filesystem |
| `control-case VARIANT CASE` | One control on one case, on every chosen filesystem |

These settings come from the environment.

| Variable | Default | Meaning |
|---|---|---|
| `REV` | `HEAD` | The commit under test. Uncommitted changes are not tested |
| `WORK` | `target/powercut/work` | This campaign's sources, builds, images and logs |
| `PKGS` | `target/powercut/packages` | The unpacked guest packages |
| `FILESYSTEMS` | `ext4 xfs` | The filesystems a stage runs on, separated by spaces |
| `JOBS` | `2` | How many filesystems run at once. Each takes two processors |
| `ACCEL` | `tcg,thread=multi` | QEMU's accelerator. `kvm` is several times faster where the host allows it |

A campaign directory belongs to one commit. Use a new `WORK` for another
commit, or delete the old one.

## Filesystems

`FILESYSTEMS` takes any of these names. [`mount`](mount) holds how each is
mounted.

| Name | Filesystem | Mounted with |
|---|---|---|
| `ext4` | ext4 | `commit=300` |
| `xfs` | XFS | The periodic sync of its log set to two hours |
| `overlay` | overlayfs with all three directories on one ext4 | `commit=300` on the ext4 |
| `btrfs` | btrfs | `commit=300` |
| `f2fs` | f2fs | `background_gc=off`, and `cp_interval` set to 100,000 s |
| `ntfs3` | NTFS through the kernel's `ntfs3` driver | Defaults |
| `exfat` | exFAT | Defaults |
| `zfs` | ZFS, one pool on one partition | `zfs_txg_timeout` set to 100,000 s |

Every setting removes a write that the filesystem would start by itself. Such
a write could make durable what Alder forgot to flush, and hide the defect.

On `overlay` the database is created in the upper directory. No case starts
with a database in the lower directory.

On `zfs`, mounting means importing the pool and then mounting its dataset.
The first image in a guest is found by scanning the partition, which takes
three seconds. Later ones are imported from the cache file that the first
import wrote, as a system does when it starts. The pool has
`failmode=continue`, so a pool that can't write returns errors and the guest
doesn't wait for ever.

```sh
FILESYSTEMS="overlay btrfs" tools/powercut/run pilot
```

## How it works

- [`host.py`](host.py) serves the guest's disk over NBD and records every
  write, flush and marker in order. The disk offers flushes but no FUA, so the
  guest must flush to make anything durable.
- [`guest.rs`](guest.rs) is built as an Alder example. In `run` mode it
  follows a scripted history and announces each step on a second disk that
  serves as a mailbox. In `check` mode it mounts one crash image after
  another, opens the database and reports what it recovered.
- [`init`](init) is the guest's init. It turns off periodic writeback, which
  could otherwise hide a missing flush.
- [`mount`](mount) mounts and unmounts the filesystem under test. The guest
  calls it for the recording run and around every crash image.
- [`filesystems.sh`](filesystems.sh) fetches the packages, unpacks the kernel
  modules and makes the images. `tools/fsqual` uses it too.
- [`mutate.py`](mutate.py) makes the controls: copies of the source with one
  barrier or rule removed.
- [`report.py`](report.py) checks the results.

The host first records one run of a case. From that record it builds crash
images. A flush makes durable every write that was answered before the flush
arrived. For each interval between two flushes, the plan chooses how many
images of each kind to build:

| Kind | Writes not yet covered by a flush |
|---|---|
| `lost` | All are lost |
| `all` | All are kept |
| `rand` | Each write, or each 512-byte piece of it, is kept or lost at random |
| `one` | All are kept except one, which is lost or torn |
| `only` | Exactly one is kept |

The main plan also cuts some images again during mount, recovery and the
commits that follow, to two levels.

An image passes when the database opens, its contents match its own journal,
every acknowledged durable commit is present and no transaction appears that
had not started. A lost weak commit is allowed and counted.

## The cases

`run` lists the cases in `cases`. The comment at the top of `guest.rs`
explains the step letters.

| Case | What it reaches |
|---|---|
| `helper-weak`, `helper-durable` | Checkpoints of more than 2,048 pages, which use the helper thread |
| `overlap-compact`, `overlap-extended` | Checkpoints that confirm a weak log tail beside their page writes |
| `upkeep-walk`, `upkeep-map` | Compaction, trim, maintenance, repack and reopening, with and without the allocation map |
| `deferred-compact`, `deferred-extended` | Checkpoints that Alder starts itself in a small log, with `HeaderFlush::Deferred`, so each leaves its second header copy to a later flush |
| `flight-compact`, `flight-extended` | Commits that overlap checkpoints, in a small log that wraps at every second one. The guest fails the case if fewer than three wrap |

The large frames in the `flight` cases come straight after a cut that wraps.
They don't fit in the space that is free, so the commit has to wait for the
checkpoint. Without them, no commit reaches the frames that a crash can still
need, and `nowrapbound` does not fail.

## The controls

| Control | What it breaks |
|---|---|
| `nologsync` | No flush of the log file does anything |
| `nopagesync` | A checkpoint writes its first anchor without flushing the pages |
| `noanchorsync` | A checkpoint ends without flushing its anchors |
| `noflightsync` | `nopagesync`, for a checkpoint that commits overlap |
| `noflightanchor` | `noanchorsync`, for a checkpoint that commits overlap |
| `nowrapbound` | Commits write over log frames that the older anchor still needs |

## Read the results

Each run writes `logs/<variant>-<filesystem>-<case>.json` in the campaign
directory. `report` prints one row per run.

- A failure on `head` is a defect in Alder or in the rig. `first` in the JSON
  file names the images and the reason.
- A control that does not fail means the rig cannot see what it breaks. Fix
  that before trusting a clean campaign.
- On btrfs and ZFS the controls without the page barrier (`nopagesync` and
  `noflightsync`) have not failed in any run. Neither overwrites in place,
  and the flush that follows the anchor seems to make the pages and the
  anchor durable together. The report still lists them as not met, so a clean
  campaign there says nothing about that barrier.
- On f2fs an image can crash the guest's kernel while it mounts. The guest
  then hangs, and so does the campaign. Stop its QEMU process: the run ends
  and names the image. Run the cases that are left with `one`, under
  `timeout`.
- A filesystem other than ext4 sometimes cannot mount an image in which its
  own metadata is torn at 512 bytes. XFS is one. Alder never runs on such an
  image. The report counts these separately and accepts up to 2% of the
  images with torn writes. Add `"tear":4096` to a run's configuration to tear
  at 4 KiB instead.
- A pilot tears nothing: each of its images is what the filesystem had
  flushed. An image there that does not mount is an error on any filesystem.

## Where the header copies land

Alder keeps the two copies of each file's header 1 MiB apart within the
file, so that storage which destroys a larger unit than it was asked to
write can't take both. That only helps if the filesystem also keeps them
apart on the device. To see where a filesystem put them, record a case
without checking any image:

```sh
tools/powercut/run one head ext4 overlap-compact '"layout_only":1'
```

The run prints the device offset of every block that starts with a header
and writes them to `logs/layout-<variant>-<filesystem>-<case>.json`. Expect
two offsets for each file, 1,048,576 bytes apart.

## When the source changes

`mutate.py` replaces exact pieces of source text and stops if one is missing.
Update it in the same commit as the code it names. `guest.rs` reads the log
file's headers to report frames and witness states, so it also follows any
change to the log format.

## Limits

- QEMU runs under TCG with two processors unless `ACCEL` says otherwise.
  Timing differs from real hardware, so races that need a particular
  schedule may not occur. One did not: on NTFS a build that reserved new
  space without writing it lost committed data in every campaign under
  `ACCEL=kvm` and in none under TCG. Run NTFS with `ACCEL=kvm`.
- Tears happen only inside the range being written. The rig does not damage
  neighbouring blocks.
- The disk never lies about a flush, misdirects a write or returns an error.
- One guest program writes. Reader threads are not part of any case.
