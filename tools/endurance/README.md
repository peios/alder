# Alder endurance checks

Use a disposable, writable directory on a local Linux file system. The package
contains static x86-64 executables. Run them as an ordinary user. They need
a shell, `nice`, `sha256sum`, `dirname`, and a mounted `/proc`. They work offline.
Use one vCPU, 1 GiB of memory and at least 512 MiB of free space. A little
more disk leaves room to keep failures.

## Start a run

Verify the archive against the supplied SHA-256 digest before unpacking. From
the extracted directory, run the short check first.

```sh
./run smoke
./run start 24 4161216
```

The second command runs in the foreground for 24 hours, stopping at a test
boundary. It accepts 1 to 8,784 hours and a decimal 64-bit seed. To try the
pacing for a few minutes, use a duration such as `5m`. Use a terminal that
can stay open. Press Ctrl+C to stop early. To continue from the last
completed cycle for an additional 24 hours, run the following command.

```sh
./run resume 24
```

The runner checks the binaries and locks its directory. Keep this directory
and its revision together. Each copy holds one run. Start a fresh copy to
change revisions or seeds. The file `work/next` records the next model seed,
completed cycles, next disk seed and source revision, in that order. The
runner flushes each replacement before switching to it. A sudden shutdown
can repeat a cycle. An incomplete cycle does not count. If shutdown interrupts
the first checkpoint and there is no `next` file, start in a fresh copy.
Smoke checks and individual replays use `trial` instead.

To continue on a new revision, keep the old directory intact and unpack the
new kit in a fresh directory. Pass the first and third fields of the old
`work/next` to `start` as the model and disk seeds. For example,

```sh
./run start 24 4162375 4161259
```

The new run starts its own cycle count at zero. If you omit the disk seed,
both sequences start at the model seed. Use `resume` only for the same kit.

## Load on the host

The timed modes leave nine parts of idle time for every part spent running
a check, including I/O waits. CPU can reach a full core briefly. Use a guest
CPU quota if a hard limit is necessary. Smoke and replay run immediately.
Each process has a 512 MiB address space limit and core dumps are disabled.

The page, log, storage-recovery, transaction, record, simulated fault and
overlapped checkpoint checks run once per model seed. The recovery check covers both log layouts.
The simulated public API faults and process kills use the compact log for
even seeds and the extended log for odd seeds. Disk seeds advance separately.

The `beside` check lets commits overlap checkpoints, a mode that is off
unless a program asks for it. It drives most of the public API at once on
several threads and cuts the power at chosen steps, sometimes again during
recovery. Five other checks use the mode for part of their work. The recovery check does so in about half its
rounds, the public API faults for the last four of every eight seeds, and the
process kills for the last two of every four. The ledger does so in every
other round. The group check runs in both modes each time. The logs are
small enough for some of these checkpoints to send the log back to its start.

The two file-backed checks and a simulated group commit check run together
on the disk seed in the first cycle of each timed session and at least ten
minutes apart after that. The group check queues eleven writers and cuts
recovery at different points around publication and checkpointing, both
with and without a log limit that forces the group to split. The ledger uses two
writers paced at 100 ms per operation, with 24 operations each in three
rounds. The process test kills only its own helper processes. Success removes
the temporary databases. A stopped or failed test can leave a small scratch
directory. No case opens a database supplied by the host.

## Investigate a failure

The first failing case stops the run. Preserve the directory, especially
`work/FAILED` or `trial/FAILED`, the revision and any scratch database.
The report contains the last 128 KiB of test output and the replay command.
On a fresh copy of the same kit, use that command, for example

```sh
./run replay restarts 4161216
```

Valid checks are `pages`, `redo`, `restarts`, `transactions`, `records`,
`faults`, `beside`, `teams`, `kills` and `ledger`. A seed repeats the
generated workload.
The `faults` check also repeats store IDs so that recreating a store puts its
keys in the same order. Each replay checks the sequence of I/O operations
and files through the injected fault. Thread scheduling, clock readings,
database identities and log nonces can still vary. Each check has a
five-minute timeout. Check host contention if it expires. This is
randomized correctness testing with explicit oracles.
It does not measure performance, guarantee exhaustive coverage, or certify
hardware power-loss behavior.

## Rebuild from source

On the build machine, use the toolchain named in `toolchain`, the Rust
`x86_64-unknown-linux-musl` target, binutils, Python 3.12 or later, Git and
the dependencies cached for the workspace lockfile. Run
`python3 tools/endurance/pack.py` in the source repository. It packages
the local HEAD commit and writes the archive and checksum under `target/`.
