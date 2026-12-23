# Checkpoint timing probe

The engine source carries no timers. These commands add them to a private copy
of the tree, build the benchmark programs from that copy, run them, and
summarise the records. Use them to see where a checkpoint's writer hold goes
and to compare two commits.

```sh
tools/probe/build
tools/probe/run target/probe/runs/example --build head=target/probe/tree/bin \
  --case d4="rows=65536 clients=8 read=pair writes=5 rate=24000 ops=360000 warmup=10000 cache=4 dirty=4"
tools/probe/report target/probe/runs/example
```

`build` copies the working tree to `target/probe/tree`, adds
[`probe.rs`](probe.rs) and the calls listed in the script, and builds the
[benchmark programs](../../bench/README.md) in release mode. It stops if any
line it expects has changed. Update the script in the same commit as the
source. To build another commit, give `--rev`. That commit uses its own copy
of this tool, so the changes always match the source.

`run` takes any number of builds and workloads. Each round runs every
combination once in a seeded random order, and all builds share a workload
seed within a round. It stores the benchmark's CSV row, the probe records,
the host's load average, and the share of each run in which a task stalled on
I/O or CPU. `--memory-max` runs each benchmark in a systemd user scope with
that memory limit and no swap.

To compare two settings of one build, name its directory twice and give one
name more options with `--with`:

```sh
tools/probe/run target/probe/runs/overlap \
  --build blocking=target/probe/tree/bin --build overlap=target/probe/tree/bin \
  --with overlap="overlap=true" --case d4="rows=65536 clients=8 dirty=4"
```

Set `ALDER_PROBE_FLUSH_US` when you call `run` to make a probed build wait
that many microseconds before every barrier. This stands in for storage with
a slow flush. It doesn't reproduce how such storage queues or combines
flushes, so treat the results as an indication only.

`report` pools every checkpoint and request inside the timed windows.
`--compare A B` pairs two builds round by round. `--csv` writes one row per
checkpoint.

For each build `report` prints the rate it achieved beside the arrival rate
it was offered. A build that falls short did not keep up. Its latencies from
planned arrival then measure its backlog, so don't compare them. The
comparison also pairs the time in durable log groups: the log shares a device
with the data file, so a checkpoint written beside commits can lengthen their
barriers without holding the writer.

## Reading the records

A probed `alder-bench` writes one record per line to the file named by
`ALDER_PROBE_OUT`. Times are nanoseconds. Starting times count from the first
record of the process.

| Record | Fields after the name |
| --- | --- |
| `window`, `end` | Start and end of the timed window |
| `seal` | Start, whether the log was reset, dirty pages, page construction and writes, time in data write calls, number of those calls, bookkeeping, weak log tail or the wait for its thread, data barrier, first anchor, second anchor (its write alone where the checkpoint defers the flush), log cache release, allocation map, total, weak log tail on its own thread |
| `helper` | Dirty pages. The helper thread wrote this checkpoint's pages |
| `switch` | Start, publication, setting the old tree and history aside, wait for readers of the old bank |
| `cp` | Start, time in storage, whole writer hold, what asked for the checkpoint |
| `pressure` | Start, the attempt discarded before the checkpoint, the checkpoint, the repeated attempt, requests in the group, reason |
| `rotate` | Start and length of the wait for readers when a commit ends a bank |
| `settle` | Start, the cut and the settling of a checkpoint taken with `exact=true` |
| `cut` | Start, the cut itself, wait for readers of the old bank, whole writer hold, for the start of a checkpoint taken with `overlap=true` |
| `cutlog` | Start and length of the log confirmation inside that cut |
| `step` | Start, length and number of one step of such a checkpoint on its own thread: 0 pages, 1 data barrier, 2 first anchor, 3 its barrier, 4 second anchor, 5 its barrier |
| `finish` | Start and length of the writer hold that ends such a checkpoint |
| `land` | Start and length of a wait for the rest of such a checkpoint, by a commit that the dirty budget cannot hold beside it, or by a call that needs it finished |
| `grow` | Start and length of the wait of a commit that grows the data file for the step in progress |
| `append` | Start, length, and whether the group was durable, for the log write of one commit group |
| `reserve` | Start, length, and the bytes added to the data file and to the log, for a growth inside a commit with the sync and witness that confirm it |
| `confirm` | Start, length and kind of each witness update |
| `w`, `r` | Request index, how late it started, and latency from its planned arrival. Every write, and each read over 1 ms |
| `rh` | Read histogram: `e` for latency from arrival or `s` for service time, bucket, count. Sixteen buckets per doubling |

With the helper thread, page construction and write calls overlap, so the
time in write calls is not part of the publisher's own time.

## Limits

- Run nothing else on the host. A build or a test run changes the tails. The
  report prints the load and stall figures so that a disturbed run is visible.
- Size each run by checkpoints, not by time. A larger dirty budget makes them
  rarer. The report leaves a percentile empty when the sample is too small.
- Alder's budgets don't limit the memory the operating system uses to cache
  the files. Use `--memory-max` and a data set several times larger when reads
  must reach the device, and check `read_bytes` in `runs.csv`.
- The records cost one uncontended lock each. A durable workload writes two
  per commit group.

[`barriers`](../../bench/src/bin/barriers.rs) is a separate program. It times
a log barrier beside a checkpoint's data barrier without using Alder at all.
