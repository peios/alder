# Measuring Alder

This independent Cargo workspace contains the comparison engines and Linux
diagnostics. The library crates have no dependency on them. Run the following
commands from the root of the Alder checkout on a disposable local disk.

```sh
cargo build --release --locked --manifest-path bench/Cargo.toml --bins
cargo test --release --locked --manifest-path bench/Cargo.toml
bench/target/release/alder-bench alder clients=4 ops=8000 writes=20
python3 bench/sweep.py smoke --rounds 1 > smoke.csv
```

The sweep prints commands to standard error and one CSV table to standard
output. It creates a fresh database per row and rotates engine order by
workload and seed. Each command in the log can run on its own after removing
the profile name. Add `--set name=value` to override any workload option.
The last occurrence of a setting wins. Use `--binary` for a custom build path.

## Workloads

The comparable unit is a completed application transaction. Each logical
rename checks an object and two name entries, updates the object, removes
the old name, adds the new one, and writes a distinct event. The event key
comes from the input trace. It doesn't exercise Alder's native journal.
Every engine must reopen with the right bytes, revision counts, names, and
events. A read can check both sides of a name lookup in a single snapshot.

By default, writers have disjoint object sets and readers use the full set.
Every 100 operations include the selected number of writes. The default
read mix is 45% lookups, 35% paired lookups, 10% misses, and 5% each of
key and value scans in expectation. The data and operation choices are
seeded. Thread interleavings and the winners of conflicts can vary.

| Profile | What changes |
| --- | --- |
| `overlap` | 1, 4, or 8 clients with 5%, 20%, 50%, or 90% writes |
| `burst`, `parallel` | 1, 16, or 64 renames in a write transaction, up to 32 clients |
| `interference` | One write per 100 requests grows to 16 or 256 renames. Report the other writes separately |
| `contended` | Hot regions or four shared write targets. Retry delay counts toward latency |
| `rates` | Four clients with fixed arrival times. Include delays behind earlier requests and retries |
| `steady`, `working-set` | Longer churn or smaller managed caches, with warmup controlled separately |
| `reads`, `resident`, `tiny` | Read types, weaker commits, or very small databases |
| `restart` | Full or deferred page checking on open, Alder only |
| `evict` | Ask Linux to discard cached data from these temporary files and check actual read counters |

`batch` counts renames in an ordinary write. A nonzero `bulk` replaces one
ordinary write in each block with a wider transaction. All use the ordinary
commit API. The separate large maintenance tests live in
[`bulk.rs`](../alder/tests/bulk.rs).

For disk-backed Alder runs, `share=true` lets the cache borrow unused dirty
space. Keep the sum of `cache` and `dirty` fixed across comparisons. Both
options use MiB. The default is `share=false`. In a sweep, `--set share=true`
applies only to `alder` and `alder-extended`. Run the fixed and shared
comparisons separately so a summary never mixes the two settings.

## Comparing the engines

Use an optimized build and repeat the same seeds for every engine. For
example, this compares the two log layouts with concurrent and grouped
baselines. Allow space for temporary databases and write traffic.

```sh
python3 bench/sweep.py overlap burst parallel interference \
  --engines alder,redb,redb-group,fjall,fjall-group,alder-extended \
  --rounds 5 --set warmup=400 > comparison.csv 2> commands.log
python3 bench/compare.py comparison.csv --cases 33 --rounds 5 \
  --engines alder,redb,redb-group,fjall,fjall-group,alder-extended > summary.csv
```

The summary checks that every durable workload has one row per expected
engine and seed, and that each pair completed the same number of operations
and renames. Use the same engine list, starting seed and round count in
both commands. Each workload uses the non-Alder engine with the highest
median drained throughput as its reference. The ratios divide each seed's
drained throughput by that reference's result for the same seed. A ratio
above one means higher throughput. The minimum and maximum show the spread
of those ratios. Other columns report medians across runs, including the
median of each run's p99. For scheduled arrivals, look first at latency
and the counts that exceed the thresholds.

- `alder` uses the compact log and `alder-extended` the larger paired copy
  areas. Both use serializable transactions and durable commits by default.
  `memory` is a volatile control.
- redb uses immediate durability. Fjall uses optimistic transactions with
  `SyncAll`. The `-group` variants also run a caller-led queue, putting
  several prepared requests in one enclosing transaction and acknowledging
  them together. All renames in this trace can succeed in any serial order.
  This optimization doesn't give each request independent failure handling
  inside that transaction.
- Optional WiredTiger 3.2 uses a session per active client, snapshot isolation,
  and synchronous log commits. This trace writes every key on which a rename
  depends. Its results cannot establish serializable range-read behavior.
  Use a C compiler and set `ALDER_WT_PREFIX` to a prefix with
  `include/wiredtiger.h` and a static `libwiredtiger.a` under `lib/` or
  `lib/x86_64-linux-gnu/`. Rebuild with `--features wiredtiger` and add
  `wiredtiger,wiredtiger-group` to the engine list. Use unwind-enabled Rust
  builds. The adapter checks for conflicts by unwinding out of the callback.
  WiredTiger is licensed under the GPL, and this repository holds none of its
  code. Don't distribute a benchmark program built with it under Alder's
  license.
- With `aligned=true`, redb and WiredTiger receive the sum of the cache
  and dirty targets. Fjall receives separate cache and memory table targets,
  with compression and index and filter pinning disabled. Use `aligned=false`
  for a sensitivity check with more engine defaults. These targets don't
  equalize RSS, background work, or the operating system's cache.
- `pause=N` sets Alder's checkpoint pause target to N milliseconds. The
  default, `pause=0`, sets none. Other engines reject the setting.
- `defer=true` sets Alder's `HeaderFlush::Deferred`, which leaves the second
  header copy of an automatic checkpoint to a later flush. Other engines
  reject the setting.
- `exact=true` makes Alder write each checkpoint in the shape the tree has
  in memory, without packing sparse leaves or writing pages early. It is a
  temporary switch for comparing the two while the checkpoint is reworked.
  Other engines reject the setting.
- `overlap=true` makes Alder start a checkpoint when half the dirty budget
  is in use and write it on a thread of its own while commits continue. It
  implies `exact=true`, ignores `pause`, and is as temporary. Other engines
  reject the setting.
- `durable=false` weakens acknowledgement across all persistent engines.
  Keep these runs separate. Weak failure guarantees differ by engine.

## Interpreting a run

`tx_s` covers foreground operations. `drained_tx_s` includes a final drain.
`closed_tx_s` also includes closing the database. Loading, initial drain,
reopen, cache warming, and `warmup` operations precede the timed interval.
The drain checkpoints Alder, rotates and flushes Fjall's memory tables, and
checkpoints WiredTiger. redb has no extra barrier after immediate commits.
Fjall can still schedule more work. Set `compact=true` to request extra
compaction where supported. Consider both foreground and drained figures.

Read and write latency samples include every retry. In scheduled runs the
clock starts at the planned arrival. `read_over_1ms` and `write_over_10ms`
count completed operations above two diagnostic thresholds. Report these
alongside throughput. The harness fails on unexpected refusals or 10,000
retries. It never treats them as fast successful operations. A missing p99.9
means fewer than 2,000 samples. Treat even p99 cautiously on short bursts.
`regular_p99_ns` excludes the wider writes in the interference test.

The Linux process counters report submitted bytes, bytes read from storage,
and bytes dirtied. They don't measure traffic at the flash cells. Page
reads can hit the kernel cache. File size and allocated blocks have separate
columns. WiredTiger reserves log files on open. Background work can cross
sampling boundaries. Engine-specific fields can be zero on other backends.

## Focused checks

Each program has its options and checks in the source. They print CSV and
exit unsuccessfully if any check fails.

```sh
bench/target/release/records rows=2000 work=3000 batch=8 mode=both
bench/target/release/records rows=200 work=400 batch=4 shape=long mode=both
bench/target/release/catchup catchup_rate=40000 durability=durable
bench/target/release/catchup rows=32768 versions=3 batch=128 value=512 \
  cache=8 dirty=16 share=true readers=4 fg_rate=4000 runs=shuffled durability=durable
bench/target/release/checkpoint rows=16384 cache=64 rounds=4
bench/target/release/balance cache=4 dirty=4 share=true seed=47
bench/target/release/footprint
bench/target/release/barriers mode=overlap pages=3540 interval=1060 rate=1200
```

- [Records](src/bin/records.rs) compares a typed collection with an
  application that maintains equivalent indexes using Core. Both must
  match a separate model. The application reuses some of its earlier reads.
- [Catch-up](src/bin/catchup.rs) checks interactive reads during ordered
  or shuffled updates. It verifies the journal and complete state on reopen.
  Set `cache`, `dirty`, `data` and `log` in MiB. `data=0` leaves the file
  limit at its default. `value` counts payload bytes after the eight bytes
  of revision and patch number. The loader sizes batches to the dirty
  budget. Use the same dirty budget when comparing sharing on and off.

  `fg_p99_us` starts at the scheduled arrival. `fg_delay_p99_us` measures
  the wait to begin. `fg_service_p99_us` covers opening a view, reading
  and checking the result. Each percentile is calculated independently.
  Adding the latter two can give a misleading total. `cp_tx_p50_us` and
  `cp_tx_p99_us` cover submissions that advanced the checkpoint, including
  retries. `other_tx_p99_us` covers the rest. A zero for an empty group
  means there were no samples. The final drain is timed separately.

  `peak_combined` is the highest simultaneous charge for clean pages,
  dirty pages and retirements across samples. The individual peaks can
  occur at different times. These figures are in bytes and exclude the
  model, temporary allocations and operating system cache.
- [Checkpoint](src/bin/checkpoint.rs) separates sealing from the first
  and second reads over a recently changed or disjoint working set.
- [Balance](src/bin/balance.rs) runs paired lookups and short scans, then
  a stream of updates, scans with pending writes, recovery under the same
  limits and another scan. Compare fixed splits of 4+4, 1+7 and 7+1 MiB
  with sharing at 4+4 and 1+7. Each process checks the page charges, all
  primary rows, the name index and the journal suffix. `reads` counts block
  requests, `peak_combined` samples charges after each update, and `rss_kib`
  is the process high-water mark on Linux. Run each split in a fresh process.
- [Footprint](src/bin/footprint.rs) reports managed charges and Linux
  process memory for idle databases, growth, and stalled snapshots.
- [Barriers](src/bin/barriers.rs) uses no Alder code. It times a log write
  and its barrier alone, taking turns with a checkpoint's data writes and
  barriers, and beside them. `service_beside` covers the log barriers that
  overlapped a checkpoint.

To see where a checkpoint's writer hold goes, or to compare two commits, use
the [timing probe](../tools/probe/README.md). It adds timers to a private
copy of the source and builds these programs from it.

Use the [endurance kit](../tools/endurance/README.md) for low-load
correctness checks. Shared VM timing is unsuitable for comparing engines.
