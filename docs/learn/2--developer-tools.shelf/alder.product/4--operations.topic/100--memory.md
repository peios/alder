---
title: Memory and Storage Limits
type: reference
description: Default budgets, live adjustments, and the space needed for a
  write when files are nearly full.
related:
  - alder/operations/maintenance
  - alder/transactions/outcomes
  - alder/transactions/snapshots
  - alder/operations/backups
---

`Options` sets limits for one opening of a database. Cloned handles share
these limits. Each size is a byte count. An idle database allocates resources
on demand.

## Memory budgets

| Option | Default | What consumes it |
| --- | --- | --- |
| `cache_bytes` | 64 MiB | Clean pages cached between calls |
| `dirty_bytes` | 64 MiB | Modified pages and retirement bookkeeping, or the entire tree in memory mode |
| `share_page_budget` | `false` | Let the clean cache use spare dirty memory on disk |
| `history_bytes` | 32 MiB | Earlier values and conflict evidence |
| `staging_bytes` | 128 MiB | All writers' pending edits, appends, and observations |
| `transaction_bytes` | 64 MiB | One writer's share of staging |
| `max_views` | 8,192 | Ordinary read and write transactions, including queued writers |
| `view_lifetime` | None | Maximum age of an ordinary view, checked cooperatively |

Allow additional memory for the store catalog, page allocation map, allocator
overhead, work in progress, temporary buffers, and results held by the
application. Each open database also reserves a small amount of memory to
keep frequently updated reader counters apart from the data readers share.
Cloning a database handle shares this space. If you host many small databases,
include the number of open databases in your memory tests.

A cursor lets you consume a large result without collecting every row.
A smaller budget doesn't force the host allocator to return pages to the
operating system.

On a cache miss, Alder reads and checks the entire 4 KiB block. It keeps
the used part of a clean tree page rounded up to the next multiple of
128 bytes. The cache charges that allocation and an allowance for
bookkeeping. A scan can bypass a busy cache to leave frequently read pages
in place. It can take several reads for a new working set to settle.

Modified leaves also omit unused space in memory. Alder still counts a
full 4 KiB page for each one in the dirty budget and in
`db.stats().dirty_bytes`. This keeps room for a full page during an edit
and preserves the same budget for replay after a restart. A database with
many sparse leaves can use much less heap than this charge suggests.
The dirty budget also covers `retirement_bytes`, the page numbers Alder
must release at the next checkpoint. Their allocation is already included
in `allocator_bytes`.

`db.stats().page_reads` counts block requests including those served by
the operating system's cache. Take the difference across a workload and
divide by the number of requests. Include cold starts separately so that
the initial checks on open don't hide the cost of ordinary reads.

`db.stats()` reports current charges, the oldest active lease, queue length,
and time spent waiting to publish. Look at `publishing` and
`admission_paused` alongside these counts. The call can briefly wait for an
in-memory update. It can report the last published file sizes while a writer
waits on storage.

`catalog_bytes` estimates the current catalog. Snapshots share unchanged
blocks. A catalog change can keep older blocks alive. Budget separately for
these and for `prefetch_pages`. A writer can temporarily retain up to 16
clean pages for a small commit, with a maximum of 64 pages per database.
These references can share cached pages or outlive an eviction, even when the
cache limit becomes zero.

While persistent writes are queued, Alder can reuse allocations for pages
that no reader needs. Allow up to one eighth of the dirty budget, capped at
8 MiB, for these spare pages. The next publisher checks the limit again if
the budget changes. Alder releases the pool when the queue empties.
Writing adjacent pages together can also use a 64 KiB temporary buffer.

For a group of independent writers, Alder can sort up to 16,384 edit
references together. Allow up to 512 KiB for the list on a 64-bit host,
plus temporary space for sorting. The values stay in the staging budget.

When many small writes change scattered keys, Alder can write some pages
to free space before the next checkpoint. This spreads work across
commits. A checkpoint still has to flush the data file. If writers
replace those pages too often, Alder skips early writes for the next
few checkpoints.

On 64-bit Linux with glibc or musl, Alder can ask the kernel to start
writing a batch of these pages to storage. The kernel can defer the work.
The checkpoint still waits for the data to reach storage before it
installs either copy of the root.

Alder can track up to 4,096 candidate pages without keeping old page
contents alive. Each commit group can write up to 64 of these pages
early. Allow up to 1 MiB for this bookkeeping on a 64-bit host. The
estimate in `db.stats().allocator_bytes` includes it.

`apply` and `drop_store` reserve staging as they build a batch. Allow for the
whole batch alongside the transaction's existing edits until the call
succeeds. A rejected batch releases the rows before returning its staging
allowance. Replacing one value with `put` charges the larger of the old and
new edits during the swap. Both values can briefly occupy memory.

## Sharing space between reads and writes

By default the clean cache and the dirty tree have separate limits.
If bursts of writes alternate with long stretches of reads, set
`Options::share_page_budget` to `true` when opening a disk database.
You can also change this setting while the database is open.

```rust
let mut budget = db.memory_budget();
budget.cache_bytes = 4 << 20;
budget.dirty_bytes = 4 << 20;
budget.share_page_budget = true;
db.set_memory_budget(budget)?;
```

Here the cache can use up to 8 MiB after a checkpoint. As writes arrive,
Alder lowers the cache limit in steps and evicts pages to make room for
the dirty tree. The cache keeps at least 4 MiB of capacity. Writes still
have a 4 MiB limit. Recovery uses the fixed split until it finishes.
Sharing has no effect in memory or when `cache_bytes` is zero.

Read `db.stats().cache_limit` for the current allowance before rounding
down to whole frames. `cache_bytes` in the same sample estimates the
space in use. Add `dirty_bytes` and `retirement_bytes` to that usage to
compare it with the combined budget.

This can save many reads when a frequently used index fits in the larger
cache. It can also raise peak process memory and add eviction work to
a commit. Allow separately for temporary write plans, private maintenance
work, pages held by calls in progress and memory retained by the allocator.
Use a fixed split if you need to keep the cache below a specific size.

## Adjusting a running database

`db.memory_budget()` returns the byte limits and sharing setting. Change the
fields you need and pass the result to `db.set_memory_budget()`. A smaller
dirty budget can trigger a checkpoint. A smaller history budget can advance
durability. These changes can happen even if the request returns `Pressure`
and the old limits stay in force.

For a read-only phase you can move part of the dirty budget to the cache.
Restore enough dirty memory before resuming writes. A small dirty budget
can force frequent checkpoints or prevent a large transaction from fitting.
Leave room for recovery when you choose the limits for the next open.

For a burst of writes, compare `dirty_bytes` and `checkpoint_sequence` in
`db.stats()` before and during the burst. If dirty memory fills, moving
some cache space to dirty pages can delay a checkpoint. Include the time
to finish the checkpoint in your measurement. Check how the smaller cache
affects concurrent reads.

During an ordinary checkpoint with at least 2,048 dirty blocks, Alder can
start one temporary writer if the process has more than one CPU available.
It uses up to 192 KiB of page buffers plus queue bookkeeping and a thread
stack. The caller packs and checksums pages while the writer sends earlier
pages to storage. The writer finishes before the data flush. With one CPU
or if the thread cannot start, the caller handles all writes. Recovery and
private maintenance use the calling thread.

For long runs of consecutive blocks, Alder can ask Linux to start writing
them before the data flush. These requests do not replace any flush or
guarantee a maximum pause. A slow device can still hold up later commits.

## Checkpoint pauses

A [checkpoint](~alder/transactions/durability#what-a-checkpoint-does) holds
up writers while it writes the modified pages and flushes them. By default
Alder checkpoints only when it has to: when the dirty budget or the log is
full, or when you ask. The pause then grows with `dirty_bytes`.

Set `Options::checkpoint_pause` to aim for a shorter pause without lowering
the budget.

```rust
let mut options = Options::default();
options.checkpoint_pause = Some(Duration::from_millis(10));
let db = options.open(path)?;
```

With a target, Alder also starts a checkpoint once it estimates that the
modified pages would take that long to write. `dirty_bytes` still bounds
memory, and a large transaction can still use the whole budget. The target
needs files. It applies to one opening and can't change while the database
is open.

Alder bases the estimate on the checkpoints of the current opening. The
first few checkpoints after an open can miss the target. The target
describes the usual checkpoint and isn't a limit. A slow flush can still
make one checkpoint take much longer.

A shorter target means more checkpoints. Each one rewrites the path from
every changed page to the root, so the database writes more bytes for the
same changes. Compare `checkpoint_sequence` and the bytes your storage
reports before you settle on a target.

Every checkpoint needs several flushes whatever its size. Where a flush is
slow, a target below that fixed cost can't be met, and smaller checkpoints
would only add flushes. Alder therefore never aims below three times the
fixed cost it measures on your storage. Time the slowest writes under load
to see the pause you get.

### Storage with slow flushes

A checkpoint ends with a flush for each of the two copies of the data file's
header. Where a flush takes milliseconds, you can remove the second one from
the pause.

```rust
let mut options = Options::default();
options.header_flush = HeaderFlush::Deferred;
let db = options.open(path)?;
```

A checkpoint that Alder starts by itself then flushes the first copy, writes
the second and lets writers continue. The next checkpoint flushes the data
file before it changes either copy, and that flush covers the second copy.
`db.checkpoint()`, maintenance, and closing the database flush both copies.
The setting applies to one opening, needs files and changes nothing in them.

The cost is a narrower safety margin. With the default, either copy alone
opens the database at any time. With `Deferred`, the first copy can be the
only current one from a checkpoint until the next flush of the data file. If
power fails in that time and the first copy can't be read afterwards, opening
returns `Corrupt` where the default would have recovered. Alder never opens
an older state in its place. Leave the default on storage where a flush
takes well under a millisecond, because there the saving is too small to
matter.

If writers keep the staging pool busy, call `db.shrink_staging_to(target)`
with a positive byte count. The call takes unclaimed capacity out of the pool
and returns the new limit. Repeat after writers finish if the limit still
exceeds the target. It never raises a limit.

`db.resize_cache(bytes)` sets a fixed cache limit. Zero disables caching.
`db.trim(bytes)` also reclaims obsolete history. Both calls turn off page
budget sharing until you enable it again. Neither call invalidates a
live snapshot. A call already using an evicted page can keep that page alive
until the call finishes.

An old reader or writer can force new writes to retain old values. A durable
boundary behind weak commits can do the same even without an open reader.
Release unused views and consider a sync. If a view expires, discard its
incomplete results. A long export and concurrent writers must share enough
history for the export to finish.

The host can call `db.revoke_before(sequence)` to expire ordinary readers and
writers older than a boundary. The boundary can't exceed the durable sequence
on disk or the current sequence in memory. Sync first to include weak
commits. Revocation frees view slots and unneeded history. An operation that
already captured a result can finish. Later reads and commit checks return
`Expired`. A revoked writer's staged edits stay charged until its owner drops
it. Revocation also gives up the data that [old
readers](~alder/operations/maintenance#old-readers) keep after maintenance.

## Key and transaction limits

| Item | Limit |
| --- | --- |
| Store name | 1 to 1,024 UTF-8 bytes |
| Application key | 16 KiB including any application encoding |
| Value | 16 MiB |
| Physical tree depth | 128 levels, including long key segments |
| Final edits and appends in an ordinary transaction | Up to 262,144 |
| Encoded log group | 64 MiB including framing and padding |
| Ready writers grouped together | 128 by default |
| Staging target per group | 4 MiB by default |

Long keys sharing many prefixes can reach the depth limit even when each key
is legal. Changes spread over many pages can exhaust dirty memory before the
log fills. A single transaction can exceed the group staging target if it
fits all other limits. Use [maintenance](~alder/operations/maintenance) for a
larger atomic change.

## File space

`log_file_bytes` defaults to 256 MiB. The default data file limit is the
largest multiple of 4,096 bytes below 2 to the power of 63. Each file
starts with 2 MiB that hold two copies of its header, 1 MiB apart. Both limits
include that space, which is `alder::FILE_HEADER_BYTES`. Allow at least one
more 4 KiB block in each file. A new database uses 4 MiB of disk space, and a
small first write adds 8 KiB to each file. A larger transaction or a space
reserve can require more.

The distance between the copies is deliberate. Some storage replaces a
larger unit than the blocks it was asked to write. If power fails during
such a write, the whole unit can be lost. Alder writes one copy of a header
at a time, and the other copy is outside any unit of up to 512 KiB. The gap
is allocated but never written. The distance is measured within the file. It
holds on the device only where the file system places the start of the file
in one piece, which a file system that copies blocks on overwrite doesn't
promise. This protects the headers only. A page or
log record that is lost because a neighbor was being written is detected by
its checksum where checks apply, but Alder can't restore it. The [extended
log](~alder/transactions/durability) keeps its copy areas inside the same
2 MiB.

Alder reuses space within files. Repeated changes to a small set of pages
can fill the log while the data file stays small. Before a durable commit
grows the log, Alder can checkpoint up to 1 MiB of modified blocks to reuse
the existing log. This can save disk space at the cost of more frequent
writes and short pauses. A checkpoint doesn't shrink either file. You
can't lower a file limit below its existing length when reopening.

Choose the log limit for the busiest period you expect. A dense tree can
hold more changes in dirty memory between checkpoints, letting the log
grow further. A smaller limit can save space, but filling the log more
often can make writers wait for checkpoints. Compare `log_used`,
`log_file_bytes`, and `live_pages` in `db.stats()` during a sustained load.
Test the slowest requests as well as the average rate. Leave
room for the largest individual transaction, the headers, and any log space
you reserve for administrative work.

Even a deletion can require new space. Alder must write replacement pages
before it can reuse old ones. Updating indexes and appending to a journal
increase that cost.

`db.set_space_reserve()` provisions an allowance for administrative work.
`SpaceReserve::data_bytes` covers new page images, affected paths, splits,
and overflow values. `log_bytes` covers a complete group in an empty log.
Both amounts round up to 4 KiB blocks.

Only use `commit_using_reserve()` for work the host allows to spend that
margin. This durable commit runs alone. Check `space_available` in the
statistics afterward and replenish the allowance before relying on it again.
The policy lasts for this opening and is shared across callers. It provides
no exclusive reservation for a particular request. [Conflict and resource
checks](~alder/transactions/outcomes) still apply.

## Returning space to the filesystem

After a large import or deletion, call `db.trim_files()` during a quiet
period. It runs a checkpoint, shortens the log, and releases unused blocks
at the end of the data file. It returns the total reduction in file length
in bytes. The database keeps its identity, open views, and journal
positions. The call waits for earlier disk reads and holds up writers.
It returns `Busy` during maintenance. Blocks that [old
readers](~alder/operations/maintenance#old-readers) still need after
maintenance stay in the file.

Trimming preserves the remaining space in your reserve. Later writes may
need to grow the files again. The next open may need to
[check every page](~alder/operations/backups) if the log no longer holds
the allocation map.

A live page near the end can keep the data file large. Compare
`db.stats().data_file_bytes` with `db.stats().live_pages * 4096` after
a checkpoint. If the gap is large even after allowing for the headers
and reserve, use `db.compact_files()` during a quiet period. It moves
live blocks into holes near the start before trimming both files. Like
`trim_files()`, it returns the reduction in file length in bytes and
keeps the same views, identity, and journal positions.

The move uses only space already available in the data file. Alder keeps
the original blocks until it has checked and installed the new tree.
It can leave holes if it can't guarantee enough space for all replacement
pointers. This is more likely with large values. While `held_pages` in the
statistics isn't zero, the call only trims. Readers can continue,
but writers can wait for up to three extra walks of the tree and the copy.
An error checking the tree stops the database. Follow the
[recovery guidance](~alder/transactions/outcomes) before reopening.

If the live pages themselves contain many gaps after deletions,
[repack the rows](~alder/operations/maintenance) first. To make a
smaller independent database, use a
[backup](~alder/operations/backups) with a new identity.
