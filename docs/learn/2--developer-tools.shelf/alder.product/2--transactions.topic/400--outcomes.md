---
title: Transaction Outcomes
type: reference
description: How to distinguish a conflict, a resource refusal, and an
  unknown commit result.
related:
  - alder/transactions/snapshots
  - alder/transactions/durability
  - alder/operations/memory
  - alder/operations/backups
---

A successful `commit` returns a receipt. A failed commit consumes the
ordinary write transaction. Before retrying, check the error and whether the
action could have taken effect.

## Retry decisions

| Error | Response |
| --- | --- |
| `Conflict` | Start a fresh transaction. Read the inputs and check application rules again. |
| `Expired` | Discard partial results. Start again with a shorter operation or a longer view lifetime. |
| `Busy` | Another owner or transaction prevents this operation. Wait within a deadline or return the refusal. |
| `Pressure` | Release old views, reduce the work, or adjust the [resource budgets](~alder/operations/memory). |
| `Limit` | Check the key, value, transaction, tree, or configured limit before repeating the call. |
| `RecoveryBudget` | Reopen with a larger dirty memory budget. `required` is a lower bound. |
| `StaleHandle` | Get a fresh handle and check that it refers to the intended store or database. |
| `AlreadyExists`, `NotFound` | Check the path or catalog at the relevant snapshot. |
| `Invalid`, `Managed`, `MemoryOnly` | Correct the arguments, use the owning interface, or open a persistent database. |
| `UnsupportedFormat` | Use a build that understands these files. Keep the original intact. |
| `Corrupt` | Stop using the files and investigate the integrity failure. Preserve an independent copy. |
| `Io`, `Stopped` | Check the underlying failure before taking further action. |
| `Unverified` | An earlier failed write or flush is still unresolved. Follow the [storage failure](#storage-failures) steps before opening. |
| `Indeterminate` | The commit could have taken effect. Check the recovered request identifier before repeating it. |

The error enum can grow. Match known cases and treat unexpected failures
conservatively.

## Understanding pressure

Match `Error::Pressure(reason)` using the `Pressure` enum. Avoid parsing the
message text. Counts describe the failed reservation. Another caller can
change the available space before a retry.

| Reason | What to check |
| --- | --- |
| `Views` | Number of active readers and writers |
| `History` | Age of the oldest snapshot and lag of the durable boundary |
| `Staging` | Combined pending edits, batches, and recorded reads |
| `Memory`, `Dirty`, `Planning` | Tree size, dirty budget, and how many paths the change touches |
| `Retirements` | Memory available to track pages that the change replaces |
| `Scratch` | Limit on private pages during maintenance |
| `DataFile`, `LogFile` | Configured file limits and any reserved allowance |
| `StorageFull` | Free space and quota on the underlying file system |

## Unknown outcomes

For a transfer or other action that must happen once, assign a request
identifier before the first attempt. Record it and the result inside the same
transaction as the change. Reject a duplicate identifier or return the
earlier result.

After `Indeterminate` or a crash before the reply arrives, the caller can
check that identifier in the recovered database. Absence of a reply alone
proves nothing about the commit. Keep the identifier as long as a caller can
repeat the request.

## Storage failures

An error creating a directory can leave an incomplete database. Keep it
separate from known good data. Never overwrite an existing path to recover
from a failed create.

A writer can read some tree pages before joining the commit queue. If one of
those reads fails with `Io`, the writer has submitted nothing and the
instance can keep running. `Corrupt` still stops the instance. Check
`db.stats().stopped` and investigate the cause before retrying.

A failed write or flush can leave the operating system's cached bytes
different from the stored bytes. Stop using the instance. Have the operator
check the storage and discard suspect cached state before attempting
recovery. Retrying the flush or reopening the same files immediately can give
false confidence. Use a [verified backup](~alder/operations/backups) when the
original can't be trusted.

On Linux and other Unix systems, the instance also leaves a note named
`failed.alder` beside the two files. While the note applies, opening or
restoring from that directory fails with `Unverified` and changes nothing.
The note stops applying when the host restarts, because a restart discards
the cached file data. A copy of the directory holds new files, so a note
copied with them doesn't apply either. Alder removes a note that no longer
applies the next time it opens the database.

To open sooner, first resolve the fault and make sure the operating system
no longer caches data it couldn't write. Unmounting the file system does
this. Then set `accept_storage_failure` for one open:

```rust
let mut options = alder::Options::default();
options.accept_storage_failure = true;
let db = options.open(path)?;
```

Don't set the option in ordinary startup code. Don't delete the note by
hand. Where Alder can't identify the current boot, the note applies until
an open accepts it. Windows builds leave no note, so the operator must
enforce the same steps.

A failed `sync` or `checkpoint` leaves the survival of earlier weak commits
uncertain. Recovery after such a failure keeps every durable commit, but it
can lose weak commits that an ordinary process crash would have kept.
