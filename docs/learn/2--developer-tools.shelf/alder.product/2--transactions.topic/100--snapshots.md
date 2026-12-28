---
title: Snapshots and Conflicts
type: concept
description: What each transaction can see, how concurrent writers agree on
  an order, and when a scan protects an empty range.
related:
  - alder/transactions/journals
  - alder/transactions/outcomes
  - alder/operations/memory
---

A snapshot fixes what you can read across a whole database. Holding one lets
you follow an index to the right version of a row, even if another thread
changes both between your two reads.

## What a writer sees

A write transaction starts at the latest complete publication. It sees its
own staged puts and deletes. Appends acquire their final keys at commit, so
ordinary reads inside the writer can't yet see its new journal entries.

Writers can read, prepare changes, and check application rules concurrently.
Alder puts ready transactions in order and checks them against changes that
committed after their snapshots. One caller can publish several successful
transactions together. Readers see the entire group at once.

For a large persistent group, threads waiting in `commit()` can help build
separate parts of the tree or encode the log. One caller still checks
conflicts in order, writes the log, and publishes the group. Each writer
keeps its own result. Alder starts no background threads for this work.

A small writer can fetch pages before joining the queue. The publisher checks
the current tree again. Another writer can still have to wait for a cache
miss, a large value, a checkpoint, or a flush. If the history budget is
tight, new readers can wait while a group finishes. Existing snapshots can
keep reading.

```mermaid
sequenceDiagram
    participant A as Writer A
    participant D as Database
    participant B as Writer B
    A->>D: Read the name Alex
    D-->>A: Free
    B->>D: Read the name Alex
    D-->>B: Free
    A->>D: Claim Alex for 42 and commit
    D-->>A: Success
    B->>D: Claim Alex for 81 and commit
    D-->>B: Conflict
```

A change of store identity can also cause a conflict. Dropping and recreating
a store under the same name gives it a new identity. Get fresh handles when
you reopen a database or replace a store.

## What counts as a conflict

By default, a successful transaction must agree with running the transactions
one at a time in commit order. Alder checks the keys you wrote and the facts
you read, including absence. Replacing a value and then changing it back
still counts as a change.

Suppose a group can have at most three members. Two writers each count two
members and add different people. A full scan of the group's prefix makes the
second writer conflict because the first inserted into that prefix. Start the
transaction again and check the limit against the new count.

With `Isolation::Snapshot`, both inserts can succeed. This option checks
competing writes and changes to the catalog, but skips checks on the facts
you read. It applies to every writer on that opening. Keep the default when a
decision depends on several keys.

## How much a scan observes

A cursor reads as you advance it. An exhausted scan observes the entire
requested range, even when the result is empty. If you stop early, the scan
observes the interval from its starting bound through the last key returned.
A reverse scan starts at the high end.

For example, reading the first child protects the gap before that child. A
new earlier child could change your answer. An insert after the child doesn't
change that answer. A limit of zero observes nothing.

## When writers keep conflicting

A long transaction can repeatedly lose to short writes. If your application
can briefly exclude other writers, release your writers and call
`db.write_exclusive_until(deadline)` with a Rust `Instant`. Existing writers
can finish. New writers get `Busy`. The call returns `Busy` if it can't
acquire the turn in time. Read the inputs again in the new transaction.

A normal `commit()` on this turn still admits readers. If a steady stream of
readers makes an overwrite exceed the history budget, release your own
readers and use `commit_after_readers()` on the exclusive transaction. New
readers get `Busy` while it waits for earlier views to end. The call uses the
default durability. A normal writer can't use this method. It is also the way
to change something only when nobody reads the old state any more, such as
withdrawing data that readers must not go on using.

The earlier of the deadline and the view lifetime bounds the exclusive
transaction. Expiry before validation releases the turn. New reads can start
even if the writer is still waiting behind a flush. The writer gets `Expired`
when it reaches validation. A deadline can't interrupt storage operations or
cancel a decision already in progress.

## How long a snapshot lasts

An open transaction can make Alder keep older values and evidence of writes.
Close cursors and drop transactions when you're done. The host can set a
[lifetime and memory budget](~alder/operations/memory). An expired view
returns an error, so a caller can distinguish expiry from the end of a scan.
