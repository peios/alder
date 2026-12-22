---
title: Alder Databases
type: concept
description: How one Rust process can share an ordered database, update
  several stores together, and choose whether to use typed records.
related:
  - alder/getting-started/first-transaction
  - alder/transactions/snapshots
  - alder/records/collections
  - alder/operations/memory
---

Alder is an embedded database for Rust applications. You can change a record,
its name index, and a journal together, so a reader sees either the old name
and record or the new ones.

> [!WARNING]
> Alder is under development. The file format and Rust interfaces can change
> between builds. Use disposable data and keep a separate source you can
> restore. Opening files written in an earlier format returns
> `Error::UnsupportedFormat` and leaves them unchanged.

## One owner, many transactions

Your application opens a `Database` and shares it across threads. Cloning
that handle gives you access to the same database. No separate server runs,
and an idle database starts no worker threads.

A persistent database occupies a directory with two files. One process owns
them at a time. Other applications that need the same data must go through
that process. A transaction keeps the files open even after you drop your
last `Database` handle.

If you only need data while the application runs, `Database::memory()` gives
you the same ordered stores and transaction checks. All of its data must fit
in memory. Closing the last handle and transaction discards it.

## Stores, keys, and values

A store maps each key to one value. Both are byte strings. An empty value
still means the key exists. A [snapshot](~alder/transactions/snapshots)
covers all stores, so a lookup by name and a lookup by number can agree even
during a rename.

Keys sort by unsigned byte order. A shorter key sorts before its extensions.
You can list children of a directory by starting each key with the parent's
fixed-width identifier and scanning that prefix. The application decides how
to encode names, which spellings compare equal, and what to do about a
duplicate.

A [journal](~alder/transactions/journals) is a store whose new keys follow
commit order. Record a change in the same transaction as the rows it
describes. A consumer can then read the changes after a known snapshot.

## When to use records

The `alder` crate lets you lay out stores and maintain indexes yourself. The
optional `alderec` crate adds [typed
collections](~alder/records/collections), ordered compound keys, and
secondary indexes that change with each record. Both crates use the same
transactions. You can keep a hand-built membership index alongside a
collection of people.

Alder orders changes within one database. Your application decides who can
write, what to replicate, and how to resolve changes made independently on
other machines.
