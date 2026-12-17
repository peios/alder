---
title: Journals and Durable Positions
type: concept
description: How to pair an export with a journal boundary and resume after a
  restart without missing concurrent changes.
related:
  - alder/transactions/snapshots
  - alder/transactions/durability
  - alder/operations/backups
---

A journal lets a consumer catch up from a
[snapshot](~alder/transactions/snapshots). The application chooses the events
to record and appends them in the transaction that changes the data. Either
the data and its events appear together or neither appears.

## Which number to save

Suppose you export a list of people while another thread adds a person. If
you read the journal tail after you finish the export, that number could
already include the new person. Using it to resume would skip an event.

Alder gives you a `Position` on the same durable view you use for the export.
It covers a complete group of commits, even if some transactions in that
group wrote no journal entries. Save that position with the export after the
export succeeds.

| Type | Identifies | Lifetime |
| --- | --- | --- |
| `Receipt` | One published transaction, possibly inside a group | This opening of the database |
| `Stamp` | A journal key made of a sequence and an ordinal | While the durable entry is retained |
| `Position` | A whole durable snapshot, with a database identifier and a sequence | Across restarts of that database |

`append` returns an ordinal. Ordinals start at zero and count across all
journals in one transaction. After commit, `receipt.stamp(ordinal)` gives the
key. An entry from a weak commit can disappear after a crash, and its key can
be reused. Use a [durable view](~alder/transactions/durability) for exports.

## Catching up

A source calls `db.read_durable()` to get the initial view and
`view.durable_position()` to get its boundary. It can scan different stores,
take a [backup](~alder/operations/backups), or do both through that view. An
expired view invalidates an incomplete export.

On a later durable view, `view.since(&journal, position)` returns a cursor
over entries strictly after the saved position through that view. It rejects
a foreign database or a position ahead of the view. Another transaction can
commit during the scan. Its entries belong to the next view.

A consumer that saves the new position after processing only part of the
cursor can skip events. Save it only after applying the full interval. Save
progress and results together when possible. Otherwise, make repeated events
harmless. The application schedules each poll or wakeup.

## Detecting missing history

Alder checks the database and the sequence. A position doesn't identify a
journal, and a gap between sequences doesn't prove any entries were lost. A
transaction can write to other stores alone.

Keep the journal's `Store::id()` with the encoded position. When erasing old
events, also update a retention boundary in an ordinary store in that
transaction. For example, after removing entries through sequence 80, a
consumer at 80 can resume, but one at 79 needs a fresh export. Read that
boundary from the same view as the cursor.

A different store identifier means the journal was replaced. A backup also
has a new database identifier. In either case, establish a new starting point
before consuming more events.
