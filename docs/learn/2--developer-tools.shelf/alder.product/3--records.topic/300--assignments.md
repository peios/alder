---
title: Finding Laptops by Group
type: how-to
description: Run a membership query over two collections and read laptop tags
  directly from an index.
related:
  - alder/records/collections
  - alder/records/queries
  - alder/records/ordered-keys
---

Use two ordered indexes to find laptops assigned to members of Finance. The
example runs in memory and leaves no database files behind.

## Before you start

- Install Rust 1.96 or later with Cargo.
- Open a terminal in the Alder checkout.
- Open `alderec/examples/assignments.rs` in your editor.

## Follow the query

1. Find the `Laptop` implementation of `Record`. The `tag` index is unique.
   The `owner` index allows several laptops for one person and stores the
   laptop tag as a projection.

2. Find the `Member` implementation. Its entire identity is a 16-byte person
   identifier. Its value can be empty because the query needs only the key.

3. Follow the write transaction. It adds person 1 to Finance, assigns laptops
   1 and 3 to that person, and assigns laptop 2 to person 2. The transaction
   also appends an event for each laptop.

4. Compare the `owner` index with `finance.primary()`. They both order
   entries by the same 16-byte identifier. The call to `matching` keeps each
   laptop whose owner occurs in Finance. The example reads the tag from the
   returned projection.

## Check the result

Run the example.

```sh
cargo run --locked -p alderec --example assignments
```

After the build messages, the program prints the tags in primary key order
for person 1.

```text
Finance laptops include L-001, L-003
```

To find the other laptops, use [the exclusion query](~alder/records/queries)
named `without`. With this input it returns laptop 2.
