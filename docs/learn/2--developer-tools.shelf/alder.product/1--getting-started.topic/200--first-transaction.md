---
title: Running Your First Transaction
type: how-to
description: Run a rename across two stores and a journal, then check the
  result from two snapshots.
related:
  - alder/transactions/snapshots
  - alder/transactions/journals
  - alder/records/collections
---

Run the directory example to see how a rename affects readers. The example
creates a temporary database and removes it when it exits.

## Before you start

- Use a Linux development machine with a local file system.
- Install Rust 1.96 or later with Cargo.
- Open a terminal in the Alder checkout, in the directory that contains the
  workspace `Cargo.toml`.

## Follow a rename

1. Run the directory example.

   ```sh
   cargo run --locked -p alder --example directory
   ```

2. Open `alder/examples/directory.rs`. Find the transaction that creates the
   `people` and `names` stores and the `changes` journal. It commits all
   three together.

3. Find the call to `insert`. It claims the key `jack` only if that key is
   free. A failed claim leaves the earlier `put` in the transaction. The
   example drops the whole transaction in that case, so the person can't
   appear without a name.

4. Compare the reads before and after the rename. The example saves a durable
   snapshot, changes the name to Jack Smith, and reads person 42 through the
   saved snapshot. That read still returns Jack. A new snapshot sees Jack
   Smith.

5. Find the call to `since`. It starts after the saved snapshot, so the
   example prints only the change for the rename.

## Check the result

After Cargo's build messages, the program prints one line.

```text
Commit 3 changed person 42
```

The number 3 identifies the local transaction. The number 42 is the
application key. The two numbers serve different purposes.

For the Rust interface reference, build the documentation from the same
checkout.

```sh
cargo doc --locked --workspace --no-deps
```

Open `target/doc/alder/index.html` for the storage library or
`target/doc/alderec/index.html` for typed records.
