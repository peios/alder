# Alder

Alder is an embedded transactional database for Rust. One application owns
the database and shares it across threads. Readers hold stable snapshots
while writers prepare changes concurrently. A commit can update several
stores and append journal entries together.

**Development build.** The file format and API may change. Use disposable
data. Linux is the primary test platform.

## Choose an interface

- [Alder Core](alder/) provides ordered byte keys, range scans, atomic
  transactions, journals, snapshots, and memory and disk budgets. Persistent
  databases default to serializable transactions and durable commits. An
  in-memory database uses the same transaction interface.
- [alderec](alderec/) adds typed records, ordered compound keys, secondary
  indexes, joins, and migrations. Its collections participate in ordinary
  Alder transactions alongside byte stores and journals.

## Try the examples

Use Rust 1.96 or later. Run these examples from the workspace root. Each
creates its own data.

```sh
cargo run --locked -p alder --example directory
cargo run --locked -p alder --example maintenance
cargo run --locked -p alderec --example assignments
cargo run --locked -p alderec --example migrate
```

The [Learn guide](docs/learn/2--developer-tools.shelf/alder.product/)
covers transaction boundaries, errors, resource limits, and recovery.
Start with [a rename and its change
event](docs/learn/2--developer-tools.shelf/alder.product/1--getting-started.topic/200--first-transaction.md).
Run `cargo doc --locked --workspace --no-deps` for the API reference.

## Check a build

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo test --locked --release --workspace
```

Two explicit checks exercise large membership replacements and repeated
interruptions during recovery. Run them on a local disk with free space
for disposable databases.

```sh
cargo test --locked --release -p alder --test bulk -- --include-ignored --test-threads=1
cargo test --locked --release -p alder --lib storage::tests::witness -- --include-ignored
```

The [storage controls](tools/controls/README.md) check that the tests notice
a missing barrier. Run them after changing storage, recovery or the tests
themselves.

```sh
tools/controls/run
```

The [comparison harness](bench/README.md) is a separate workspace.
The [endurance kit](tools/endurance/README.md) runs bounded, seeded checks
on an x86-64 Linux guest without a compiler.

## License

Alder is available under the terms of either the [MIT license](LICENSE-MIT)
or the [Apache License, Version 2.0](LICENSE-APACHE), at your option.
