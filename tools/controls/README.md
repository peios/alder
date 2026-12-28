# Alder storage controls

A passing test suite shows that correct code passes. It does not show that
the tests would notice a missing barrier. Each control here removes or
misplaces one barrier, or one wait, in a private copy of the working tree and
runs the Alder library tests against it. At least one test must then fail.

The controls named `cut-` cover the tree of a checkpoint that is cut while
edits carry on. They break one rule of its bookkeeping at a time, such as
retiring every block written for a replaced node.

The controls named `flight-` cover a checkpoint that commits overlap. They
remove one barrier from its job, reorder one of its steps, or drop one of
the rules that tie it to the commits beside it. Six act in the engine, on
what a cut, a finish, a failed step, verification and a close must do.

The controls named `former-` cover the tree that a maintenance publication
replaces while older views still read it. They write over its blocks, leave
them out of a count, or let them go too early.

## Run the controls

Run this from any directory in the repository. It needs the same toolchain as
the ordinary tests and about 3 GiB under `target/controls`.

```sh
tools/controls/run
```

The command builds the unchanged tests first, then applies one control at a
time. It prints `caught` with the number of failing tests, or `MISSED` when
every test still passed. It exits with an error if any control was missed.
A full run of 64 controls took 48 minutes on a 12-thread desktop. Your
working tree is never changed, but the command restores each control's file
from it, so don't edit the engine source while a run is in progress.

To list the controls, or to run only some of them, name them.

```sh
tools/controls/run --list
tools/controls/run checkpoint-no-page-barrier rotation-no-reader-wait
```

Pass `--release` to test optimised builds, which have no debug assertions.
Pass `--first` to go on to the next control at the first test that fails. That
is much quicker, but doesn't show how many tests notice each change.

## When a control is missed

A missed control means that no test fails without that barrier. Either the
tests have a gap, or the barrier protects against nothing that the tests can
express. Decide which before changing anything.

- If the unsafe change can lose or corrupt data under the storage model in
  `alder/src/fault.rs`, add a test that fails with the change applied.
- If the model cannot express the failure, extend the model first. The
  simulator treats a restored reservation as unconfirmed for this reason.
- If the barrier is only defence in depth, record the reasoning and remove
  the control. Do not remove the barrier for that reason alone.

## When the source changes

Each control replaces an exact piece of source text. If that text has changed
or occurs more than once, the command stops and names the control. Update the
control in `run` to match the new code, and check that it still describes the
same unsafe change.

Add a control with every new barrier or ordering rule, in the same commit.

## Limits

The controls only reach what the in-process simulator models. They do not
cover directory entries, so a missing directory sync after creating a database
is not a control. Extents, drives that ignore a flush, and concurrent device
calls are also outside the model. Power-cut tests on a real file system
remain the evidence for those.

One recovery barrier has no control. Recovery syncs the data file before it
discards space beyond the recorded lengths. No modelled interruption needs
that sync, because the full sync after the truncation also covers the anchor,
and no anchor refers to space beyond a durable reservation. It stays as
defence in depth.
