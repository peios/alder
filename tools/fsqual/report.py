#!/usr/bin/env python3
"""Summarise the guest consoles of a filesystem triage.

Usage: report.py WORK

Prints one row per filesystem with the totals of Alder's own tests, then the
tests that failed and what the probes observed. It judges nothing: a failed
test or an Alder error is a finding to read, so the exit status is always 0.
"""

from dataclasses import dataclass, field
import glob
import os
import re
import sys

RESULT = re.compile(r"test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored")
FAILED = re.compile(r"^test (\S+) \.\.\. FAILED")


@dataclass
class Console:
    """What one guest printed."""

    name: str
    passed: int = 0
    failed: int = 0
    ignored: int = 0
    programs: int = 0
    # Test programs that began and never printed their end.
    unfinished: list[str] = field(default_factory=list)
    # Test programs that ended with a status other than 0, without a failed test to show.
    crashed: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)
    probes: list[tuple[str, str]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    done: bool = False


def read(path: str) -> Console:
    """Parse one console log."""
    name = os.path.basename(path).removeprefix("console-").removesuffix(".log")
    c = Console(name)
    program, before = None, 0
    with open(path, errors="replace") as f:
        for raw in f:
            line = raw.rstrip("\r\n")
            if line.startswith("PROGRAM BEGIN "):
                program, before = line.split()[2], len(c.failures)
                c.unfinished.append(program)
            elif line.startswith("PROGRAM END "):
                _, _, ended, status = line.split()
                c.programs += 1
                if ended in c.unfinished:
                    c.unfinished.remove(ended)
                if status != "0" and len(c.failures) == before:
                    c.crashed.append(f"{ended} (status {status})")
                program = None
            elif m := RESULT.search(line):
                c.passed += int(m[1])
                c.failed += int(m[2])
                c.ignored += int(m[3])
            elif m := FAILED.match(line):
                c.failures.append(f"{program}: {m[1]}")
            elif line.startswith("FSQ "):
                _, key, value = line.split(" ", 2)
                c.probes.append((key, value))
            elif line.startswith(("MOUNT FAILED", "MODULE FAILED", "PROBE END")):
                if not line.endswith(" 0"):
                    c.notes.append(line)
            elif line == "VM done":
                c.done = True
    return c


def main() -> int:
    """Print the summary of every console under WORK/logs."""
    consoles = [read(p) for p in sorted(glob.glob(f"{sys.argv[1]}/logs/console-*.log"))]
    print(f"{'filesystem':18} {'programs':>8} {'passed':>7} {'failed':>7} {'ignored':>8}  end")
    for c in consoles:
        end = "clean" if c.done else "NOT REACHED"
        print(f"{c.name:18} {c.programs:8} {c.passed:7} {c.failed:7} {c.ignored:8}  {end}")
    for c in consoles:
        if c.failures or c.unfinished or c.crashed or c.notes:
            print(f"\n{c.name}: tests")
            for line in c.failures:
                print(f"  failed      {line}")
            for line in c.crashed:
                print(f"  crashed     {line}")
            for line in c.unfinished:
                print(f"  unfinished  {line}")
            for line in c.notes:
                print(f"  note        {line}")
    for c in consoles:
        if c.probes:
            print(f"\n{c.name}: probes")
            for key, value in c.probes:
                print(f"  {key:34} {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
