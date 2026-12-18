"""Check a rotated durable sweep and summarize throughput for each matched case."""

import argparse
import csv
from pathlib import Path
from statistics import median
import sys

CASE = (
    "profile rows size variable clients ops rate writes_pct batch bulk read scan skew "
    "cache_mib dirty_mib group warm warmup evict partitioned aligned on_read compact durable"
).split()
CANDIDATES = {"alder", "alder-extended"}
METRICS = (
    "tx_s drained_tx_s closed_tx_s read_p99_ns write_p99_ns regular_p99_ns "
    "read_over_1ms write_over_10ms retries foreground_write_bytes"
).split()


def counts(row):
    def n(key):
        return int(row[key])

    ops, writes, wide = n("ops"), n("writes"), n("bulk_writes")
    renames = (writes - wide) * n("batch") + wide * n("bulk")
    if not 0 <= wide <= writes <= ops or n("reads") + writes != ops or n("renames") != renames:
        raise ValueError("inconsistent completed operation counts")
    if ops % 100 == 0 and n("warmup") % 100 == 0:
        if writes != ops // 100 * n("writes_pct") or wide != (ops // 100 if n("bulk") else 0):
            raise ValueError("unexpected write mix")
    if not 0 <= n("read_over_1ms") <= n("reads") or not 0 <= n("write_over_10ms") <= writes:
        raise ValueError("inconsistent latency counts")
    return writes, wide, renames


def load(path, engines, seeds):
    cases = {}
    with path.open(newline="") as file:
        for line, row in enumerate(csv.DictReader(file), 2):
            key = tuple(row[k] for k in CASE)
            engine, seed = row["engine"], int(row["seed"])
            trials = cases.setdefault(key, {}).setdefault(engine, {})
            if seed in trials:
                raise ValueError(f"duplicate {engine}, seed {seed} on line {line}")
            if row["durable"] != "true" or engine == "memory" or int(row["drained_tx_s"]) <= 0:
                raise ValueError(f"expected durable throughput on line {line}")
            trials[seed] = row
    if not cases:
        raise ValueError("empty sweep")
    for key, group in cases.items():
        if set(group) != engines or any(set(trials) != seeds for trials in group.values()):
            raise ValueError(f"incomplete or unexpected engine/seed set for {key}")
        for engine, trials in group.items():
            modes = {row.get("share", "false") for row in trials.values()}
            if modes != {"false"} and (engine not in CANDIDATES or modes != {"true"}):
                raise ValueError(f"inconsistent page budget settings for {engine}, {key}")
        for seed in seeds:
            if len({counts(trials[seed]) for trials in group.values()}) != 1:
                raise ValueError(f"unmatched work for {key}, seed {seed}")
    return cases


def summarize(trials):
    stats = {k: median(int(r[k]) for r in trials.values()) for k in METRICS}
    stats["share"] = next(iter(trials.values())).get("share", "false")
    stats["cpu_us_per_op"] = round(median(
        (int(r["foreground_cpu_us"]) + int(r["drain_cpu_us"])) / int(r["ops"])
        for r in trials.values()
    ), 3)
    return stats


def compare(cases):
    for key, group in cases.items():
        stats = {engine: summarize(trials) for engine, trials in group.items()}
        fastest = max(sorted(group.keys() - CANDIDATES), key=lambda e: stats[e]["drained_tx_s"])
        for engine in sorted(group):
            ratios = [
                int(r["drained_tx_s"]) / int(group[fastest][seed]["drained_tx_s"])
                for seed, r in group[engine].items()
            ]
            yield dict(zip(CASE, key), engine=engine, rounds=len(ratios), reference=fastest,
                       ratio_min=round(min(ratios), 4), ratio_median=round(median(ratios), 4),
                       ratio_max=round(max(ratios), 4), **stats[engine])


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("csv", type=Path)
    cli.add_argument("--engines", required=True, help="comma-separated expected engine names")
    cli.add_argument("--start", type=int, default=1)
    cli.add_argument("--rounds", type=int, default=5)
    cli.add_argument("--cases", type=int, help="expected number of distinct workload settings")
    args = cli.parse_args()
    engines = set(args.engines.split(","))
    if not engines & CANDIDATES or not engines - CANDIDATES or "" in engines:
        cli.error("include Alder and at least one other storage engine")
    seeds = set(range(args.start, args.start + args.rounds))
    try:
        cases = load(args.csv, engines, seeds)
        if args.cases is not None and len(cases) != args.cases:
            cli.error(f"expected {args.cases} cases, found {len(cases)}")
        rows = list(compare(cases))
    except (ValueError, KeyError, TypeError) as e:
        cli.error(str(e))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
