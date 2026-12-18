"""Run paired, rotated Alder workloads. CSV to stdout, commands to stderr."""

import argparse
import csv
import io
from pathlib import Path
import subprocess
import sys

ENGINES = "alder,redb,redb-group,fjall,fjall-group"


def cases(profile):
    if profile == "smoke":
        for skew in ("uniform", "hot", "contended"):
            yield dict(rows=1024, clients=4, ops=800, writes=20, skew=skew)
    elif profile == "overlap":
        for clients in (1, 4, 8):
            for writes, ops in ((5, 20000), (20, 8000), (50, 4000), (90, 2400)):
                yield dict(clients=clients, writes=writes, ops=ops, warmup=400)
    elif profile == "rates":
        # Latency includes the time a request was waiting behind earlier
        # scheduled arrivals. No coordinated skips when the queue backs up.
        for writes, rates in ((5, (20000, 50000, 100000)), (20, (5000, 15000, 30000))):
            for rate in rates:
                yield dict(clients=4, rate=rate, writes=writes, ops=rate, warmup=400)
    elif profile == "steady":
        for writes in (5, 20):
            yield dict(
                rows=32768, clients=4, writes=writes, cache=16, dirty=8,
                warmup=40000 if writes == 5 else 10000,
                ops=200000 if writes == 5 else 50000,
            )
    elif profile == "resident":
        for clients in (1, 4, 8):
            for writes in (0, 5, 20, 50, 90):
                yield dict(
                    clients=clients, writes=writes, durable=False,
                    ops=50000 if writes < 20 else 16000,
                )
    elif profile == "reads":
        for clients in (1, 4, 8):
            for read in ("get", "miss", "pair", "keys", "scan"):
                yield dict(
                    clients=clients, writes=0, read=read,
                    ops=30000 if read in ("scan", "keys") else 100000,
                )
    elif profile == "restart":
        # Rotated below by seed. Each run starts with a fresh copy.
        for rows, size in ((2048, 64), (131072, 512), (131072, 1024), (65536, 3072)):
            for checks in (False, True):
                yield dict(
                    rows=rows, size=size, clients=4, ops=8000, writes=5,
                    dirty=32, cache=16, on_read=checks, warm=False,
                )
    elif profile == "working-set":
        for skew in ("uniform", "hot"):
            for cache in (32, 4, 1):
                for writes in (0, 5, 20):
                    yield dict(
                        rows=16384, dirty=4, cache=cache, clients=4, skew=skew,
                        ops=20000 if writes == 0 else 8000, writes=writes, warm=False,
                    )
    elif profile == "evict":
        # A request to drop these files' OS cache, verified using read_bytes.
        for skew in ("uniform", "hot"):
            for writes in (0, 5, 20):
                yield dict(
                    rows=131072, dirty=8, cache=8, clients=4, skew=skew,
                    ops=16000, writes=writes, warm=False, evict=True,
                )
    elif profile in ("burst", "parallel"):
        for clients in ((1, 4, 8) if profile == "burst" else (16, 32)):
            for batch in (1, 16, 64):
                yield dict(
                    clients=clients, writes=20, batch=batch,
                    ops=4000 if batch == 1 else (2000 if profile == "parallel" else 600),
                )
    elif profile == "interference":
        for cache in (2, 64):
            for bulk in (0, 16, 256):
                yield dict(
                    clients=4, writes=20, ops=5000, warmup=400, dirty=32,
                    cache=cache, bulk=bulk,
                )
    elif profile == "contended":
        for skew in ("hot", "contended"):
            for clients in (4, 8):
                for writes in (5, 20, 50):
                    yield dict(
                        clients=clients, writes=writes, skew=skew, ops=6000, warmup=400,
                    )
    elif profile == "tiny":
        for size in (64, 512, 1024, 2048):
            for rows in (32, 2048):
                yield dict(
                    rows=rows, size=size, clients=2, writes=5, cache=2, dirty=4, ops=4000,
                )
    else:
        raise ValueError(f"Unknown profile {profile}")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("profile", nargs="+")
    cli.add_argument(
        "--binary", type=Path, default=Path("bench/target/release/alder-bench")
    )
    cli.add_argument("--engines", default=ENGINES)
    cli.add_argument("--rounds", type=int, default=5)
    cli.add_argument("--start", type=int, default=1)
    cli.add_argument("--set", action="append", default=[], metavar="key=value")
    args = cli.parse_args()
    engines = args.engines.split(",")
    if args.rounds < 1 or args.start < 1 or len(engines) != len(set(engines)):
        cli.error("Use a positive round count, seed and distinct engines")
    writer = None
    for seed in range(args.start, args.start + args.rounds):
        for profile in args.profile:
            for index, case in enumerate(cases(profile)):
                case["seed"] = seed
                if profile == "restart":
                    if not set(engines) <= {"alder", "alder-extended"}:
                        cli.error("restart requires alder or alder-extended")
                    if seed % 2 == 0:
                        case["on_read"] = not case["on_read"]
                # Each engine takes every position once in a complete cycle.
                shift = (seed + index) % len(engines)
                order = engines[shift:] + engines[:shift]
                if ((seed - 1) // len(engines)) % 2:
                    order.reverse()
                for engine in order:
                    cmd = [str(args.binary.resolve()), engine]
                    cmd += [f"{k}={str(v).lower()}" for k, v in case.items()]
                    # Only disk-backed Alder understands page budget sharing.
                    cmd += [arg for arg in args.set if not arg.startswith("share=")
                            or engine in {"alder", "alder-extended"}]
                    print(profile, *cmd, file=sys.stderr, flush=True)
                    result = subprocess.run(cmd, text=True, stdout=subprocess.PIPE, check=True)
                    (record,) = csv.DictReader(io.StringIO(result.stdout))
                    record = {"profile": profile, **record}
                    if writer is None:
                        writer = csv.DictWriter(
                            sys.stdout, fieldnames=record.keys(), lineterminator="\n"
                        )
                        writer.writeheader()
                    writer.writerow(record)
                    sys.stdout.flush()


if __name__ == "__main__":
    main()
