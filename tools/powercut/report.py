#!/usr/bin/env python3
"""Summarise a campaign's logs and check every expectation.

Usage: report.py WORK

The unchanged source must recover every image. Every control must fail. Exits
with an error otherwise.
"""

import glob
import json
import sys


def main() -> int:
    """Print one row per run and the totals. Returns the exit status."""
    work = sys.argv[1]
    wrong: list[str] = []
    totals: dict[str, dict[str, int]] = {}
    print(f"{'run':44} {'images':>7} {'recut':>6} {'failures':>8} {'unmountable':>11}")
    for path in sorted(glob.glob(f"{work}/logs/*.json")):
        with open(path) as f:
            d = json.load(f)
        # The steps of a probe and the offsets of a layout check are not results.
        if not isinstance(d, dict) or "images" not in d:
            continue
        variant, fs, _case = d["name"].split("-", 2)
        recut = sum(
            n
            for k, n in d["counts"].items()
            if k.startswith("depth") and not k.startswith("depth1") and k.count(".") == 1
        )
        unmountable = d["filesystem_unmountable"]
        print(f"{d['name']:44} {d['images']:7} {recut:6} {d['failures']:8} {unmountable:11}")
        for kind, n in d["kinds"].items():
            print(f"      {n:5} {' '.join(kind.split())}")
        if variant != "head":
            if d["failures"] == 0:
                wrong.append(f"{d['name']}: the control did not fail")
            continue
        if d["failures"]:
            wrong.append(f"{d['name']}: failed")
        # XFS does not survive some of its own metadata torn at 512 bytes.
        # ext4 must always mount.
        if unmountable and fs != "xfs":
            wrong.append(f"{d['name']}: unexplained mount failure")
        t = totals.setdefault(fs, dict(images=0, recut=0, unmountable=0, weak_lost=0, kept=0))
        t["images"] += d["images"]
        t["recut"] += recut
        t["unmountable"] += unmountable
        t["weak_lost"] += d["counts"].get("weak_commit_lost(allowed)", 0)
        t["kept"] += d["counts"].get("unacknowledged_kept(allowed)", 0)
    for fs, t in sorted(totals.items()):
        print(
            f"\nhead on {fs}: {t['images']} images, of which {t['recut']} cut again during "
            f"recovery; {t['unmountable']} where the filesystem itself would not mount; "
            f"{t['weak_lost']} lost a weak commit and {t['kept']} kept an unacknowledged one, "
            "both allowed"
        )
    if wrong:
        print("\nEXPECTATIONS NOT MET:\n  " + "\n  ".join(wrong))
    else:
        print("\nALL EXPECTATIONS MET")
    return int(bool(wrong))


if __name__ == "__main__":
    sys.exit(main())
