#!/usr/bin/env python3
"""Package a committed revision, offline. Run from any working directory."""

import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile


ROOT = Path(__file__).resolve().parents[2]
TARGET = "x86_64-unknown-linux-musl"
BINS = {"alder", "records", "model", "process", "soak"}
OUT = ROOT / "target"


def output(*args, cwd=ROOT):
    return subprocess.check_output(args, cwd=cwd, text=True)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def build(src, dest):
    tools = src / "tools/endurance"
    dest.mkdir()
    for name in ["README.md", "run"]:
        shutil.copy(tools / name, dest)
    (dest / "run").chmod(0o755)
    bins = dest / "bin"
    bins.mkdir()
    cmd = ["cargo", "test", "--offline", "--locked", "--release", "--no-run",
           "--target", TARGET, "--features", "blake3/pure", "--message-format=json"]
    for package, targets in [("alder", ["--lib", "--test", "model", "--test", "process",
                                      "--test", "soak"]), ("alderec", ["--test", "records"])]:
        for line in output(*cmd, "-p", package, *targets, cwd=src).splitlines():
            result = json.loads(line)
            if result.get("executable") and result["profile"]["test"]:
                name = result["target"]["name"]
                if name not in BINS or (bins / name).exists():
                    raise ValueError(f"unexpected test executable {name}")
                shutil.copy(result["executable"], bins / name)
    if {p.name for p in bins.iterdir()} != BINS:
        raise ValueError("missing test executables")
    subprocess.run(["rustc", "--edition", "2024", "-O", "-Dwarnings", "--target", TARGET,
                    "tools/endurance/main.rs", "-o", bins / "endurance"], check=True, cwd=src)
    for binary in bins.iterdir():
        if "INTERP" in output("readelf", "-l", binary) or "NEEDED" in output("readelf", "-d", binary):
            raise ValueError(f"{binary.name} requires a dynamic runtime")


def main():
    rev = output("git", "rev-parse", "HEAD").strip()
    name = f"alder-checks-{rev[:12]}-linux-x86_64"
    OUT.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=OUT, prefix="kit-") as tmp:
        src, dest = Path(tmp) / "src", Path(tmp) / name
        src.mkdir()
        archive = Path(tmp) / "source.tar"
        subprocess.run(["git", "archive", "--output", archive, rev, "alder", "alderec",
                        "Cargo.toml", "Cargo.lock", "tools/endurance"], cwd=ROOT, check=True)
        with tarfile.open(archive) as tar:
            tar.extractall(src, filter="data")
        build(src, dest)
        (dest / "revision").write_text(rev + "\n")
        (dest / "toolchain").write_text(output("rustc", "-vV") + output("cargo", "-V"))
        manifest = [f"{digest(p)}  {p.relative_to(dest)}\n" for p in sorted(dest.rglob("*"))
                    if p.is_file()]
        (dest / "SHA256SUMS").write_text("".join(manifest))
        bundle = Path(tmp) / f"{name}.tar.gz"
        with tarfile.open(bundle, "w:gz") as tar:
            tar.add(dest, arcname=name)
        finished = bundle.replace(OUT / bundle.name)
        line = f"{digest(finished)}  {finished.name}"
        finished.with_suffix(".gz.sha256").write_text(line + "\n")
        print(line)


if __name__ == "__main__":
    main()
