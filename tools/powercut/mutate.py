#!/usr/bin/env python3
"""Break one barrier or rule in each control's private copy of the source.

Usage: mutate.py SOURCES

SOURCES holds one copy of the tree per control, named after it. Each control
must fail its campaign, or the rig is not sensitive to what it broke. Every
replaced text must occur exactly once. Update the texts in the same commit as
the source they match.
"""

from pathlib import Path
import sys


def replace(root: Path, variant: str, file: str, old: str, new: str) -> None:
    """Replace text that occurs exactly once in one variant's copy of a file."""
    path = root / variant / "alder" / "src" / file
    text = path.read_text()
    if text.count(old) != 1:
        raise SystemExit(f"{path}: expected one match for {variant}, found {text.count(old)}")
    path.write_text(text.replace(old, new))


def main() -> None:
    """Apply every control."""
    root = Path(sys.argv[1])
    # No log barrier at all: an acknowledged durable commit can be lost.
    replace(
        root,
        "nologsync",
        "device.rs",
        "    fn sync_contents(&self, file: FileId) -> io::Result<()> {\n"
        "        self.check_usable()?;\n"
        "        self.handle(file)\n"
        "            .file\n"
        "            .sync_data()\n",
        "    fn sync_contents(&self, file: FileId) -> io::Result<()> {\n"
        "        self.check_usable()?;\n"
        "        if file == FileId::Log {\n"
        "            return Ok(());\n"
        "        }\n"
        "        self.handle(file)\n"
        "            .file\n"
        "            .sync_data()\n",
    )
    # The first anchor can reach the disk before the pages it names.
    replace(
        root,
        "nopagesync",
        "storage.rs",
        "                d.sync_contents(FileId::Data)?;\n"
        "                Ok::<_, Error>(root)",
        "                Ok::<_, Error>(root)",
    )
    # The log is reused while neither anchor is known to be durable.
    replace(
        root,
        "noanchorsync",
        "storage.rs",
        "        d.write(FileId::Data, meta::header(0), &header)?;\n"
        "        d.sync_contents(FileId::Data)?;\n",
        "        d.write(FileId::Data, meta::header(0), &header)?;\n",
    )
    replace(
        root,
        "noanchorsync",
        "storage.rs",
        "            d.sync_contents(FileId::Data)?;\n            2\n",
        "            2\n",
    )
    # The same for a checkpoint that commits overlap: its first anchor can
    # reach the disk before its pages.
    replace(
        root,
        "noflightsync",
        "storage/flight.rs",
        "            Step::DataBarrier => {\n"
        "                d.sync_contents(FileId::Data)?;\n",
        "            Step::DataBarrier => {\n",
    )
    # Such a checkpoint ends, and lets the log and the replaced pages be
    # reused, while neither of its anchors is known to be durable.
    for step in ("FirstBarrier", "SecondBarrier"):
        replace(
            root,
            "noflightanchor",
            "storage/flight.rs",
            f"            Step::{step} => {{\n"
            "                d.sync_contents(FileId::Data)?;\n",
            f"            Step::{step} => {{\n",
        )
    # Commits write over log frames that the older anchor still needs.
    replace(
        root,
        "nowrapbound",
        "storage/log.rs",
        "self.wrap.map_or(file, |wrap| wrap.bound)",
        "self.wrap.map_or(file, |wrap| file.max(wrap.bound))",
    )


if __name__ == "__main__":
    main()
