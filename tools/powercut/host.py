#!/usr/bin/env python3
"""Host half of the Alder power-cut rig.

Usage: host.py WORK VARIANT FILESYSTEM CASE STEPS LOG_LIMIT_KIB CONFIG_JSON

A writeback NBD disk on a local Unix socket, owned by this process, with a
complete ordered log of writes, flushes and application markers. QEMU runs
without a network, under TCG unless ACCEL names another accelerator. Nothing
here opens a host block device.

Crash model. A flush makes durable every write that had been answered before
the flush arrived. Answers are sent per batch of received requests, so a write
racing with a flush is not covered. At a cut:

- lost: every write not covered by a completed flush is gone;
- all: every write received up to the cut is kept, in order;
- rand: each uncovered write, or piece of it, is kept or dropped at random;
- one: every uncovered write is kept except one, which is dropped or torn;
- only: exactly one uncovered write reaches the disk.

A mount failure happens before Alder runs. It is counted on its own.
No FUA, discard or write-zeroes is offered, so the guest must use flushes.
"""

from __future__ import annotations

import bisect
import collections
import json
import os
import random
import re
import select
import signal
import socket
import struct
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from typing import Any, NamedTuple

P = 4096
ZERO = bytes(P)

# A sparse disk image: page number to page contents. Absent pages are zero.
Image = dict[int, bytes]
# ("W", offset, data), ("F", events covered) or ("M", marker text).
Event = tuple[Any, ...]
# One NBD request: type, handle, offset, length and the data of a write.
Request = tuple[int, int, int, int, bytes | None]
# Sorted (event index, highest transaction number so far).
Marks = list[tuple[int, int]]

# Set once by main() from the command line.
SIZE = 0
FS = ""
# The filesystems whose disk starts with an ext4 superblock.
ON_EXT4 = ("ext4", "overlay")
TEAR_SUPER = False
TEAR = 512


def put(img: Image, off: int, data: bytes) -> None:
    """Write `data` at byte offset `off`."""
    i, n = 0, len(data)
    while i < n:
        p, o = divmod(off + i, P)
        k = min(P - o, n - i)
        if k == P:
            img[p] = data[i:i + P]
        else:
            b = bytearray(img.get(p, ZERO))
            b[o:o + k] = data[i:i + k]
            img[p] = bytes(b)
        i += k


def get(img: Image, off: int, n: int) -> bytes:
    """Read `n` bytes at byte offset `off`."""
    out, end = [], off + n
    while off < end:
        p, o = divmod(off, P)
        k = min(P - o, end - off)
        out.append(img.get(p, ZERO)[o:o + k])
        off += k
    return b"".join(out)


def load(path: str) -> tuple[Image, int]:
    """Read a sparse image file. Returns its non-zero pages and its size."""
    img: Image = {}
    size = os.path.getsize(path)
    with open(path, "rb") as f:
        at = 0
        while at < size:
            try:
                at = os.lseek(f.fileno(), at, os.SEEK_DATA)
            except OSError:
                break
            end = os.lseek(f.fileno(), at, os.SEEK_HOLE)
            at -= at % P
            while at < end:
                f.seek(at)
                b = f.read(P)
                if b != ZERO:
                    img[at // P] = b.ljust(P, b"\0")
                at += P
    return img, size


def torn_super(img: Image) -> bool:
    """True if the ext4 superblock (1 KiB at byte 1024) fails its CRC32C."""
    b, c = get(img, 1024, 1024), 0xFFFFFFFF
    for x in b[:1020]:
        c ^= x
        for _ in range(8):
            c = c >> 1 ^ (0x82F63B78 if c & 1 else 0)
    return b[56:58] == b"\x53\xef" and c != struct.unpack("<I", b[1020:])[0]


class Conn:
    """The server side of one NBD connection, after the handshake."""

    def __init__(self, s: socket.socket, size: int) -> None:
        self.s, self.size, self.buf = s, size, bytearray()
        self.shake()

    def need(self, n: int) -> bytes:
        """Receive exactly `n` bytes."""
        while len(self.buf) < n:
            b = self.s.recv(1 << 16)
            if not b:
                raise EOFError
            self.buf += b
        r = bytes(self.buf[:n])
        del self.buf[:n]
        return r

    def shake(self) -> None:
        """Negotiate a fixed-size export that supports flushes and nothing else."""
        self.s.sendall(b"NBDMAGICIHAVEOPT" + struct.pack(">H", 3))
        self.need(4)
        while True:
            _, opt, n = struct.unpack(">8sII", self.need(16))
            self.need(n)

            def rep(kind: int, data: bytes = b"", opt: int = opt) -> None:
                head = struct.pack(">QIII", 0x3E889045565A9, opt, kind, len(data))
                self.s.sendall(head + data)

            if opt == 7:  # GO. Flags: has-flags | send-flush. Deliberately no FUA.
                rep(3, struct.pack(">HQH", 0, self.size, 1 | 4))
                rep(3, struct.pack(">HIII", 3, 512, 4096, 32 << 20))
                rep(1)
                return
            if opt == 2:
                rep(1)
                raise EOFError
            rep(0x80000001)

    def requests(self) -> list[Request]:
        """Remove and return every complete request in the receive buffer."""
        b, out = self.buf, []
        while len(b) >= 28:
            magic, fl, typ, h, off, n = struct.unpack(">IHHQQI", b[:28])
            assert magic == 0x25609513 and fl == 0, (hex(magic), fl)
            if typ == 1:
                if len(b) < 28 + n:
                    break
                data = bytes(b[28:28 + n])
                del b[:28 + n]
            else:
                data = None
                del b[:28]
            out.append((typ, h, off, n, data))
        return out


class Vm:
    """One QEMU process. `events` is the ordered log of the disk under test.

    The first disk holds the filesystem. The second is a mailbox: the guest
    writes markers at offset 0 and reads the host's reply from the next page.
    """

    def __init__(
        self, work: str, variant: str, fs: str, mode: str, img: Image, size: int, opts: str
    ) -> None:
        self.img, self.size = img, size
        self.events: list[Event] = []
        self.reply = b""
        self.file = bytearray()
        self.dead = False
        self.delay = 0.0
        listeners = []
        for n in "ab":
            p = f"{work}/{fs}-{n}.sock"
            if os.path.exists(p):
                os.unlink(p)
            listener = socket.socket(socket.AF_UNIX)
            listener.bind(p)
            listener.listen(1)
            listener.settimeout(60)
            listeners.append(listener)
        kernel = os.environ["K"]
        cmd = [
            "nice", "-n", "15", "qemu-system-x86_64",
            "-accel", os.environ.get("ACCEL", "tcg,thread=multi"),
            "-cpu", "max", "-smp", "2", "-m", "1024", "-nographic", "-no-reboot",
            "-nic", "none",
            "-kernel", f"{work}/pkg/linux-image-{kernel}/boot/vmlinuz-{kernel}",
            "-initrd", f"{work}/initrd-{variant}.gz",
            "-append", f"console=ttyS0 quiet panic=-1 F={fs} mode={mode} {opts}",
        ]
        for n in "ab":
            cmd += [
                "-blockdev",
                f"driver=nbd,node-name={n},server.type=unix,server.path={work}/{fs}-{n}.sock,"
                "cache.direct=on,cache.no-flush=off",
                "-device",
                f"virtio-blk-pci,drive={n},write-cache=on,discard=off,write-zeroes=off",
            ]
        self.con = open(f"{work}/logs/console-{variant}-{fs}-{mode}.log", "ab")
        self.q = subprocess.Popen(
            cmd, stdin=subprocess.DEVNULL, stdout=self.con, stderr=self.con
        )
        try:
            self.c = []
            for listener, sz in zip(listeners, (size, 16 << 20)):
                s, _ = listener.accept()
                self.c.append(Conn(s, sz))
        except Exception:
            self.kill()
            raise
        for listener in listeners:
            listener.close()

    def kill(self) -> None:
        """Power cut: SIGKILL, so neither guest nor QEMU can flush anything."""
        self.dead = True
        self.q.send_signal(signal.SIGKILL)
        self.q.wait()

    def serve(
        self,
        on_marker: Callable[[str], None],
        cut_after: int | None = None,
        limit: float = 3600,
    ) -> None:
        """Answer requests until the guest stops or is cut."""
        end = time.time() + limit
        while not self.dead:
            ready, _, _ = select.select([c.s for c in self.c], [], [], 5)
            if time.time() > end:
                self.kill()
                raise TimeoutError("guest")
            covered = len(self.events)
            out = []
            for c in self.c:
                if c.s not in ready:
                    continue
                try:
                    b = c.s.recv(1 << 20)
                except ConnectionError:
                    b = b""
                if not b:  # The guest stopped by itself.
                    self.kill()
                    return
                c.buf += b
                for typ, h, off, n, data in c.requests():
                    if typ == 2:  # Disconnect.
                        continue
                    r = b""
                    if c is self.c[0]:
                        if typ == 0:
                            r = get(self.img, off, n)
                        elif typ == 1:
                            put(self.img, off, data)
                            self.events.append(("W", off, data))
                        elif typ == 3:
                            self.events.append(("F", covered))
                            time.sleep(self.delay)
                        else:
                            raise ValueError(typ)
                    elif typ == 0:
                        page = self.reply.ljust(P, b"\0") if off == P else b""
                        r = page.ljust(n, b"\0")[:n]
                    elif typ == 1:
                        if off == 0:
                            t = data.split(b"\0")[0].decode(errors="replace")
                            self.events.append(("M", t))
                            on_marker(t)
                            if self.dead:
                                return
                        else:
                            at = off - 65536
                            if len(self.file) < at + n:
                                self.file.extend(bytes(at + n - len(self.file)))
                            self.file[at:at + n] = data
                    out.append((c, struct.pack(">IIQ", 0x67446698, 0, h) + r))
                    if cut_after and len(self.events) >= cut_after:
                        self.kill()  # The unanswered batch dies too.
                        return
            for c, r in out:
                c.s.sendall(r)


class Log:
    """A recorded history. Positions are event indexes."""

    def __init__(self, ev: list[Event]) -> None:
        self.ev = ev
        self.F = [(i, e[1]) for i, e in enumerate(ev) if e[0] == "F"]
        self.W = [i for i, e in enumerate(ev) if e[0] == "W"]
        self.ack: Marks = []
        self.start: Marks = []
        self.weak: Marks = []
        self.created: int | None = None
        # A group may acknowledge its members in any order. History is always a
        # prefix, so the highest acknowledged position covers the lower ones.
        for i, e in enumerate(ev):
            if e[0] != "M":
                continue
            w = e[1].split()
            if w[0] in "ASW":
                marks = dict(A=self.ack, S=self.start, W=self.weak)[w[0]]
                marks.append((i, max(int(w[1]), marks[-1][1] if marks else 0)))
            if w[0] == "C":
                self.created = i

    @staticmethod
    def upto(marks: Marks, p: int) -> int:
        """The highest transaction marked before event `p`."""
        k = bisect.bisect_left(marks, (p, -1))
        return marks[k - 1][1] if k else 0


class Job(NamedTuple):
    """One crash image and what a correct recovery of it may contain."""

    name: str
    img: Image
    # Oldest and newest journal prefix that may legally be recovered.
    low: int
    high: int
    made: bool
    epoch: int
    hist: list[str] | None
    weak: int
    policy: str


def epochs(log: Log) -> Iterator[tuple[int, int, int]]:
    """Yield (first, end, covered) for each interval between flushes.

    For cuts in (first, end] exactly the writes before `covered` are durable.
    """
    prev, cov = 0, 0
    for i, c in log.F + [(len(log.ev), None)]:
        yield prev, i, cov
        if c is not None:
            prev, cov = i, max(cov, c)


def subset(
    img: Image, ev: list[Event], a: int, b: int, rng: random.Random, keep: float
) -> Image:
    """Apply each write in events [a, b), or each piece of it, with probability `keep`."""
    img = dict(img)
    for i in range(a, b):
        if ev[i][0] != "W":
            continue
        _, off, data = ev[i]
        # ext4 overwrites its checksummed 1 KiB superblock in place and relies
        # on that being atomic. Tearing it makes ext4 itself unmountable.
        whole = FS in ON_EXT4 and not TEAR_SUPER and off < 2048 and off + len(data) > 1024
        if keep >= 1 or whole or rng.random() < 0.5:  # Whole request or nothing.
            if rng.random() < keep:
                put(img, off, data)
        else:  # Torn at sector boundaries.
            for o in range(0, len(data), TEAR):
                if rng.random() < keep:
                    put(img, off + o, data[o:o + TEAR])
    return img


def jobs(
    log: Log,
    base: Image,
    rng: random.Random,
    tag: str,
    plan: dict[str, float],
    low0: int = 0,
    hist: list[str] | None = None,
    made: bool = False,
    high0: int = 0,
) -> Iterator[Job]:
    """Yield crash images of a history.

    `plan` maps each of lost, all, rand, one and only to the expected number
    of images per interval between flushes.
    """
    dur, done = dict(base), 0
    ev = log.ev

    def bounds(p: int, q: int) -> dict[str, Any]:
        return dict(
            low=max(low0, log.upto(log.ack, p)),
            high=max(high0, log.upto(log.start, q)),
            made=made or (log.created is not None and log.created < p),
            weak=log.upto(log.weak, p),
        )

    for n, (first, end, cov) in enumerate(epochs(log)):
        if cov > done:
            for i in range(done, cov):
                if ev[i][0] == "W":
                    put(dur, ev[i][1], ev[i][2])
            done = cov

        def mk(pol: str, img: Image, b: dict[str, Any], where: str = f"{n}:{first}-{end}") -> Job:
            return Job(f"{tag}/{where}:{pol}", img, epoch=0, hist=hist, policy=pol, **b)

        pend = [i for i in range(cov, end) if ev[i][0] == "W"]
        # One image, judged at the last cut of the interval for acknowledgements
        # and at the first for transactions which had not started yet.
        if rng.random() < plan.get("lost", 0):
            yield mk("lost", dict(dur), bounds(end, first + 1))
        if pend and rng.random() < plan.get("all", 0):
            yield mk("all", subset(dur, ev, cov, end, rng, 1), bounds(end, end))
        k = plan.get("rand", 0)
        for _ in range(int(k) + (rng.random() < k % 1)):
            if not pend:
                break
            if rng.random() < 0.5:
                p = end
            else:
                p = rng.randint(max(first + 1, min(pend[0] + 1, end)), end)
            keep = rng.choice((0.15, 0.5, 0.85))
            yield mk("rand", subset(dur, ev, cov, p, rng, keep), bounds(p, p))
        for pol in ("one", "only"):
            k = plan.get(pol, 0)
            for _ in range(int(k) + (rng.random() < k % 1)):
                if len(pend) > 1:
                    yield mk(pol, single(dur, ev, pend, rng, pol), bounds(end, end))


def single(img: Image, ev: list[Event], pend: list[int], rng: random.Random, pol: str) -> Image:
    """Keep every pending write but one (`one`), or only that one (`only`)."""
    img, x, tear = dict(img), rng.choice(pend), rng.random() < 0.4
    for i in pend:
        _, off, data = ev[i]
        if (i == x) == (pol == "only"):
            put(img, off, data)
        elif i == x and tear and not (FS in ON_EXT4 and off < 2048):
            for o in range(0, len(data), TEAR):
                if rng.random() < 0.5:
                    put(img, off + o, data[o:o + TEAR])
    return img


def check(
    work: str,
    variant: str,
    fs: str,
    opts: str,
    source: Iterator[Job],
    rng: random.Random,
    name: str,
    nest: dict[str, float],
) -> dict[str, Any]:
    """Run every job in one guest and return the campaign's result.

    Jobs with an epoch are themselves recorded, and cut again during mount,
    recovery and the new commits.
    """
    queue: collections.deque[Job] = collections.deque()
    res: collections.Counter[str] = collections.Counter()
    bad: list[tuple[str, str]] = []
    fsbad: list[tuple[str, str]] = []
    cur: list[Job | None] = [None]
    uid = [0]
    t0 = time.time()
    st: dict[str, Any] = {}
    state: collections.Counter[str] = collections.Counter()
    parents: collections.Counter[str] = collections.Counter()
    children: collections.Counter[str] = collections.Counter()

    def finish() -> None:
        j = cur[0]
        if j is None:
            return
        depth = j.name.count(">") + 1
        key = f"depth{depth}.{j.policy}"
        res[key] += 1
        if st["v"]:
            state[st["v"]] += 1
        if st["err"] and st["err"].startswith("BAD mount"):
            res[key + ".filesystem_unmountable"] += 1
            fsbad.append((j.name, st["err"]))
        elif st["err"]:
            res[key + ".FAIL"] += 1
            bad.append((j.name, st["err"]))
        if st["r"] is not None:
            if j.weak > st["r"]:
                res["weak_commit_lost(allowed)"] += 1
            if st["r"] > j.low:
                res["unacknowledged_kept(allowed)"] += 1
        if j.epoch and st["r"] is not None and not st["err"]:
            r, log = st["r"], Log(vm.events)
            after = st["hist"] + [f"{1001 + i}.{j.epoch}" for i in range(3)]
            plan = dict(lost=1, rand=1.5, one=1)
            kids = list(
                jobs(log, j.img, rng, j.name + ">", plan, low0=r, high0=r, hist=after, made=True)
            )
            res["recovery_histories"] += 1
            res["recovery_flushes"] += len(log.F)
            rng.shuffle(kids)
            parents[st["v"]] += 1
            children[st["v"]] += len(kids[:nest["kids"]])
            for i, k in enumerate(kids[:nest["kids"]]):
                deep = depth < nest["depth"] and i < 2
                queue.append(k._replace(epoch=depth + 1 if deep else 0))
        cur[0] = None

    def marker(t: str) -> None:
        w = t.split(" ", 2)
        j = cur[0]
        if w[0] == "NEXT":
            finish()
            j = queue.popleft() if queue else next(source, None)
            if j is None:
                vm.reply = b"STOP"
                vm.kill()
                return
            if not j.epoch and ">" not in j.name and rng.random() < nest["p"]:
                j = j._replace(epoch=1)
            uid[0] += 1
            vm.img = dict(j.img)
            put(vm.img, vm.size - P, f"image {uid[0]} ".encode().ljust(P, b"\0"))
            vm.events = []
            cur[0] = j
            st.clear()
            st.update(err=None, r=None, hist=None, seen=False, v=None)
            vm.reply = f"JOB {uid[0]} {j.epoch} {vm.size}".encode()
            if uid[0] % 200 == 0:
                elapsed = time.time() - t0
                print(f"    {uid[0]} images, {len(bad)} failures, {elapsed:.0f}s", flush=True)
        elif w[0] == "OPEN":
            r, h = int(w[1]), w[2].split(",") if len(w) > 2 and w[2] else []
            st.update(r=r, hist=h, seen=True)
            want = j.hist[:r]
            if r < j.low:
                st["err"] = f"LOST ACKNOWLEDGED: recovered {r}, acknowledged {j.low}"
            elif r > j.high:
                st["err"] = f"recovered {r}, only {j.high} started"
            elif h != want or len(h) != r:
                st["err"] = "wrong history"
        elif w[0] == "V":
            st["v"] = t[2:]
        elif w[0] in ("ABSENT", "NOSTORE"):
            st["seen"] = True
            res[w[0]] += 1
            if j.made:
                st["err"] = f"LOST ACKNOWLEDGED: database creation ({w[0]})"
        elif w[0] == "BAD":
            if "RIG" in t:
                vm.kill()
                raise SystemExit(t)
            if t.startswith("BAD mount") and FS in ON_EXT4:
                t += f" [superblock checksum valid: {not torn_super(j.img)}]"
            st["seen"] = True
            st["err"] = st["err"] or t
        elif w[0] == "DONE" and not st["seen"]:
            st["err"] = "no report"

    vm = Vm(work, variant, fs, "check", {}, SIZE, opts)
    try:
        vm.serve(marker, limit=7200)
    finally:
        if not vm.dead:
            vm.kill()
    if cur[0] is not None or vm.reply != b"STOP":
        raise SystemExit(f"guest died during a check: {cur[0] and cur[0].name}")
    kinds = collections.Counter(re.sub(r"\d+", "N", e)[:110] for _, e in bad)
    return dict(
        name=name,
        images=uid[0],
        failures=len(bad),
        seconds=round(time.time() - t0),
        counts=dict(res),
        kinds=dict(kinds),
        first=bad[:12],
        recovery_parents=dict(parents),
        recovery_children=dict(children),
        witness_states=dict(state.most_common()),
        filesystem_unmountable=len(fsbad),
        fs_first=fsbad[:6],
    )


def record(
    work: str, variant: str, fs: str, opts: str, base: Image
) -> tuple[list[Event], list[str]]:
    """Run the scripted workload once. Returns its events and its commit order."""
    vm = Vm(work, variant, fs, "run", dict(base), SIZE, opts)

    def marker(t: str) -> None:
        if t == "END":
            vm.kill()
        if t.startswith("D "):
            vm.delay = int(t[2:]) / 1000

    try:
        vm.serve(marker, limit=300)
    finally:
        if not vm.dead:
            vm.kill()
    if vm.events[-1] != ("M", "END"):
        raise SystemExit(f"{variant} {fs}: workload did not finish")
    # Rename transactions to their commit positions, known from the receipts.
    seq = sorted(
        (int(e[1].split()[2]), e[1].split()[1])
        for e in vm.events
        if e[0] == "M" and e[1].startswith("R ")
    )
    pos = {t: i + 1 for i, (_, t) in enumerate(seq)}

    def fix(e: Event) -> Event:
        w = e[1].split() if e[0] == "M" else [""]
        return ("M", f"{w[0]} {pos[w[1]]}") if w[0] in ("S", "A", "W") else e

    return [fix(e) for e in vm.events], [f"{t}.0" for _, t in seq]


def steps(ev: list[Event]) -> list[dict[str, Any]]:
    """Summarise each scripted step.

    Counts flushes, writes and bytes until the step returned, and the frames
    it logged as [transactions, KiB].
    """
    out: list[dict[str, Any]] = []
    now = None
    for e in ev:
        w = e[1].split(" ", 2) if e[0] == "M" else [""]
        if w[0] == "O":
            now = dict(op=w[2], flushes=0, writes=0, bytes=0, frames=[])
            out.append(now)
        elif w[0] == "o":
            now = None
        elif w[0] == "G":
            out[int(w[1])]["frames"].append([int(x) for x in w[2].split()])
        elif now and e[0] == "F":
            now["flushes"] += 1
        elif now and e[0] == "W":
            now["writes"] += 1
            now["bytes"] += len(e[2])
    return out


def header_copies(img: Image) -> dict[str, list[int]]:
    """Device offsets of every block that starts with the magic of a file header.

    Alder keeps the two copies of each header 1 MiB apart within its file. This shows how far
    apart the filesystem placed them on the device.
    """
    magics = {b"ALDERDAT": "data", b"ALDERLOG": "log"}
    found: dict[str, list[int]] = {"data": [], "log": []}
    for page, block in sorted(img.items()):
        if (name := magics.get(block[:8])) is not None:
            found[name].append(page * P)
    return found


def main() -> None:
    """Record one case, then recover crash images of it."""
    global SIZE, FS, TEAR
    work, variant, fs, case, script, limit, config = sys.argv[1:8]
    cfg = json.loads(config)
    FS = fs
    TEAR = cfg.get("tear", 512)
    rng = random.Random(f"{fs}/{variant}/{case}/{cfg.get('seed', 1)}")
    base, SIZE = load(f"{work}/img/{fs}.img")
    SIZE += P  # The image tag, outside the filesystem.
    layout, table = cfg["layout"], cfg.get("map", 0)
    flush = cfg.get("flush", "both")
    opts = f"case={script} limit={limit} layout={layout} map={table} flush={flush}"
    label = f"{variant}-{fs}-{case}" + (f"-tear{TEAR}" if TEAR != 512 else "") + cfg.get("tag", "")
    ev, order = record(work, variant, fs, opts, base)
    if cfg.get("layout_only"):
        final = dict(base)
        for e in ev:
            if e[0] == "W":
                put(final, e[1], e[2])
        where = header_copies(final)
        with open(f"{work}/logs/layout-{label}.json", "w") as f:
            json.dump(where, f, indent=1)
        print(f"{label}: header copies at device offsets {json.dumps(where)}", flush=True)
        return
    if cfg.get("probe"):
        with open(f"{work}/logs/probe-{label}.json", "w") as f:
            json.dump(steps(ev), f, indent=1)
        print(f"{label}: probed", flush=True)
        return
    log = Log(ev)
    info = dict(events=len(ev), writes=len(log.W), flushes=len(log.F), transactions=len(order))

    def make() -> Iterator[Job]:
        return jobs(log, base, rng, label, cfg["plan"], hist=order)

    if cfg.get("cap"):  # An even random sample, without holding all images.
        s = rng.getstate()
        n = sum(1 for _ in make())
        rng.setstate(s)
        pick = set(random.Random(1).sample(range(n), min(n, cfg["cap"])))
        src: Iterator[Job] = (j for i, j in enumerate(make()) if i in pick)
    else:
        src = make()
    nest = cfg.get("nest", dict(p=0, kids=0, depth=0))
    r = check(work, variant, fs, opts, src, rng, label, nest)
    r.update(record=info, script=script, limit_kib=limit, steps=steps(ev), config=cfg)
    with open(f"{work}/logs/{label}.json", "w") as f:
        json.dump(r, f, indent=1)
    brief = ("images", "failures", "filesystem_unmountable", "seconds", "kinds")
    print(label, json.dumps({k: r[k] for k in brief}), flush=True)


if __name__ == "__main__":
    main()
