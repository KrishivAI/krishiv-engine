# SPDX-License-Identifier: Apache-2.0
"""A few containers on one machine with CPU, memory, file and disk limits, and faults. Standard library and Docker only.

    with Cluster("demo", data=folder) as c:
        a = c.node("a", ["/bin/prog"], cpus=2, memory="2g", mounts=[(binary, "/bin/prog")], tmpfs={"/spill": "64m"})
        b = c.node("b", ["/bin/prog"], mounts=[(binary, "/bin/prog")], clock=-30)
        c.net(a, "delay 50ms"); c.partition(a, b); c.pause(b); c.unpause(b); c.fill(a, "/spill"); c.set_clock(b, 7200)
        c.kill(b); c.restart(b)

Every container and network of a run carries the label `krishiv.e2.run=<run>`, and only those are ever removed. A node
is two containers: the holder owns the network (address and netem rules) and has the right to change it, and the node
joins that network without the right. So the rules are there before the program starts, and stay when only the program
dies. See README.md for the limits of each fault.
"""

import contextlib
import hashlib
import itertools
import json
import os
import pathlib
import re
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field

LABEL = "krishiv.e2.run"
DOCKERFILE = pathlib.Path(__file__).with_name("node.Dockerfile")
FAKETIME = "/usr/lib/libfaketimeMT.so.1"
# prio has at most 16 bands; the first takes everything without a rule of its own.
MAX_PEER_RULES = 15


def docker(*args: object, stdin: str | None = None, check: bool = True, timeout: float | None = None) -> str:
    p = subprocess.run(["docker", *map(str, args)], input=stdin, text=True, capture_output=True, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f"docker {' '.join(map(str, args))}: {p.stderr.strip()}")
    return p.stdout.strip()


def size_bytes(size: str) -> int:
    """`512m`, `2g`, `100k` or plain bytes, as Docker reads them."""
    m = re.fullmatch(r"(\d+)([kmg]?)b?", size.lower())
    if not m:
        raise ValueError(f"not a size: {size!r}")
    return int(m[1]) << {"": 0, "k": 10, "m": 20, "g": 30}[m[2]]


def disk_of(path: pathlib.Path) -> str:
    """The block device whose speed limits `path`. The kernel limits whole disks, so a partition gives its disk."""
    dev = path.stat().st_dev
    entry = pathlib.Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}")
    if not entry.exists():
        raise ValueError(
            f"{path} is on no block device of its own (tmpfs, btrfs, network): its speed cannot be limited"
        )
    entry = entry.resolve()
    return f"/dev/{(entry.parent if (entry / 'partition').exists() else entry).name}"


def image() -> str:
    """The tag of the node image, built when this version of the Dockerfile has not been built yet."""
    text = DOCKERFILE.read_text()
    tag = f"krishiv-e2-node:{hashlib.sha256(text.encode()).hexdigest()[:12]}"
    if not docker("images", "-q", tag):
        docker("build", "-q", "-t", tag, "-", stdin=text)
    return tag


def remove_run(run: str) -> None:
    """Removes the containers and the network of one run, also of one whose script was killed."""
    label = f"label={LABEL}={run}"
    for _ in range(60):
        containers = docker("ps", "-aq", "--filter", label).split()
        networks = docker("network", "ls", "-q", "--filter", label).split()
        if not containers and not networks:
            return
        # Without `check`: under load a container can go away, or still be starting, between the two commands.
        if containers:
            docker("rm", "-f", *containers, check=False)
        if networks:
            docker("network", "rm", *networks, check=False)
        time.sleep(0.2)
    raise RuntimeError(f"{run}: containers or the network are left after 60 tries")


@dataclass(frozen=True)
class Exit:
    code: int
    # The kernel killed a process of the container because the memory limit was reached.
    oom: bool


@dataclass(eq=False)
class Node:
    short: str
    name: str
    ip: str
    command: Sequence[str]
    cpus: float
    memory: str
    nofile: int
    mounts: list[tuple[object, str, str]]
    env: dict[str, str]
    log: pathlib.Path | None
    # Path in the container -> size: small disks that can be filled.
    tmpfs: Mapping[str, str]
    # Bytes per second of the disk under /data, as Docker writes them ("8mb"). None: no limit. Read at each start.
    disk_read: str | None
    disk_write: str | None
    clock_dir: pathlib.Path | None
    rules: "dict[Node | None, str]" = field(default_factory=dict)
    bands: "dict[Node, int]" = field(default_factory=dict)
    handles: Iterator[int] = field(default_factory=lambda: itertools.count(16))
    holder_up: bool = False
    running: bool = False
    # How the last process ended.
    exit: Exit | None = None

    @property
    def holder(self) -> str:
        return f"{self.name}-net"


class Cluster:
    def __init__(self, name: str, data: str | os.PathLike[str], subnet: str = "10.213.77") -> None:
        """`data` keeps each node's /data over restarts. It must be on a real disk for `disk_read` and `disk_write`."""
        self.name = f"krishiv-e2-{name}-{os.getpid()}"
        self.data = pathlib.Path(data).resolve()
        self.subnet = subnet
        self.nodes: list[Node] = []
        self.events: list[dict[str, object]] = []
        self.start = time.monotonic()
        self.image = ""

    def __enter__(self) -> "Cluster":
        self.image = image()
        docker("network", "create", "--label", f"{LABEL}={self.name}", "--subnet", f"{self.subnet}.0/24", self.name)
        return self

    def __exit__(self, *_: object) -> None:
        for n in self.nodes:
            if n.running and n.log:
                with contextlib.suppress(RuntimeError):
                    self._save_log(n)
        remove_run(self.name)

    def event(self, what: str, node: Node, detail: str = "") -> None:
        """Every fault is kept with the time its call returned. Do not use it for anything finer than 0.1 s."""
        s = round(time.monotonic() - self.start, 4)
        self.events.append({"s": s, "what": what, "node": node.short, "detail": detail})

    def save_events(self, path: str | os.PathLike[str]) -> None:
        pathlib.Path(path).write_text("".join(json.dumps(e) + "\n" for e in self.events))

    # Nodes

    def node(
        self,
        short: str,
        command: Sequence[str],
        *,
        cpus: float = 1,
        memory: str = "512m",
        nofile: int = 1024,
        mounts: Sequence[tuple[object, str]] = (),
        env: Mapping[str, str] | None = None,
        log: str | os.PathLike[str] | None = None,
        tmpfs: Mapping[str, str] | None = None,
        disk_read: str | None = None,
        disk_write: str | None = None,
        clock: float | None = None,
    ) -> Node:
        """Starts a node. `mounts` are read-only; /data is its own writable folder.

        `clock` is the offset of its wall clock in seconds; None leaves libfaketime out and `set_clock` unusable.
        """
        folder = self.data / short
        folder.mkdir(parents=True, exist_ok=True)
        n = Node(
            short=short,
            name=f"{self.name}-{short}",
            ip=f"{self.subnet}.{10 + len(self.nodes)}",
            command=command,
            cpus=cpus,
            memory=memory,
            nofile=nofile,
            mounts=[*((s, t, "ro") for s, t in mounts), (folder, "/data", "rw")],
            env=dict(env or {}),
            log=pathlib.Path(log) if log else None,
            tmpfs=dict(tmpfs or {}),
            disk_read=disk_read,
            disk_write=disk_write,
            clock_dir=None,
        )
        if clock is not None:
            n.clock_dir = self.data / f"{short}.clock"
            n.clock_dir.mkdir(exist_ok=True)
            self._write_clock(n, clock)
            n.mounts.append((n.clock_dir, "/run/clock", "ro"))
            n.env |= {
                "LD_PRELOAD": FAKETIME,
                "FAKETIME_TIMESTAMP_FILE": "/run/clock/offset",
                "FAKETIME_NO_CACHE": "1",  # else a change is seen up to 10 s late
                "FAKETIME_DONT_FAKE_MONOTONIC": "1",  # as on a real host, only the wall clock is wrong
            }
        self.nodes.append(n)
        self._run(n)
        return n

    def _run(self, n: Node) -> None:
        if not n.holder_up:
            self._start_holder(n)
        # The pages of a tmpfs count as the container's memory, so its size comes on top of the program's limit.
        memory = size_bytes(n.memory) + sum(size_bytes(s) for s in n.tmpfs.values())
        args: list[object] = ["run", "-d", "--name", n.name, "--label", f"{LABEL}={self.name}"]
        args += ["--network", f"container:{n.holder}", "--cpus", n.cpus, "--memory", memory, "--memory-swap", memory]
        args += ["--ulimit", f"nofile={n.nofile}:{n.nofile}", "--user", f"{os.getuid()}:{os.getgid()}"]
        for source, target, mode in n.mounts:
            args += ["-v", f"{source}:{target}:{mode}"]
        for k, v in n.env.items():
            args += ["-e", f"{k}={v}"]
        for path, size in n.tmpfs.items():
            args += ["--tmpfs", f"{path}:size={size_bytes(size)},mode=1777"]
        if n.disk_read:
            args += ["--device-read-bps", f"{disk_of(self.data)}:{n.disk_read}"]
        if n.disk_write:
            args += ["--device-write-bps", f"{disk_of(self.data)}:{n.disk_write}"]
        docker(*args, "--entrypoint", n.command[0], self.image, *n.command[1:])
        n.running, n.exit = True, None
        if n.clock_dir:
            self._check_clock(n)

    def _ended(self, n: Node) -> Exit:
        """Reads how the process ended, keeps its output, and removes its container. The holder stays."""
        code, oom = docker("inspect", "-f", "{{.State.ExitCode}} {{.State.OOMKilled}}", n.name).split()
        self._save_log(n)
        docker("rm", "-f", n.name)
        n.running, n.exit = False, Exit(int(code), oom == "true")
        return n.exit

    def _save_log(self, n: Node) -> None:
        if n.log:
            with n.log.open("a") as out:
                subprocess.run(["docker", "logs", n.name], stdout=out, stderr=subprocess.STDOUT, check=True)

    def wait(self, n: Node, timeout: float = 60) -> Exit:
        """Waits for a node that ends by itself. `restart` starts it again."""
        docker("wait", n.name, timeout=timeout)
        return self._ended(n)

    def exec(self, n: Node, *command: str) -> str:
        return docker("exec", n.name, *command)

    def cgroup(self, n: Node, file: str) -> str:
        return self.exec(n, "cat", f"/sys/fs/cgroup/{file}")

    # Process and host faults

    def kill(self, n: Node) -> None:
        """The host dies: SIGKILL, and nothing leaves the node any more, so its peers see silence, not a close."""
        docker("exec", n.holder, "tc", "qdisc", "replace", "dev", "eth0", "root", "netem", "loss", "100%")
        docker("kill", n.name)
        docker("wait", n.name)
        self.event("kill", n)
        self._ended(n)
        docker("rm", "-f", n.holder)
        n.holder_up = False
        n.bands.clear()

    def crash(self, n: Node) -> None:
        """Only the process dies: SIGKILL, the host lives, so the kernel closes its connections and refuses new ones."""
        docker("kill", n.name)
        docker("wait", n.name)
        self.event("crash", n)
        self._ended(n)

    def restart(self, n: Node) -> None:
        """The same command again with the same name, address, limits, rules, clock and /data. A tmpfs starts empty."""
        self._run(n)
        self.event("restart", n, f"disk read {n.disk_read}, write {n.disk_write}")

    def pause(self, n: Node) -> None:
        """Freezes every process while connections stay open: a long stall, or a leader that wakes up late."""
        docker("pause", n.name)
        self.event("pause", n)

    def unpause(self, n: Node) -> None:
        docker("unpause", n.name)
        self.event("unpause", n)

    # Disk

    def fill(self, n: Node, path: str) -> None:
        """Fills a tmpfs of the node to the last byte, in the file `.fill`. Never the machine's own disk."""
        if path not in n.tmpfs:
            raise ValueError(f"{path} is no tmpfs of {n.short}: filling it would fill this machine's disk")
        self.exec(n, "sh", "-c", 'cat /dev/zero > "$1/.fill" 2>/dev/null; true', "sh", path)
        free = self.exec(n, "df", "-B1", "--output=avail", path).split()[-1]
        if free != "0":
            raise RuntimeError(f"{path} of {n.short} still has {free} bytes")
        self.event("fill", n, path)

    def unfill(self, n: Node, path: str) -> None:
        self.exec(n, "rm", "-f", f"{path}/.fill")
        self.event("unfill", n, path)

    # Clock

    def set_clock(self, n: Node, offset: float) -> None:
        """Moves the wall clock of a running node to `offset` seconds from the true time, in one step."""
        self._write_clock(n, offset)
        self.event("clock", n, f"{offset:+} s")

    def _write_clock(self, n: Node, offset: float) -> None:
        if n.clock_dir is None:
            raise ValueError(f"{n.short} was started without `clock`")
        new = n.clock_dir / "offset.new"
        new.write_text(f"{offset:+}\n")
        new.replace(n.clock_dir / "offset")  # a reader sees the old or the new offset, never half of one

    def _check_clock(self, n: Node) -> None:
        """The loader ignores LD_PRELOAD for a static program, whose clock would silently stay right."""
        for _ in range(50):
            if "libfaketime" in docker("exec", n.name, "cat", "/proc/1/maps", check=False):
                return
            time.sleep(0.1)
        raise RuntimeError(f"{n.short}: libfaketime is not in the program (static, or ended at once): no clock fault")

    # Network

    def net(self, n: Node, spec: str | None, peer: Node | None = None) -> None:
        """Applies a netem rule ("delay 50ms 5ms", "loss 100%", "rate 10mbit") to what n sends; None takes it away.

        With `peer` only to what it sends to that node, and then instead of the rule for everybody. The other rules
        of the node stay as they are, without a gap. A new rule for the same target replaces the old one in one step;
        packets the old one was still delaying are lost. On a dead node the rule counts from its restart.
        """
        if peer is not None and spec and peer not in n.rules and len(n.rules.keys() - {None}) >= MAX_PEER_RULES:
            raise ValueError(f"at most {MAX_PEER_RULES} peers with their own rule")
        n.rules.pop(peer, None)
        if spec:
            n.rules[peer] = spec
        if n.holder_up:
            self._tc(n, self._rule(n, spec, peer))
        self.event("net", n, f"to {peer.short if peer else 'all'}: {spec}")

    def partition(self, a: Node, b: Node, on: bool = True) -> None:
        """Drops everything between a and b, both ways. The second direction follows the first by about 0.1 s."""
        self.net(a, "loss 100%" if on else None, b)
        self.net(b, "loss 100%" if on else None, a)

    def _start_holder(self, n: Node) -> None:
        n.bands.clear()
        mac = "02:42:" + ":".join(f"{int(x):02x}" for x in n.ip.split("."))  # the same after a restart, as the address
        args = ["run", "-d", "--name", n.holder, "--label", f"{LABEL}={self.name}", "--hostname", n.short]
        args += ["--network", self.name, "--ip", n.ip, "--mac-address", mac, "--cap-add", "NET_ADMIN"]
        docker(*args, self.image, "sleep", "infinity")
        n.holder_up = True
        lines = [f"qdisc add dev eth0 root handle 1: prio bands {MAX_PEER_RULES + 1} priomap {' '.join(['0'] * 16)}"]
        lines += self._rule(n, n.rules.get(None), None)
        for peer, spec in n.rules.items():
            if peer:
                lines += self._rule(n, spec, peer)
        self._tc(n, lines)

    def _rule(self, n: Node, spec: str | None, peer: Node | None) -> list[str]:
        """The tc lines for one rule. A queue gets a new handle each time, so tc puts a new one in place of the old.

        The default queue of 1,000 packets would drop traffic at high rates, a loss nobody asked for.
        """
        queue = f"handle {next(n.handles):x}: " + (f"netem limit 100000 {spec}" if spec else "pfifo limit 100000")
        if peer is None:
            return [f"qdisc replace dev eth0 parent 1:1 {queue}"]
        if spec is None:
            # The queue stays, so that what it still delays arrives.
            band = n.bands.pop(peer, None)
            return [f"filter del dev eth0 parent 1: protocol ip prio {band}"] if band else []
        lines: list[str] = []
        band = n.bands.get(peer)
        if band is None:
            band = next(b for b in range(2, MAX_PEER_RULES + 2) if b not in n.bands.values())
            n.bands[peer] = band
            match = f"u32 match ip dst {peer.ip}/32 flowid 1:{band:x}"
            lines = [f"filter add dev eth0 parent 1: protocol ip prio {band} {match}"]
        return [f"qdisc replace dev eth0 parent 1:{band:x} {queue}", *lines]

    def _tc(self, n: Node, lines: list[str]) -> None:
        if lines:
            docker("exec", "-i", n.holder, "tc", "-batch", "-", stdin="\n".join(lines) + "\n")


def main() -> int:
    if len(sys.argv) == 3 and sys.argv[1] == "clean":
        remove_run(sys.argv[2])
        return 0
    if sys.argv[1:] == ["list"]:
        print(
            "\n".join(
                sorted(
                    set(
                        docker(
                            "ps", "-a", "--filter", f"label={LABEL}", "--format", f'{{{{.Label "{LABEL}"}}}}'
                        ).split()
                    )
                )
            )
        )
        return 0
    print("usage: cluster.py list | clean RUN", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
