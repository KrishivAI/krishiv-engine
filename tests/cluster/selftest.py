# SPDX-License-Identifier: Apache-2.0
"""Checks that every limit and fault of cluster.py really takes effect: `python3 selftest.py [DATA_FOLDER]`.

One line per check, exit code 1 if one fails. Needs Docker, and a data folder on a real disk.
"""

import os
import pathlib
import shutil
import signal
import subprocess
import sys
import time

from cluster import LABEL, Cluster, Node, docker, remove_run

ECHO = """
import socket, threading
def tcp():
    t = socket.create_server(('0.0.0.0', 9998)); kept = []
    while True: kept.append(t.accept())
threading.Thread(target=tcp, daemon=True).start()
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(('0.0.0.0', 9999))
while True:
    d, a = s.recvfrom(100); s.sendto(d, a)
"""
RTT = """
import socket, sys, time
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.settimeout(0.25); got = []
for i in range(10):
    t = time.monotonic(); s.sendto(str(i).encode(), (sys.argv[1], 9999))
    try:
        while s.recv(100) != str(i).encode(): pass
        got.append(time.monotonic() - t)
    except OSError: pass
print(len(got), sorted(got)[len(got) // 2] * 1000 if got else -1)
"""
# Sends without a pause for argv[2] seconds, and prints how many packets it sent and how many came back.
FLOOD = """
import socket, sys, time
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.setblocking(False); sent = back = 0
end = time.monotonic() + float(sys.argv[2])
while time.monotonic() < end:
    try: s.sendto(b'x', (sys.argv[1], 9999)); sent += 1
    except OSError: pass
    try:
        while s.recv(100): back += 1
    except OSError: pass
print(sent, back)
"""
# Holds a connection and prints what happens to it within argv[2] seconds.
HOLD = """
import socket, sys
s = socket.create_connection((sys.argv[1], 9998)); print('connected', flush=True); s.settimeout(float(sys.argv[2]))
try: print('closed' if s.recv(1) == b'' else 'data')
except TimeoutError: print('silent')
except ConnectionError: print('closed')
"""
# Writes and reads 16 MiB past the page cache, and prints both speeds in MB/s.
DISK = """
import mmap, os, time
b = mmap.mmap(-1, 1 << 20)
def run(flags, op):
    f = os.open('/data/disk', flags | os.O_DIRECT, 0o600); t = time.monotonic()
    for _ in range(16): op(f)
    os.fsync(f); os.close(f)
    return 16 * 1.048576 / (time.monotonic() - t)
w = run(os.O_CREAT | os.O_WRONLY, lambda f: os.write(f, b)); r = run(os.O_RDONLY, lambda f: os.readv(f, [b]))
os.unlink('/data/disk'); print(w, r)
"""
FULL = """
import os
try:
    with open('/spill/x', 'wb', 0) as f: f.write(bytes(4096))
    os.unlink('/spill/x'); print('written')
except OSError as e: print(e.errno)
"""
CLOCKS = "import time; print(time.time(), time.monotonic())"
SLEEP = ["sleep", "infinity"]
failed = 0


def check(name: str, ok: bool, seen: object) -> None:
    global failed
    failed += not ok
    print(f"{'ok  ' if ok else 'FAIL'} {name}: {seen}", flush=True)


def python(program: str, *args: object) -> list[str]:
    return ["python3", "-c", program, *map(str, args)]


def rtt(c: Cluster, a: Node, b: Node) -> tuple[int, float]:
    n, ms = c.exec(a, *python(RTT, b.ip)).split()
    return int(n), float(ms)


def background(n: Node, *command: str) -> "subprocess.Popen[str]":
    return subprocess.Popen(["docker", "exec", n.name, *command], stdout=subprocess.PIPE, text=True)


def first_line(p: "subprocess.Popen[str]") -> str:
    assert p.stdout
    return p.stdout.readline().strip()


def limits(c: Cluster) -> None:
    a = c.node("limits", SLEEP)
    out = c.exec(
        a,
        *python(
            "import resource\nf=[]\ntry:\n while True: f.append(open('/dev/null'))\n"
            "except OSError as x: print(len(f), x.errno)\n"
            "try: resource.setrlimit(resource.RLIMIT_NOFILE,(4096,4096)); print('raised')\n"
            "except (ValueError,OSError): print('held')"
        ),
    )
    n, err, held = out.split()
    check("file limit 1,024", 1000 < int(n) < 1024 and err == "24" and held == "held", out.split())
    c.kill(a)

    busy = c.node("cpu", python("import os\nfor _ in range(3): os.fork()\nwhile True: pass"), cpus=0.5)

    def used() -> int:
        return int(c.cgroup(busy, "cpu.stat").split()[1])

    t, u = time.monotonic(), used()
    time.sleep(2)
    cores = (used() - u) / 1e6 / (time.monotonic() - t)
    check("CPU limit 0.5 with 8 busy processes", 0.3 < cores < 0.6, f"{cores:.2f} cores")
    c.kill(busy)


def out_of_memory(c: Cluster) -> None:
    take = python("x = bytearray(400 << 20); print('allocated')")
    end = c.wait(c.node("oom", take, memory="128m"))
    check("OOM kill: a 400 MB program under 128 MB", end.oom and end.code == 137, end)
    end = c.wait(c.node("fits", take, memory="600m"))
    check("the same program lives under 600 MB", not end.oom and end.code == 0, end)
    n = c.node("killed", SLEEP, memory="128m")
    c.crash(n)
    check(
        "a SIGKILL is not taken for an OOM kill", n.exit is not None and not n.exit.oom and n.exit.code == 137, n.exit
    )


def disk_full(c: Cluster) -> None:
    # 64 MB for the program and 64 MB of disk: a full disk must not become an OOM kill.
    n = c.node("full", SLEEP, memory="64m", tmpfs={"/spill": "64m"})
    before = c.exec(n, *python(FULL))
    c.fill(n, "/spill")
    full = c.exec(n, *python(FULL))
    data = c.exec(n, "sh", "-c", "echo fine > /data/x && cat /data/x")
    kills = c.cgroup(n, "memory.events").split()
    c.unfill(n, "/spill")
    after = c.exec(n, *python(FULL))
    check(
        "disk full (error 28), then space again",
        (before, full, after) == ("written", "28", "written"),
        f"{before}, {full}, {after}",
    )
    check(
        "the other disk still takes writes, no OOM kill",
        data == "fine" and kills[kills.index("oom_kill") + 1] == "0",
        data,
    )
    try:
        c.fill(n, "/data")
        check("filling this machine's disk is refused", False, "filled")
    except ValueError as e:
        check("filling this machine's disk is refused", True, e)
    c.kill(n)


def slow_disk(c: Cluster) -> None:
    n = c.node("disk", SLEEP)

    def speeds() -> tuple[float, float]:
        w, r = c.exec(n, *python(DISK)).split()
        return float(w), float(r)

    free = speeds()
    c.crash(n)
    n.disk_write, n.disk_read = "4mb", "8mb"
    c.restart(n)
    slow = speeds()
    c.crash(n)
    n.disk_write = n.disk_read = None
    c.restart(n)
    again = speeds()
    check("disk without limit", free[0] > 20 and free[1] > 20, f"write {free[0]:.0f}, read {free[1]:.0f} MB/s")
    check(
        "slow disk: write 4 MB/s, read 8 MB/s",
        3 < slow[0] < 6 and 6 < slow[1] < 11,
        f"write {slow[0]:.1f}, read {slow[1]:.1f} MB/s",
    )
    check("disk fast again", again[0] > 20 and again[1] > 20, f"write {again[0]:.0f}, read {again[1]:.0f} MB/s")
    c.kill(n)


def clock_skew(c: Cluster) -> None:
    # The program itself reads the clock, all the time: what a running process sees, not only a new one.
    show = (
        "import time\nwhile True:\n with open('/data/now', 'w') as f: print(time.time(), time.monotonic(), file=f)\n"
        " time.sleep(0.05)\n"
    )
    late = c.node("late", python(show), clock=-30)
    true = c.node("true", SLEEP)

    def seen() -> tuple[float, float]:
        for _ in range(100):
            now = (c.data / "late" / "now").read_text().split() if (c.data / "late" / "now").exists() else []
            if len(now) == 2:
                return float(now[0]) - time.time(), float(now[1]) - time.monotonic()
            time.sleep(0.05)
        raise RuntimeError("the program wrote no time")

    time.sleep(0.5)
    s1, m1 = seen()
    other = float(c.exec(true, *python(CLOCKS)).split()[0]) - time.time()
    c.set_clock(late, 7200)
    time.sleep(0.5)
    s2, m2 = seen()
    c.crash(late)
    c.restart(late)
    time.sleep(0.5)
    s3, _ = seen()
    check(
        "clock 30 s behind on one node, right on another",
        abs(s1 + 30) < 1 and abs(other) < 1,
        f"{s1:.2f} s, {other:.2f} s",
    )
    check("clock jumps to 2 h ahead while the program runs", abs(s2 - 7200) < 1, f"{s2:.2f} s")
    check("the monotonic clock does not jump", abs(m1) < 1 and abs(m2) < 1, f"{m1:.2f} s, {m2:.2f} s")
    check("the offset stays over a restart", abs(s3 - 7200) < 1, f"{s3:.2f} s")
    c.kill(late)
    c.kill(true)
    try:
        c.node("static", ["busybox", "sleep", "60"], clock=60)
        check("a static program, which would keep the right time, is refused", False, "started")
    except RuntimeError as e:
        check("a static program, which would keep the right time, is refused", True, e)


def network(c: Cluster, a: Node, b: Node, e: Node) -> None:
    n0, base = rtt(c, a, b)
    check("network without faults", n0 == 10 and base < 20, f"{n0}/10 answers, median {base:.2f} ms")
    c.net(a, "delay 50ms", b)
    n1, slow = rtt(c, a, b)
    n2, other = rtt(c, a, e)
    check("50 ms delay to one peer", n1 == 10 and 48 < slow - base < 70, f"{n1}/10, median {slow:.2f} ms")
    check("the other peer is not delayed", n2 == 10 and other < 20, f"{n2}/10, median {other:.2f} ms")
    c.net(a, "delay 20ms")
    n1, slow = rtt(c, a, b)
    n2, other = rtt(c, a, e)
    good = n1 == n2 == 10 and 48 < slow - base < 70 and 18 < other - base < 40
    check("a rule for all beside a rule for one", good, f"{slow:.2f} ms, {other:.2f} ms")
    c.net(a, None)
    c.net(a, None, b)
    c.partition(a, b)
    n1, _ = rtt(c, a, b)
    n2, _ = rtt(c, b, a)
    n3, _ = rtt(c, a, e)
    check("partition between two nodes", (n1, n2, n3) == (0, 0, 10), f"a to b {n1}/10, b to a {n2}/10, a to e {n3}/10")
    c.partition(a, b, on=False)
    n1, back = rtt(c, a, b)
    check("partition healed", n1 == 10 and back < 20, f"{n1}/10, median {back:.2f} ms")


def rule_swap(c: Cluster, a: Node, b: Node, e: Node) -> None:
    """Rules change while a sends to b without a pause. One packet that comes back is a gap."""
    c.net(a, "loss 100%", b)
    flood = background(a, *python(FLOOD, b.ip, 6))
    changes = 0
    while flood.poll() is None:
        c.net(a, None if changes % 4 == 3 else f"delay {changes % 4 + 1}ms", e)  # another peer
        c.net(a, "loss 100%", b)  # the same target
        c.net(a, None if changes % 2 else "delay 1ms")  # everybody else
        changes += 3
    sent, back = map(int, first_line(flood).split())
    check(
        "no packet passes a cut link while rules change",
        sent > 10_000 and changes >= 12 and back == 0,
        f"{changes} changes, {sent} sent, {back} back",
    )
    for peer in (None, b, e):
        c.net(a, None, peer)
    sent, back = map(int, c.exec(a, *python(FLOOD, b.ip, 1)).split())
    check("the same flood without a cut comes back", back > 1000, f"{sent} sent, {back} back")


def process_faults(c: Cluster, a: Node, b: Node) -> None:
    c.pause(b)
    n1, _ = rtt(c, a, b)
    c.unpause(b)
    time.sleep(0.5)
    n2, _ = rtt(c, a, b)
    check("pause, then continue", (n1, n2) == (0, 10), f"paused {n1}/10, continued {n2}/10")

    c.exec(b, "sh", "-c", "echo kept > /data/file")
    ip = b.ip
    c.net(b, "delay 50ms")
    hold = background(a, *python(HOLD, b.ip, 5))
    first_line(hold)
    c.kill(b)
    n1, _ = rtt(c, a, b)
    peer = first_line(hold)
    c.restart(b)
    time.sleep(1)
    n2, ms = rtt(c, a, b)
    kept = c.exec(b, "cat", "/data/file")
    good = (n1, n2, kept, b.ip) == (0, 10, "kept", ip) and 45 < ms < 80
    check(
        "host dies, then restarts", good, f"dead {n1}/10, back {n2}/10 with its 50 ms rule ({ms:.1f} ms), data {kept}"
    )
    check("a dead host does not close its connections", peer == "silent", peer)
    c.net(b, None)
    hold = background(a, *python(HOLD, b.ip, 5))
    first_line(hold)
    c.crash(b)
    peer = first_line(hold)
    check("a crashed process does", peer == "closed", peer)
    c.restart(b)
    time.sleep(1)

    c.kill(b)
    c.partition(a, b)  # a fault schedule can cut the link to a node that is already dead
    c.restart(b)
    time.sleep(1)
    n1, _ = rtt(c, b, a)
    c.partition(a, b, on=False)
    n2, _ = rtt(c, b, a)
    check(
        "cut off while dead: still cut after the restart, then healed",
        (n1, n2) == (0, 10),
        f"cut {n1}/10, healed {n2}/10",
    )


def first_packets(c: Cluster, a: Node) -> None:
    """A node that starts with a rule never sends without it, not even in its first moment."""
    n = c.node("early", SLEEP)
    c.net(n, "loss 100%", a)
    c.kill(n)
    n.command = python(FLOOD, a.ip, 1)
    n.log = c.data / "early.log"
    c.restart(n)
    end = c.wait(n)
    sent, back = map(int, n.log.read_text().split())
    check(
        "cut from the first packet after a restart",
        end.code == 0 and sent > 1000 and back == 0,
        f"{sent} sent, {back} back",
    )


def left(run: str) -> list[str]:
    label = f"label={LABEL}={run}"
    return [*docker("ps", "-aq", "--filter", label).split(), *docker("network", "ls", "-q", "--filter", label).split()]


def killed_script(data: pathlib.Path) -> None:
    """The script gets a SIGKILL: its containers stay until `clean` with the run's name, which removes no others."""
    program = (
        "import sys, time; from cluster import Cluster\n"
        f"with Cluster('killed', data={str(data)!r}) as c:\n"
        " c.node('a', ['sleep', 'infinity']); print(c.name, flush=True); time.sleep(600)"
    )
    here = pathlib.Path(__file__).parent
    p = subprocess.Popen([sys.executable, "-c", program], cwd=here, stdout=subprocess.PIPE, text=True)
    run = first_line(p)
    p.send_signal(signal.SIGKILL)
    p.wait()
    before = len(left(run))
    remove_run(f"{run}0")  # another run's name, of which this one is only the beginning
    kept = len(left(run))
    remove_run(run)
    check(
        "after a killed script, clean removes its run only",
        (before, kept, left(run)) == (3, 3, []),
        f"{before}, {kept}, {left(run)}",
    )


def main() -> int:
    folder = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path.home() / ".cache" / "krishiv-e2"
    data = folder / f"selftest-{os.getpid()}"
    data.mkdir(parents=True)
    try:
        with Cluster("selftest", data=data) as c:
            limits(c)
            out_of_memory(c)
            disk_full(c)
            slow_disk(c)
            clock_skew(c)
            a, b, e = (c.node(x, python(ECHO)) for x in "abe")
            time.sleep(1)
            network(c, a, b, e)
            rule_swap(c, a, b, e)
            process_faults(c, a, b)
            first_packets(c, a)
        check("nothing left behind", not left(c.name), left(c.name))
        killed_script(data)
    finally:
        shutil.rmtree(data)
    print(f"{failed} failed" if failed else "all passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
