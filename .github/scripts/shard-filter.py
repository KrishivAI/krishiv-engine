#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Splits the test shards of ci.yml by how long the slow tests took.

nextest partitions by a hash of the test name, so the few tests that take minutes land where the hash puts
them and one shard runs far longer than another. The slow tests are listed with their past durations in
`.github/test-timings.tsv`; they are dealt out longest first, each to the shard with the least time so far,
and every other test keeps the hash partition.

    shard-filter.py split SHARD TOTAL TIMINGS META
        prints two nextest filtersets: the tests to hash-partition (every test that is not listed), then the
        listed tests of shard SHARD of TOTAL, to run without a partition (an empty line: none).
    shard-filter.py timings LOG...
        prints a new timings file from the logs of the `test-shard` jobs of one run.

A listed test runs on exactly one shard, an unlisted one on exactly the shard its hash picks, so a stale
list only makes the shards less even. META is `cargo metadata` output: a listed package that is no longer in
the workspace is dropped, because nextest rejects a `package()` that matches nothing.
"""

import json
import re
import sys
from pathlib import Path

# A test below this many seconds is left to the hash partition.
SLOW_SECONDS = 10.0

HEADER = """\
# SPDX-License-Identifier: Apache-2.0
# seconds<TAB>package<TAB>test: the tests of 10 s and more, from the `test-shard` logs of one CI run.
# .github/scripts/shard-filter.py deals them across the shards. Refresh: shard-filter.py timings LOG... > this file.
"""

ANSI = re.compile(r"\x1b\[[0-9;]*m")
# `PASS [   1.234s] (  3/120) krishiv-exec::hash_join merge::random_joins`; LEAK is a pass too.
RESULT = re.compile(r" (?:PASS|LEAK) \[ *(\d+\.\d+)s\] (?:\( *\d+/\d+\) )?(\S+) (\S+)\s*$")

Timing = tuple[float, str, str]


def read_timings(text: str) -> list[Timing]:
    """The (seconds, package, test) entries of a timings file, one per test, longest first."""
    slowest: dict[tuple[str, str], float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        seconds, package, test = line.split("\t")
        key = (package, test)
        slowest[key] = max(float(seconds), slowest.get(key, 0.0))
    return sorted(((s, p, t) for (p, t), s in slowest.items()), key=lambda e: (-e[0], e[1], e[2]))


def assign(timings: list[Timing], total: int) -> list[list[Timing]]:
    """Deals the entries (longest first) to `total` shards, each to the least loaded one."""
    shards: list[list[Timing]] = [[] for _ in range(total)]
    loads = [0.0] * total
    for entry in timings:
        target = loads.index(min(loads))
        shards[target].append(entry)
        loads[target] += entry[0]
    return shards


def filterset(timings: list[Timing]) -> str:
    """The nextest filterset that selects exactly these tests."""
    tests: dict[str, list[str]] = {}
    for _, package, test in timings:
        tests.setdefault(package, []).append(test)
    return " | ".join(
        f"(package({package}) & ({' | '.join(f'test(={name})' for name in sorted(names))}))"
        for package, names in sorted(tests.items())
    )


def split(shard: int, total: int, timings: list[Timing]) -> tuple[str, str]:
    """The filtersets of shard `shard` (from 1): the hash-partitioned tests, and its listed ones."""
    if not 1 <= shard <= total:
        raise ValueError(f"shard {shard} is not one of 1..{total}")
    if not timings:
        return "all()", ""
    return f"not ({filterset(timings)})", filterset(assign(timings, total)[shard - 1])


def timings_from_logs(logs: list[str]) -> list[Timing]:
    """The slow tests of these job logs."""
    lines = []
    for log in logs:
        for line in log.splitlines():
            found = RESULT.search(ANSI.sub("", line))
            if found and float(found[1]) >= SLOW_SECONDS:
                # The binary id is `package`, `package::test-target` or `package::bin/name`.
                lines.append(f"{found[1]}\t{found[2].split('::')[0]}\t{found[3]}")
    return read_timings("\n".join(lines))


def main(argv: list[str]) -> None:
    if len(argv) == 5 and argv[0] == "split":
        meta = json.loads(Path(argv[4]).read_text())
        known = {package["name"] for package in meta["packages"]}
        timings = [e for e in read_timings(Path(argv[3]).read_text()) if e[1] in known]
        print(*split(int(argv[1]), int(argv[2]), timings), sep="\n")
    elif len(argv) >= 2 and argv[0] == "timings":
        entries = timings_from_logs([Path(p).read_text(errors="replace") for p in argv[1:]])
        if not entries:
            sys.exit("no test of 10 s or more in these logs")
        sys.stdout.write(HEADER + "".join(f"{s:.0f}\t{p}\t{t}\n" for s, p, t in entries))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
