# SPDX-License-Identifier: Apache-2.0
"""Tests of .github/scripts/shard-filter.py, the timing-based split of ci.yml's test shards."""

import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / ".github" / "scripts" / "shard-filter.py"
TIMINGS = ROOT / ".github" / "test-timings.tsv"

_spec = importlib.util.spec_from_file_location("shard_filter", SCRIPT)
assert _spec is not None
assert _spec.loader is not None
shard_filter = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(shard_filter)

ENTRIES = [(300.0, "a", "one"), (200.0, "b", "two"), (110.0, "a", "three"), (100.0, "c", "four")]


def names(expression: str) -> list[str]:
    return re.findall(r"test\(=([^)]*)\)", expression)


def test_every_listed_test_is_on_exactly_one_shard() -> None:
    for total in (1, 2, 4, 6):
        splits = [shard_filter.split(k, total, ENTRIES) for k in range(1, total + 1)]
        assert sorted(n for _, own in splits for n in names(own)) == ["four", "one", "three", "two"]
        # And every shard leaves all of them out of its hash partition.
        for rest, _ in splits:
            assert rest.startswith("not (")
            assert sorted(names(rest)) == ["four", "one", "three", "two"]


def test_longest_first_to_the_least_loaded_shard() -> None:
    loads = [sum(e[0] for e in shard) for shard in shard_filter.assign(ENTRIES, 2)]
    assert loads == [400.0, 310.0]


def test_no_listed_test_selects_everything() -> None:
    assert shard_filter.split(1, 6, []) == ("all()", "")


def test_a_package_that_left_the_workspace_is_dropped(tmp_path: Path) -> None:
    (tmp_path / "timings.tsv").write_text("# comment\n30\tkept\tx\n40\tgone\ty\n")
    (tmp_path / "meta.json").write_text(json.dumps({"packages": [{"name": "kept"}]}))
    out = subprocess.run(
        [
            sys.executable,
            "-I",
            str(SCRIPT),
            "split",
            "1",
            "1",
            str(tmp_path / "timings.tsv"),
            str(tmp_path / "meta.json"),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert out.stdout.splitlines() == ["not ((package(kept) & (test(=x))))", "(package(kept) & (test(=x)))"]


def test_timings_from_job_logs() -> None:
    log = (
        "2026-12-26T07:00:00Z \x1b[32;1m        PASS\x1b[0m [  31.400s] ( 3/9) krishiv-exec::hash_join merge::slow\n"
        "2026-12-26T07:00:00Z         LEAK [  12.000s] krishiv-cli::bin/krishiv main::leaks\n"
        "2026-12-26T07:00:00Z         PASS [   0.200s] krishiv-io quick\n"
        "2026-12-26T07:00:00Z         FAIL [  90.000s] krishiv-io broken\n"
    )
    assert shard_filter.timings_from_logs([log]) == [
        (31.4, "krishiv-exec", "merge::slow"),
        (12.0, "krishiv-cli", "main::leaks"),
    ]


def test_the_committed_file_names_workspace_crates() -> None:
    entries = shard_filter.read_timings(TIMINGS.read_text())
    assert entries
    for _, package, test in entries:
        assert package == "xtask" or (ROOT / "crates" / package).is_dir(), package
        assert re.fullmatch(r"[A-Za-z0-9_:]+", test), test
