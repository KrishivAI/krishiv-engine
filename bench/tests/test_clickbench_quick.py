# SPDX-License-Identifier: Apache-2.0
"""The ClickBench quick form, against a fake entry directory whose ``query`` script is a few lines of shell."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from krishiv_bench import clickbench_quick as cq
from krishiv_bench.memcap import GIB

# Reads the query on stdin. `SELECT n` prints n and reports 0.25 s; the other words are the failure shapes.
QUERY = """#!/bin/bash
read -r sql
case "$sql" in
  *boom*) echo "engine error: out of luck" >&2; exit 3 ;;
  *silent*) echo "rows"; echo "no time here" >&2 ;;
  *hang*) sleep 30 ;;
  *die*) kill -9 $$ ;;
  *flip*) date +%N; echo 0.5 >&2 ;;
  *) echo "${sql#SELECT }"; echo "warning: something" >&2; echo 0.25 >&2 ;;
esac
"""


def plain(_cap: int, _cpus: str, argv: list[str]) -> list[str]:
    return argv


def no_scope(_pid: int):
    return None


@pytest.fixture
def entry(tmp_path: Path) -> Path:
    d = tmp_path / "entry"
    d.mkdir()
    (d / "query").write_text(QUERY)
    (d / "query").chmod(0o755)
    (d / "queries.sql").write_text("SELECT 1\n\nSELECT boom\nSELECT 3\nSELECT silent\n")
    (d / "hits.parquet").write_bytes(b"x" * 64)
    return d


def test_capped_command_is_a_scope_around_taskset():
    argv = cq.capped_command(4 * GIB, "0-1", ["./query"])
    assert argv[:2] == ["systemd-run", "--user"]
    assert "MemoryMax=4096M" in argv
    assert "MemorySwapMax=0" in argv
    assert argv[-5:] == ["--", "taskset", "-c", "0-1", "./query"]


def test_read_queries_and_only(entry: Path):
    assert cq.read_queries(entry / "queries.sql") == ["SELECT 1", "SELECT boom", "SELECT 3", "SELECT silent"]
    assert cq.parse_only(None, 4) == [0, 1, 2, 3]
    assert cq.parse_only("3, q1-2,2", 4) == [2, 0, 1]
    assert cq.parse_only("q33-q35", 43) == [32, 33, 34]
    for bad in ("0", "5", "3-2"):
        with pytest.raises(ValueError, match=r"outside 1\.\.4"):
            cq.parse_only(bad, 4)


@pytest.mark.parametrize(
    ("stderr", "want"),
    [("warn\n0.2500\n\n", 0.25), ("", None), ("0.1\nTraceback\n", None), ("nan\n", None), ("-1\n", None)],
)
def test_reported_seconds_is_the_last_stderr_line(stderr: str, want: float | None):
    assert cq.reported_seconds(stderr) == want


def test_run_try_statuses(entry: Path, tmp_path: Path):
    def go(sql: str, timeout: float | None = None) -> dict:
        return cq.run_try(entry, sql, 4 * GIB, "0-1", timeout, tmp_path / "w" / sql[-4:], None, plain, no_scope)

    ok = go("SELECT 7")
    assert (ok["status"], ok["seconds"], ok["stdout_lines"], ok["scope_found"]) == ("finished", 0.25, 1, False)
    assert "error" not in ok
    assert ok["cpu_s"] >= 0
    assert ok["wall_s"] >= 0
    assert (tmp_path / "w" / "CT 7" / "stdout").read_text() == "7\n"

    boom = go("SELECT boom")
    assert (boom["status"], boom["seconds"], boom["returncode"]) == ("failed", None, 3)
    assert "out of luck" in boom["error"]
    # Exit 0 without a time on the last stderr line is a failure, as the board would have no number for it.
    assert go("SELECT silent")["status"] == "failed"
    # A SIGKILL with no scope evidence is not called a memory kill.
    assert go("SELECT die")["status"] == "failed"
    late = go("SELECT hang", 0.2)
    assert (late["status"], late["seconds"]) == ("timeout", None)


def test_run_query_evicts_before_the_first_try_only(entry: Path, tmp_path: Path):
    evicted = []

    def evict(path: Path) -> dict:
        evicted.append(path)
        return {"files": 1, "bytes": 64}

    tries = cq.run_query(
        entry, "SELECT 1", GIB, "0", 3, None, tmp_path / "w", entry / "hits.parquet", None, plain, no_scope, evict
    )
    assert evicted == [entry / "hits.parquet"]
    assert [t["evicted_bytes"] for t in tries] == [64, None, None]
    assert cq.cold_hot(tries) == (0.25, 0.25)
    none = cq.run_query(entry, "SELECT 1", GIB, "0", 1, None, tmp_path / "v", None, None, plain, no_scope, evict)
    assert none[0]["evicted_bytes"] is None
    assert len(evicted) == 1
    assert cq.cold_hot(none) == (0.25, None)


def _try(status: str = "finished", seconds: float | None = 1.0, digest: str = "a", **more) -> dict:
    base = {
        "status": status,
        "seconds": seconds if status == "finished" else None,
        "stdout_sha256": digest,
        "peak_rss_bytes": GIB,
        "peak_cgroup_bytes": 2 * GIB,
        "spill_bytes": None,
        "cpu_s": 0.5,
        "scope_found": True,
    }
    return base | more


def test_summary_helpers():
    tries = [_try(seconds=3.0), _try("killed"), _try(seconds=2.0)]
    assert cq.cold_hot(tries) == (3.0, 2.0)
    assert cq.cold_hot([_try("killed"), _try("killed")]) == (None, None)
    assert cq.cold_hot([]) == (None, None)
    assert cq.query_status(tries) == "killed 1/3"
    assert cq.query_status([_try(), _try()]) == "finished"
    legs = {
        "4g": {0: [_try(), _try()], 1: [_try(digest="x")], 2: [_try(digest="p"), _try(digest="q")]},
        "2g": {0: [_try()], 1: [_try(digest="y")], 2: [_try("killed", digest="zz")]},
    }
    assert cq.differing(legs) == {1, 2}  # a killed try's partial output never counts
    assert cq.board_result({2: tries, 0: [_try()]}, 43) == [[1.0], [3.0, None, 2.0]]


def test_render_marks_differing_and_unlocated_tries():
    rec = {
        "entry": "/e",
        "cpus": "0-1",
        "tries": 2,
        "cold": cq.COLD_LABEL,
        "legs": {
            "4g": {"0": [_try(seconds=2.0), _try(seconds=1.5)], "1": [_try(digest="x", spill_bytes=3 * GIB)]},
            "2g": {"0": [_try("killed"), _try("killed")], "1": [_try(digest="y", scope_found=False)]},
        },
        "probe": {"sql": "SELECT 1", "runs": 2, "failed": 2},
    }
    text = cq.render(rec)
    assert "| q01 | 2.000 | 1.500 | finished | 1.00 | 2.00 | - | 0.500 |" in text
    assert "| q02 | 1.000 | - | differs | 1.00 | 2.00 | 3.00 | 0.500 |" in text
    assert "| q01 | - | - | killed 2/2 |" in text
    assert text.count("**1 of 2**") == 1
    assert "**0 of 2**" in text
    assert "without a located scope" in text
    assert "every run failed" in text


def test_probe_reports_wall_and_entry_seconds(entry: Path, tmp_path: Path):
    p = cq.probe(entry, 3, tmp_path / "p")
    assert (p["runs"], p["failed"], p["query_median_s"]) == (3, 0, 0.25)
    assert p["wall_min_s"] <= p["wall_first_s"]
    assert p["wall_median_s"] > 0
    assert p["outside_query_median_s"] == pytest.approx(p["wall_median_s"] - 0.25, abs=0.05)
    (entry / "query").write_text("#!/bin/bash\necho broken >&2\nexit 1\n")
    bad = cq.probe(entry, 2, tmp_path / "q")
    assert bad == {"sql": "SELECT 1", "runs": 2, "failed": 2}
    assert (tmp_path / "q" / "probe2.stderr").read_text() == "broken\n"


def _args(entry: Path, out: Path, *more: str) -> list[str]:
    return ["--entry", str(entry), "--out", str(out), "--tries", "2", "--probe", "1", *more]


def test_run_writes_json_and_markdown(entry: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(cq, "evict_page_cache", lambda p: {"files": 1, "bytes": 64})
    ap_args = cq.argparse.Namespace(
        entry=str(entry), queries=None, data=None, caps="4g, 2g", cpus="0-1", only="1-3", tries=2, timeout=0,
        scratch=str(tmp_path / "spill"), probe=1, out=str(tmp_path / "out"),
    )  # fmt: skip
    rec = cq.run(ap_args, plain, no_scope)
    saved = json.loads(Path(rec["path"]).read_text())
    assert list(saved["legs"]) == ["4g", "2g"]
    assert list(saved["legs"]["2g"]) == ["0", "1", "2"]
    assert saved["board_result"]["4g"] == [[0.25, 0.25], [None, None], [0.25, 0.25]]
    assert saved["cold"] == cq.COLD_LABEL
    assert saved["probe"]["failed"] == 0
    assert "load_after" in saved
    assert saved["legs"]["4g"]["0"][0]["spill_bytes"] == 0
    md = Path(rec["path"]).with_suffix(".md").read_text()
    assert "| q02 | - | - | failed 2/2 |" in md
    assert md.count("**2 of 3**") == 2

    (entry / "hits.parquet").unlink()
    ap_args.probe, ap_args.only, ap_args.caps, ap_args.scratch = 0, "1", "1g", None
    ap_args.out = str(tmp_path / "out2")
    again = cq.run(ap_args, plain, no_scope)
    assert again["cold"].startswith("none")
    assert "probe" not in again
    assert again["legs"]["1g"]["0"][0]["evicted_bytes"] is None


def test_main_refuses_bad_input(entry: Path, tmp_path: Path, capsys: pytest.CaptureFixture):
    for argv, word in (
        (["--entry", str(tmp_path)], "no query script"),
        (_args(entry, tmp_path, "--tries", "0"), "at least 1"),
        (_args(entry, tmp_path / "o", "--only", "9"), "outside 1..4"),
    ):
        with pytest.raises(SystemExit):
            cq.main(argv)
        assert word in capsys.readouterr().err


def test_main_names_a_missing_tool(entry: Path, tmp_path: Path, monkeypatch, capsys: pytest.CaptureFixture):
    monkeypatch.setattr(cq.shutil, "which", lambda tool: None)
    with pytest.raises(SystemExit):
        cq.main(_args(entry, tmp_path))
    assert "systemd-run is not installed" in capsys.readouterr().err


@pytest.mark.skipif(
    shutil.which("systemd-run") is None
    or shutil.which("taskset") is None
    or subprocess.run(
        ["systemd-run", "--user", "--scope", "--quiet", "--collect", "true"], capture_output=True, check=False
    ).returncode
    != 0,
    reason="needs systemd user scopes",
)
def test_main_runs_a_real_scope(entry: Path, tmp_path: Path, capsys: pytest.CaptureFixture):
    assert cq.main(_args(entry, tmp_path / "o", "--caps", "256m", "--cpus", "0", "--only", "1,3")) == 0
    out = capsys.readouterr()
    assert "## Cap 256m" in out.out
    assert "**2 of 2**" in out.out
    assert "result: " in out.err
    saved = json.loads(next((tmp_path / "o").glob("*.json")).read_text())
    assert saved["legs"]["256m"]["2"][0]["status"] == "finished"
