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
    spaced = entry / "spaced.sql"
    spaced.write_text("SELECT 1\n\n  \nSELECT 2\n")
    assert cq.read_queries(spaced) == ["SELECT 1", "", "SELECT 2"]  # the driver numbers a line of spaces too
    assert cq.parse_only(None, 4) == [0, 1, 2, 3]
    assert cq.parse_only("3, q1-2,2", 4) == [3, 1, 2]
    assert cq.parse_only("q32-q34", 43) == [32, 33, 34]
    assert cq.parse_only("0,42", 43) == [0, 42]
    for bad in ("4", "5", "3-2"):
        with pytest.raises(ValueError, match=r"outside 0\.\.3"):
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
    assert "| q00 | 2.000 | 1.500 | finished | 1.00 | 2.00 | - | 0.500 |" in text
    assert "| q01 | 1.000 | - | differs | 1.00 | 2.00 | 3.00 | 0.500 |" in text
    assert "| q00 | - | - | killed 2/2 |" in text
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


# A server entry: `start` leaves a process behind, `query` answers only while it is up and says whether `load` ran.
SERVER = {
    "start": "#!/bin/bash\nnohup sleep 60 >/dev/null 2>&1 &\necho $! > server.pid\necho started >> calls\n",
    "check": '#!/bin/bash\n[ -f server.pid ] && kill -0 "$(cat server.pid)"\n',
    "load": "#!/bin/bash\ncat >/dev/null\necho noise\ntouch loaded\n",
    "stop": '#!/bin/bash\n[ -f server.pid ] && kill "$(cat server.pid)"\nrm -f server.pid loaded\necho stopped >&2\n',
    "query": "#!/bin/bash\nread -r sql\n./check || { echo 'no server' >&2; exit 7; }\n"
    '[ -f loaded ] && echo loaded\necho "${sql#SELECT }"\necho 0.125 >&2\n',
}


def server_entry(tmp_path: Path, benchmark: str) -> Path:
    d = tmp_path / "server"
    d.mkdir()
    for name, text in SERVER.items():
        (d / name).write_text(text)
        (d / name).chmod(0o755)
    (d / "benchmark.sh").write_text(benchmark)
    (d / "queries.sql").write_text("SELECT 1\n")
    return d


@pytest.mark.parametrize(
    ("benchmark", "want"),
    [
        ("export BENCH_RESTARTABLE=no\n", None),
        ('  export BENCH_DOWNLOAD_SCRIPT=x BENCH_RESTARTABLE="no"\n', None),
        ("# BENCH_RESTARTABLE=no would be wrong here\nexport BENCH_DURABLE=no\n", "load"),
        ("export BENCH_DURABLE=yes\n", "keep"),
        ("exec ../lib/benchmark-common.sh\n", "keep"),
    ],
)
def test_server_mode_follows_the_boards_flags(tmp_path: Path, benchmark: str, want: str | None):
    d = server_entry(tmp_path, benchmark)
    assert cq.server_mode(d) == want
    argv = cq.try_argv(d, 9)
    if want is None:
        assert argv == [str(d / "query")]
    else:
        assert argv[:2] == ["bash", "-c"]
        assert argv[-2:] == [want, "9"]


def test_an_entry_without_benchmark_sh_has_no_server(entry: Path):
    assert cq.server_mode(entry) is None


def test_a_server_entry_runs_its_whole_cycle_in_the_try(tmp_path: Path):
    d = server_entry(tmp_path, "export BENCH_DURABLE=no\n")
    rec = cq.run_try(d, "SELECT 7", 4 * GIB, "0-1", 30, tmp_path / "w", None, plain, no_scope)
    assert (rec["status"], rec["seconds"]) == ("finished", 0.125)
    assert (tmp_path / "w" / "stdout").read_text() == "loaded\n7\n"  # ./load's own output is not part of the answer
    assert not (d / "server.pid").exists()  # stopped after the query
    assert (d / "calls").read_text() == "started\n"

    (d / "benchmark.sh").write_text("true\n")
    kept = cq.run_try(d, "SELECT 8", 4 * GIB, "0-1", 30, tmp_path / "k", None, plain, no_scope)
    assert (tmp_path / "k" / "stdout").read_text() == "8\n"  # a durable entry is not reloaded
    assert kept["status"] == "finished"


def test_a_server_entry_that_does_not_come_up_or_load_fails(tmp_path: Path):
    d = server_entry(tmp_path, "export BENCH_DURABLE=no\n")
    (d / "load").write_text("#!/bin/bash\nexit 1\n")
    rec = cq.run_try(d, "SELECT 7", 4 * GIB, "0-1", 30, tmp_path / "l", None, plain, no_scope)
    assert rec["status"] == "failed"
    assert "./load failed" in rec["error"]
    assert not (d / "server.pid").exists()

    (d / "start").write_text("#!/bin/bash\nexit 0\n")
    argv = cq.try_argv(d, 0)

    def wrap(_cap: int, _cpus: str, _argv: list[str]) -> list[str]:
        return argv

    down = cq.run_try(d, "SELECT 7", 4 * GIB, "0-1", 30, tmp_path / "d", None, wrap, no_scope)
    assert down["status"] == "failed"
    assert "./check did not succeed within 0 s" in down["error"]


def test_probe_and_report_of_a_server_entry(tmp_path: Path):
    d = server_entry(tmp_path, "export BENCH_DURABLE=no\n")
    p = cq.probe(d, 3, tmp_path / "p")
    assert p == {"sql": "SELECT 1", "runs": 0, "failed": 0, "skipped": "the entry has a server"}
    ap_args = cq.argparse.Namespace(
        entry=str(d), queries=None, data=None, caps="4g", cpus="0-1", only=None, tries=2, timeout=30,
        scratch=None, probe=2, out=str(tmp_path / "out"),
    )  # fmt: skip
    rec = cq.run(ap_args, plain, no_scope)
    assert (rec["server"], rec["probe"]["skipped"]) == ("load", "the entry has a server")
    assert rec["board_result"]["4g"] == [[0.125, 0.125]]
    md = cq.render(rec)
    assert "a new server per try inside the scope, loaded before the query" in md
    assert "Skipped: the entry has a server." in md
    assert "a new server per try inside the scope, cold" in cq.render(rec | {"server": "keep"})


def _args(entry: Path, out: Path, *more: str) -> list[str]:
    return ["--entry", str(entry), "--out", str(out), "--tries", "2", "--probe", "1", *more]


def test_a_query_has_one_name_in_both_clickbench_reports(tmp_path: Path):
    """The quick form, the same-box report and the kept answers name a query alike: the page's number, from 0."""
    from krishiv_bench import clickbench_answers

    assert cq.query_label is clickbench_answers.query_label
    assert [cq.query_label(q) for q in (0, 18, 42)] == ["q00", "q18", "q42"]
    (picked,) = cq.parse_only("18", 43)
    # The same-box side: the one answer file kept under that name is the one query `compare` can read.
    for name in ("duckdb-parquet", "krishiv"):
        (tmp_path / "answers" / name).mkdir(parents=True)
        (tmp_path / "answers" / name / "q18.txt").write_text("1\n")
    verdicts = clickbench_answers.compare(tmp_path, ["duckdb-parquet", "krishiv"], "duckdb-parquet", 43)["krishiv"]
    assert [q for q, v in enumerate(verdicts) if v != "-"] == [picked]
    # The quick side: the row of the query `--only 18` picked.
    rec = {"entry": "/e", "cpus": "0-1", "tries": 1, "cold": cq.COLD_LABEL, "legs": {"4g": {str(picked): [_try()]}}}
    assert "| q18 |" in cq.render(rec)


def test_run_writes_json_and_markdown(entry: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(cq, "evict_page_cache", lambda p: {"files": 1, "bytes": 64})
    ap_args = cq.argparse.Namespace(
        entry=str(entry), queries=None, data=None, caps="4g, 2g", cpus="0-1", only="0-2", tries=2, timeout=0,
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
    assert "| q01 | - | - | failed 2/2 |" in md
    assert md.count("**2 of 3**") == 2

    (entry / "hits.parquet").unlink()
    ap_args.probe, ap_args.only, ap_args.caps, ap_args.scratch = 0, "0", "1g", None
    ap_args.out = str(tmp_path / "out2")
    again = cq.run(ap_args, plain, no_scope)
    assert again["cold"].startswith("none")
    assert "probe" not in again
    assert again["legs"]["1g"]["0"][0]["evicted_bytes"] is None


def test_main_refuses_bad_input(entry: Path, tmp_path: Path, capsys: pytest.CaptureFixture):
    for argv, word in (
        (["--entry", str(tmp_path)], "no query script"),
        (_args(entry, tmp_path, "--tries", "0"), "at least 1"),
        (_args(entry, tmp_path / "o", "--only", "4"), "outside 0..3"),
    ):
        with pytest.raises(SystemExit):
            cq.main(argv)
        assert word in capsys.readouterr().err


def test_main_names_a_missing_tool(entry: Path, tmp_path: Path, monkeypatch, capsys: pytest.CaptureFixture):
    monkeypatch.setattr(cq.shutil, "which", lambda tool: None)
    with pytest.raises(SystemExit):
        cq.main(_args(entry, tmp_path))
    assert "systemd-run is not installed" in capsys.readouterr().err


needs_scopes = pytest.mark.skipif(
    shutil.which("systemd-run") is None
    or shutil.which("taskset") is None
    or subprocess.run(
        ["systemd-run", "--user", "--scope", "--quiet", "--collect", "true"], capture_output=True, check=False
    ).returncode
    != 0,
    reason="needs systemd user scopes",
)


@needs_scopes
def test_main_runs_a_real_scope(entry: Path, tmp_path: Path, capsys: pytest.CaptureFixture):
    assert cq.main(_args(entry, tmp_path / "o", "--caps", "256m", "--cpus", "0", "--only", "0,2")) == 0
    out = capsys.readouterr()
    assert "## Cap 256m" in out.out
    assert "**2 of 2**" in out.out
    assert "result: " in out.err
    saved = json.loads(next((tmp_path / "o").glob("*.json")).read_text())
    assert saved["legs"]["256m"]["2"][0]["status"] == "finished"


@needs_scopes
def test_a_real_scope_holds_the_server(tmp_path: Path):
    d = server_entry(tmp_path, "export BENCH_DURABLE=no\n")
    (d / "query").write_text(
        '#!/bin/bash\nread -r sql\ncat /proc/self/cgroup\ncat "/proc/$(cat server.pid)/cgroup"\necho 0.5 >&2\n'
    )
    rec = cq.run_try(d, "SELECT 1", 256 << 20, "0", 30, tmp_path / "w")
    assert (rec["status"], rec["scope_found"]) == ("finished", True)
    client, server = (tmp_path / "w" / "stdout").read_text().split()
    assert client == server  # the cap is on the engine, not only on the client
    assert server.endswith(".scope")
    assert rec["peak_cgroup_bytes"] > 0
