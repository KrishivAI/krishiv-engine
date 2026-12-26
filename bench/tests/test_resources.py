"""Per-query resource telemetry, ``--cold`` page-cache eviction and the scale-ladder report."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from krishiv_bench import ladder, resources
from krishiv_bench.adapters import CpuReading, Measure, proc_mem
from krishiv_bench.adapters.proc_mem import IoCounters, LocalProc, TreeProc, parse_io
from krishiv_bench.report import render

PROC_IO = """rchar: 1000
wchar: 5
syscr: 20
syscw: 1
read_bytes: 4096
write_bytes: 0
cancelled_write_bytes: 0
"""


def test_parse_io_reads_the_three_read_counters():
    assert parse_io(PROC_IO) == IoCounters(rchar=1000, read_bytes=4096, syscr=20)


def test_parse_io_reads_the_bytes_written_to_storage():
    assert parse_io(PROC_IO.replace("write_bytes: 0", "write_bytes: 8192")).write_bytes == 8192
    assert parse_io("rchar: 1\nread_bytes: 2\nsyscr: 3\n").write_bytes == 0  # an older kernel without the line


def test_parse_io_refuses_text_without_the_counters():
    with pytest.raises(RuntimeError, match="syscr"):
        parse_io("rchar: 1\nread_bytes: 2\n")


def test_io_counters_subtract_and_add():
    a, b = IoCounters(10, 20, 3), IoCounters(4, 5, 1)
    assert a - b == IoCounters(6, 15, 2)
    assert (a - b) + b == a


def test_local_proc_reads_its_own_io():
    io = LocalProc("self").read_io()
    assert io.rchar > 0
    assert io.syscr > 0


def test_tree_window_counts_reads_and_cpu_of_a_child(tmp_path: Path):
    data = tmp_path / "blob"
    data.write_bytes(os.urandom(4 * 2**20))
    code = (
        "import sys, time\n"
        "print('ready', flush=True); sys.stdin.readline()\n"
        f"d = open({str(data)!r}, 'rb').read()\n"
        "t = time.process_time()\n"
        "while time.process_time() - t < 0.2: pass\n"
        "print('done', flush=True); sys.stdin.readline()\n"
    )
    p = subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert p.stdin is not None
    assert p.stdout is not None
    try:
        assert p.stdout.readline().strip() == "ready"
        tree = TreeProc(p.pid, interval_s=0.01)
        tree.start()
        p.stdin.write("\n")
        p.stdin.flush()
        assert p.stdout.readline().strip() == "done"
        tree.stop()
        assert tree.io is not None
        assert tree.io.rchar >= 4 * 2**20
        assert tree.io.syscr >= 1
        assert tree.cpu_seconds is not None
        assert tree.cpu_seconds >= 0.15
    finally:
        p.stdin.write("\n")
        p.stdin.close()
        p.wait(timeout=10)


def test_resource_fields_take_medians_and_leave_unknowns_none():
    meas = [
        Measure(peak_rss_bytes=10, cpu_seconds=4.0, rchar=1000, read_bytes=100, syscr=10),
        Measure(peak_rss_bytes=30, cpu_seconds=2.0, rchar=3000, read_bytes=300, syscr=10),
        Measure(peak_rss_bytes=20, cpu_seconds=6.0, rchar=2000, read_bytes=200, syscr=10),
    ]
    f = resources.resource_fields(meas, [2.0, 2.0, 2.0])
    assert f["peak_rss_bytes"] == 30
    assert f["cpu_seconds_median"] == 4.0
    assert f["avg_cores"] == 2.0
    assert f["read_bytes_median"] == 200
    assert f["rchar_median"] == 2000
    assert f["read_size_mean_bytes"] == 200
    assert f["spill_bytes"] is None


def test_resource_fields_without_any_measurement_are_all_none():
    f = resources.resource_fields([Measure(), Measure()], [1.0, 1.0])
    assert set(f.values()) == {None}


def test_evict_page_cache_advises_every_file_and_reports_it(tmp_path: Path, monkeypatch):
    (tmp_path / "sub").mkdir()
    (tmp_path / "a.parquet").write_bytes(b"x" * 100)
    (tmp_path / "sub" / "b.parquet").write_bytes(b"y" * 50)
    calls = []
    monkeypatch.setattr(os, "posix_fadvise", lambda fd, off, ln, advice: calls.append((off, ln, advice)))
    assert resources.evict_page_cache(tmp_path) == {"files": 2, "bytes": 150}
    assert calls == [(0, 0, os.POSIX_FADV_DONTNEED)] * 2


def test_evict_page_cache_runs_for_real_and_skips_missing_roots(tmp_path: Path):
    (tmp_path / "a").write_bytes(b"z" * 10)
    assert resources.evict_page_cache(tmp_path)["files"] == 1
    assert resources.evict_page_cache(tmp_path / "missing") == {"files": 0, "bytes": 0}


def test_evict_page_cache_takes_one_file_and_follows_a_link(tmp_path: Path):
    (tmp_path / "hits.parquet").write_bytes(b"z" * 10)
    (tmp_path / "other").write_bytes(b"z" * 7)
    (tmp_path / "link").symlink_to(tmp_path / "hits.parquet")
    assert resources.evict_page_cache(tmp_path / "hits.parquet") == {"files": 1, "bytes": 10}
    assert resources.evict_page_cache(tmp_path / "link") == {"files": 1, "bytes": 10}


def _result(engine: str, sf: float, p50: dict[str, float], cold: bool = False, started: str = "2026-11-05") -> dict:
    return {
        "suite": "tpch",
        "started_utc": started,
        "dataset": {"name": "tpch", "scale_factor": sf},
        "engine": {"name": engine},
        "cold": {"enabled": cold},
        "queries": {q: {"p50_s": t} for q, t in p50.items()},
    }


def _ladder(*rows: dict) -> dict:
    out: dict = {}
    for r in rows:
        out.setdefault(r["dataset"]["scale_factor"], {})[r["engine"]["name"]] = r
    return out


def test_ladder_flags_only_ratio_growth_above_one_and_a_half():
    lad = _ladder(
        _result("duckdb", 10, {"q01": 1.0, "q06": 1.0, "q09": 1.0}),
        _result("krishiv", 10, {"q01": 1.3, "q06": 1.3, "q09": 1.3}),
        _result("duckdb", 100, {"q01": 10.0, "q06": 10.0, "q09": 10.0}),
        _result("krishiv", 100, {"q01": 14.0, "q06": 40.0, "q09": 19.0}),
    )
    got = {d["query"]: d for d in ladder.flagged(lad, "krishiv")}
    assert set(got) == {"q06"}  # q01 grows 1.08x, q09 1.46x, q06 2.36x
    assert got["q06"]["growth"] == pytest.approx(40 / 10 / 1.3)
    assert (got["q06"]["from_sf"], got["q06"]["to_sf"]) == (10, 100)


def test_ladder_compares_consecutive_scales_only():
    lad = _ladder(
        _result("duckdb", 1, {"q": 1.0}),
        _result("krishiv", 1, {"q": 1.0}),
        _result("duckdb", 10, {"q": 1.0}),
        _result("krishiv", 10, {"q": 1.4}),
        _result("duckdb", 100, {"q": 1.0}),
        _result("krishiv", 100, {"q": 1.9}),
    )
    assert ladder.flagged(lad, "krishiv") == []  # 1.4x then 1.36x: each step under 1.5x, though 1.9x overall


def test_ladder_render_warns_on_mixed_cold_and_warm():
    lad = _ladder(
        _result("duckdb", 10, {"q": 1.0}),
        _result("krishiv", 10, {"q": 1.0}),
        _result("duckdb", 100, {"q": 1.0}, cold=True),
        _result("krishiv", 100, {"q": 3.0}, cold=True),
    )
    md = ladder.render_ladder(lad)
    assert "cold and warm results are mixed" in md
    assert "| q | 10 | 100 |" in md


def _with_cpu(result: dict, cpu: dict[str, float]) -> dict:
    for q, seconds in cpu.items():
        result["queries"][q]["cpu_seconds_median"] = seconds
    return result


def test_ladder_gives_the_cpu_ratio_over_the_same_queries_at_every_scale():
    lad = _ladder(
        _with_cpu(_result("duckdb", 10, {"q1": 1.0, "q2": 1.0}), {"q1": 1.0, "q2": 0.1}),
        _with_cpu(_result("krishiv", 10, {"q1": 1.0, "q2": 1.0}), {"q1": 2.0, "q2": 0.1}),
        _with_cpu(_result("duckdb", 100, {"q1": 1.0, "q2": 1.0}), {"q1": 10.0, "q2": 1.0}),
        _with_cpu(_result("krishiv", 100, {"q1": 3.0, "q2": 3.0}), {"q1": 30.0, "q2": 9.0}),
    )
    md = ladder.render_ladder(lad)
    # q2 used too little CPU at SF 10, so it is out of the geomean at SF 100 too.
    assert "geomean over the same 1 queries: SF 10 2.00x, SF 100 3.00x." in md
    assert "| q1 | 10 | 100 | 1.00x | 3.00x | 3.00x | 2.00 | 3.00 |" in md
    assert "| q2 | 10 | 100 | 1.00x | 3.00x | 3.00x | - | 9.00 |" in md


def test_ladder_cpu_line_without_a_common_query_or_without_cpu_readings():
    lad = _ladder(
        _with_cpu(_result("duckdb", 10, {"q1": 1.0, "q2": 1.0}), {"q1": 1.0}),
        _with_cpu(_result("krishiv", 10, {"q1": 1.0, "q2": 1.0}), {"q1": 1.0}),
        _with_cpu(_result("duckdb", 100, {"q1": 1.0, "q2": 1.0}), {"q2": 1.0}),
        _with_cpu(_result("krishiv", 100, {"q1": 1.0, "q2": 1.0}), {"q2": 1.0}),
    )
    assert "no query has a ratio at every scale factor" in ladder.render_ladder(lad)
    assert ladder.cpu_section({10.0: lad[10]}, "krishiv") == []
    assert ladder.cpu_ratios(lad[10], "absent") == {}


def test_ladder_needs_two_scales():
    with pytest.raises(SystemExit, match="two or more"):
        ladder.render_ladder(_ladder(_result("duckdb", 1, {"q": 1.0})))


def test_load_ladder_keeps_the_newest_result_per_scale_and_engine(tmp_path: Path):
    for i, (started, t) in enumerate([("2026-11-01", 5.0), ("2026-11-04", 2.0)]):
        (tmp_path / f"r{i}.json").write_text(json.dumps(_result("duckdb", 10, {"q": t}, started=started)))
    (tmp_path / "other.json").write_text(json.dumps({"suite": "tpcds", "dataset": {}, "engine": {"name": "x"}}))
    got = ladder.load_ladder("tpch", sorted(tmp_path.glob("*.json")))
    assert got[10.0]["duckdb"]["queries"]["q"]["p50_s"] == 2.0


def test_report_shows_the_resource_columns():
    q = {
        "p50_s": 1.0,
        "p99_s": 1.0,
        "rows_returned": 1,
        "cpu_seconds_median": 8.0,
        "avg_cores": 8.0,
        "read_bytes_median": 2**30,
        "rchar_median": 2 * 2**30,
        "read_size_mean_bytes": 262144.0,
    }
    r = {
        "suite": "tpch",
        "machine": {"cpu_model": "c", "cores_logical": 8, "ram_bytes": 2**34, "os": "linux"},
        "git": {"commit": "abc", "branch": "b", "dirty": False},
        "dataset": {"name": "tpch", "scale_factor": 1},
        "iterations": 1,
        "warmup": 0,
        "engine": {"name": "duckdb", "version": "1", "config": {}},
        "_file": "f.json",
        "queries": {"q01": q},
    }
    md = render({"duckdb": r})
    assert "max storage read GiB" in md
    assert "| 8.0 | 1.00 | 2.00 | 256 |" in md


# ---- wiring: run_suite, the CLI and the adapters


@pytest.fixture
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    d = tmp_path / "tpch" / "sf1"
    d.mkdir(parents=True)
    (d / "t.parquet").write_bytes(b"")
    return tmp_path


def _run_fake_suite(monkeypatch: pytest.MonkeyPatch, cold: bool) -> tuple[dict, list[Path]]:
    from krishiv_bench import runner
    from krishiv_bench.adapters.base import Engine, Query

    class _Fake(Engine):
        def version(self) -> str:
            return "fake"

        def setup(self, dataset) -> None:
            pass

        def run(self, query):
            return [(1,)]

        def end_measure(self) -> Measure:
            return Measure(cpu_seconds=1.0, rchar=100, read_bytes=50, syscr=4)

    evicted: list[Path] = []
    monkeypatch.setattr(runner, "make_engine", lambda *a, **k: _Fake())
    monkeypatch.setattr(runner, "load_queries", lambda *a, **k: [Query("q01", "select 1", "tpch")])
    monkeypatch.setattr(runner, "dataset_provenance", lambda *a, **k: {})  # would run tpchgen-cli
    monkeypatch.setattr(runner, "evict_page_cache", lambda root: evicted.append(root))
    out = runner.run_suite("fake", "tpch", 1, iterations=2, warmup=1, cold=cold, min_mem_avail=None)
    return json.loads(out.read_text()), evicted


def test_run_suite_cold_evicts_before_every_run_and_records_it(data: Path, monkeypatch: pytest.MonkeyPatch):
    rec, evicted = _run_fake_suite(monkeypatch, cold=True)
    assert evicted == [data / "tpch" / "sf1"] * 3  # warm-up included
    assert rec["cold"]["enabled"] is True
    q = rec["queries"]["q01"]
    assert (q["rchar_median"], q["read_bytes_median"], q["syscr_median"]) == (100, 50, 4)
    assert q["read_size_mean_bytes"] == 25
    assert q["avg_cores"] > 0


def test_run_suite_warm_never_evicts(data: Path, monkeypatch: pytest.MonkeyPatch):
    rec, evicted = _run_fake_suite(monkeypatch, cold=False)
    assert evicted == []
    assert rec["cold"] == {"enabled": False}


def test_cli_passes_cold_and_dispatches_ladder(data: Path, monkeypatch: pytest.MonkeyPatch):
    from krishiv_bench import cli

    seen: dict = {}
    monkeypatch.setattr(cli, "run_suite", lambda *a, **k: seen.setdefault("args", a) and Path("/x"))
    cli.main(["run", "--engine", "duckdb", "--cold"])
    assert seen["args"][-1] is True
    monkeypatch.setattr(ladder, "write_ladder", lambda suite, files, dataset: Path("/ladder.md"))
    cli.main(["report", "--suite", "tpch", "--ladder"])


def test_krishiv_adapter_measures_its_runner_process(tmp_path: Path):
    from test_metrics import _FAKE_RUNNER

    from krishiv_bench.adapters import Dataset
    from krishiv_bench.adapters.krishiv import KrishivEngine

    fake = tmp_path / "runner"
    fake.write_text(_FAKE_RUNNER.replace("PYTHON", sys.executable))
    fake.chmod(0o755)
    eng = KrishivEngine(threads=1, binary=fake)
    eng.setup(Dataset("tpch", 1, tmp_path, ["t"]))
    try:
        eng.begin_measure()  # starts the runner
        m = eng.end_measure()
        assert m.peak_rss_bytes
        assert m.rchar is not None
        assert m.cpu_seconds is not None
    finally:
        eng.teardown()


def test_self_tree_measure_covers_the_harness_process():
    from krishiv_bench.adapters.proc_mem import SelfTreeMeasure

    class _E(SelfTreeMeasure):
        pass

    e = _E()
    e.begin_measure()
    sum(i * i for i in range(300_000))
    m = e.end_measure()
    assert m.peak_rss_bytes
    assert m.cpu_seconds is not None
    assert m.rchar is not None
    assert _E().end_measure() == Measure()  # no window: nothing measured


def test_a_child_reaped_inside_the_tree_is_not_counted_twice(tmp_path: Path):
    """The kernel adds a reaped child's I/O to its parent's /proc io: the child's last sample must not add it again."""
    data = tmp_path / "blob"
    data.write_bytes(os.urandom(4 * 2**20))
    child = f"d = open({str(data)!r}, 'rb').read()"
    code = (
        "import subprocess, sys, time\n"
        "print('ready', flush=True); sys.stdin.readline()\n"
        f"p = subprocess.Popen([sys.executable, '-c', {child + '; import time; time.sleep(0.3)'!r}])\n"
        "time.sleep(0.15)\n"  # the sampler sees the child's read before it exits
        "p.wait()\n"
        "print('done', flush=True); sys.stdin.readline()\n"
    )
    p = subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert p.stdin is not None
    assert p.stdout is not None
    try:
        assert p.stdout.readline().strip() == "ready"
        tree = TreeProc(p.pid, interval_s=0.01)
        tree.start()
        p.stdin.write("\n")
        p.stdin.flush()
        assert p.stdout.readline().strip() == "done"
        tree.stop()
        assert tree.io is not None
        assert 4 * 2**20 <= tree.io.rchar < 6 * 2**20  # once, not about 8 MiB
    finally:
        p.stdin.write("\n")
        p.stdin.close()
        p.wait(timeout=10)


def test_self_measure_adds_no_sampler_reads():
    """A window over the harness process starts no sampler thread, so a 0.3 s sleep reads next to nothing."""
    import time

    from krishiv_bench.adapters.proc_mem import SelfTreeMeasure

    class _E(SelfTreeMeasure):
        pass

    e = _E()
    e.begin_measure()
    time.sleep(0.3)
    m = e.end_measure()
    assert m.syscr is not None
    assert m.rchar is not None
    assert m.rchar < 20_000
    assert m.cpu_seconds is not None
    assert m.cpu_seconds < 0.05


def test_ladder_refuses_results_of_different_datasets(tmp_path: Path):
    for i, name in enumerate(["tpch", "tpch-dbgen"]):
        r = _result("duckdb", 10 * (i + 1), {"q": 1.0})
        r["dataset"]["name"] = name
        (tmp_path / f"r{i}.json").write_text(json.dumps(r))
    files = sorted(tmp_path.glob("*.json"))
    with pytest.raises(SystemExit, match="different datasets"):
        ladder.load_ladder("tpch", files)
    assert set(ladder.load_ladder("tpch", files, dataset="tpch-dbgen")) == {20.0}


def test_ladder_refuses_h2o_suites():
    with pytest.raises(SystemExit, match="no scale factor"):
        ladder.load_ladder("h2o-groupby")


def test_a_child_that_already_existed_is_reaped_without_charging_its_old_reads(tmp_path: Path):
    """What a child read before ``start()`` is not the window's, though the parent absorbs it when it reaps it."""
    data = tmp_path / "blob"
    data.write_bytes(os.urandom(4 * 2**20))
    child = f"d = open({str(data)!r}, 'rb').read(); print('read', flush=True); input()"
    code = (
        "import subprocess, sys\n"
        f"p = subprocess.Popen([sys.executable, '-c', {child!r}],\n"
        "    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)\n"
        "p.stdout.readline()\n"
        "print('ready', flush=True); sys.stdin.readline()\n"
        "p.stdin.write('\\n'); p.stdin.flush(); p.wait()\n"
        "print('done', flush=True); sys.stdin.readline()\n"
    )
    p = subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert p.stdin is not None
    assert p.stdout is not None
    try:
        assert p.stdout.readline().strip() == "ready"
        tree = TreeProc(p.pid, interval_s=0.01)
        tree.start()
        p.stdin.write("\n")
        p.stdin.flush()
        assert p.stdout.readline().strip() == "done"
        tree.stop()
        assert tree.io is not None
        assert tree.io.rchar < 2**20  # not the child's 4 MiB
    finally:
        p.stdin.write("\n")
        p.stdin.close()
        p.wait(timeout=10)


def test_ladder_says_when_nothing_could_be_compared():
    lad = _ladder(_result("krishiv", 1, {"q": 1.0}), _result("krishiv", 10, {"q": 9.0}))
    md = ladder.render_ladder(lad)
    assert "No comparison was possible" in md
    assert "No query is flagged" not in md


def test_ladder_counts_the_comparisons_behind_an_empty_result():
    lad = _ladder(
        _result("duckdb", 1, {"q": 1.0}),
        _result("krishiv", 1, {"q": 1.0}),
        _result("duckdb", 10, {"q": 1.0}),
        _result("krishiv", 10, {"q": 1.1}),
    )
    assert "No query is flagged (1 comparisons)" in ladder.render_ladder(lad)


def test_report_shows_the_cache_mode_and_warns_on_a_mix():
    from krishiv_bench.report import cache_mode_lines

    warm = {"cold": {"enabled": False}}
    cold = {"cold": {"enabled": True}}
    assert cache_mode_lines({"duckdb": warm, "krishiv": warm}) == ["- Page cache: duckdb warm, krishiv warm"]
    mixed = cache_mode_lines({"duckdb": warm, "krishiv": cold})
    assert mixed[0] == "- Page cache: duckdb warm, krishiv cold"
    assert any("not comparable" in line for line in mixed)
    assert cache_mode_lines({"old": {}}) == ["- Page cache: old warm"]  # results from before --cold


def test_report_shows_the_clock_and_warns_on_a_mix():
    from krishiv_bench.report import clock_lines

    engine, harness = {"timed_run": True}, {"timed_run": False}
    assert clock_lines({"duckdb": engine, "krishiv": engine}) == ["- Clock: duckdb engine, krishiv engine"]
    mixed = clock_lines({"duckdb": engine, "krishiv": harness})
    assert mixed[0] == "- Clock: duckdb engine, krishiv harness"
    assert any("not comparable" in line for line in mixed)
    assert clock_lines({"old": {}}) == ["- Clock: old harness"]  # results from before the record had the key
    # An h2o result was always engine-timed, also the ones written before its record had the key.
    old_h2o = {"suite": "h2o-groupby"}
    assert clock_lines({"duckdb": old_h2o, "krishiv": old_h2o | {"timed_run": True}}) == [
        "- Clock: duckdb engine, krishiv engine"
    ]


def test_a_cpu_delta_needs_a_reading_taken_after_the_baseline():
    """When every read after the baseline fails the window has no CPU figure, not a made-up 0."""
    import subprocess
    import sys

    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        tree = TreeProc(p.pid, interval_s=0.01)
        tree.start()
        tree._cpu_fresh = False  # the reads after the baseline are the ones that failed
        tree.stop()
        assert tree.cpu_seconds is not None  # stop() itself reads the live process
        tree2 = TreeProc(p.pid, sample=False)
        tree2.start()
        p.kill()
        p.wait()
        tree2.stop()
        assert tree2.cpu_seconds is None  # the process was gone for every later read
    finally:
        p.kill()
        p.wait()


def test_tree_measure_records_the_trees_rss_at_start_as_the_baseline():
    from krishiv_bench.adapters.proc_mem import tree_measure

    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        for sample in (True, False):
            tree = TreeProc(p.pid, interval_s=0.01, sample=sample)
            tree.start()
            assert tree.baseline is not None
            assert tree.baseline > 0
            m = tree_measure(tree)
            assert m.baseline_rss_bytes == tree.baseline
            assert m.peak_rss_bytes is not None
            assert m.peak_rss_bytes >= m.baseline_rss_bytes
    finally:
        p.kill()
        p.wait()


def test_workers_spill_to_the_data_root_unless_told_otherwise(monkeypatch, tmp_path):
    from krishiv_bench.adapters.process import worker_env

    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    monkeypatch.delenv("TMPDIR", raising=False)
    monkeypatch.delenv("POLARS_TEMP_DIR", raising=False)
    env = worker_env()
    assert env["TMPDIR"] == env["POLARS_TEMP_DIR"] == str(tmp_path / "tmp" / "spill")
    assert (tmp_path / "tmp" / "spill").is_dir()
    monkeypatch.setenv("POLARS_TEMP_DIR", "/elsewhere")
    assert worker_env()["POLARS_TEMP_DIR"] == "/elsewhere"


def test_cpu_ratio_needs_enough_ticks_and_complete_samples():
    few = resources.cpu_pair_fields("a", "b", {"a": [0.01, 0.02], "b": [1.0, 1.0]}, num="b", den="a")
    assert few["a_cpu_mean_s"] == pytest.approx(0.015)
    assert few["cpu_ratio"] is None  # three ticks on one side
    hole = resources.cpu_pair_fields("a", "b", {"a": [1.0, None], "b": [1.0, 1.0]}, num="a", den="b")
    assert hole["a_cpu_mean_s"] is None
    assert hole["cpu_ratio"] is None
    assert resources.cpu_spent(CpuReading(2.0, 1), CpuReading(5.0, 1)) == 3.0
    assert resources.cpu_spent(None, CpuReading(5.0, 1)) is None
    assert resources.cpu_spent(CpuReading(2.0, 1), None) is None
    assert resources.cpu_spent(CpuReading(2.0, 1), CpuReading(5.0, 2)) is None  # another process: its whole life


def test_a_process_that_is_gone_has_no_cpu_reading():
    child = subprocess.Popen(["sleep", "60"])
    try:
        assert proc_mem.tree_cpu_seconds(child.pid) is not None
    finally:
        child.kill()
    os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
    assert proc_mem.tree_cpu_seconds(child.pid) is None  # exited, not reaped yet
    child.wait()
    assert proc_mem.tree_cpu_seconds(child.pid) is None


def test_duckdb_reports_the_cpu_its_runs_use(tmp_path: Path):
    from krishiv_bench.adapters import Dataset, Query
    from krishiv_bench.adapters.duckdb_engine import DuckDBEngine

    duck = DuckDBEngine(threads=1, memory_limit="1GB")
    duck.setup(Dataset("none", 1, tmp_path, []))
    try:
        before = duck.cpu_seconds_total()
        duck.run(Query("q", "select sum(hash(i)) from range(100000000) t(i)", "x"))
        spent = resources.cpu_spent(before, duck.cpu_seconds_total())
    finally:
        duck.teardown()
    assert spent is not None
    assert spent > 0.0


def test_the_report_lists_cpu_time_per_query():
    from krishiv_bench.report import cpu_table

    def res(**cpu):
        return {"queries": {q: {"cpu_seconds_median": c} for q, c in cpu.items()}}

    both = {"duckdb": res(q01=2.0, q02=0.01), "krishiv": res(q01=1.0, q02=0.02)}
    text = "\n".join(cpu_table(both, ["duckdb", "krishiv"], "duckdb", ["q01", "q02"]))
    assert "| q01 | 2000 | 1000 | 0.50x |" in text
    assert "| q02 | 10 | 20 | - |" in text
    assert "**0.50x** (1)" in text
    none = {"duckdb": res(q01=None), "krishiv": {"queries": {}}}
    assert cpu_table(none, ["duckdb", "krishiv"], "duckdb", ["q01"]) == []
