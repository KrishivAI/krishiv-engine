"""reproduce mode: worker protocol, process engines (timeout / crash), correctness verdicts, summaries."""

from __future__ import annotations

import contextlib
import io
import os
import select
import signal
import subprocess
import sys
import threading
import time
from decimal import Decimal
from pathlib import Path
from typing import ClassVar

import pytest

from krishiv_bench import reproduce, worker
from krishiv_bench.adapters import Dataset, Engine, Query, make_engine
from krishiv_bench.adapters.base import table_path
from krishiv_bench.adapters.process import EngineCrashed, EngineError, EngineTimeout, ProcessEngine


@pytest.fixture(scope="module")
def tiny(tmp_path_factory) -> Dataset:
    import duckdb

    root = tmp_path_factory.mktemp("tiny")
    duckdb.sql(f"COPY (SELECT range AS a, range % 3 AS g FROM range(1000)) TO '{root / 't.parquet'}' (FORMAT parquet)")
    return Dataset("tiny", 1, root, ["t"])


_BLOCKING_WORKER = """
import os, subprocess, sys, time
from krishiv_bench import worker

ready, pidfile = sys.argv[1], sys.argv[2]
out = os.fdopen(os.dup(1), "wb")
os.dup2(2, 1)
inp = sys.stdin.buffer
while True:
    req = worker.recv(inp)
    if req["op"] == "quit":
        break
    if req["op"] == "setup":
        worker.send(out, {"ok": {"version": "blocking", "config": {}, "build": {}}})
    elif req["query"].sql == "block":
        child = subprocess.Popen(["sleep", "300"])  # a descendant in the worker's process group
        open(pidfile, "w").write(str(child.pid))
        open(ready, "w").write("1")  # in flight: signal readiness, then block until killed
        time.sleep(3600)
    else:
        worker.send(out, {"ok": [(7,)] if req["op"] == "run" else (1, 0.001)})
"""


@pytest.fixture
def blocking_worker(tmp_path: Path, monkeypatch) -> tuple[Path, Path]:
    """Make ProcessEngine start a test worker that blocks on the query ``block`` until it is killed.

    Returns (ready file, descendant pid file). No timing assumption: the worker signals that it is blocked, and
    the engine's timeout is the only thing that ends it.
    """
    script, ready, pidfile = tmp_path / "blocking_worker.py", tmp_path / "ready", tmp_path / "descendant.pid"
    script.write_text(_BLOCKING_WORKER)
    real_popen = subprocess.Popen

    def popen(argv, **kw):
        return real_popen([sys.executable, "-I", str(script), str(ready), str(pidfile)], **kw)

    monkeypatch.setattr(subprocess, "Popen", popen)
    return ready, pidfile


def q(sql: str, qid: str = "q01") -> Query:
    return Query(qid, sql, "tpch")


def test_frame_roundtrip_keeps_types():
    buf = io.BytesIO()
    worker.send(buf, {"ok": [(1, Decimal("1.50"), None, "x")]})
    buf.seek(0)
    assert worker.recv(buf) == {"ok": [(1, Decimal("1.50"), None, "x")]}


def test_recv_on_closed_pipe_raises():
    with pytest.raises(EOFError):
        worker.recv(io.BytesIO(b"\x01"))


def test_table_path_file_dir_and_missing(tmp_path: Path):
    (tmp_path / "a.parquet").write_bytes(b"")
    (tmp_path / "hits").mkdir()
    (tmp_path / "hits" / "p0.parquet").write_bytes(b"")
    ds = Dataset("d", 1, tmp_path, ["a", "hits"])
    assert table_path(ds, "a").endswith("a.parquet")
    assert table_path(ds, "hits").endswith("hits/*.parquet")
    with pytest.raises(FileNotFoundError):
        table_path(ds, "nope")


def test_make_engine_knows_the_reference_engines():
    for name in ("polars", "datafusion", "spark-local", "sail"):
        assert make_engine(name, threads=2, memory_limit="1g").name == name
    with pytest.raises(ValueError, match="unknown engine"):
        make_engine("nope")


def test_process_engine_runs_and_reports_errors(tiny):
    eng = ProcessEngine("duckdb", 2, 1, 60)
    eng.setup(tiny)
    try:
        assert eng.run(q("SELECT count(*), sum(a) FROM t")) == [(1000, 499500)]
        n, secs = eng.timed_run(q("SELECT g, count(*) FROM t GROUP BY g"))
        assert n == 3
        assert secs > 0
        with pytest.raises(EngineError, match="Catalog"):
            eng.run(q("SELECT * FROM missing"))
        assert eng.run(q("SELECT 1")) == [(1,)]  # still usable after an engine error
        assert eng.version()
        assert eng.config()["threads"] == 2
    finally:
        eng.teardown()


def test_process_engine_timeout_kills_and_restarts(tiny, blocking_worker):
    ready, _ = blocking_worker
    eng = ProcessEngine("duckdb", 2, 1, 1.0)
    eng.setup(tiny)
    try:
        with pytest.raises(EngineTimeout):
            eng.run(q("block"))
        assert ready.exists()  # the query was in flight (blocked), not finished
        assert eng._proc is None
        assert eng.run(q("SELECT 7")) == [(7,)]  # restarted lazily
    finally:
        eng.teardown()


def test_resolve_dataset_discovers_files_and_part_dirs(tmp_path: Path, monkeypatch):
    root = tmp_path / "clickbench"
    (root / "hits").mkdir(parents=True)
    (root / "hits" / "p0.parquet").write_bytes(b"")
    (root / "other.parquet").write_bytes(b"")
    (root / "empty").mkdir()
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    assert reproduce.resolve_dataset("clickbench", None, 1).tables == ["hits", "other"]
    with pytest.raises(SystemExit):
        reproduce.resolve_dataset("tpch", None, 1)


def test_resolve_dataset_tpch_default_finds_what_the_generator_writes(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    with pytest.raises(SystemExit, match="krishiv-datasets tpch --sf 10"):
        reproduce.resolve_dataset("tpch", None, 10)
    (tmp_path / "tpch" / "sf10").mkdir(parents=True)
    (tmp_path / "tpch" / "sf10" / "lineitem.parquet").write_bytes(b"")
    assert reproduce.resolve_dataset("tpch", None, 10).name == "tpch"
    # An existing tpch-duckdb directory stays the default, and a named dataset is never replaced.
    (tmp_path / "tpch-duckdb" / "sf10").mkdir(parents=True)
    (tmp_path / "tpch-duckdb" / "sf10" / "lineitem.parquet").write_bytes(b"")
    assert reproduce.resolve_dataset("tpch", None, 10).name == "tpch-duckdb"
    with pytest.raises(SystemExit):
        reproduce.resolve_dataset("tpch", "tpch-dbgen@2.0.0", 10)


class Fake(Engine):
    """Engine stub returning canned rows."""

    def __init__(self, rows=None, exc: Exception | None = None):
        self.rows, self.exc = rows, exc

    def version(self) -> str:
        return "fake"

    def setup(self, dataset: Dataset) -> None:
        pass

    def run(self, query: Query):
        if self.exc:
            raise self.exc
        return self.rows


def test_correctness_flags_mismatch_error_and_timeout():
    qm = {n: q("SELECT x FROM t ORDER BY x") for n in ("duckdb", "krishiv", "a", "b", "c")}
    engines = {
        "duckdb": Fake([(1,), (2,)]),
        "krishiv": Fake([(1,), (2,)]),
        "a": Fake([(1,), (3,)]),
        "b": Fake(exc=EngineError("boom")),
        "c": Fake(exc=EngineTimeout("slow")),
    }
    verdict, nrows = reproduce.correctness(qm, engines)
    assert nrows == 2
    assert verdict["duckdb"]["status"] == verdict["krishiv"]["status"] == "ok"
    assert verdict["a"]["status"] == "mismatch"
    assert "value mismatch" in verdict["a"]["reason"]
    assert verdict["b"]["status"] == "error"
    assert verdict["c"]["status"] == "timeout"


def test_correctness_records_difference_from_krishiv_when_duckdb_agrees():
    qm = {n: q("SELECT x FROM t") for n in ("duckdb", "krishiv", "a")}
    engines = {"duckdb": Fake([(1,)]), "krishiv": Fake([(2,)]), "a": Fake([(1,)])}
    verdict, _ = reproduce.correctness(qm, engines)
    assert verdict["krishiv"]["status"] == "mismatch"
    assert verdict["a"]["status"] == "ok"
    assert "vs_krishiv" in verdict["a"]


def test_correctness_without_reference_marks_everything_failed():
    qm = {n: q("SELECT 1") for n in ("duckdb", "a")}
    verdict, nrows = reproduce.correctness(qm, {"duckdb": Fake(exc=EngineError("x")), "a": Fake([(1,)])})
    assert nrows == 0
    assert verdict["duckdb"]["status"] == "error"
    assert verdict["a"]["status"] == "error"


def test_ours_query_interleaves_and_summarizes(tiny):
    engines = {n: ProcessEngine(n, 2, 1, 60) for n in ("duckdb", "polars")}
    for e in engines.values():
        e.setup(tiny)
    try:
        qm = {n: q("SELECT g, count(*) AS c FROM t GROUP BY g") for n in engines}
        ent = reproduce.ours_query(qm, engines, reps=2, timeout_s=60)
    finally:
        for e in engines.values():
            e.teardown()
    assert ent["engines"]["duckdb"]["status"] == "ok"
    assert len(ent["engines"]["duckdb"]["samples_s"]) == 4
    pol = ent["engines"]["polars"]
    assert pol["status"] == "ok"
    assert len(pol["samples_s"]) == 4
    assert pol["ratio_ci95"][0] <= pol["ratio_ci95"][1]
    assert ent["engines"]["duckdb"]["cpu_seconds_median"] >= 0
    assert pol["cpu_seconds_median"] >= 0
    record = {
        "methods": ["ours"],
        "engines": {"duckdb": {}, "polars": {}},
        "queries": {"q01": ent, "q02": {"engines": {"polars": {"status": "mismatch"}}}},
        "load_at_start": 0.5,
    }
    s = reproduce.summarize(record)
    assert s["indicative"] is False
    assert s["ours"]["polars"]["n"] == 1
    assert s["ours"]["polars"]["statuses"] == {"ok": 1, "mismatch": 1}
    assert "polars" in reproduce.markdown(
        {**record, "suite": "tpch", "dataset": {"scale_factor": 1}, "pinned": {"threads": 2}, "summary": s}
    )


def test_process_engine_reports_the_cpu_seconds_of_a_timed_run(tiny):
    eng = ProcessEngine("duckdb", 2, 1, 120)
    eng.setup(tiny)
    try:
        assert eng.last_cpu_seconds is None
        eng.timed_run(q("SELECT sum(a * a) FROM range(300000000) t(a)"))
        busy = eng.last_cpu_seconds
        assert busy is not None
        assert busy > 0.05  # real work, read from the worker's /proc entries
        eng.timed_run(q("SELECT 1"))
        assert eng.last_cpu_seconds is not None
        assert eng.last_cpu_seconds < busy
    finally:
        eng.teardown()


def test_process_engine_has_no_cpu_reading_after_a_timeout(tiny, blocking_worker):
    eng = ProcessEngine("duckdb", 2, 1, 1.0)
    eng.setup(tiny)
    try:
        with pytest.raises(EngineTimeout):
            eng.timed_run(q("block"))
        assert eng.last_cpu_seconds is None
    finally:
        eng.teardown()


def test_theirs_query_best_of_runs(tiny):
    ok = reproduce.theirs_query("duckdb", q("SELECT count(*) FROM t"), tiny, 2, 1, 3, 60, 1)
    assert ok["status"] == "ok"
    assert len(ok["runs_s"]) == 3
    assert ok["best_s"] == min(ok["runs_s"])
    assert ok["first_s"] == ok["runs_s"][0]


def test_theirs_query_timeout(tiny, blocking_worker):
    ready, _ = blocking_worker
    slow = reproduce.theirs_query("duckdb", q("block"), tiny, 2, 1, 3, 1.0, 1)
    assert slow["status"] == "timeout"
    assert ready.exists()


def test_summarize_theirs_and_krishiv_gap():
    def eng(best):
        return {"status": "ok", "theirs": {"status": "ok", "best_s": best}}

    record = {
        "methods": ["theirs"],
        "engines": {"krishiv": {}, "duckdb": {}, "polars": {}},
        "queries": {
            "q01": {"engines": {"krishiv": eng(4.0), "duckdb": eng(1.0), "polars": eng(2.0)}},
            "q02": {"engines": {"krishiv": eng(9.0), "duckdb": eng(1.0), "polars": eng(1.0)}},
        },
        "load_at_start": 9.0,
    }
    s = reproduce.summarize(record)
    assert s["indicative"] is True
    assert s["theirs"]["krishiv"]["geomean"] == pytest.approx(6.0)
    assert s["theirs"]["polars"]["geomean"] == pytest.approx(2**0.5)
    assert s["theirs"]["polars"]["krishiv_over_engine_geomean"] == pytest.approx((2.0 * 9.0) ** 0.5)
    assert s["theirs"]["krishiv"]["worst_query"] == "q02"


def test_failed_setup_kills_worker_and_retries_clean(tmp_path: Path):
    ds = Dataset("d", 1, tmp_path, ["missing"])  # table_path raises in the worker's setup
    eng = ProcessEngine("duckdb", 2, 1, 60)
    with pytest.raises(EngineError):
        eng.setup(ds)
    assert eng._proc is None  # not left half-initialised; the next request starts a fresh worker
    with pytest.raises(EngineError):
        eng.run(q("SELECT 1"))
    assert eng._proc is None
    eng.teardown()


class BadSetup(Fake):
    def setup(self, dataset: Dataset) -> None:
        raise EngineError("no tables")


def test_setup_engines_drops_failed_non_reference_engine(tiny):
    engines = {"duckdb": Fake([(1,)]), "polars": BadSetup(), "datafusion": Fake([(1,)])}
    failed = reproduce.setup_engines(engines, tiny)
    assert list(engines) == ["duckdb", "datafusion"]
    assert failed["polars"]["status"] == "error"
    assert "no tables" in failed["polars"]["reason"]


def test_setup_engines_reference_failure_is_fatal(tiny):
    with pytest.raises(SystemExit, match="setup failed"):
        reproduce.setup_engines({"duckdb": BadSetup(), "polars": Fake([(1,)])}, tiny)


def test_cli_rejects_bad_methods(capsys):
    from krishiv_bench import cli

    for bad in ("our", "", "ours,,x"):
        with pytest.raises(SystemExit) as exc:
            cli.main(["reproduce", "--methods", bad])
        assert exc.value.code == 2
    assert "--methods" in capsys.readouterr().err


def test_cli_refuses_a_cgroup_cap_without_sequential(capsys):
    from krishiv_bench import cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["reproduce", "--cgroup-gb", "8"])
    assert exc.value.code == 2
    assert "--cgroup-gb needs --sequential" in capsys.readouterr().err


def _wait_for(path: Path) -> None:
    """Block until the worker signals readiness (an event, not a duration; the bound only stops a hung test)."""
    deadline = time.monotonic() + 60
    while not path.exists():
        assert time.monotonic() < deadline, "worker never signalled readiness"
        time.sleep(0.01)


@pytest.mark.skipif(not hasattr(os, "pidfd_open"), reason="needs Linux pidfd and /proc")
def test_kill_takes_down_descendants_in_the_worker_process_group(tiny, blocking_worker):
    """``ProcessEngine.kill`` is what the timeout path runs; it must reach the worker's descendants too."""
    ready, pidfile = blocking_worker
    eng = ProcessEngine("duckdb", 2, 1, None)  # no timeout: only the explicit kill below ends the worker
    eng.setup(tiny)
    errors: list[BaseException] = []

    def run_blocked():
        try:
            eng.run(q("block"))
        except EngineCrashed as e:  # the killed worker's pipe closes
            errors.append(e)

    t = threading.Thread(target=run_blocked)
    t.start()
    fd = -1
    try:
        _wait_for(ready)
        # The worker is alive and holds its child, so the pid is that child; a pidfd keeps naming it even if the
        # number is reused later.
        fd = os.pidfd_open(int(pidfile.read_text()))
        eng.kill()
        exited, _, _ = select.select([fd], [], [], 10)  # a pidfd becomes readable when its process exits
        assert exited, "descendant survived the process-group kill"
    finally:
        if fd >= 0:
            with contextlib.suppress(ProcessLookupError):
                signal.pidfd_send_signal(fd, signal.SIGKILL)
            os.close(fd)
        eng.kill()
        t.join(30)
    assert len(errors) == 1


class CountingEngine(Fake):
    def __init__(self, counts):
        super().__init__()
        self.counts = iter(counts)

    def timed_run(self, query: Query):
        return next(self.counts), 0.1


def test_theirs_query_rejects_row_count_drift(tiny, monkeypatch):
    engines = iter([CountingEngine([3, 3]), CountingEngine([3, 4])])
    monkeypatch.setattr(reproduce, "ProcessEngine", lambda *a, **k: next(engines))
    ok = reproduce.theirs_query("x", q("SELECT 1"), tiny, 1, 1, 2, 60, nrows=3)
    assert ok["status"] == "ok"
    bad = reproduce.theirs_query("x", q("SELECT 1"), tiny, 1, 1, 2, 60, nrows=3)
    assert bad["status"] == "error"
    assert bad["reason"] == "EngineError: timed run returned 4 rows, expected 3"
    assert bad["error_class"] == "EngineError"
    assert bad["error_message"] == "timed run returned 4 rows, expected 3"
    assert "best_s" not in bad
    assert "runs_s" not in bad


def test_run_reproduce_rejects_nonpositive_reps_and_runs():
    with pytest.raises(SystemExit, match="at least 1"):
        reproduce.run_reproduce("tpch", 1, reps=0)
    with pytest.raises(SystemExit, match="at least 1"):
        reproduce.run_reproduce("tpch", 1, runs=-1)


def test_a_timed_run_whose_result_differs_from_the_verified_one_fails():
    import pytest

    from krishiv_bench.adapters.base import Engine, Query
    from krishiv_bench.adapters.process import EngineError
    from krishiv_bench.reproduce import _timed

    class Eng(Engine):
        def __init__(self, got):
            self.got = got

        def version(self):
            return "x"

        def setup(self, dataset):
            pass

        def run(self, query):
            return []

        def timed_run(self, query):
            return 3, 0.5

        def result_checksum(self):
            return self.got

    q = Query("q", "SELECT 1", "tpch")
    good = {"kinds": ["rows"], "values": [3]}
    assert _timed(Eng(good), q, 3, good) == 0.5
    with pytest.raises(EngineError, match="checksum differs"):
        _timed(Eng({"kinds": ["rows"], "values": [4]}), q, 3, good)
    with pytest.raises(EngineError, match="returned 3 rows"):
        _timed(Eng(good), q, 4, good)


def test_polars_sql_errors_are_unsupported_not_failures():
    from krishiv_bench.adapters.process import EngineCrashed, EngineError, EngineTimeout
    from krishiv_bench.reproduce import _answer_status

    assert _answer_status("polars", EngineError("SQLInterfaceError: unsupported SQL")) == "unsupported"
    assert _answer_status("polars-streaming", EngineError("ColumnNotFoundError: x")) == "unsupported"
    assert _answer_status("polars", EngineError("MemoryError: x")) == "error"
    # run-time errors of SQL Polars does plan are failures, not missing support
    assert _answer_status("polars", EngineError("ComputeError: cannot compare string with numeric type")) == "error"
    assert (
        _answer_status("polars", EngineError("InvalidOperationError: conversion from `str` to `i32` failed")) == "error"
    )
    assert _answer_status("duckdb", EngineError("SQLInterfaceError: x")) == "error"
    assert _answer_status("polars", EngineTimeout("slow")) == "timeout"
    assert _answer_status("polars", EngineCrashed("died")) == "error"


def test_polars_streaming_engine_gives_the_same_rows(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from krishiv_bench.adapters import make_engine
    from krishiv_bench.adapters.base import Dataset, Query

    pq.write_table(pa.table({"a": [3, 1, 2], "b": ["x", "y", "z"]}), tmp_path / "t.parquet")
    ds = Dataset("t", 1, tmp_path, ["t"])
    out = {}
    for name in ("polars", "polars-streaming"):
        e = make_engine(name, threads=2)
        e.setup(ds)
        q = Query("q", "SELECT b, a FROM t ORDER BY a", "tpch")
        out[name] = e.run(q)
        assert e.timed_run(q)[0] == 3
        assert e.result_checksum() is not None
        assert e.config()["engine"] == ("streaming" if name.endswith("streaming") else "default")
    assert out["polars"] == out["polars-streaming"] == [("y", 1), ("z", 2), ("x", 3)]


def test_check_description_says_what_was_compared():
    assert reproduce.check_description("spark-connect", None).startswith("row count only")
    dump = reproduce.check_description("krishiv", {"kinds": [], "values": [], "source": "dump"})
    assert "separate untimed DUMP run" in dump
    run = reproduce.check_description("krishiv", {"kinds": [], "values": [], "source": "run"})
    assert "taken by the runner after the clock stops" in run
    assert "timed run's own result" in reproduce.check_description("duckdb", {"kinds": [], "values": []})


class Scripted(Fake):
    """A stand-in for ``ProcessEngine`` in ``sequential_query``: canned rows, optional failures, a teardown count."""

    instances: ClassVar[list[Scripted]] = []

    def __init__(self, name, rows=None, timed_exc=None, setup_exc=None, checksum=False, source=None):
        super().__init__(rows)
        self.canned: list[tuple] = rows or []
        self.name, self.timed_exc, self.setup_exc, self.checksum = name, timed_exc, setup_exc, checksum
        self.source = source  # the "source" a Krishiv checksum carries: "run" (RUN_CHECKED) or "dump"
        self.torn_down = 0
        Scripted.instances.append(self)

    def result_checksum(self):
        got = super().result_checksum()
        return {**got, "source": self.source} if got is not None and self.source else got

    def setup(self, dataset):
        if self.setup_exc:
            raise self.setup_exc

    def config(self):
        return {}

    def build_info(self):
        return {}

    def timed_run(self, query):
        if self.timed_exc:
            raise self.timed_exc
        if self.checksum:
            import pyarrow as pa

            self._pending = pa.table({"a": [r[0] for r in self.canned]})
        return len(self.canned), 0.1

    def teardown(self):
        self.torn_down += 1


def _sequential(monkeypatch, tiny, engines, names):
    """Runs ``sequential_query`` with ``ProcessEngine`` replaced by ``engines[run_name]``."""
    Scripted.instances = []
    monkeypatch.setattr(reproduce, "ProcessEngine", lambda run_name, *a, **k: engines[run_name]())
    qm = {n: q("SELECT a FROM t") for n in names}
    return reproduce.sequential_query(qm, names, tiny, 1, 1, None, 2, 60)


def test_sequential_query_records_how_each_engine_was_checked(monkeypatch, tiny):
    rows = [(1,), (2,)]
    entry, infos = _sequential(
        monkeypatch,
        tiny,
        {
            "duckdb": lambda: Scripted("duckdb", rows, checksum=True),
            "krishiv": lambda: Scripted("krishiv", rows, checksum=True, source="run"),
            "spark-connect": lambda: Scripted("spark-connect", rows),
        },
        ["duckdb", "krishiv", "spark-connect"],
    )
    got = entry["engines"]
    assert entry["rows"] == 2
    assert got["duckdb"]["result_check"].startswith("row count and order-independent checksum")
    assert "taken by the runner after the clock stops" in got["krishiv"]["result_check"]
    assert got["spark-connect"]["result_check"].startswith("row count only")
    assert all(len(got[n]["samples_s"]) == 2 for n in got)
    assert set(infos) == {"duckdb", "krishiv", "spark-connect"}
    assert all(i.torn_down == 1 for i in Scripted.instances)


def test_sequential_query_without_a_reference_answer_fails_the_others_and_times_nothing(monkeypatch, tiny):
    entry, _ = _sequential(
        monkeypatch,
        tiny,
        {
            "duckdb": lambda: Scripted("duckdb", setup_exc=EngineError("no tables")),
            "krishiv": lambda: Scripted("krishiv", [(1,)]),
        },
        ["duckdb", "krishiv"],
    )
    assert entry["engines"]["duckdb"]["status"] == "error"
    assert entry["engines"]["krishiv"]["reason"].endswith("no DuckDB reference result")
    assert all("median_s" not in e for e in entry["engines"].values())


def test_sequential_query_checks_against_krishiv_when_asked_and_duckdb_has_no_answer(monkeypatch, tiny):
    rows = [(1,), (2,)]
    engines = {
        "duckdb": lambda: Scripted("duckdb", setup_exc=EngineCrashed("worker died")),
        "krishiv": lambda: Scripted("krishiv", rows, checksum=True),
        "polars-streaming": lambda: Scripted("polars-streaming", rows, checksum=True),
        "spark-connect": lambda: Scripted("spark-connect", [(1,), (3,)]),
    }
    names = ["duckdb", "krishiv", "polars-streaming", "spark-connect"]
    Scripted.instances = []
    monkeypatch.setattr(reproduce, "ProcessEngine", lambda run_name, *a, **k: engines[run_name]())
    qm = {n: q("SELECT a FROM t") for n in names}
    entry, _ = reproduce.sequential_query(qm, names, tiny, 1, 1, None, 2, 60, krishiv_reference=True)
    got = entry["engines"]
    assert got["krishiv"]["status"] == "ok"
    assert got["krishiv"]["note"].startswith("unverified")
    assert got["krishiv"]["verified"] is False
    assert len(got["krishiv"]["samples_s"]) == 2
    assert got["polars-streaming"]["status"] == "ok"
    assert got["polars-streaming"]["reference"].startswith("krishiv")
    assert len(got["polars-streaming"]["samples_s"]) == 2
    assert got["spark-connect"]["status"] == "mismatch"
    assert "median_s" not in got["spark-connect"]


class Spilling(Scripted):
    """A scripted engine whose timed runs write 500 (the untimed baseline), then 300, 200 bytes to storage."""

    def timed_run(self, query):
        self.writes = getattr(self, "writes", 0) + 1
        self.last_write_bytes = [500, 300, 200][(self.writes - 1) % 3]
        return super().timed_run(query)


def test_sequential_query_records_the_most_one_timed_run_spilled(monkeypatch, tiny):
    rows = [(1,), (2,)]
    entry, _ = _sequential(
        monkeypatch,
        tiny,
        {
            "duckdb": lambda: Scripted("duckdb", rows, checksum=True),
            "krishiv": lambda: Spilling("krishiv", rows, checksum=True),
        },
        ["duckdb", "krishiv"],
    )
    # the untimed baseline run wrote 500, the two samples 300 and 200: only the samples count
    assert entry["engines"]["krishiv"]["spill_bytes_max"] == 300
    assert "spill_bytes_max" not in entry["engines"]["duckdb"]  # no write figure measured


def test_sequential_query_fails_the_others_when_neither_duckdb_nor_krishiv_answers(monkeypatch, tiny):
    rows = [(1,), (2,)]
    engines = {
        "duckdb": lambda: Scripted("duckdb", setup_exc=EngineCrashed("worker died")),
        "krishiv": lambda: Scripted("krishiv", setup_exc=EngineCrashed("worker died")),
        "polars-streaming": lambda: Scripted("polars-streaming", rows, checksum=True),
    }
    names = ["duckdb", "krishiv", "polars-streaming"]
    Scripted.instances = []
    monkeypatch.setattr(reproduce, "ProcessEngine", lambda run_name, *a, **k: engines[run_name]())
    qm = {n: q("SELECT a FROM t") for n in names}
    entry, _ = reproduce.sequential_query(qm, names, tiny, 1, 1, None, 2, 60, krishiv_reference=True)
    got = entry["engines"]
    assert got["krishiv"]["status"] != "ok"
    assert got["polars-streaming"]["status"] == "error"
    assert "no DuckDB reference" in got["polars-streaming"]["reason"]


def test_sequential_query_runs_polars_again_with_the_streaming_engine_after_a_crash(monkeypatch, tiny):
    rows = [(1,), (2,)]
    entry, _ = _sequential(
        monkeypatch,
        tiny,
        {
            "duckdb": lambda: Scripted("duckdb", rows, checksum=True),
            "polars": lambda: Scripted("polars", setup_exc=EngineCrashed("worker died")),
            "polars-streaming": lambda: Scripted("polars-streaming", rows, checksum=True),
        },
        ["duckdb", "polars"],
    )
    polars = entry["engines"]["polars"]
    assert polars["status"] == "ok"
    assert polars["engine_mode"].startswith("streaming")
    assert len(polars["samples_s"]) == 2
    assert all(i.torn_down == 1 for i in Scripted.instances)  # the crashed attempt was torn down too


def test_sequential_query_tears_down_after_a_timeout_and_keeps_the_other_engines(monkeypatch, tiny):
    rows = [(1,)]
    entry, _ = _sequential(
        monkeypatch,
        tiny,
        {
            "duckdb": lambda: Scripted("duckdb", rows, checksum=True),
            "krishiv": lambda: Scripted("krishiv", rows, timed_exc=EngineTimeout("too slow")),
        },
        ["duckdb", "krishiv"],
    )
    assert entry["engines"]["krishiv"]["status"] == "timeout"
    assert entry["engines"]["duckdb"]["median_s"] == pytest.approx(0.1)
    assert [i.torn_down for i in Scripted.instances] == [1, 1]


def test_a_capped_worker_starts_inside_a_systemd_scope_with_no_swap(monkeypatch, tiny):
    started = []

    class Stop(Exception):
        pass

    def popen(argv, **kw):
        started.append(argv)
        raise Stop

    monkeypatch.setattr(subprocess, "Popen", popen)
    for cap, scoped in ((8, True), (None, False)):
        eng = ProcessEngine("duckdb", 2, 4, 5.0, cap_gb=cap)
        eng._dataset = tiny
        with pytest.raises(Stop):
            eng._start()
        argv = started[-1]
        assert (argv[:3] == ["systemd-run", "--user", "--scope"]) is scoped
        if scoped:
            assert "MemoryMax=8G" in argv
            assert "MemorySwapMax=0" in argv
        assert argv[argv.index("-m") + 1] == "krishiv_bench.worker"


def test_a_limit_that_may_cut_a_tie_is_checked_by_row_count_only():
    from krishiv_bench.adapters.base import Query

    limited = Query("q10", "SELECT a FROM t ORDER BY b LIMIT 20", "tpch")
    plain = Query("q01", "SELECT a FROM t ORDER BY b", "tpch")
    assert not reproduce._checksummed(limited)
    assert reproduce._checksummed(plain)
    assert reproduce.check_description("duckdb", {"kinds": [], "values": []}, limited).startswith("row count only")
    assert "own result" in reproduce.check_description("duckdb", {"kinds": [], "values": []}, plain)

    class Eng(Fake):
        def timed_run(self, query):
            return 3, 0.5

        def result_checksum(self):
            return {"kinds": ["rows"], "values": [4]}

    # A different checksum is accepted for the limited query and refused for the plain one.
    base = {"kinds": ["rows"], "values": [3]}
    assert reproduce._timed(Eng(), limited, 3, base) == 0.5
    with pytest.raises(EngineError, match="checksum differs"):
        reproduce._timed(Eng(), plain, 3, base)


def test_sequential_query_keeps_the_other_engines_timings_when_duckdb_fails_in_timing(monkeypatch, tiny):
    rows = [(1,)]
    entry, _ = _sequential(
        monkeypatch,
        tiny,
        {
            "duckdb": lambda: Scripted("duckdb", rows, timed_exc=EngineTimeout("too slow")),
            "krishiv": lambda: Scripted("krishiv", rows, checksum=True),
        },
        ["duckdb", "krishiv"],
    )
    assert entry["engines"]["duckdb"]["status"] == "timeout"
    krishiv = entry["engines"]["krishiv"]
    assert krishiv["median_s"] == pytest.approx(0.1)
    assert "ratio" not in krishiv  # no reference timing to divide by


def test_sequential_query_profiles_krishiv_when_asked(monkeypatch, tiny):
    rows = [(1,)]

    class Profiled(Scripted):
        def profile(self, query):
            return {"rows": 1, "seconds": 0.2, "phases": []}

    def run(profile):
        Scripted.instances = []
        engines = {
            "duckdb": lambda: Scripted("duckdb", rows, checksum=True),
            "krishiv": lambda: Profiled("krishiv", rows),
        }
        monkeypatch.setattr(reproduce, "ProcessEngine", lambda run_name, *a, **k: engines[run_name]())
        qm = {n: q("SELECT a FROM t") for n in engines}
        return reproduce.sequential_query(qm, list(engines), tiny, 1, 1, None, 1, 60, profile)[0]

    assert run(True)["engines"]["krishiv"]["profile"] == {"rows": 1, "seconds": 0.2, "phases": []}
    assert "profile" not in run(False)["engines"]["krishiv"]
    # An engine without a profile mode reports why instead of failing the query.
    monkeypatch.setattr(reproduce, "ProcessEngine", lambda run_name, *a, **k: Scripted(run_name, rows, checksum=True))
    qm = {n: q("SELECT a FROM t") for n in ("duckdb", "krishiv")}
    got = reproduce.sequential_query(qm, ["duckdb", "krishiv"], tiny, 1, 1, None, 1, 60, True)[0]
    assert "no profile mode" in got["engines"]["krishiv"]["profile_error"]


def test_an_adapter_does_not_keep_a_result_nobody_took(tiny):
    from krishiv_bench.adapters.duckdb_engine import DuckDBEngine

    eng = DuckDBEngine(threads=1)
    eng.setup(tiny)
    try:
        eng.timed_run(q("SELECT a FROM t"))
        assert eng._pending is not None
        with pytest.raises(Exception, match="nope"):
            eng.timed_run(q("SELECT nope FROM t"))
        assert eng._pending is None  # the first result was released before the second run started
    finally:
        eng.teardown()


def test_datafusion_keeps_the_schema_of_an_empty_answer():
    pytest.importorskip("datafusion")
    import pyarrow as pa

    from krishiv_bench.adapters.datafusion_engine import DataFusionEngine
    from krishiv_bench.result_check import checksum

    schema = pa.schema([("a", pa.int64()), ("s", pa.string())])
    table = DataFusionEngine()._as_arrow(([], schema))
    assert table.schema == schema
    assert checksum(table)["values"][0] == 0


def test_datafusion_takes_the_batches_own_schema():
    """DataFusion 55's batches can disagree with its plan schema (decimal precision, nullability): the table takes the
    first batch's schema, later batches are cast to it, and the checksum is the one of the same values on the plan's."""
    pytest.importorskip("datafusion")
    import pyarrow as pa

    from krishiv_bench.adapters.datafusion_engine import DataFusionEngine
    from krishiv_bench.result_check import checksum

    plan = pa.schema([pa.field("d", pa.decimal128(27, 2)), pa.field("n", pa.int64())])
    first = pa.schema([pa.field("d", pa.decimal128(17, 2), nullable=False), pa.field("n", pa.int64(), nullable=False)])
    later = pa.schema([pa.field("d", pa.decimal128(18, 2), nullable=False), pa.field("n", pa.int64(), nullable=False)])
    d1 = pa.array([Decimal("1.25"), Decimal("-3.50")], pa.decimal128(17, 2))
    b1 = pa.record_batch([d1, pa.array([1, 2])], schema=first)
    b2 = pa.record_batch([pa.array([Decimal("7.00")], pa.decimal128(18, 2)), pa.array([3])], schema=later)
    table = DataFusionEngine()._as_arrow(([b1, b2], plan))
    assert table.schema == first
    assert table.num_rows == 3
    on_plan = pa.Table.from_batches([b.cast(plan) for b in (b1, b2)], schema=plan)
    assert checksum(table) == checksum(on_plan)


def test_datafusion_normalizes_identifiers_except_on_clickbench(tiny, tmp_path):
    pytest.importorskip("datafusion")
    import duckdb

    from krishiv_bench.adapters.datafusion_engine import DataFusionEngine

    eng = DataFusionEngine(threads=1)
    eng.setup(tiny)
    # TPC-DS q49 spells one alias `CATALOG` and `catalog`.
    assert eng.run(q("SELECT a AS CATALOG FROM t ORDER BY catalog LIMIT 2")) == [(0,), (1,)]
    duckdb.sql(f"COPY (SELECT 7 AS EventDate) TO '{tmp_path / 'hits.parquet'}' (FORMAT parquet)")
    eng = DataFusionEngine(threads=1)
    eng.setup(Dataset("clickbench", 1, tmp_path, ["hits"]))
    # ClickBench's CamelCase columns are unquoted in its queries.
    assert eng.run(q("SELECT EventDate FROM hits")) == [(7,)]


def test_a_failing_result_run_drops_the_engine_from_the_samples(tiny):
    class Boom(Fake):
        def timed_run(self, query):
            raise EngineError("result run exploded")

    engines = {"duckdb": CountingEngine([2]), "polars": Boom()}
    entry: dict = {"engines": {}}
    samples = {"duckdb": [], "polars": []}
    sums = reproduce._baselines({n: q("SELECT 1") for n in engines}, engines, list(engines), 2, entry, samples)
    assert list(samples) == ["duckdb"]
    assert entry["engines"]["polars"]["status"] == "error"
    assert "result run: result run exploded" in entry["engines"]["polars"]["reason"]
    assert sums == {"duckdb": None}  # a stub that kept no result has no checksum


def test_the_worker_serves_checksum_and_profile(tiny):
    eng = ProcessEngine("duckdb", 1, 1, 60)
    eng.setup(tiny)
    try:
        n, _ = eng.timed_run(q("SELECT a, g FROM t"))
        assert n == 1000
        sums = eng.result_checksum()
        assert sums is not None
        assert sums["values"][0] == 1000
        assert eng.result_checksum() is None  # taken once
        with pytest.raises(EngineError, match="no profile mode"):
            eng.profile(q("SELECT 1"))
    finally:
        eng.teardown()


def test_krishiv_checksums_a_separate_dump_of_the_query(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from krishiv_bench.adapters.krishiv import KrishivEngine
    from krishiv_bench.result_check import checksum, same

    eng = object.__new__(KrishivEngine)
    eng._tmp = tmp_path / "work"
    eng._tmp.mkdir()
    eng._pending = None
    eng._run_checksum = None
    assert eng.result_checksum() is None  # nothing ran

    table = pa.table({"a": [1, 2, 3], "s": ["x", "y", "z"]})

    def dump(query, out):  # the runner writes a directory of part files
        out.mkdir()
        pq.write_table(table.slice(0, 2), out / "part-0.parquet")
        pq.write_table(table.slice(2), out / "part-1.parquet")

    monkeypatch.setattr(eng, "dump", dump)
    eng._pending = q("SELECT a, s FROM t")
    got = eng.result_checksum()
    assert got is not None
    assert same(got, checksum(table))
    assert eng._pending is None
    assert not list(eng._tmp.glob("*.chk"))  # the dump is removed
    assert got["source"] == "dump"


def _krishiv_with_replies(tmp_path, monkeypatch, replies, checked=True):
    """A ``KrishivEngine`` whose runner answers from ``replies`` (a function of the command line)."""
    from krishiv_bench.adapters.krishiv import KrishivEngine

    eng = object.__new__(KrishivEngine)
    eng._tmp = tmp_path
    eng._pending = None
    eng._run_checksum = None
    eng.checksum_in_run = checked
    sent: list[str] = []

    def command(text):
        sent.append(text.split(" ", 1)[0])
        return replies(text)

    monkeypatch.setattr(eng, "_command", command)
    return eng, sent


def test_krishiv_run_checked_hands_back_the_checksum_of_the_timed_run(tmp_path, monkeypatch):
    sums = '{"kinds":["rows"],"values":[3],"source":"run"}'
    eng, sent = _krishiv_with_replies(tmp_path, monkeypatch, lambda text: f"3 0.25 {sums}")
    assert eng.timed_run(q("SELECT 1")) == (3, 0.25)
    assert sent == ["RUN_CHECKED"]
    assert eng.result_checksum() == {"kinds": ["rows"], "values": [3], "source": "run"}
    assert eng.result_checksum() is None  # taken once; nothing pending for a DUMP either


def test_krishiv_falls_back_to_run_and_dump_for_a_runner_without_run_checked(tmp_path, monkeypatch):
    from krishiv_bench.adapters.krishiv import RunnerError

    def replies(text):
        if text.startswith("RUN_CHECKED"):
            raise RunnerError("bad command: RUN_CHECKED /x")
        return "3 0.5"

    eng, sent = _krishiv_with_replies(tmp_path, monkeypatch, replies)
    assert eng.timed_run(q("SELECT 1")) == (3, 0.5)
    assert sent == ["RUN_CHECKED", "RUN"]
    assert eng.checksum_in_run is False  # not asked again
    assert eng._pending is not None  # the checksum will come from a DUMP
    assert eng.timed_run(q("SELECT 1")) == (3, 0.5)
    assert sent[2:] == ["RUN"]
    # Any other runner error is the query's, not a reason to fall back.
    eng.checksum_in_run = True
    monkeypatch.setattr(eng, "_command", lambda text: (_ for _ in ()).throw(RunnerError("DIVIDE_BY_ZERO")))
    with pytest.raises(RunnerError, match="DIVIDE_BY_ZERO"):
        eng.timed_run(q("SELECT 1"))


def test_krishiv_without_the_option_times_with_run(tmp_path, monkeypatch):
    eng, sent = _krishiv_with_replies(tmp_path, monkeypatch, lambda text: "2 0.1", checked=False)
    assert eng.timed_run(q("SELECT 1")) == (2, 0.1)
    assert sent == ["RUN"]


@pytest.mark.parametrize(
    ("sql", "status"),
    [
        ("SELECT no_such_function(a) FROM t", "unsupported"),
        ("SELECT zzz FROM t", "unsupported"),
        ("SELECT FROM WHERE", "unsupported"),
        ("SELECT CAST(b AS INT) FROM t", "error"),
        ("SELECT * FROM t WHERE a = b", "error"),
        ("SELECT b + 1 FROM t", "error"),
        ("SELECT (SELECT a FROM t) FROM t", "error"),
    ],
)
def test_the_polars_statuses_follow_what_real_polars_raises(sql: str, status: str):
    """Real Polars errors, formatted as the worker reports them, get the status the narrowed set gives them."""
    import polars as pl

    from krishiv_bench.adapters.process import EngineError
    from krishiv_bench.errors import describe_error
    from krishiv_bench.reproduce import _answer_status

    t = pl.DataFrame({"a": [1, 2], "b": ["x", "y"]}).lazy()
    with pytest.raises(Exception) as raised:  # noqa: PT011  # whichever class Polars raises is what is classified
        pl.SQLContext(t=t).execute(sql).collect()
    e = raised.value
    assert _answer_status("polars", EngineError(describe_error(e))) == status, describe_error(e)[:80]


@pytest.mark.parametrize(
    ("sql", "rows"),
    [
        ("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r", 3),
        ("SELECT * FROM t, LATERAL (SELECT * FROM t) x", 4),
    ],
)
def test_polars_2_2_runs_what_older_polars_refused(sql: str, rows: int):
    """The pinned Polars plans these, so a run of them is never reported unsupported."""
    import polars as pl

    t = pl.DataFrame({"a": [1, 2], "b": ["x", "y"]}).lazy()
    assert pl.SQLContext(t=t).execute(sql).collect().height == rows


def test_write_record_replaces_the_file_whole_and_leaves_no_temp(tmp_path: Path):
    import json

    f = tmp_path / "r.json"
    reproduce._write_record(f, {"complete": False, "queries": {"q01": {}}})
    reproduce._write_record(f, {"complete": True, "queries": {"q01": {}, "q02": {}}})
    assert json.loads(f.read_text()) == {"complete": True, "queries": {"q01": {}, "q02": {}}}
    assert [p.name for p in tmp_path.iterdir()] == ["r.json"]


def test_quixote_engine_runs_and_checksums(tiny):
    pytest.importorskip("quixote")
    eng = make_engine("quixote", threads=2, memory_limit="1g")
    eng.setup(tiny)
    try:
        q = Query("q", "select g, count(*) c from t group by g order by g", "tiny")
        assert eng.run(q) == [(0, 334), (1, 333), (2, 333)]
        assert eng.timed_run(q)[0] == 3
        assert eng.result_checksum() is not None
        assert eng.config()["primary_key_declared"] is False
    finally:
        eng.teardown()
