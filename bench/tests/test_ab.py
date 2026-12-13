"""Build-vs-build A/B: CLI parsing, correctness gate, ABBA order and --conf passthrough (fake runner)."""

from __future__ import annotations

import itertools
import json
import stat
import sys
import textwrap
from pathlib import Path

import pytest

from krishiv_bench import ab, cli
from krishiv_bench.adapters.base import CpuReading, Dataset, Query
from krishiv_bench.adapters.krishiv import KrishivEngine, runner_binary

# A runner that records its argv, supports --build-info only when asked to, and returns a result that embeds the
# value of the "mode" conf, so two runs with different confs produce different rows.
FAKE = textwrap.dedent(
    f"""\
    #!{sys.executable}
    import json, os, sys
    from urllib.parse import unquote
    import pyarrow as pa, pyarrow.parquet as pq
    argv = sys.argv[1:]
    if argv == ["--build-info"]:
        if os.path.exists(__file__ + ".buildinfo"):
            print(open(__file__ + ".buildinfo").read())
            sys.exit(0)
        sys.stderr.write("unknown argument --build-info\\n")
        sys.exit(1)
    open(__file__ + ".argv", "w").write(json.dumps(argv))
    mode = "default"
    for i, x in enumerate(argv):
        if x == "--conf" and argv[i + 1].startswith("mode="):
            mode = argv[i + 1].split("=", 1)[1]
    print("READY 1.0.0 t", flush=True)
    for line in sys.stdin:
        cmd = line.split()
        if cmd[0] == "QUIT":
            break
        if cmd[0] == "RUN":
            print("OK 1 0.250000", flush=True)
        else:
            out = unquote(cmd[2]); os.makedirs(out)
            pq.write_table(pa.table({{"m": [mode]}}), out + "/part-0.parquet")
            print("OK 1 0.250000", flush=True)
    """
)


def make_runner(tmp_path: Path, name: str, build_info: dict | None = None) -> Path:
    binary = tmp_path / name
    binary.write_text(FAKE)
    binary.chmod(binary.stat().st_mode | stat.S_IEXEC)
    if build_info is not None:
        Path(str(binary) + ".buildinfo").write_text(" ".join(f"{k}={v}" for k, v in build_info.items()))
    return binary


def q(sql: str = "select 1") -> Query:
    return Query("q01", sql, "tpch")


class Scripted:
    """An engine double: fixed rows, and a shared log of the timed runs in call order."""

    def __init__(self, side: str, rows: list[tuple], log: list[str], secs: float = 1.0, cpu: float | None = None):
        self.side, self.rows, self.log, self.secs, self.cpu = side, rows, log, secs, cpu
        self.used = 0.0

    def cpu_seconds_total(self):
        return None if self.cpu is None else CpuReading(self.used, 1)

    def run(self, query):
        return self.rows

    def timed_run(self, query):
        self.log.append(self.side)
        self.used += self.cpu or 0.0
        return len(self.rows), self.secs


def test_cpu_time_is_recorded_per_run_with_its_own_ratio():
    a, b = Scripted("a", [(1,)], [], 1.0, cpu=4.0), Scripted("b", [(1,)], [], 2.0, cpu=1.0)
    entry = ab.one_query(q(), a, b, reps=2)
    assert entry["a_cpu_s"] == [4.0] * 4  # the untimed correctness run is not in it
    assert (entry["a_cpu_mean_s"], entry["b_cpu_mean_s"], entry["cpu_ratio"]) == (4.0, 1.0, 0.25)
    assert entry["ratio"] == 2.0  # slower on the clock with a quarter of the CPU
    rec = {"load_at_start": 1.0, "queries": {"q01": entry}}
    rec["summary"] = ab.summarize_ab(rec)
    text = ab.markdown(rec)
    assert "| 4000 | 1000 | 0.25 |" in text
    assert "CPU time B/A, geomean over 1 queries: **0.25x**" in text


def test_an_engine_without_a_cpu_reading_has_no_cpu_ratio():
    entry = ab.one_query(q(), Scripted("a", [(1,)], []), Scripted("b", [(1,)], [], cpu=1.0), reps=1)
    assert entry["a_cpu_mean_s"] is None
    assert entry["b_cpu_mean_s"] == 1.0
    assert entry["cpu_ratio"] is None
    rec = {"load_at_start": 1.0, "queries": {"q01": entry}}
    rec["summary"] = ab.summarize_ab(rec)
    assert "cpu_geomean" not in rec["summary"]
    assert "CPU time" not in ab.markdown(rec)


def test_abba_order_is_interleaved_per_block():
    log: list[str] = []
    entry = ab.one_query(q(), Scripted("a", [(1,)], log), Scripted("b", [(1,)], log, 2.0), reps=2)
    assert log == list("abbaabba")
    assert entry["status"] == "ok"
    assert entry["ratio"] == 2.0  # B / A on the scripted seconds
    assert len(entry["a_s"]) == len(entry["b_s"]) == 4
    assert entry["a_spread"] == 0.0


def test_mismatch_fails_the_query_and_is_never_timed():
    log: list[str] = []
    entry = ab.one_query(q(), Scripted("a", [(1,)], log), Scripted("b", [(2,)], log), reps=3)
    assert entry["status"] == "failed"
    assert "differ" in entry["reason"]
    assert log == []  # no timed run happened


def test_type_aware_match_and_ordered_comparison():
    log: list[str] = []
    ok = ab.one_query(q(), Scripted("a", [(1, 2.0)], log), Scripted("b", [(1, 2.0 + 1e-12)], log), reps=1)
    assert ok["status"] == "ok"
    rows_a, rows_b = [(1,), (2,)], [(2,), (1,)]
    unordered = ab.one_query(q(), Scripted("a", rows_a, log), Scripted("b", rows_b, log), reps=1)
    ordered = ab.one_query(q("select a from t order by a"), Scripted("a", rows_a, log), Scripted("b", rows_b, log), 1)
    assert unordered["status"] == "ok"
    assert ordered["status"] == "failed"


def test_conf_reaches_the_runner_and_different_conf_is_a_mismatch(tmp_path: Path):
    runner = make_runner(tmp_path, "runner")
    ds = Dataset("tpch", 1, tmp_path, ["t"])
    same = [KrishivEngine(binary=runner, conf=[("mode", "x"), ("k", "a=b")]) for _ in range(2)]
    diff = [KrishivEngine(binary=runner, conf=[("mode", "x")]), KrishivEngine(binary=runner, conf=[("mode", "y")])]
    try:
        for e in same + diff:
            e.timeout_s = 10
            e.setup(ds)
        assert ("k", "a=b") in same[0].conf
        assert ab.one_query(q(), same[0], same[1], reps=1)["status"] == "ok"
        entry = ab.one_query(q(), diff[0], diff[1], reps=1)
        assert entry["status"] == "failed"
        assert "differ" in entry["reason"]
    finally:
        for e in same + diff:
            e.teardown()


def test_conf_argv_exact(tmp_path: Path):
    runner = make_runner(tmp_path, "runner")
    eng = KrishivEngine(threads=3, memory_limit="1g", binary=runner, conf=[("a.b", "1"), ("c", "x=y")])
    try:
        eng.setup(Dataset("tpch", 1, tmp_path, ["t"]))
        argv = json.loads(Path(str(runner) + ".argv").read_text())
        assert argv[-4:] == ["--conf", "a.b=1", "--conf", "c=x=y"]
        assert eng.config()["conf"] == ["a.b=1", "c=x=y"]
    finally:
        eng.teardown()


def test_dataset_defaults_do_not_carry_over_to_the_next_dataset(tmp_path: Path):
    runner = make_runner(tmp_path, "runner")
    a, b = tmp_path / "a", tmp_path / "b"
    for d, v in ((a, "true"), (b, "false")):
        d.mkdir()
        (d / "session.conf").write_text(f"k={v}\nonly.{d.name}=1\n")
    eng = KrishivEngine(binary=runner, conf=[("given", "x")])
    try:
        eng.setup(Dataset("asof", 1, a, ["t"]))
        assert eng.config()["conf"] == ["given=x", "k=true", "only.a=1"]
        eng.teardown()
        eng.setup(Dataset("asof", 1, b, ["t"]))
        assert eng.config()["conf"] == ["given=x", "k=false", "only.b=1"]
        argv = json.loads(Path(str(runner) + ".argv").read_text())
        assert argv[-6:] == ["--conf", "given=x", "--conf", "k=false", "--conf", "only.b=1"]
    finally:
        eng.teardown()


def test_an_explicit_conf_wins_over_the_dataset_default(tmp_path: Path):
    runner = make_runner(tmp_path, "runner")
    (tmp_path / "session.conf").write_text("k=true\n")
    eng = KrishivEngine(binary=runner, conf=[("k", "false")])
    try:
        eng.setup(Dataset("asof", 1, tmp_path, ["t"]))
        assert eng.config()["conf"] == ["k=false"]
    finally:
        eng.teardown()


def test_branch_alignment_is_recorded_when_the_runner_reports_it(tmp_path: Path):
    info = {"profile": "dist", "target-cpu": "x86-64-v3", "branch-align": "32B"}
    eng = KrishivEngine(binary=make_runner(tmp_path, "aligned", info))
    assert eng.runner_build_info() == {"build_profile": "dist", "target_cpu": "x86-64-v3", "branch_align": "32B"}


def test_the_allocator_the_runner_reports_is_recorded_but_not_compared(tmp_path: Path):
    info = {"profile": "dist", "target-cpu": "x86-64-v3", "allocator": "mimalloc+remap-8MiB"}
    eng = KrishivEngine(binary=make_runner(tmp_path, "remap", info))
    assert eng.build_info()["allocator"] == "mimalloc+remap-8MiB"
    # An A/B may compare allocators: the allocator is not a build flag the two sides must share.
    assert eng.runner_build_info() == {"build_profile": "dist", "target_cpu": "x86-64-v3"}
    # A runner too old to say ran plain mimalloc.
    old = {"profile": "dist", "target-cpu": "x86-64-v3"}
    assert KrishivEngine(binary=make_runner(tmp_path, "old", old)).build_info()["allocator"] == "mimalloc"
    # A runner that cannot answer (missing, or started on a CPU below its build level) may be any build.
    assert KrishivEngine(binary=tmp_path / "missing").build_info()["allocator"] == "unknown"
    # Nor can one that exits 0 but prints no build fields.
    assert KrishivEngine(binary=make_runner(tmp_path, "silent", {})).build_info()["allocator"] == "unknown"


def test_kernel_target_is_recorded_when_the_runner_reports_it(tmp_path: Path):
    info = {"profile": "dist", "target-cpu": "x86-64-v3", "branch-align": "32B", "kernel-target": "x86_64v3"}
    eng = KrishivEngine(binary=make_runner(tmp_path, "capped", info))
    build = eng.runner_build_info()
    assert build is not None
    assert build["kernel_target"] == "x86_64v3"
    # A capped side and an uncapped one are flagged like any other build difference.
    uncapped = {**build, "kernel_target": "x86_64v4"}
    msg = ab.build_mismatch({"a": {"build_info": build}, "b": {"build_info": uncapped}})
    assert msg is not None
    assert "kernel_target A=x86_64v3 B=x86_64v4" in msg


def test_pgo_is_recorded_when_the_runner_reports_it(tmp_path: Path):
    info = {"profile": "dist", "target-cpu": "x86-64-v3", "pgo": "66fd6c68"}
    eng = KrishivEngine(binary=make_runner(tmp_path, "pgo", info))
    build = eng.runner_build_info()
    assert build is not None
    assert build["pgo"] == "66fd6c68"


def test_build_mismatch_names_the_fields_that_differ():
    plain = {"build_profile": "dist", "target_cpu": "x86-64-v3"}
    aligned = {**plain, "branch_align": "32B"}
    off = {**plain, "branch_align": "off"}

    def sides(a, b):
        return {"a": {"build_info": a}, "b": {"build_info": b}}

    assert ab.build_mismatch(sides(aligned, aligned)) is None
    assert ab.build_mismatch(sides(None, aligned)) is None  # a runner that cannot say is not compared
    msg = ab.build_mismatch(sides(off, aligned))
    assert msg is not None
    assert "branch_align A=off B=32B" in msg
    assert "target_cpu" not in msg
    msg = ab.build_mismatch(sides(plain, aligned))
    assert msg is not None
    assert "branch_align A=unreported B=32B" in msg


def test_build_info_is_recorded_when_supported_and_skipped_otherwise(tmp_path: Path):
    old = KrishivEngine(binary=make_runner(tmp_path, "old"))
    new = KrishivEngine(binary=make_runner(tmp_path, "new", {"profile": "dist", "target-cpu": "x86-64-v3"}))
    assert old.runner_build_info() is None
    assert new.runner_build_info() == {"build_profile": "dist", "target_cpu": "x86-64-v3"}
    assert KrishivEngine(binary=tmp_path / "missing").runner_build_info() is None
    ds = Dataset("tpch", 1, tmp_path, ["t"])
    try:
        for e in (old, new):
            e.setup(ds)
        rec_old, rec_new = ab._side_record("A", old, None), ab._side_record("B", new, None)
        assert rec_old["build_info"] is None
        assert rec_old["git_sha"] is None
        assert rec_new["git_sha"] is None
        assert rec_new["build_info"] == {"build_profile": "dist", "target_cpu": "x86-64-v3"}
        assert ab._side_record("B", new, "explicit")["git_sha"] == "explicit"  # an explicit SHA wins
        assert rec_old["runner"] == str(old.binary)
        assert rec_old["version"] == "1.0.0"
    finally:
        for e in (old, new):
            e.teardown()


def test_parse_conf():
    assert ab.parse_conf(["a=1", "b=x=y", "c="]) == [("a", "1"), ("b", "x=y"), ("c", "")]
    assert ab.parse_conf(None) == []
    for bad in ("novalue", "=v"):
        with pytest.raises(ValueError, match="key=value"):
            ab.parse_conf([bad])


def test_cli_ab_arguments(monkeypatch: pytest.MonkeyPatch):
    seen: dict = {}
    monkeypatch.setattr(ab, "run_ab", lambda *a, **k: seen.update(args=a, kwargs=k))
    runners = ["--a-runner", "/m/r", "--b-runner", "/p/r"]
    confs = ["--a-conf", "x=1", "--b-conf", "x=2", "--b-conf", "y=3", "--a-sha", "aaa"]
    cli.main(["ab", "--suite", "tpch", "--sf", "10", *runners, *confs, "--reps", "2", "--queries", "q01,q05"])
    sf, dataset, a_run, b_run, a_conf, b_conf, reps, queries, *_rest = seen["args"]
    assert (sf, dataset, a_run, b_run) == (10.0, "tpch-duckdb", "/m/r", "/p/r")
    assert a_conf == [("x", "1")]
    assert b_conf == [("x", "2"), ("y", "3")]
    assert (reps, queries) == (2, ["q01", "q05"])
    assert seen["args"][-2:] == ("aaa", None)


def test_cli_ab_requires_both_runners_and_valid_conf(capsys):
    with pytest.raises(SystemExit):
        cli.main(["ab", "--a-runner", "/m/r"])
    with pytest.raises(SystemExit):
        cli.main(["ab", "--a-runner", "/a", "--b-runner", "/b", "--a-conf", "novalue"])
    assert "key=value" in capsys.readouterr().err


def test_runner_flag_wins_over_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("KRISHIV_BENCH_RUNNER", "/env/runner")
    assert runner_binary() == Path("/env/runner")
    assert runner_binary("/flag/runner") == Path("/flag/runner")
    assert KrishivEngine(binary="/flag/runner").binary == Path("/flag/runner")
    cli._set_runner("/cli/runner")  # the run/reproduce subcommands apply --runner through the env
    assert runner_binary() == Path("/cli/runner")
    cli._set_runner(None)
    assert runner_binary() == Path("/cli/runner")


def test_cli_runner_flag_is_accepted_by_every_subcommand(monkeypatch: pytest.MonkeyPatch):
    import krishiv_bench.abba as abba_mod

    monkeypatch.setenv("KRISHIV_BENCH_RUNNER", "/env/runner")
    seen: dict = {}
    monkeypatch.setattr(abba_mod, "run_abba", lambda *a, **k: seen.update(args=a))
    cli.main(["abba", "--runner", "/flag/runner"])
    assert seen["args"][-1] == "/flag/runner"
    monkeypatch.setattr(cli, "run_suite", lambda *a, **k: Path("/x"))
    cli.main(["run", "--engine", "krishiv", "--runner", "/flag2/runner"])
    import os

    assert os.environ["KRISHIV_BENCH_RUNNER"] == "/flag2/runner"


def test_run_ab_writes_both_sides_into_the_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import pyarrow as pa
    import pyarrow.parquet as pq

    data = tmp_path / "data"
    ds = data / "tpch-duckdb" / "sf1"
    ds.mkdir(parents=True)
    pq.write_table(pa.table({"a": [1]}), ds / "t.parquet")
    main_runner = make_runner(tmp_path, "main-runner", {"profile": "dist", "target-cpu": "x86-64-v3"})
    pr_runner = make_runner(tmp_path, "pr-runner")
    monkeypatch.setenv("KRISHIV_DATA", str(data))
    monkeypatch.setattr(ab, "load_queries", lambda *_, **__: [q()])
    settles: list[bool] = []
    # The settle wait must come before either runner starts (a started fake runner leaves its argv file behind).
    markers = [Path(str(r) + ".argv") for r in (main_runner, pr_runner)]
    monkeypatch.setattr(ab, "wait_idle", lambda: settles.append(any(m.exists() for m in markers)))
    out = ab.run_ab(
        1,
        "tpch-duckdb",
        str(main_runner),
        str(pr_runner),
        [("mode", "x")],
        [("mode", "x")],
        reps=1,
        a_sha="mainsha",
        b_sha="prsha",
    )
    assert settles == [False]
    rec = json.loads(out.read_text())
    assert rec["kind"] == "ab"
    side_a, side_b = rec["sides"]["a"], rec["sides"]["b"]
    assert (side_a["runner"], side_a["git_sha"]) == (str(main_runner), "mainsha")
    assert side_a["build_info"] == {"build_profile": "dist", "target_cpu": "x86-64-v3"}
    assert (side_b["runner"], side_b["git_sha"], side_b["build_info"]) == (str(pr_runner), "prsha", None)
    assert side_a["conf"] == side_b["conf"] == ["mode=x"]
    assert rec["queries"]["q01"]["status"] == "ok"
    assert rec["summary"]["queries_ok"] == 1
    assert "B/A geomean" in ab.markdown(rec)
    assert "build_mismatch" not in rec  # one runner cannot report its build: nothing to compare


def test_run_ab_records_and_prints_a_build_mismatch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys):
    import pyarrow as pa
    import pyarrow.parquet as pq

    data = tmp_path / "data"
    ds = data / "tpch-duckdb" / "sf1"
    ds.mkdir(parents=True)
    pq.write_table(pa.table({"a": [1]}), ds / "t.parquet")
    plain = {"profile": "dist", "target-cpu": "x86-64-v3", "branch-align": "off"}
    a_runner = make_runner(tmp_path, "a-runner", plain)
    b_runner = make_runner(tmp_path, "b-runner", {**plain, "branch-align": "32B"})
    monkeypatch.setenv("KRISHIV_DATA", str(data))
    monkeypatch.setattr(ab, "load_queries", lambda *_, **__: [q()])
    monkeypatch.setattr(ab, "wait_idle", lambda: None)
    out = ab.run_ab(1, "tpch-duckdb", str(a_runner), str(b_runner), [], [], reps=1)
    rec = json.loads(out.read_text())
    assert "branch_align A=off B=32B" in rec["build_mismatch"]
    assert "**Warning:** A and B runners are built differently" in ab.markdown(rec)
    assert "warning: A and B runners are built differently" in capsys.readouterr().out


def test_summary_geomean_and_ci_use_the_b_over_a_direction():
    log: list[str] = []
    entries = {
        f"q{i}": ab.one_query(q(), Scripted("a", [(1,)], log, 1.0), Scripted("b", [(1,)], log, 4.0), reps=2)
        for i in range(3)
    }
    record = {"queries": entries, "load_at_start": 0.0}
    summary = ab.summarize_ab(record)
    assert summary["geomean"] == pytest.approx(4.0)
    lo, hi = summary["geomean_ci95"]
    assert lo <= summary["geomean"] <= hi
    assert lo == pytest.approx(4.0)
    assert hi == pytest.approx(4.0)
    assert summary["median_spread_a"] == 0.0


_RUN_BRANCH = 'if cmd[0] == "RUN":\n        print("OK 1 0.250000", flush=True)'
_SPAN_BRANCH = (
    'if cmd[0] == "RUN":\n'
    "        t0 = time.monotonic_ns(); time.sleep(0.02)\n"
    '        open(os.environ["AB_SPAN_LOG"], "a").write(f"{t0} {time.monotonic_ns()} {__file__}\\n")\n'
    '        print("OK 1 0.250000", flush=True)'
)
assert _RUN_BRANCH in FAKE
SERIAL_RUNNER = FAKE.replace(_RUN_BRANCH, _SPAN_BRANCH).replace("import json, os, sys", "import json, os, sys, time")


def test_timed_runs_of_the_two_sides_never_overlap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    log = tmp_path / "spans.log"
    monkeypatch.setenv("AB_SPAN_LOG", str(log))
    runners = []
    for name in ("a-runner", "b-runner"):
        binary = tmp_path / name
        binary.write_text(SERIAL_RUNNER)
        binary.chmod(binary.stat().st_mode | stat.S_IEXEC)
        runners.append(binary)
    ds = Dataset("tpch", 1, tmp_path, ["t"])
    a, b = (KrishivEngine(binary=r) for r in runners)
    try:
        for e in (a, b):
            e.timeout_s = 10
            e.setup(ds)
        assert ab.one_query(q(), a, b, reps=3)["status"] == "ok"
    finally:
        a.teardown()
        b.teardown()
    spans = sorted((int(s), int(e), Path(f).name) for s, e, f in (ln.split() for ln in log.read_text().splitlines()))
    assert [n[0] for _, _, n in spans] == list("abba" * 3)
    for (_, end, _), (start, _, _) in itertools.pairwise(spans):
        assert end <= start  # one query on one runner at a time


def test_wait_idle_waits_for_the_load_to_decay(monkeypatch: pytest.MonkeyPatch):
    from krishiv_bench import abba

    loads = iter([9.0, 5.0, 1.0])
    sleeps: list[float] = []
    monkeypatch.setattr(abba, "loadavg", lambda: next(loads))
    monkeypatch.setattr(abba.time, "sleep", sleeps.append)
    abba.wait_idle()
    assert sleeps == [15, 15]
    monkeypatch.setattr(abba, "loadavg", lambda: 99.0)
    abba.wait_idle(max_wait_s=0)  # bounded: gives up without another sleep
    assert sleeps == [15, 15]
