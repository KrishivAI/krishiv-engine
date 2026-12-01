# SPDX-License-Identifier: Apache-2.0
from types import SimpleNamespace

import pytest

from krishiv_bench import pgo_train


class FakeEngine:
    def __init__(self, log, fail):
        self.log, self.fail = log, fail

    def timed_run(self, q):
        if q.id in self.fail:
            raise RuntimeError(f"boom {q.id}")

    def teardown(self):
        self.log.append("teardown")


def test_a_failed_query_restarts_the_runner_and_the_pass_goes_on(monkeypatch, tmp_path):
    queries = [SimpleNamespace(id=i) for i in ("q1", "q2", "q3")]
    monkeypatch.setattr(pgo_train, "dataset_dir", lambda suite, sf: tmp_path)
    monkeypatch.setattr(pgo_train, "discover_tables", lambda root: ["lineitem"])
    monkeypatch.setattr(pgo_train, "load_queries", lambda suite, engine: queries)
    monkeypatch.setenv("KRISHIV_KERNEL_TARGET", "x86_64v3")
    log, started = [], []

    def engine(runner, ds):
        started.append(runner)
        return FakeEngine(log, {"q2"})

    res = pgo_train.train("runner-G", "tpch", 1, engine=engine)
    assert (res.ok, len(res.failed), len(started), log.count("teardown")) == (2, 1, 2, 2)
    assert res.failed[0].startswith("q2: boom q2")
    assert res.line() == "TRAIN tpch sf1 target=x86_64v3 ok=2 failed=1"


def test_clickbench_reads_its_directory_and_no_data_is_refused(monkeypatch, tmp_path):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    assert pgo_train.train_root("clickbench", 1) == tmp_path / "clickbench"
    assert pgo_train.train_root("tpch", 1) != tmp_path / "clickbench"
    with pytest.raises(SystemExit, match="no clickbench data"):
        pgo_train.train("runner-G", "clickbench", 1, engine=lambda runner, ds: None)


def test_the_engine_is_the_named_runner_with_the_pass_timeout(monkeypatch, tmp_path):
    seen = []
    monkeypatch.setattr(pgo_train.KrishivEngine, "setup", lambda self, ds: seen.append(ds))
    ds = pgo_train.Dataset("tpch", 1, tmp_path, ["lineitem"])
    k = pgo_train._engine(str(tmp_path / "runner-G"), ds)
    assert (k.timeout_s, k.threads, seen) == (pgo_train.TIMEOUT_S, pgo_train.THREADS, [ds])


def test_the_cli_runs_a_pass_and_prints_its_line_and_failures(monkeypatch, capsys):
    from krishiv_bench import cli

    res = pgo_train.TrainResult("tpcds", 1, ok=3, failed=["q9: boom"])
    seen = []
    monkeypatch.setattr(pgo_train, "train", lambda runner, suite, sf: seen.append((runner, suite, sf)) or res)
    cli.main(["pgo-train", "runner-G", "tpcds", "--sf", "1"])
    assert seen == [("runner-G", "tpcds", 1)]
    out = capsys.readouterr().out
    assert res.line() in out
    assert "  FAILED q9: boom" in out
