# SPDX-License-Identifier: Apache-2.0
"""``krishiv-connect-bench`` against a fake Spark session and fake servers."""

import argparse
import subprocess
from types import SimpleNamespace

import pytest

from krishiv_bench import connect_bench, io_bench
from krishiv_bench.adapters.base import Measure


@pytest.fixture(autouse=True)
def data_root(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))


class Chain:
    """Any DataFrame, reader or writer: every call returns it again. ``collect`` answers from ``spark``."""

    def __init__(self, spark, sql=""):
        self.spark, self.sql = spark, sql

    def __getattr__(self, name):
        if name in ("read", "readStream", "write", "writeStream"):
            return self

        def call(*args, **kwargs):
            if name == "selectExpr":
                return Chain(self.spark, " ".join(args))
            if name == "option":
                self.spark.options[args[0]] = args[1]
            return self

        return call

    def collect(self):
        return self.spark.answer(self.sql)

    def count(self):
        return self.spark.count()


class FakeSpark(Chain):
    def __init__(self, rows=20):
        self.rows, self.options, self.committed = rows, {}, 0
        super().__init__(self)

    def answer(self, sql):
        if "percentile" in sql:
            return [[[1_000_000, 3_000_000]]]
        return [connect_bench.expected(self.rows)]

    def count(self):
        self.committed += 1
        return self.committed


def driver(name="spark-connect", spark=None, container="c"):
    engine = SimpleNamespace(
        spark=spark or FakeSpark(),
        container=container,
        begin_measure=lambda: None,
        end_measure=lambda: Measure(1, 1),
    )
    return SimpleNamespace(name=name, engine=engine)


def args(**over):
    base = {"rows": 20, "rate": 10, "seconds": 0.01, "iterations": 1, "warmup": 0, "connectors": ["jdbc", "kafka"]}
    return argparse.Namespace(**base | over)


@pytest.fixture
def servers(monkeypatch):
    statements = []

    def psql(sql):
        statements.append(sql)
        return ",".join(map(str, connect_bench.expected(20)))

    monkeypatch.setattr(connect_bench, "psql", psql)
    monkeypatch.setattr(connect_bench, "make_topic", statements.append)
    return statements


def test_the_cases_are_checked_and_krishiv_streams_are_not_measured(servers, monkeypatch):
    monkeypatch.setattr(connect_bench, "kill_and_restart", lambda d: None)
    cases = connect_bench.run_cases([driver("krishiv-connect"), driver()], args())
    status = {(c["connector"], c["op"], c["engine"]): c["status"] for c in cases}
    assert status["jdbc", "write", "krishiv-connect"] == "ok"
    assert status["kafka", "drain", "krishiv-connect"] == "not measured"
    assert [status["kafka", op, "spark-connect"] for op in connect_bench.OPS["kafka"]] == ["ok"] * 3
    found = {(c["op"], c["engine"]): c for c in cases}
    assert found["write", "spark-connect"]["rows_per_s"] > 0
    assert found["delay", "spark-connect"]["delay_p99_s"] == 3.0
    assert found["recovery", "spark-connect"]["recovery_s"] > 0
    assert any(s.startswith("DROP TABLE") for s in servers)
    text = connect_bench.markdown(cases, 20)
    assert "| kafka | delay | spark-connect | ok |" in text
    assert "Kafka is read from Rust only" in text


def test_spark_names_the_jdbc_driver_and_the_host_url_is_for_a_local_server(servers):
    spark = FakeSpark()
    connect_bench.jdbc_write(driver(spark=spark), 20, "t")
    assert spark.options["driver"] == "org.postgresql.Driver"
    assert spark.options["url"] == connect_bench.SPARK_PG
    local = FakeSpark()
    connect_bench.jdbc_write(driver("krishiv-connect", local, container=None), 20, "t")
    assert "driver" not in local.options
    assert local.options["url"] == connect_bench.HOST_PG


def test_a_wrong_answer_has_no_time(servers):
    cases = connect_bench.run_cases([driver(spark=FakeSpark(rows=19))], args(connectors=["kafka"]))
    assert cases[0]["status"] == "wrong"
    assert "seconds" not in cases[0]


def test_an_error_is_a_result_of_the_case(monkeypatch):
    def refuse(*_):
        raise ConnectionError("no broker")

    monkeypatch.setattr(connect_bench, "make_topic", refuse)
    cases = connect_bench.run_cases([driver()], args(connectors=["kafka"], iterations=2))
    assert [c["status"] for c in cases] == ["failed"] * 3
    assert "no broker" in connect_bench.markdown(cases, 20)


def test_the_servers_are_driven_with_docker(monkeypatch):
    calls = []

    def run(cmd, **_):
        calls.append(cmd)
        return SimpleNamespace(stdout="1,2\n")

    monkeypatch.setattr(subprocess, "run", run)
    assert connect_bench.psql("SELECT 1") == "1,2"
    connect_bench.make_topic("t")
    assert calls[1][-4:] == ["--topic", "t", "--partitions", "4"]
    spark = FakeSpark()
    session = SimpleNamespace(sql=lambda _: SimpleNamespace(collect=lambda: [[1]]))
    target = driver(spark=spark)
    target.engine._session = lambda: session
    connect_bench.kill_and_restart(target)
    assert [c[1] for c in calls[2:]] == ["kill", "start"]
    assert target.engine.spark is None  # the next _session() call makes it


def test_waiting_gives_up():
    with pytest.raises(TimeoutError, match="no output"):
        connect_bench.wait_for(lambda: False, 0, "no output", pause=0)
    broken = SimpleNamespace(read=None)
    assert connect_bench.committed(broken, "/x") == 0


def test_main_writes_the_report(monkeypatch, capsys, servers):
    fake = driver()
    fake.setup = lambda root: None
    fake.teardown = lambda: None
    fake.engine.version = lambda: "4.2.0"
    fake.engine.config = dict
    monkeypatch.setattr(connect_bench, "make_driver", lambda _: fake)
    monkeypatch.setattr(connect_bench, "SparkDriver", SimpleNamespace)
    connect_bench.main(["--engines", "spark-connect", "--connectors", "jdbc", "--rows", "20", "--warmup", "0"])
    assert "report: " in capsys.readouterr().out
    assert next(io_bench.results_dir().glob("*.json")).exists()


@pytest.mark.parametrize("bad", [["--rows", "0"], ["--engines", ""], ["--seconds", "0"]])
def test_bad_arguments_are_refused(bad):
    with pytest.raises(SystemExit) as e:
        connect_bench.main(bad)
    assert e.value.code == 2
