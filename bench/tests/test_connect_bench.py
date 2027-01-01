# SPDX-License-Identifier: Apache-2.0
"""``krishiv-connect-bench`` against a fake Spark session and fake servers."""

import argparse
import contextlib
import subprocess
import threading
import time
from types import SimpleNamespace

import pytest

from krishiv_bench import connect_bench, io_bench
from krishiv_bench.adapters.base import Measure


@pytest.fixture(autouse=True)
def data_root(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))


@pytest.fixture(autouse=True)
def no_docker(monkeypatch):
    """No test reaches a real container: one that expects a command puts its own ``subprocess.run`` in place."""
    real = subprocess.run

    def run(cmd, *args, **kwargs):
        assert cmd[0] != "docker", f"a test ran {cmd}"
        return real(cmd, *args, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)


class Chain:
    """Any DataFrame, reader, writer or query: every call returns it again. ``source`` says what was read."""

    def __init__(self, spark, sql="", source=None, unique=False):
        self.spark, self.sql, self.source, self.unique = spark, sql, source, unique

    @property
    def isActive(self):
        return not self.spark.dead

    def exception(self):
        return self.spark.failure

    @property
    def id(self):
        return "query" if self.spark.checkpoint else str(self.spark.started)

    @property
    def lastProgress(self):
        # A batch that ends while the producer stops is in the progress only afterwards.
        # A batch ends between one look at the progress and the next one.
        moved = self.spark.looks
        self.spark.looks += 1
        return {"sources": [{"endOffset": str(moved + self.spark.killed + self.spark.ended)}]}

    def exceptAll(self, other):
        return SimpleNamespace(count=lambda: self.spark.changed)

    def __getattr__(self, name):
        if name in ("read", "readStream", "write", "writeStream"):
            return self

        def call(*args, **kwargs):
            if name == "selectExpr":
                self.spark.selected.append(" ".join(args))
                return Chain(self.spark, " ".join(args), self.source, self.unique)
            if name == "distinct":
                return Chain(self.spark, self.sql, self.source, unique=True)
            if name == "where":
                self.spark.selected.append(args[0])
                if args[0].startswith("n > "):
                    return Chain(self.spark, source="repeated")
                if args[0].startswith(("at ", "unix_micros(")):
                    return Chain(self.spark, self.sql, self.source)
                if args[0].startswith("id < "):
                    self.spark.bound = int(args[0].removeprefix("id < "))
                    return Chain(self.spark, source="produced")
                return Chain(self.spark, source="altered")
            if name == "parquet":
                return Chain(self.spark, source="sink")
            if name == "format" and args == ("kafka",):
                return Chain(self.spark, source="topic")
            if name == "option":
                self.spark.options[args[0]] = args[1]
            if name == "start":
                self.spark.running += 1
                self.spark.started += 1
                self.spark.ended = False
                if not self.spark.killed:  # a new case: its producer has not moved yet
                    self.spark.looks = 0
            if name == "awaitTermination":
                assert args, "a wait without a limit"
            if name in ("stop", "awaitTermination"):
                self.spark.running = max(0, self.spark.running - 1)
                self.spark.stops += 1
                self.spark.ended = True
            if name == "awaitTermination":
                return self.spark.ends
            return self

        return call

    def collect(self):
        return self.spark.answer(self.sql, self.source, self.unique)

    def count(self):
        return self.spark.records(self.source)


class FakeSpark(Chain):
    """A topic of ``rows`` rows. The sink grows while a query runs, then holds ``rows - lost + again`` of them."""

    def __init__(
        self,
        rows=20,
        lost=0,
        again=0,
        changed=0,
        altered=0,
        missing=0,
        dead=False,
        failure=None,
        ends=True,
        checkpoint=True,
        repeated=0,
    ):
        self.rows, self.lost, self.again, self.changed, self.altered = rows, lost, again, changed, altered
        self.dead, self.failure, self.ends = dead, failure, ends
        self.missing, self.bound, self.repeated = missing, 0, repeated
        self.checkpoint, self.started = checkpoint, 0
        self.options, self.selected, self.polls, self.running, self.stops = {}, [], 0, 0, 0
        self.ended, self.stuck, self.killed, self.looks = False, False, False, 0
        super().__init__(self)

    def answer(self, sql, source, unique):
        if "percentile" in sql:
            return [[[1_000_000, 3_000_000]]]
        if "min(at)" in sql:
            return [[int((time.time() + 1) * 1e6)]]
        found = connect_bench.expected(self.rows - (self.lost if source == "sink" else 0))
        if source == "sink" and not unique:
            found[0] += self.again
        return [found]

    def records(self, source):
        if source == "produced":
            return self.bound - self.missing
        if source == "altered":
            return self.altered
        if source == "repeated":
            return self.repeated
        if source == "topic":
            return self.rows
        if not self.running:
            return self.rows - self.lost + self.again
        self.polls += 1
        return 1 if self.stuck else self.polls * 10


def driver(name="spark-connect", spark=None, container="c"):
    engine = SimpleNamespace(
        spark=spark or FakeSpark(),
        container=container,
        conf=[],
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
        return "" if "to_regclass" in sql else ",".join(map(str, [*connect_bench.expected(20), 0, 0]))

    monkeypatch.setattr(connect_bench, "psql", psql)
    monkeypatch.setattr(connect_bench, "make_topic", statements.append)
    monkeypatch.setattr(connect_bench, "drop_topic", lambda t: statements.append(f"drop {t}"))
    monkeypatch.setattr(connect_bench, "remove", lambda c, path: statements.append(f"remove {path}"))

    def restart(driver, case=None):
        driver.engine.spark.killed = True
        return time.time(), time.time()

    monkeypatch.setattr(connect_bench, "kill_and_restart", restart)
    return statements


def test_the_cases_are_checked_and_krishiv_streams_are_not_measured(servers, monkeypatch):
    monkeypatch.setattr(connect_bench, "check_owns", lambda *_: None)
    cases = connect_bench.run_cases([driver("krishiv-connect"), driver()], args())
    status = {(c["connector"], c["op"], c["engine"]): c["status"] for c in cases}
    assert status["jdbc", "write", "krishiv-connect"] == "ok"
    assert status["jdbc", "write", "spark-connect"] == "ok"
    assert status["kafka", "drain", "krishiv-connect"] == "not measured"
    assert [status["kafka", op, "spark-connect"] for op in connect_bench.OPS["kafka"]] == ["ok"] * 3
    found = {(c["op"], c["engine"]): c for c in cases}
    assert found["write", "spark-connect"]["rows_per_s"] > 0
    assert found["delay", "spark-connect"]["delay_p99_s"] == 3.0
    assert found["recovery", "spark-connect"]["recovery_s"] > 0
    assert any(s.startswith("DROP TABLE") for s in servers)
    made = [s for s in servers if s.startswith("bench-")]
    assert [s.removeprefix("drop ") for s in servers if s.startswith("drop ")] == made
    assert len([s for s in servers if s.startswith("remove ")]) == len(made) == 3
    assert "rows_per_s" not in found["delay", "spark-connect"]
    assert "rows_per_s" not in found["recovery", "spark-connect"]
    text = connect_bench.markdown(cases, 20)
    assert "| kafka | delay | spark-connect | ok |" in text
    assert "Kafka is read from Rust only" in text


@pytest.mark.parametrize(
    ("offsets", "status"), [((1, 1, 3), "wrong"), ((1, 3, 3), "ok")]
)  # first one stalls for the window
def test_a_producer_that_stalls_after_its_first_batch_is_not_a_delay(servers, monkeypatch, offsets, status):
    read = iter(offsets)
    monkeypatch.setattr(connect_bench, "produced", lambda query, rate: next(read) * rate)
    monkeypatch.setattr(connect_bench.time, "sleep", lambda _: None)
    fake = driver(spark=FakeSpark(rows=30))
    assert connect_bench.kafka_case(fake, "delay", 30, 10, 2.0, "s")["status"] == status


def test_a_delay_of_a_short_window_still_needs_rows(servers, monkeypatch):
    monkeypatch.setattr(connect_bench, "produced", lambda query, rate: rate)
    assert connect_bench.kafka_case(driver(), "delay", 20, 10, 0.01, "s")["status"] == "wrong"


def test_a_consumer_that_stalls_after_its_first_batch_is_not_a_delay(servers, monkeypatch):
    fake = FakeSpark()
    fake.stuck = True
    assert connect_bench.kafka_case(driver(spark=fake), "delay", 20, 10, 0.01, "s")["status"] == "wrong"


@pytest.mark.parametrize(("acked", "end", "status"), [(3, 4, "wrong"), (3, 6, "ok"), (1, 6, "wrong")])
def test_a_stall_before_or_after_the_restart_is_not_a_recovery(servers, monkeypatch, acked, end, status):
    # both ends of the first window, the kill, recovered, both ends of the second window, the stop
    read = iter((1, acked, acked, 4, 4, end, end))
    monkeypatch.setattr(connect_bench, "produced", lambda query, rate: next(read) * rate)
    monkeypatch.setattr(connect_bench.time, "sleep", lambda _: None)
    fake = driver(spark=FakeSpark(rows=60))
    assert connect_bench.kafka_case(fake, "recovery", 60, 10, 0.01, "s")["status"] == status


@pytest.mark.parametrize(
    ("spark", "status"),
    [
        (FakeSpark, ["ok", "ok", "ok"]),
        (lambda: FakeSpark(again=5), ["wrong", "wrong", "ok"]),  # a row twice: only a kill allows it
        (lambda: FakeSpark(lost=1), ["wrong", "wrong", "wrong"]),
        (lambda: FakeSpark(changed=2), ["wrong", "wrong", "wrong"]),  # the same aggregates, other rows
        (lambda: FakeSpark(altered=1), ["ok", "wrong", "wrong"]),  # both sides alike, neither what was to be sent
        (lambda: FakeSpark(missing=1), ["ok", "wrong", "wrong"]),  # a row lost before the topic
        (lambda: FakeSpark(repeated=1), ["ok", "ok", "wrong"]),  # a row more often than one replay explains
    ],
)
def test_a_stream_is_compared_with_its_topic(servers, spark, status):
    fake = spark()
    cases = []
    for op in connect_bench.OPS["kafka"]:
        fake.polls = 0
        cases.append(connect_bench.kafka_case(driver(spark=fake), op, 20, 10, 0.01, op))
    # the drain has no topic read of its own: its rows are compared with the generated ones
    assert [c["status"] for c in cases] == status
    assert any("timestamp AS sent" in sql for sql in fake.selected)


def test_a_failed_stream_stops_its_queries_and_removes_what_it_made(servers, monkeypatch, capsys):
    real = connect_bench.wait_for

    def never(done, seconds, what, **kwargs):
        if what != "no output":
            return real(done, seconds, what, **kwargs)
        raise TimeoutError(what)

    monkeypatch.setattr(connect_bench, "wait_for", never)
    spark = FakeSpark()
    with pytest.raises(TimeoutError):
        connect_bench.kafka_case(driver(spark=spark), "delay", 20, 10, 0.01, "t")
    assert (spark.running, spark.stops) == (0, 2)
    assert servers[-2:] == ["drop bench-t", f"remove {connect_bench.SINK}/t"]

    def refuse(_):
        raise OSError("broker gone")

    monkeypatch.setattr(connect_bench, "drop_topic", refuse)
    with pytest.raises(TimeoutError):
        connect_bench.kafka_case(driver(), "delay", 20, 10, 0.01, "u")
    assert "left behind by u: broker gone" in capsys.readouterr().err


def test_spark_names_the_jdbc_driver(servers):
    spark = FakeSpark()
    connect_bench.jdbc_write(driver(spark=spark), 20, "t")
    assert spark.options["driver"] == "org.postgresql.Driver"
    assert spark.options["url"] == connect_bench.SPARK_PG
    assert any("FILTER (WHERE name IS DISTINCT FROM" in s for s in servers)


@pytest.mark.parametrize("over", [{"dead": True}, {"failure": "lost the broker"}])
@pytest.mark.parametrize("op", ["delay", "recovery"])
def test_a_stream_that_ended_on_its_own_fails_the_case(servers, op, over):
    with pytest.raises(RuntimeError, match="the producer query stopped"):
        connect_bench.kafka_case(driver(spark=FakeSpark(**over)), op, 20, 10, 0.01, "t")


def test_delay_and_recovery_times_are_medians():
    base: dict = {"status": "ok", "seconds": 1.0, "rows": 1, "want": [1], "answer": [1]}
    base |= {"bytes": None, "cpu_seconds": None, "peak_rss_bytes": None}
    samples = [base | {"recovery_s": v} for v in (1.0, 4.0)]
    assert connect_bench.result_of(samples, 0)["recovery_s"] == 2.5


def test_the_run_holds_the_bench_lock(monkeypatch, servers):
    held = []

    @contextlib.contextmanager
    def lock():
        held.append(True)
        yield 0.0
        held.pop()

    def cases(*_):
        assert held
        return []

    monkeypatch.setattr(connect_bench, "bench_lock", lock)
    monkeypatch.setattr(connect_bench, "run_cases", cases)
    fake = driver()
    fake.setup, fake.teardown = lambda root: None, lambda: None
    fake.engine.version, fake.engine.config = lambda: "4.2.0", dict
    monkeypatch.setattr(connect_bench, "make_driver", lambda _: fake)
    monkeypatch.setattr(connect_bench, "SparkDriver", SimpleNamespace)
    connect_bench.main(["--engines", "spark-connect"])
    assert not held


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


def test_the_servers_are_driven_with_docker(monkeypatch, tmp_path):
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    monkeypatch.setenv("DOCKER_HOST", "unix:///var/run/docker.sock")
    calls = []

    def run(cmd, **_):
        calls.append(cmd)
        return SimpleNamespace(stdout="127.0.0.1:15002\n" if cmd[1] == "port" else "1,2\n")

    monkeypatch.setattr(subprocess, "run", run)
    assert connect_bench.psql("SELECT 1") == "1,2"
    connect_bench.make_topic("t")
    assert calls[1][-4:] == ["--topic", "t", "--partitions", "4"]
    connect_bench.drop_topic("t")
    assert calls[2][-3:] == ["--delete", "--topic", "t"]
    connect_bench.remove("c", "/tmp/spark/x")
    assert calls[3] == ["docker", "exec", "c", "rm", "-rf", "/tmp/spark/x"]
    local = tmp_path / "stream"
    local.mkdir()
    connect_bench.remove(None, str(local))
    assert not local.exists()
    del calls[2:]
    spark = FakeSpark()
    session = SimpleNamespace(sql=lambda _: SimpleNamespace(collect=lambda: [[1]]))
    target = driver(spark=spark)
    for elsewhere in ("sc://127.0.0.1:15999", "sc://127.0.0.2:15002"):
        target.engine.remote = elsewhere
        with pytest.raises(RuntimeError, match="does not serve"):
            connect_bench.kill_and_restart(target)
        assert [c[1] for c in calls[2:]] == ["port"]  # nothing was killed
        del calls[2:]
    target.engine.remote = "sc://127.0.0.1:15002"
    stopped = []
    monkeypatch.setattr(spark, "stop", lambda: stopped.append(True), raising=False)

    def connect():  # as SparkConnectEngine._session: it keeps what it made
        target.engine.spark = session
        return session

    target.engine._session = connect
    checked = []
    target.engine._p = SimpleNamespace(check=lambda: checked.append(True))
    began = time.time()
    assert began <= (found := connect_bench.kill_and_restart(target))[0] <= found[1] <= time.time()
    assert [c[1] for c in calls[2:]] == ["port", "kill", "start"]
    assert target.engine.spark is session
    assert checked == [True]
    assert stopped == [True]


def test_waiting_gives_up():
    with pytest.raises(TimeoutError, match="no output"):
        connect_bench.wait_for(lambda: False, 0, "no output", pause=0)
    broken = SimpleNamespace(read=None)
    assert not connect_bench.has_output(broken, "/x")
    with pytest.raises(AttributeError):
        connect_bench.committed(broken, "/x", 0.0)


def test_a_query_that_does_not_stop_is_left_after_a_minute(monkeypatch):
    waits = []
    monkeypatch.setattr(connect_bench, "wait_for", lambda done, seconds, what: waits.append((done(), seconds, what)))
    stopped = []
    connect_bench.stop(SimpleNamespace(stop=lambda: stopped.append(True)))
    assert stopped == [True]
    assert waits == [(True, 60, "the query did not stop")]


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


def test_an_engine_that_does_not_start_does_not_stop_the_other(monkeypatch, servers):
    def setup(_):
        raise FileNotFoundError("no krishiv binary")

    broken, good = driver("krishiv-connect"), driver()
    broken.setup = setup
    good.setup, good.teardown = lambda root: None, lambda: None
    good.engine.version, good.engine.config = lambda: "4.2.0", dict
    monkeypatch.setattr(connect_bench, "make_driver", {"krishiv-connect": broken, "spark-connect": good}.__getitem__)
    monkeypatch.setattr(connect_bench, "SparkDriver", SimpleNamespace)
    with pytest.raises(SystemExit, match="did not start"):
        connect_bench.main(["--connectors", "jdbc", "--rows", "20", "--warmup", "0", "--iterations", "1"])
    report = next(io_bench.results_dir().glob("*.md")).read_text()
    assert "| jdbc | write | spark-connect | ok |" in report
    assert "- krishiv-connect: FileNotFoundError: no krishiv binary" in report


def test_a_sink_row_with_another_send_time_is_compared(servers):
    """``delay`` takes its times from ``sent``, so the sink is compared with the topic on it too."""
    spark = FakeSpark()
    compared = []

    def differing(a, b):
        compared.append(True)
        return 0

    with pytest.MonkeyPatch.context() as m:
        m.setattr(connect_bench, "differing", differing)
        m.setattr(connect_bench, "stamped", lambda rows: compared.append("sent"))
        connect_bench.kafka_case(driver(spark=spark), "delay", 20, 10, 0.01, "t")
    assert compared == ["sent", "sent", True]


def test_a_query_that_does_not_end_fails_the_case(servers):
    with pytest.raises(TimeoutError, match="did not end"):
        connect_bench.kafka_case(driver(spark=FakeSpark(ends=False)), "drain", 20, 10, 0.01, "t")


def test_no_new_file_is_no_recovery_yet():
    sink = SimpleNamespace(collect=lambda: [[None]])
    sink.selectExpr = sink.where = sink.join = sink.select = lambda *_: sink
    spark = SimpleNamespace(read=SimpleNamespace(parquet=lambda _: sink))
    assert connect_bench.written_after(spark, "/x", 0.0) is None
    assert connect_bench.written_after(SimpleNamespace(read=None), "/x", 0.0) is None


@pytest.mark.parametrize(("kept", "status"), [(True, "ok"), (False, "wrong")])
def test_recovery_wants_the_queries_to_resume_from_their_checkpoints(servers, kept, status):
    target = driver(spark=FakeSpark(checkpoint=kept))
    sample = connect_bench.kafka_case(target, "recovery", 20, 10, 0.01, "tag")
    assert sample["status"] == status


def test_waiting_does_not_outlast_a_call_that_hangs():
    release = threading.Event()
    with pytest.raises(TimeoutError, match="no output"):
        connect_bench.wait_for(release.wait, 0.05, "no output")
    release.set()


def test_waiting_passes_on_the_errors_of_the_call():
    def broken():
        raise KeyError("answer")

    with pytest.raises(KeyError, match="answer"):
        connect_bench.wait_for(broken, 5, "no output")


def test_the_krishiv_jdbc_write_goes_to_the_published_port_with_an_empty_path(servers, monkeypatch):
    checked = []
    monkeypatch.setattr(connect_bench, "check_owns", lambda *a: checked.append(a))
    monkeypatch.setenv("POSTGRES_PORT", "19999")
    spark = FakeSpark()
    saved = []
    monkeypatch.setattr(Chain, "save", lambda self, *a: saved.append(a), raising=False)
    connect_bench.jdbc_write(driver("krishiv-connect", spark=spark), 20, "t")
    assert spark.options["url"] == "jdbc:postgresql://127.0.0.1:19999/bench"
    assert checked == [(connect_bench.POSTGRES, "tcp://127.0.0.1:19999", 5432)]
    assert saved == [("",)]


def test_only_rows_absent_before_the_kill_are_new_output():
    spark = FakeSpark()
    connect_bench.written_after(spark, "/x", 1.0)
    assert [w for w in spark.selected if w.startswith("at ")] == ["at > 1000000", "at <= 1000000"]


def test_a_query_that_fails_before_it_is_stopped_fails_the_case(servers, monkeypatch):
    spark = FakeSpark()
    real = connect_bench.stop

    def stop(query):
        spark.failure = "broker gone"
        real(query)

    monkeypatch.setattr(connect_bench, "stop", stop)
    monkeypatch.setattr(connect_bench.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="broker gone"):
        connect_bench.kafka_case(driver(spark=spark), "delay", 20, 10, 0.01, "t")


@pytest.mark.parametrize(("end", "status"), [(3, "wrong"), (4, "ok")])
def test_half_of_an_odd_window_is_rounded_up(servers, monkeypatch, end, status):
    read = iter((1, end, end))  # both ends of the window, the stop
    monkeypatch.setattr(connect_bench, "produced", lambda query, rate: next(read) * rate)
    monkeypatch.setattr(connect_bench.time, "sleep", lambda _: None)
    fake = driver(spark=FakeSpark(rows=60))
    rows = iter((1, 10, 40))  # first output, both ends of the window
    monkeypatch.setattr(connect_bench, "committed", lambda *_: next(rows))
    assert connect_bench.kafka_case(fake, "delay", 60, 10, 5.0, "s")["status"] == status


def test_a_server_that_does_not_answer_does_not_hold_the_drain():
    release = threading.Event()
    query = SimpleNamespace(awaitTermination=lambda _: release.wait())
    with pytest.raises(TimeoutError, match="did not end"):
        connect_bench.finish(query, 0.05)
    release.set()


def test_the_sink_rows_of_a_window_are_those_of_its_files():
    spark = FakeSpark()
    connect_bench.committed(spark, "/x", 2.0)
    assert spark.selected[-1] == "at <= 2000000"


def test_a_table_that_is_there_already_is_not_written_or_dropped(monkeypatch):
    statements = []
    monkeypatch.setattr(connect_bench, "psql", lambda sql: statements.append(sql) or "t")
    with pytest.raises(RuntimeError, match="exists already"):
        connect_bench.jdbc_write(driver(), 20, "t")
    assert len(statements) == 1


def test_a_session_that_does_not_stop_does_not_hold_the_teardown(monkeypatch):
    real = connect_bench.wait_for
    monkeypatch.setattr(connect_bench, "wait_for", lambda done, _, what: real(done, 0.05, what))
    release, done = threading.Event(), []
    engine = SimpleNamespace(spark=SimpleNamespace(stop=release.wait))
    connect_bench.teardown(SimpleNamespace(engine=engine, teardown=lambda: done.append(engine.spark)))
    release.set()
    assert done == [None]


def test_a_server_that_stops_answering_in_the_window_ends_the_case(servers, monkeypatch):
    release = threading.Event()
    monkeypatch.setattr(connect_bench, "CASE_LIMIT", 0.5)
    monkeypatch.setattr(connect_bench, "check_running", lambda _: release.wait())
    spark = FakeSpark()
    before = set(threading.enumerate())
    with pytest.raises(TimeoutError, match="the case did not end"):
        connect_bench.kafka_case(driver(spark=spark), "delay", 20, 10, 0.01, "t")
    read = []
    monkeypatch.setattr(connect_bench, "produced", lambda *_: read.append(True) or 0)
    release.set()
    for thread in set(threading.enumerate()) - before:  # or it calls the stubs of the next test
        thread.join(10)
        assert not thread.is_alive()
    assert read == []  # given up: it read no further progress
    assert servers[-2:] == ["drop bench-t", f"remove {connect_bench.SINK}/t"]


def test_a_case_that_was_given_up_does_not_kill_the_server(monkeypatch):
    calls = []
    monkeypatch.setattr(connect_bench, "check_owns", lambda *_: None)
    monkeypatch.setattr(subprocess, "run", lambda cmd, **_: calls.append(cmd))
    case = connect_bench.Case()
    case.give_up()
    target = driver()
    target.engine.remote = None
    with pytest.raises(RuntimeError, match="given up"):
        connect_bench.kill_and_restart(target, case)
    assert calls == []


@pytest.mark.parametrize(("end", "took"), [(3, 100), (2, 2.9)])  # 20 rows of 500, and 10 of 15
def test_a_progress_request_that_stalls_asks_more_of_the_longer_window(servers, monkeypatch, end, took):
    clock, read = [1000.0], iter((1, end, end))  # enough rows for the 2 s that were asked for
    counts = iter((0, 10_000))
    monkeypatch.setattr(connect_bench, "has_output", lambda *_: True)
    monkeypatch.setattr(connect_bench, "committed", lambda *_: next(counts))

    def produced(query, rate):
        offset = next(read)
        clock[0] += took if offset == end else 0
        return offset * rate

    monkeypatch.setattr(connect_bench, "produced", produced)
    monkeypatch.setattr(connect_bench.time, "time", lambda: clock[0])
    monkeypatch.setattr(connect_bench.time, "sleep", lambda _: None)
    fake = driver(spark=FakeSpark(rows=30))
    assert connect_bench.kafka_case(fake, "delay", 30, 10, 2.0, "s")["status"] == "wrong"


def test_the_delays_are_of_the_files_written_before_the_drain(servers, monkeypatch):
    order, until, drained = [], [], []
    consumer = connect_bench.consumer

    def consume(spark, topic, sink, **trigger):
        order.append("drain" if trigger else "stream")
        if trigger:
            drained.append(time.time())
        return consumer(spark, topic, sink, **trigger)

    monkeypatch.setattr(connect_bench, "consumer", consume)
    monkeypatch.setattr(connect_bench, "delays", lambda *a: order.append("delays") or until.append(a[-1]) or {})
    monkeypatch.setattr(connect_bench, "has_output", lambda *_: True)
    counts = iter((0, 100))
    monkeypatch.setattr(connect_bench, "committed", lambda *_: next(counts))
    monkeypatch.setattr(connect_bench.time, "sleep", lambda _: None)
    sent = iter((1, 3, 3))
    monkeypatch.setattr(connect_bench, "produced", lambda query, rate: next(sent) * rate)
    connect_bench.kafka_case(driver(spark=FakeSpark(rows=30)), "delay", 30, 10, 2.0, "s")
    assert order == ["stream", "drain", "delays"]  # after the drain, which the time of the case ends with
    assert until[0] <= drained[0]


def test_the_delays_are_of_the_rows_the_stream_wrote():
    spark = FakeSpark()
    connect_bench.delays(spark, "/x", 0.0, 1.0, 2.0)
    assert "unix_micros(_metadata.file_modification_time) <= 2000000" in spark.selected


@pytest.mark.parametrize(("seen", "late"), [((10, 10, 10, 10), False), ((9, 9, 9, 10), True)])
def test_a_row_of_the_window_that_only_the_drain_wrote_gives_no_delay(servers, monkeypatch, seen, late):
    counts = iter(seen)  # due and caught up before the stop; the stream's own and the topic's at the end
    monkeypatch.setattr(connect_bench, "ids_where", lambda *_: next(counts))
    monkeypatch.setattr(connect_bench, "has_output", lambda *_: True)
    rows = iter((0, 100))
    monkeypatch.setattr(connect_bench, "committed", lambda *_: next(rows))
    monkeypatch.setattr(connect_bench.time, "sleep", lambda _: None)
    sent = iter((1, 3, 3))
    monkeypatch.setattr(connect_bench, "produced", lambda query, rate: next(sent) * rate)
    case = (driver(spark=FakeSpark(rows=30)), "delay", 30, 10, 2.0, "s")
    if late:
        with pytest.raises(RuntimeError, match="after the stream stopped"):
            connect_bench.kafka_case(*case)
    else:
        assert connect_bench.kafka_case(*case)["status"] == "ok"
