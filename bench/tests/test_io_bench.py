# SPDX-License-Identifier: Apache-2.0
import contextlib
import datetime
import decimal
import os
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as papq
import pytest

from krishiv_bench import io_bench, io_clickbench, io_data, io_formats, io_objects, io_tables
from krishiv_bench.adapters.proc_mem import LocalProc
from krishiv_bench.adapters.spark_connect import SparkConnectEngine


@pytest.fixture(autouse=True)
def data_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))


def test_table_is_deterministic_and_typed():
    assert io_data.make_table(200).equals(io_data.make_table(200))
    assert io_data.make_table(0).schema == io_data.make_table(200).schema


# Vortex's neutral writer is a DuckDB extension that is downloaded, so it is not tested offline.
@pytest.mark.parametrize("fmt", [f for f in io_data.FORMATS if f != "vortex"])
def test_every_neutral_input_reads_back_as_the_source(fmt):
    if fmt == "avro":  # read with a DuckDB extension that is downloaded on first use
        try:
            duckdb.execute("INSTALL avro")
        except duckdb.Error as e:
            pytest.skip(f"DuckDB's avro extension is not available: {e}")
    io_data.generate(200, [fmt])
    expected = io_data.source_summary(200, fmt)
    assert io_data.neutral_summary(fmt, io_data.input_path(200, fmt)) == expected


def test_data_files_skip_markers_and_commit_logs(tmp_path):
    out = tmp_path / "out"
    (out / "_log").mkdir(parents=True)
    for name in ("part-0.json", "_SUCCESS", ".part-0.json.crc", "_log/0.json"):
        (out / name).write_text("{}")
    assert io_data.data_files(out) == [out / "part-0.json"]


@pytest.mark.parametrize("engine", ["duckdb", "polars"])
def test_local_engines_give_the_expected_answer(engine):
    root = io_data.generate(200, ["parquet", "csv", "json", "orc"])
    driver = io_bench.make_driver(engine)
    driver.setup(root)
    try:
        cases = io_bench.run_cases([driver], 200, ["parquet", "csv", "json", "orc"], ["scan", "write"], 1)
    finally:
        driver.teardown()
    status = {(c["format"], c["op"]): c["status"] for c in cases}
    assert status.pop(("orc", "scan")) == status.pop(("orc", "write")) == "unsupported"
    assert set(status.values()) == {"ok"}, cases


def test_a_wrong_answer_has_no_time():
    sample = {"status": "ok", "seconds": 1.0, "bytes": 1, "cpu_seconds": 1.0, "peak_rss_bytes": 1, "answer": [1]}
    result = io_bench.combine([sample, {**sample, "status": "wrong", "answer": [2]}], 10, [1])
    assert result == {"status": "wrong", "answer": [2], "expected": [1]}


def test_unknown_engine_is_an_argument_error():
    with pytest.raises(SystemExit):
        io_bench.main(["--engines", "nope"])


def test_table_states_follow_the_steps():
    data = 200
    io_data.generate(data, ["parquet"])
    want = io_tables.expected(io_data.input_path(data, "parquet"))
    rows = {step: want[step][0] for step in io_tables.STEPS}
    deleted = 2 * data - 2 * len(range(0, data, 10))
    assert rows["write"] == data
    assert rows["append"] == 2 * data
    assert rows["delete"] == rows["scan"] == deleted
    assert rows["merge"] == rows["compaction"] == deleted + len(range(0, data, 70))
    assert want["merge"] != want["delete"]


def test_an_engine_without_spark_sql_has_no_table_cases():
    data = 200
    io_data.generate(data, ["parquet"])
    cases = io_bench.run_table_cases([io_bench.make_driver("duckdb")], data, ["delta"], 1)
    assert [c["op"] for c in cases] == list(io_tables.STEPS)
    assert {c["status"] for c in cases} == {"unsupported"}


@pytest.mark.parametrize("engine", ["duckdb", "polars"])
def test_a_sum_of_no_values_is_null(engine):
    root = io_data.generate(1, ["parquet"])  # its one amount is NULL
    driver = io_bench.make_driver(engine)
    driver.setup(root)
    try:
        cases = io_bench.run_cases([driver], 1, ["parquet"], ["scan"], 1)
    finally:
        driver.teardown()
    assert [c["status"] for c in cases] == ["ok"], cases


def test_polars_does_not_measure_a_child_process():
    root = io_data.generate(200, ["parquet"])
    driver = io_bench.make_driver("polars")
    driver.setup(root)
    child = subprocess.Popen([sys.executable, "-c", "x = bytearray(400_000_000); input()"], stdin=subprocess.PIPE)
    try:
        time.sleep(1)
        driver.engine.begin_measure()
        measure = driver.engine.end_measure()
        own = LocalProc("self").read()[1]
    finally:
        child.communicate(b"\n")
        driver.teardown()
    assert measure.peak_rss_bytes <= own


def test_each_table_step_counts_its_own_rows():
    io_data.generate(200, ["parquet"])
    want = io_tables.expected(io_data.input_path(200, "parquet"))
    rows = io_tables.step_rows(want, 200)
    assert rows["write"] == rows["append"] == 200
    assert rows["delete"] == 400
    assert rows["scan"] == rows["merge"] == 360
    assert rows["compaction"] == want["compaction"][0]


def test_generation_writes_only_what_is_missing_and_leaves_no_partial_file():
    out = io_data.generate(200, ["csv"])
    assert sorted(p.name for p in out.iterdir()) == ["input.csv", "input.parquet", "input.text"]
    before = (out / "input.parquet").stat().st_mtime_ns
    io_data.generate(200, ["json"])
    assert (out / "input.parquet").stat().st_mtime_ns == before
    assert not list(out.glob(".tmp-*"))


def test_two_reports_in_one_second_have_their_own_names():
    assert io_bench.report_stem(1) != io_bench.report_stem(1)


def test_a_sheet_takes_no_more_than_its_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(io_formats, "EXCEL_MAX_ROWS", 3)
    with pytest.raises(SystemExit):
        io_formats.write_xlsx(io_data.make_table(4), tmp_path / "t.xlsx")


def test_small_files_hold_the_whole_source():
    io_data.generate(200, ["parquet"])
    for files in (7, 150):  # 150 files of 200 rows: a rounded-up step would write only 100
        parts = io_objects.split(200, files)
        assert len(parts) == files
        assert sum(papq.read_metadata(p).num_rows for p in parts) == 200


def test_clickbench_rows_get_iceberg_types(tmp_path):
    source = tmp_path / "hits.parquet"
    papq.write_table(
        pa.table({"EventDate": pa.array([15887, 15888, 15889], pa.uint16()), "URL": pa.array([b"a"] * 3, pa.binary())}),
        source,
    )
    out = papq.read_table(io_clickbench.prepare(source, 2))
    assert out.num_rows == 2
    assert out.schema.field("EventDate").type == pa.int32()
    assert out.schema.field("URL").type == pa.string()


def test_clickbench_data_follows_its_source(tmp_path):
    source = tmp_path / "hits.parquet"
    papq.write_table(pa.table({"EventDate": pa.array([1, 2], pa.uint16())}), source)
    first = io_clickbench.prepare(source, 2)
    with pytest.raises(ValueError, match="fewer than the 3"):
        io_clickbench.prepare(source, 3)
    papq.write_table(pa.table({"EventDate": pa.array([7, 8, 9], pa.uint16())}), source)
    second = io_clickbench.prepare(source, 2)
    assert second != first
    assert papq.read_table(second).column("EventDate").to_pylist() == [7, 8]


def test_arrow_rows_keep_equal_names_and_drop_the_zone():
    when = pa.array([0], pa.timestamp("us", tz="UTC"))
    table = pa.Table.from_arrays([pa.array([1]), pa.array([2]), when], names=["a", "a", "t"])
    assert io_clickbench.arrow_rows(table) == [(1, 2, datetime.datetime(1970, 1, 1))]


def test_object_storage_needs_no_catalog():
    assert not [key for key, _ in io_tables.KRISHIV_STORAGE_CONF if key.startswith("krishiv.catalog.")]
    assert set(io_tables.KRISHIV_STORAGE_CONF) <= set(io_tables.KRISHIV_ICEBERG_CONF)


def test_a_cut_text_input_is_wrong():
    io_data.generate(200, ["parquet"])
    path = io_data.input_path(200, "text")
    path.write_text("".join(path.read_text().splitlines(keepends=True)[:150]))
    assert io_data.neutral_summary("text", path) != io_data.source_summary(200, "text")


def test_a_row_at_the_limit_must_be_in_the_whole_answer(tmp_path):
    hits = tmp_path / "hits.parquet"
    papq.write_table(pa.table({"k": [1, 2, 3, 3], "v": [1, 1, 1, 2]}), hits)
    sql = "SELECT k, v FROM hits ORDER BY k LIMIT 3;"
    want = [(1, 1), (2, 1), (3, 1)]

    def whole():
        return io_clickbench.uncut_rows(hits, sql)

    assert io_clickbench.check([(1, 1), (2, 1), (3, 2)], want, sql, whole)[0]  # the other row of the tie
    ok, why = io_clickbench.check([(1, 1), (2, 1), (3, 9)], want, sql, whole)
    assert not ok
    assert "(3, 9)" in why


def test_no_warm_scan_after_a_failed_cold_one(monkeypatch):
    io_data.generate(20, ["parquet"])
    monkeypatch.setattr(io_objects, "upload", lambda parts, prefix: None)
    monkeypatch.setattr(io_objects, "remove", lambda prefix: None)
    driver = io_bench.make_driver("duckdb")
    calls = []

    def scan(path):
        calls.append(path)
        raise OSError("no store")

    monkeypatch.setattr(driver, "load_objects", lambda: None)
    monkeypatch.setattr(driver, "scan_objects", scan)
    driver.engine.begin_measure, driver.engine.end_measure = lambda: None, lambda: io_bench.Measure(0, 0)
    cases = io_bench.run_object_cases([driver], 20, 2, 1)
    assert [c["status"] for c in cases] == ["failed", "failed"]
    assert len(calls) == 1


def test_a_failed_split_leaves_no_partial_directory(monkeypatch):
    out = io_data.generate(20, ["parquet"])

    def broken(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(papq, "write_table", broken)
    with pytest.raises(OSError, match="disk full"):
        io_objects.split(20, 2)
    assert not list(out.glob(".tmp-*"))


def test_the_report_names_the_clickbench_rows():
    case = {"format": "clickbench", "op": "q01", "engine": "e", "status": "ok"}
    assert io_bench.markdown([case], 1_000_000, 5000).startswith("# ClickBench on Iceberg, 5000 rows")
    both = io_bench.markdown([case, case | {"format": "csv"}], 100, 5000)
    assert both.startswith("# File formats, 100 rows")
    assert "ran on 5000 rows" in both


def test_a_cached_input_with_other_rows_is_refused():
    io_data.generate(30, ["parquet"])
    papq.write_table(io_data.make_table(3), io_data.input_path(30, "parquet"))
    with pytest.raises(ValueError, match="holds 3 rows, not 30"):
        io_data.generate(30, ["parquet"])


@pytest.mark.parametrize(("text", "rows"), [("a\nb\n", 2), ("a\nb", 2), ("a\nb\nc", 3), ("a\n\n", 2), ("", 0)])
def test_every_line_of_a_text_output_counts(tmp_path, text, rows):
    path = tmp_path / "out.txt"
    path.write_text(text)
    assert io_data.neutral_summary("text", path)[0] == rows


@pytest.mark.parametrize("args", [["--engines", "duckdb,duckdb"], ["--engines", "duckdb", "--clickbench-rows", "5"]])
def test_a_run_that_cannot_be_reported_is_an_argument_error(args):
    with pytest.raises(SystemExit) as e:
        io_bench.main(args)
    assert e.value.code == 2


class _Schema:
    def __init__(self, spark):
        self.spark, self.fields = spark, spark.fields

    def __call__(self, ddl):
        return self.spark


class FakeSpark:
    """The calls the benchmark makes on a Spark session. Every frame's summary is the one ``answer`` gives."""

    def __init__(self, answer=lambda: (), rows=0, arrow=lambda text: None, fields=()):
        self.answer, self.rows, self.arrow = answer, rows, arrow
        self.statements: list[str] = []
        self.writes = 0
        self.fields = list(fields)

    @property
    def schema(self):  # both the reader's method and a frame's schema
        return _Schema(self)

    def __getattr__(self, name):  # read, format, options, schema, select, selectExpr, write, mode and so on
        return lambda *args, **kwargs: self

    read = write = property(lambda self: self)

    skipped = 0

    def sql(self, text):
        self.statements.append(text)
        result = [self.answer()]
        if text.startswith("SELECT count"):
            result = [(self.rows,)]
        elif text.startswith("OPTIMIZE"):
            result = [{"metrics": {"numFilesRemoved": 1, "totalFilesSkipped": self.skipped}}]
        elif text.startswith("CALL"):
            result = [{"rewritten_data_files_count": 1}]
        return SimpleNamespace(collect=lambda: result, toArrow=lambda: self.arrow(text))

    def collect(self):
        return [self.answer()]

    def save(self, *args):
        self.writes += 1

    append = save


class FakeEngine:
    def __init__(self, spark=None, container=None):
        self.spark, self.container, self.cdata = spark, container, "/data"
        self.conf: list = []
        self.remote = None
        self.closed = False

    def setup(self, dataset):
        pass

    def teardown(self):
        self.closed = True

    def begin_measure(self):
        pass

    def end_measure(self):
        return io_bench.Measure(1, 1)

    def version(self):
        return "fake"

    def config(self):
        return {}


def spark_driver(monkeypatch, engine, name="krishiv-connect"):
    monkeypatch.setattr(io_bench, "make_engine", lambda _: engine)
    driver = io_bench.make_driver(name)
    driver.setup(io_data.root_dir(20))
    return driver


@pytest.mark.parametrize("fmt", ["parquet", "csv", "excel", "protobuf", "text"])
def test_the_spark_driver_reads_and_writes(monkeypatch, fmt):
    from pyspark.sql import functions
    from pyspark.sql.protobuf import functions as protobuf

    for name in ("col", "struct"):
        monkeypatch.setattr(functions, name, lambda *a: SimpleNamespace(cast=lambda t: column, alias=lambda n: column))
    column = SimpleNamespace(alias=lambda n: column)
    for name in ("from_protobuf", "to_protobuf"):
        monkeypatch.setattr(protobuf, name, lambda *a, **k: column)
    spark = FakeSpark(answer=lambda: (1,) * 9)
    driver = spark_driver(monkeypatch, FakeEngine(spark))
    assert driver.scan(fmt, "in") == io_data.normalise((1,) * 9)
    assert driver.scan_objects("s3a://x") == io_data.normalise((1,) * 9)
    driver.write(fmt, "in", "out")
    driver.teardown()
    assert not driver.own.exists()


def test_apache_spark_has_no_excel(monkeypatch):
    """It neither reads nor writes it; Krishiv writes it, and ORC."""
    driver = spark_driver(monkeypatch, FakeEngine(FakeSpark()), "spark-connect")
    with pytest.raises(io_bench.Unsupported):
        driver.scan("excel", "in")
    with pytest.raises(io_bench.Unsupported):
        driver.write("excel", "in", "out")
    driver.teardown()


def test_a_containers_spark_writes_to_a_directory_of_this_run(monkeypatch):
    commands = []
    monkeypatch.setattr(io_bench.subprocess, "run", lambda cmd, check: commands.append(cmd))
    monkeypatch.setattr(io_bench, "check_owns", lambda *_: None)
    driver = spark_driver(monkeypatch, FakeEngine(container="spark"), "spark-connect")
    path, host = driver.target("csv")
    assert host is None
    assert io_tables.RUN in path
    assert driver.source(io_bench.data_root() / "a") == "/data/a"
    assert driver.object_path("p").startswith("s3a://")
    driver.teardown()
    assert [c[3:5] for c in commands] == [["rm", "-rf"]] * 2


@pytest.mark.parametrize(
    "env",
    [{"DOCKER_HOST": "tcp://10.0.0.2:2376"}, {"DOCKER_HOST": "ssh://bench@host"}, {"DOCKER_CONTEXT": "remote"}],
)
def test_a_container_of_another_host_is_refused(monkeypatch, env):
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    monkeypatch.setenv("DOCKER_HOST", "unix:///var/run/docker.sock")
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    found = SimpleNamespace(stdout="tcp://10.0.0.2:2376\n")  # what the context inspect says
    monkeypatch.setattr(io_bench.subprocess, "run", lambda *a, **k: found)
    with pytest.raises(RuntimeError, match="not known to be on this host"):
        io_bench.check_owns("spark", "sc://127.0.0.1:15002")


def test_a_port_that_the_container_does_not_publish_is_refused_before_the_start(monkeypatch):
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    monkeypatch.setenv("DOCKER_HOST", "unix:///var/run/docker.sock")
    published = SimpleNamespace(stdout="0.0.0.0:15002\n")
    monkeypatch.setattr(io_bench.subprocess, "run", lambda *a, **k: published)
    monkeypatch.setenv("SPARK_CONNECT_PORT", "15999")
    engine = FakeEngine(container="spark")
    with pytest.raises(RuntimeError, match=r"does not serve sc://127\.0\.0\.1:15999"):
        spark_driver(monkeypatch, engine, "spark-connect")


def test_the_peak_of_the_timed_samples_is_their_maximum():
    sample = {"status": "ok", "seconds": 1.0, "bytes": 1, "cpu_seconds": 1.0, "peak_rss_bytes": 9, "answer": [1]}
    samples = [sample | {"peak_rss_bytes": peak} for peak in (9, 2, 5, 3)]
    assert io_bench.combine(samples, 10, [1], warmup=1)["peak_rss_bytes"] == 5


def test_a_lost_line_and_a_second_copy_of_another_change_the_text_summary():
    lines = ["alpha 10", "alpha 11", "alpha 12"]
    twice = ["alpha 11", "alpha 11", "alpha 11"]
    want, got = (io_data.table_summary("text", pa.table({"value": v})) for v in (lines, twice))
    assert want != got


def test_two_lines_that_exchange_their_numbers_change_the_text_summary():
    lines = ["alpha 10", "delta 11", "alpha 5", "delta 20"]
    swapped = ["alpha 11", "delta 10", "alpha 5", "delta 20"]
    want, got = (io_data.table_summary("text", pa.table({"value": v})) for v in (lines, swapped))
    assert want != got


def test_a_null_that_moves_to_an_id_1009_later_changes_the_summary():
    table = io_data.make_table(1100)
    amounts = table["amount"].to_pylist()
    assert amounts[0] is None
    assert amounts[1009] is not None
    amounts[0], amounts[1009] = amounts[1009], None
    changed = table.set_column(2, "amount", pa.array(amounts, pa.float64()))
    assert io_data.table_summary("parquet", changed) != io_data.table_summary("parquet", table)


def test_one_copy_of_a_row_updated_twice_changes_the_summary():
    table = io_data.make_table(20)
    both = pa.concat_tables([table, table])
    qty = both["qty"].to_pylist()

    def updated(first, second):
        values = list(qty)
        values[7] += first
        values[27] += second
        return io_data.table_summary("parquet", both.set_column(3, "qty", pa.array(values, pa.int32())))

    assert updated(1, 1) != updated(2, 0)


def test_other_characters_in_the_note_of_the_id_zero_change_the_summary():
    table = io_data.make_table(20)
    notes = table["note"].to_pylist()
    notes[0] = "x" * (len(notes[0]) - 2) + " 0"
    changed = table.set_column(5, "note", pa.array(notes, pa.string()))
    assert io_data.table_summary("parquet", changed) != io_data.table_summary("parquet", table)


def test_a_run_of_clickbench_alone_reads_no_synthetic_input(monkeypatch, tmp_path):
    hits, spark = clickbench_fakes(monkeypatch, tmp_path, 2)
    driver = SimpleNamespace(
        name="spark-connect", engine=SimpleNamespace(spark=spark, version=lambda: "4", config=dict)
    )
    driver.setup, driver.teardown = lambda root: None, lambda: None
    monkeypatch.setattr(io_bench, "make_driver", lambda _: driver)
    monkeypatch.setattr(io_bench, "run_clickbench_cases", lambda *a: [])
    monkeypatch.setattr(io_tables, "make_bucket", lambda: None)

    def stale(*_):
        raise ValueError("a stale input")

    monkeypatch.setattr(io_data, "generate", stale)
    args = ["--engines", "spark-connect", "--formats", "", "--rows", "20", "--clickbench-rows", "2"]
    io_bench.main([*args, "--clickbench", str(hits)])


def test_two_drivers_of_one_process_have_their_own_directories(monkeypatch):
    first = spark_driver(monkeypatch, FakeEngine())
    second = spark_driver(monkeypatch, FakeEngine())
    assert first.own != second.own
    first.teardown()
    assert second.out.is_dir()
    second.teardown()


def test_a_driver_that_cannot_start_leaves_no_directory(monkeypatch):
    engine = FakeEngine()

    def broken(dataset):
        raise OSError("no server")

    monkeypatch.setattr(engine, "setup", broken)
    with pytest.raises(OSError, match="no server"):
        spark_driver(monkeypatch, engine)
    assert not list((io_bench.data_root() / "tmp").iterdir())


class FakeTable(FakeSpark):
    """A table whose summary is the expected one of the last step run on it."""

    def __init__(self, want):
        super().__init__(answer=lambda: tuple(want[self.step()]))

    def step(self):
        for text in reversed(self.statements):
            for prefix, step in (
                ("OPTIMIZE", "compaction"),
                ("CALL", "compaction"),
                ("MERGE", "merge"),
                ("DELETE", "delete"),
                ("CREATE TABLE", ""),
            ):
                if text.startswith(prefix):
                    return step or ("write" if self.writes == 1 else "append")
        return "write"


@pytest.mark.parametrize("table", io_tables.TABLES)
def test_a_tables_life(monkeypatch, table):
    io_data.generate(20, ["parquet"])
    want = io_tables.expected(io_data.input_path(20, "parquet"))
    spark = FakeTable(want)
    create = io_tables.create

    def fresh(*args):
        spark.writes, spark.statements = 0, []
        create(*args)

    monkeypatch.setattr(io_tables, "create", fresh)
    driver = spark_driver(monkeypatch, FakeEngine(spark))
    cases = io_bench.run_table_cases([driver], 20, [table], 1)
    assert [c["status"] for c in cases] == ["ok"] * len(io_tables.STEPS), cases
    driver.teardown()


def test_a_wrong_table_step_ends_its_life(monkeypatch):
    io_data.generate(20, ["parquet"])
    driver = spark_driver(monkeypatch, FakeEngine(FakeSpark(answer=lambda: (0,) * 9)))
    cases = io_bench.run_table_cases([driver], 20, ["delta"], 1)
    assert [c["status"] for c in cases] == ["wrong"] + ["failed"] * 5
    driver.teardown()


def test_a_table_without_a_target_fails_without_ending_the_run(monkeypatch):
    io_data.generate(20, ["parquet"])
    driver = spark_driver(monkeypatch, FakeEngine(FakeSpark()))

    def broken(fmt):
        raise OSError("docker is down")

    monkeypatch.setattr(driver, "target", broken)
    cases = io_bench.run_table_cases([driver], 20, ["delta"], 1)
    assert {c["status"] for c in cases} == {"failed"}
    driver.teardown()


def test_a_wrong_cold_scan_has_no_warm_one_and_a_failed_cleanup_keeps_the_result(monkeypatch):
    io_data.generate(20, ["parquet"])

    def broken(prefix):
        raise OSError("no store")

    monkeypatch.setattr(io_objects, "upload", lambda parts, prefix: None)
    monkeypatch.setattr(io_objects, "remove", broken)
    driver = spark_driver(monkeypatch, FakeEngine(FakeSpark(answer=lambda: (0,) * 9)))
    cases = io_bench.run_object_cases([driver], 20, 2, 1)
    assert [c["status"] for c in cases] == ["wrong", "failed"]
    driver.teardown()


def clickbench_fakes(monkeypatch, tmp_path, rows):
    hits = tmp_path / "hits.parquet"
    papq.write_table(pa.table({"EventDate": pa.array([1, 2, 3], pa.uint16())}), hits)
    queries = {"q01": "SELECT count(*) AS n FROM hits;", "q02": "SELECT max(EventDate) FROM hits;"}
    monkeypatch.setattr(io_clickbench, "queries", lambda engine: queries)
    fields = [SimpleNamespace(name="EventDate", dataType=SimpleNamespace(simpleString=lambda: "int"))]

    def arrow(text):
        return pa.table({"n": [rows]}) if "count" in text else pa.table({"n": pa.array([rows], pa.int32())})

    return hits, FakeSpark(rows=rows, arrow=arrow, fields=fields)


def test_clickbench_engines_take_turns(monkeypatch, tmp_path):
    hits, spark = clickbench_fakes(monkeypatch, tmp_path, 2)
    order = []

    class Named(FakeEngine):
        def __init__(self, name):
            super().__init__(spark)
            self.name = name

        def begin_measure(self):
            order.append(self.name)

    drivers = [spark_driver(monkeypatch, Named(n), n) for n in io_bench.SPARK_ENGINES]
    cases = io_bench.run_clickbench_cases(drivers, hits, 2, 2)
    a, b = io_bench.SPARK_ENGINES
    assert order == [a, b] + [a, b, b, a] * 2  # the two loads, then each query's two iterations
    assert {c["status"] for c in cases} == {"ok"}, cases
    for driver in drivers:
        driver.teardown()


def test_clickbench_queries_of_a_table_that_did_not_load_are_failed(monkeypatch, tmp_path):
    hits, spark = clickbench_fakes(monkeypatch, tmp_path, 2)
    spark.rows = 1
    driver = spark_driver(monkeypatch, FakeEngine(spark))
    cases = io_bench.run_clickbench_cases([driver], hits, 2, 1)
    assert [c["status"] for c in cases] == ["failed"] * 3
    driver.teardown()


def test_a_run_writes_its_report(monkeypatch, tmp_path, capsys):
    hits, spark = clickbench_fakes(monkeypatch, tmp_path, 2)
    monkeypatch.setattr(io_tables, "make_bucket", lambda: None)
    monkeypatch.setattr(io_objects, "upload", lambda parts, prefix: None)
    monkeypatch.setattr(io_objects, "remove", lambda prefix: None)
    io_data.generate(20, ["parquet"])
    spark.answer = lambda: tuple(io_data.neutral_summary("parquet", io_data.input_path(20, "parquet")))
    engine = FakeEngine(spark)
    monkeypatch.setattr(io_bench, "make_engine", lambda _: engine)
    args = ["--engines", "krishiv-connect", "--formats", "", "--rows", "20", "--iterations", "1"]
    io_bench.main([*args, "--object-files", "2", "--clickbench-rows", "2", "--clickbench", str(hits)])
    report = capsys.readouterr().out.split("report: ")[1].strip()
    assert "clickbench" in Path(report).read_text()
    assert engine.closed
    assert engine.conf == io_tables.KRISHIV_ICEBERG_CONF
    assert not list((io_bench.data_root() / "tmp").iterdir())


@pytest.mark.parametrize("args", [["--engines", ""], ["--formats", ""], ["--ops", ""]])
def test_an_empty_run_is_an_argument_error(args):
    with pytest.raises(SystemExit) as e:
        io_bench.main(args)
    assert e.value.code == 2


@pytest.mark.parametrize(("remote", "how"), [("local[*]", "getOrCreate"), ("sc://127.0.0.1:1", "create")])
def test_a_local_master_keeps_working(monkeypatch, remote, how):
    from pyspark.sql import SparkSession

    used = []

    class Builder:
        def remote(self, address):
            return self

        def create(self):
            used.append("create")

        def getOrCreate(self):
            used.append("getOrCreate")

    monkeypatch.setattr(SparkSession, "builder", Builder())
    SparkConnectEngine(remote=remote)._session()
    assert used == [how]


@pytest.mark.parametrize("sql", ["SELECT s FROM hits;", "SELECT s FROM hits ORDER BY s LIMIT 1;"])
def test_a_trailing_space_of_clickbench_text_counts(sql):
    assert not io_clickbench.check([("term",)], [("term ",)], sql, lambda: [("term ",)])[0]
    assert io_clickbench.check([("term ",)], [("term ",)], sql, lambda: [("term ",)])[0]


def test_cached_objects_of_another_count_are_refused():
    io_data.generate(20, ["parquet"])
    parts = io_objects.split(20, 2)
    papq.write_table(io_data.make_table(20), parts[0])
    parts[1].unlink()
    with pytest.raises(ValueError, match="holds 1 files of 20 rows, not 2 of 20"):
        io_objects.split(20, 2)


def test_an_input_published_by_another_run_is_kept(monkeypatch):
    write = io_data._write
    published = io_data.input_path(20, "csv")

    def also_elsewhere(table, fmt, path):
        write(table, fmt, path)
        if fmt == "csv":  # another run publishes first, while this one is writing
            published.write_text("theirs")

    monkeypatch.setattr(io_data, "_write", also_elsewhere)
    io_data.generate(20, ["csv"])
    assert published.read_text() == "theirs"


def test_a_backtick_in_the_data_path_is_escaped():
    spark = FakeSpark()
    io_tables.run_step(spark, "delta", "merge", "/a`b/input.parquet", "/t")
    assert "parquet.`/a``b/input.parquet`" in spark.statements[0]


def test_an_engine_that_does_not_start_leaves_the_others_to_run(monkeypatch):
    make = io_bench.make_driver

    def broken(name):
        if name == "polars":
            raise ConnectionError("no server")
        return make(name)

    monkeypatch.setattr(io_bench, "make_driver", broken)
    args = ["--engines", "polars,duckdb", "--formats", "parquet", "--ops", "scan", "--rows", "20"]
    with pytest.raises(SystemExit, match="did not start"):
        io_bench.main([*args, "--iterations", "1", "--warmup", "0"])
    report = next(io_bench.results_dir().glob("*.md")).read_text()
    assert "| parquet | scan | duckdb | ok |" in report
    assert "- polars: ConnectionError: no server" in report


def test_inputs_are_written_only_for_formats_a_chosen_engine_reads():
    assert not io_bench.can_scan("duckdb", "excel")
    assert not io_bench.can_scan("polars", "vortex")
    assert not io_bench.can_scan("spark-connect", "excel")
    assert io_bench.can_scan("krishiv-connect", "excel")
    args = ["--engines", "duckdb", "--formats", "parquet,excel", "--ops", "scan", "--rows", "20"]
    io_bench.main([*args, "--iterations", "1", "--warmup", "0"])
    assert not io_data.input_path(20, "excel").exists()


def test_a_backtick_in_a_delta_path_is_escaped():
    spark = FakeSpark()
    io_tables.create(spark, "delta", "/a`b/t")
    io_tables.run_step(spark, "delta", "delete", "/in", "/a`b/t")
    assert all("delta.`/a``b/t`" in s for s in spark.statements)


def test_a_clickbench_slice_keeps_a_directory_s_permissions_and_follows_a_replaced_source(tmp_path):
    source = tmp_path / "hits.parquet"

    def write(value):
        table = pa.table({"EventDate": pa.array([value], pa.uint16())})
        papq.write_table(table, source)

    write(1)
    first = io_clickbench.prepare(source, 1)
    first.parent.chmod(0o770)
    first.unlink()
    assert io_clickbench.prepare(source, 1) == first
    assert first.parent.stat().st_mode & 0o777 == 0o770
    stamp = source.stat()
    write(2)
    os.utime(source, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    assert io_clickbench.prepare(source, 1) != first


def test_a_null_in_place_of_the_id_zero_changes_the_summary():
    table = io_data.make_table(5)
    ids = pa.array([None, 1, 2, 3, 4], pa.int64())
    lost = table.set_column(0, "id", ids)
    assert io_data.table_summary("parquet", lost) != io_data.table_summary("parquet", table)


def test_a_nested_clickbench_column_is_refused_before_any_sql():
    from pyspark.sql import types as t

    nested = t.StructType([t.StructField("x int> ) --", t.IntegerType())])
    frame = SimpleNamespace(schema=t.StructType([t.StructField("s", nested)]))
    statements = []
    spark = SimpleNamespace(
        sql=lambda s: statements.append(s) or SimpleNamespace(collect=list),
        read=SimpleNamespace(parquet=lambda _: frame),
    )
    with pytest.raises(ValueError, match="nested type"):
        io_clickbench.load(spark, "hits.parquet", "n")
    assert not [s for s in statements if "TABLE" in s]


def test_a_brace_in_the_clickbench_source_path_is_not_a_format_field(tmp_path):
    source = tmp_path / "{dataset}" / "hits.parquet"
    source.parent.mkdir()
    papq.write_table(pa.table({"EventDate": pa.array([1], pa.uint16())}), source)
    assert papq.read_table(io_clickbench.prepare(source, 1))["EventDate"].to_pylist() == [1]


def test_a_clickbench_setup_error_keeps_the_other_cases(monkeypatch, tmp_path):
    def offline(*_):
        raise ConnectionError("no network")

    monkeypatch.setattr(io_clickbench, "prepare", offline)
    driver = io_bench.SparkDriver("spark-connect")
    cases = io_bench.run_clickbench_cases([driver], tmp_path / "hits.parquet", 1, 1)
    assert [(c["op"], c["status"]) for c in cases] == [("setup", "failed")]
    assert "| clickbench | setup |" in io_bench.markdown(cases, 1, 1)


def test_duckdb_does_not_load_avro_to_refuse_its_write(monkeypatch):
    driver = io_bench.DuckDBDriver("duckdb")
    monkeypatch.setattr(driver, "load", lambda _: pytest.fail("loaded"))
    monkeypatch.setattr(driver, "source", str)
    monkeypatch.setattr(driver, "target", lambda _: ("out", None))
    with pytest.raises(io_bench.Unsupported):
        io_bench.run_once(driver, 1, "avro", "write", [])


def test_a_format_that_cannot_be_written_does_not_stop_the_run(monkeypatch, capsys):
    held, real = [], io_data.generate

    def generate(rows, formats):
        assert held, "inputs are written under the lock"
        if "csv" in formats:
            raise OSError("offline")
        return real(rows, formats)

    @contextlib.contextmanager
    def lock():
        held.append(True)
        yield 0.0
        held.pop()

    monkeypatch.setattr(io_bench, "bench_lock", lock)
    monkeypatch.setattr(io_data, "generate", generate)
    with pytest.raises(SystemExit):
        io_bench.main(["--engines", "duckdb", "--formats", "csv", "--ops", "scan", "--rows", "20", "--warmup", "0"])
    assert "no csv input: OSError: offline" in capsys.readouterr().err
    assert next(io_bench.results_dir().glob("*.json")).exists()
    assert not held


def test_objects_that_cannot_be_prepared_fail_their_cases_only(monkeypatch):
    def stale(*_):
        raise ValueError("another count of files")

    monkeypatch.setattr(io_objects, "split", stale)
    drivers: list = [SimpleNamespace(name="duckdb")]
    cases = io_bench.run_object_cases(drivers, 10, 2, 1)
    assert [c["op"] for c in cases] == list(io_objects.STEPS)
    assert {(c["status"], c["engine"], c["format"]) for c in cases} == {("failed", "duckdb", "2 objects")}


@pytest.mark.parametrize(
    ("fmt", "column", "old", "new"),
    [("parquet", "category", "c", "x"), ("parquet", "note", "ünï", "uni"), ("text", "value", "ünï", "uni")],
)
def test_a_summary_sees_replaced_characters(fmt, column, old, new):
    table = io_data.make_table(200)
    if fmt == "text":
        table = table.select(["note"]).rename_columns(["value"])
    changed = [v.replace(old, new) for v in table[column].to_pylist()]
    at = table.column_names.index(column)
    select = ", ".join(e.replace("AS STRING", "AS VARCHAR") for e in io_data.summary_exprs(fmt))
    found = []
    for t in (table, table.set_column(at, column, pa.array(changed))):
        con = duckdb.connect()
        con.register("t", t)
        found.append(con.execute(f"SELECT {select} FROM t").fetchone())
    assert found[0] != found[1]


@pytest.mark.parametrize("column", ["amount", "day"])
def test_a_summary_sees_values_that_changed_rows(column):
    table = io_data.make_table(20)
    values = table[column].to_pylist()
    i, j = next((i, j) for i in range(1, 20) for j in range(i + 1, 20) if values[i] != values[j])
    values[i], values[j] = values[j], values[i]
    changed = table.set_column(table.schema.get_field_index(column), column, pa.array(values, table[column].type))
    assert io_data.table_summary("parquet", changed) != io_data.table_summary("parquet", table)


def test_a_clickbench_file_pyarrow_cannot_read_does_not_end_the_run(monkeypatch, tmp_path, capsys):
    hits, spark = clickbench_fakes(monkeypatch, tmp_path, 2)
    hits.write_bytes(b"PAR1 truncated")
    driver = SimpleNamespace(
        name="spark-connect", engine=SimpleNamespace(spark=spark, version=lambda: "4", config=dict)
    )
    driver.setup, driver.teardown = lambda root: None, lambda: None
    monkeypatch.setattr(io_bench, "make_driver", lambda _: driver)
    monkeypatch.setattr(io_bench, "SparkDriver", SimpleNamespace)
    monkeypatch.setattr(io_tables, "make_bucket", lambda: None)
    args = ["--engines", "spark-connect", "--formats", "", "--rows", "20", "--clickbench-rows", "2"]
    with pytest.raises(SystemExit, match="wrong or failed cases"):
        io_bench.main([*args, "--clickbench", str(hits)])
    assert "no ClickBench input: " in capsys.readouterr().err


def test_a_clickbench_conversion_error_does_not_end_the_run(monkeypatch, tmp_path, capsys):
    hits, spark = clickbench_fakes(monkeypatch, tmp_path, 2)

    def broken(*_):
        raise OSError("disk full")

    driver = SimpleNamespace(
        name="spark-connect", engine=SimpleNamespace(spark=spark, version=lambda: "4", config=dict)
    )
    driver.setup, driver.teardown = lambda root: None, lambda: None
    monkeypatch.setattr(io_clickbench, "prepare", broken)
    monkeypatch.setattr(io_bench, "make_driver", lambda _: driver)
    monkeypatch.setattr(io_bench, "SparkDriver", SimpleNamespace)
    monkeypatch.setattr(io_tables, "make_bucket", lambda: None)
    args = ["--engines", "spark-connect", "--formats", "", "--rows", "20", "--clickbench-rows", "2"]
    with pytest.raises(SystemExit, match="wrong or failed cases"):  # after the report
        io_bench.main([*args, "--clickbench", str(hits)])
    out = capsys.readouterr()
    assert "no ClickBench input: " in out.err
    assert "report: " in out.out


@pytest.mark.parametrize(
    ("fmt", "column", "change"),
    [
        ("parquet", "category", lambda values: [values[1], values[0], *values[2:]]),
        ("parquet", "note", lambda values: [values[0][:-1] + "7", *values[1:]]),
        ("text", "value", lambda values: [values[0][:-1] + "7", *values[1:]]),
    ],
)
def test_a_summary_sees_other_digits_in_a_string(fmt, column, change):
    table = io_data.make_table(20)
    if fmt == "text":
        table = pa.table({"value": table["note"]})
    values = table[column].to_pylist()
    assert change(values) != values
    changed = table.set_column(table.schema.get_field_index(column), column, pa.array(change(values), pa.string()))
    assert io_data.table_summary(fmt, changed) != io_data.table_summary(fmt, table)


def test_a_setup_failure_ends_the_engine_s_session(monkeypatch, tmp_path):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    ended = []

    def probe(_):
        raise OSError("no docker")

    engine = SimpleNamespace(setup=probe, teardown=lambda: ended.append(True))
    monkeypatch.setattr(io_bench, "make_engine", lambda _: engine)
    with pytest.raises(OSError, match="no docker"):
        io_bench.Driver("krishiv-connect").setup(tmp_path)
    assert ended == [True]


def test_the_date_and_shared_string_cells_of_an_engines_workbook_are_read(tmp_path):
    path = tmp_path / "a.xlsx"
    sheet = '<worksheet xmlns="{}"><sheetData>{}</sheetData></worksheet>'
    header = '<row><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>2</v></c></row>'
    rows = header + '<row><c r="A2" s="1"><v>44265</v></c><c r="B2" t="s"><v>1</v></c></row>'
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("xl/worksheets/sheet1.xml", sheet.format(io_formats._NS, rows))
        strings = "<si><t>day</t></si><si><t>seen</t></si><si><t>note</t></si>"
        z.writestr("xl/sharedStrings.xml", f'<sst xmlns="{io_formats._NS}">{strings}</sst>')
    found = io_formats.read_xlsx(path, pa.schema([("day", pa.date32()), ("note", pa.string())]))
    assert found.to_pylist() == [{"day": datetime.date(2021, 3, 10), "note": "seen"}]


def test_every_sheet_of_a_workbook_is_read_and_its_header_checked(tmp_path):
    path = tmp_path / "a.xlsx"
    sheet = '<worksheet xmlns="{}"><sheetData>{}</sheetData></worksheet>'
    cell = '<row><c r="A{}" t="str"><v>{}</v></c></row>'
    with zipfile.ZipFile(path, "w") as z:
        for number, text in ((10, "c"), (2, "b"), (1, "a")):
            rows = cell.format(1, "note") + cell.format(2, text)
            z.writestr(f"xl/worksheets/sheet{number}.xml", sheet.format(io_formats._NS, rows))
    found = io_formats.read_xlsx(path, pa.schema([("note", pa.string())]))
    assert found.column("note").to_pylist() == ["a", "b", "c"]
    with pytest.raises(ValueError, match="header"):
        io_formats.read_xlsx(path, pa.schema([("day", pa.string())]))


@pytest.mark.parametrize("tag", ["ROW", "row"])
def test_xml_rows_need_the_readers_tag(tmp_path, tag):
    path = tmp_path / "a.xml"
    values = {"category": "c001", "day": "2020-01-01", "note": "a 1"}
    cells = "".join(f"<{c}>{values.get(c, 1)}</{c}>" for c in io_data.COLUMNS)
    path.write_text(f"<ROWS><{tag}>{cells}</{tag}></ROWS>")
    if tag == "ROW":
        assert io_data.neutral_summary("xml", path)[0] == 1
    else:
        with pytest.raises(ValueError, match="other than ROW"):
            io_data.neutral_summary("xml", path)


def test_a_compaction_that_skips_files_is_not_timed():
    metrics = {"numFilesRemoved": 2, "totalFilesSkipped": 1}
    spark = SimpleNamespace(sql=lambda text: SimpleNamespace(collect=lambda: [{"metrics": metrics}]))
    with pytest.raises(RuntimeError, match="skipped 1 files"):
        io_tables.run_step(spark, "delta", "compaction", "src", "/t")


def test_a_sum_with_a_fraction_is_not_cut_to_the_integer_below():
    close = decimal.Decimal("1.0000000000000001")  # 1.0 as a float
    row = (decimal.Decimal("1.4"), decimal.Decimal("2.0"), 3.0, close, None, "a")
    assert io_data.normalise(row) == ["1.4", 2, 3, "1.0000000000000001", None, "a"]
