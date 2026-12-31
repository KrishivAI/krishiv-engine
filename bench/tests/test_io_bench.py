# SPDX-License-Identifier: Apache-2.0
import datetime
import subprocess
import sys
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as papq
import pytest

from krishiv_bench import io_bench, io_clickbench, io_data, io_formats, io_objects, io_tables
from krishiv_bench.adapters.proc_mem import LocalProc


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
