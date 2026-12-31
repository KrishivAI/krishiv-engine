# SPDX-License-Identifier: Apache-2.0
import subprocess
import sys
import time

import pytest

from krishiv_bench import io_bench, io_data, io_tables
from krishiv_bench.adapters.proc_mem import LocalProc


@pytest.fixture(autouse=True)
def data_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))


def test_table_is_deterministic_and_typed():
    assert io_data.make_table(200).equals(io_data.make_table(200))
    assert io_data.make_table(0).schema == io_data.make_table(200).schema


@pytest.mark.parametrize("fmt", io_data.FORMATS)
def test_every_neutral_input_reads_back_as_the_source(fmt):
    root = io_data.generate(200)
    source = "text" if fmt == "text" else "parquet"
    expected = io_data.neutral_summary(source, root / f"input.{source}")
    assert io_data.neutral_summary(fmt, root / f"input.{fmt}") == expected


def test_data_files_skip_markers_and_commit_logs(tmp_path):
    out = tmp_path / "out"
    (out / "_log").mkdir(parents=True)
    for name in ("part-0.json", "_SUCCESS", ".part-0.json.crc", "_log/0.json"):
        (out / name).write_text("{}")
    assert io_data.data_files(out) == [out / "part-0.json"]


@pytest.mark.parametrize("engine", ["duckdb", "polars"])
def test_local_engines_give_the_expected_answer(engine):
    root = io_data.generate(200)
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
    io_data.generate(data)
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
    io_data.generate(data)
    cases = io_bench.run_table_cases([io_bench.make_driver("duckdb")], data, ["delta"], 1)
    assert [c["op"] for c in cases] == list(io_tables.STEPS)
    assert {c["status"] for c in cases} == {"unsupported"}


@pytest.mark.parametrize("engine", ["duckdb", "polars"])
def test_a_sum_of_no_values_is_null(engine):
    root = io_data.generate(1)  # its one amount is NULL
    driver = io_bench.make_driver(engine)
    driver.setup(root)
    try:
        cases = io_bench.run_cases([driver], 1, ["parquet"], ["scan"], 1)
    finally:
        driver.teardown()
    assert [c["status"] for c in cases] == ["ok"], cases


def test_polars_does_not_measure_a_child_process():
    root = io_data.generate(200)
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
    io_data.generate(200)
    want = io_tables.expected(io_data.input_path(200, "parquet"))
    rows = io_tables.step_rows(want, 200)
    assert rows["write"] == rows["append"] == 200
    assert rows["delete"] == 400
    assert rows["scan"] == rows["merge"] == 360
    assert rows["compaction"] == want["compaction"][0]


def test_generation_leaves_no_partial_directory_and_keeps_a_finished_one(monkeypatch):
    real = io_data._write
    other = io_data.root_dir(200)

    def beside(table, fmt, path):
        real(table, fmt, path)
        other.mkdir(exist_ok=True)  # another run publishes first
        (other / "theirs").touch()

    monkeypatch.setattr(io_data, "_write", beside)
    assert io_data.generate(200) == other
    assert [p.name for p in other.parent.iterdir()] == ["200"]
    assert (other / "theirs").exists()


def test_two_reports_in_one_second_have_their_own_names():
    assert io_bench.report_stem(1) != io_bench.report_stem(1)
