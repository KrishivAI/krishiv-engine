# SPDX-License-Identifier: Apache-2.0
import pytest

from krishiv_bench import io_bench, io_data, io_tables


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
