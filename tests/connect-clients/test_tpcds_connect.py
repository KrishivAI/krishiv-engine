# SPDX-License-Identifier: Apache-2.0
from tpcds_connect import (
    answer_failures,
    check_rows,
    duckdb_rows,
    error_class,
    statements,
    summary,
)


def test_error_class_takes_the_first_bracketed_class():
    assert (
        error_class("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column x cannot be resolved")
        == "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    )
    assert error_class("boom") == "UNCLASSIFIED"


def test_statements_drops_empty_ones():
    assert statements("select 1;\nselect 2;\n") == ["select 1", "select 2"]


def test_summary_groups_errors_and_compares_rows():
    ours = {
        "q01": {"status": "ok", "rows": 3, "seconds": 1.0},
        "q02": {"status": "error", "class": "X", "message": ""},
        "q03": {"status": "ok", "rows": 5, "seconds": 1.0},
    }
    ref = {"q01": {"status": "ok", "rows": 3}, "q03": {"status": "ok", "rows": 6}}
    text = summary(ours, ref)
    assert "2/3 queries ran" in text
    assert "| X | q02 |" in text
    assert "differ from the reference on 1 queries: q03" in text


def test_answer_failures_fails_unknown_mismatches_and_fixed_known_ones():
    results = {
        "q01": {"status": "ok", "answer": "ok"},
        "q02": {"status": "ok", "answer": "row count 1 != official 2"},
        "q03": {"status": "error"},
        "q04": {"status": "ok", "answer": "ok"},
    }
    assert answer_failures(results, {"q02", "q04", "q99"}) == (["q03"], ["q04"])


def test_check_rows_holds_every_statement_to_the_reference():
    sql = ["select a from t order by a", "select a from t"]
    reference = [[(1,), (2,)], [(1,), (2,)]]
    assert check_rows(sql, [[(1,), (2,)], [(2,), (1,)]], reference) == "ok"
    assert check_rows(sql, [[(2,), (1,)], [(1,), (2,)]], reference) == "ORDER differs at row 0 (same rows as a set)"
    assert check_rows(sql, [[(1,), (2,)], [(1,)]], reference) == "row count 1 != 2"


def test_duckdb_rows_sorts_nulls_as_spark_does(tmp_path, monkeypatch):
    import duckdb
    import tpcds_connect

    duckdb.sql(f"copy (select * from (values (1), (null)) t(a)) to '{tmp_path / 't.parquet'}' (format parquet)")
    (tmp_path / "q01.sql").write_text("select a from t order by a;")
    monkeypatch.setattr(tpcds_connect, "QUERIES", tmp_path)
    assert duckdb_rows(tmp_path, ["q01"]) == {"q01": [[(None,), (1,)]]}
