# SPDX-License-Identifier: Apache-2.0
from tpcds_connect import answer_failures, error_class, statements, summary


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
