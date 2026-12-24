# SPDX-License-Identifier: Apache-2.0
"""Tests of the printed-result check in docs_examples_run.py (no wheel needed)."""

import pytest

import docs_examples_run as run

SQL = "```sql\nSELECT 1 AS a;\n```\n"
TEXT = "```text\na\n1\n```\n"


def test_a_text_block_right_after_sql_is_its_printed_result():
    assert run.steps(SQL + "\n" + TEXT) == [("sql", "SELECT 1 AS a;", None, "a\n1")]


@pytest.mark.parametrize("between", ["It prints:\n", "```bash\nls\n```\n", "<!-- no-run: x -->\n"])
def test_anything_between_the_blocks_leaves_the_text_unchecked(between: str):
    assert run.steps(SQL + between + TEXT) == [("sql", "SELECT 1 AS a;", None, None)]


def test_a_text_block_after_python_is_not_checked():
    assert run.steps("```python\nprint(1)\n```\n" + TEXT) == [("python", "print(1)", None, None)]


def test_a_skipped_block_keeps_its_reason():
    assert run.steps("<!-- no-run: needs data -->\n" + SQL + TEXT)[0][2:] == ("needs data", "a\n1")


def test_equal_results_pass_with_null_booleans_and_quoted_commas():
    run.check_printed('a,b,c\n1,NULL,true\n"x,y",2.0,false', ["a", "b", "c"], [(1, None, True), ("x,y", 2.0, False)])


@pytest.mark.parametrize("printed", ["a\n2", "b\n1", "a\n1\n1", "a"])
def test_a_different_value_name_or_row_count_fails(printed: str):
    with pytest.raises(AssertionError, match="the page prints"):
        run.check_printed(printed, ["a"], [(1,)])
