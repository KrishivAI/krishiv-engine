# SPDX-License-Identifier: Apache-2.0
"""clickbench_answers: the readers on what the engines really print, the verdicts, the comparison of a run folder."""

from pathlib import Path

import pytest

from krishiv_bench import clickbench_answers as ca

SAMPLES = Path(__file__).parent / "fixtures" / "clickbench_answers"


def _read(entry: str, sample: str) -> ca.Answer | None:
    return ca.read_answer(entry, (SAMPLES / f"{sample}.txt").read_text())


def test_ten_rows_read_the_same_from_every_form() -> None:
    # Values with `|` in them, wide characters, NULLs and empty strings; Spark cuts the strings at 20 characters.
    duck = _read("duckdb-parquet", "duckdb-3")
    assert duck is not None
    assert duck.count == 10
    assert duck.rows is not None
    url = "url|with|bars http://example.com/x"
    assert duck.rows[1] == ("1", url, "0.3333333333333333", "2013-07-02", "日本語テキスト")
    assert duck.rows[0][1:3] == ("", "NULL")
    for entry, sample in (("polars", "polars-3"), ("datafusion", "datafusion-3"), ("spark", "spark-3")):
        other = _read(entry, sample)
        assert other is not None
        assert other.count == 10
        assert ca.verdict(other, duck) == "same", entry
        assert ca.verdict(duck, other) == "same", entry
    spark = _read("spark", "spark-3")
    assert spark is not None
    assert spark.clip == 17
    assert spark.rows is not None
    assert spark.rows[1][1] == "url|with|bars htt..."


def test_one_row_of_python_values_equals_the_table() -> None:
    assert ca.verdict(_read("polars", "polars-1"), _read("duckdb-parquet", "duckdb-1")) == "same"
    dates = _read("polars", "polars-2")
    assert dates == ca.Answer(1, (("2013-07-01", "2013-07-28"),))
    assert ca.read_python("datetime.datetime(2013, 7, 2, 10, 5)") == ca.Answer(1, (("2013-07-02 10:05:00",),))
    assert ca.read_python("None") == ca.Answer(1, (("",),))
    assert ca.read_python("'text'") == ca.Answer(1, (("text",),))
    assert ca.read_python("[1, 2]") is None
    assert ca.read_python("(1, [2])") is None
    assert ca.read_python("query failed: HTTP 500") is None


def test_rows_that_are_not_all_printed_give_a_count_or_nothing() -> None:
    duck = _read("duckdb-parquet", "duckdb-4")  # "120 rows (20 shown)" and a row of dots
    assert duck == ca.Answer(120, None)
    polars = _read("polars", "polars-4")
    assert polars is not None
    assert polars.count == 120
    assert polars.rows is not None
    assert len(polars.rows) == 120
    assert ca.verdict(polars, duck) == "rows"
    spark = _read("spark", "spark-4")  # "only showing top 100 rows"
    assert spark == ca.Answer(None, None, 17)
    assert ca.verdict(spark, duck) == "partial"
    assert _read("datafusion", "datafusion-4") == ca.Answer(None, None)  # "Data truncated."


def test_no_rows() -> None:
    assert _read("duckdb-parquet", "duckdb-5") == ca.Answer(0, ())
    assert _read("polars", "polars-5") == ca.Answer(0, ())
    assert _read("spark", "spark-5") == ca.Answer(0, (), 17)
    assert ca.verdict(_read("spark", "spark-5"), _read("duckdb-parquet", "duckdb-5")) == "same"


def test_lines_only_the_command_line_clients_print() -> None:
    # DuckDB's CLI keeps the count line inside the frame.
    cli = "┌───────┬───────┐\n│   k   │   c   │\n│ int64 │ int64 │\n├───────┼───────┤\n"
    cli += "│     1 │     2 │\n│     · │     · │\n"
    cli += "│     9 │     4 │\n├───────┴───────┤\n│ 50 rows (2 shown)   2 columns │\n└───────────────┘\n"
    assert ca.read_table(cli) == ca.Answer(50, None)
    whole = "┌───────┐\n│   k   │\n│ int64 │\n├───────┤\n│     7 │\n├───────┤\n│ 1 row │\n└───────┘\n"
    assert ca.read_table(whole) == ca.Answer(1, (("7",),))
    # datafusion-cli prints create.sql's result first, then the query's table and its count.
    df = "0 row(s) fetched. \n+---+----+\n| k | s  |\n+---+----+\n| 1 | a  |\n| 2 |    |\n+---+----+\n"
    df += "2 row(s) fetched. \n"
    assert ca.read_answer("datafusion", df) == ca.Answer(2, (("1", "a"), ("2", "")))
    cut = df.replace("2 row(s) fetched. ", "90 row(s) fetched. (First 40 displayed. Use --maxrows to adjust)")
    assert ca.read_answer("datafusion", cut) == ca.Answer(90, None)
    # Spark's query.py prints the query and two more lines around the table.
    spark = "SELECT 1\nSparkSession will use 100 MB of memory\n+---+\n|  k|\n+---+\n|  1|\n+---+\n\nTime: 0.5\n"
    assert ca.read_answer("spark", spark) == ca.Answer(1, (("1",),), 17)


def test_text_in_no_form_is_unread_never_same() -> None:
    assert ca.read_answer("duckdb-parquet", "Catalog Error: no table") is None
    assert ca.read_answer("duckdb-parquet", "7\n") is None  # a bare number is our form only
    assert ca.read_answer("krishiv", "7\n") == ca.Answer(7, None)
    assert ca.read_answer("krishiv", "seven") is None
    # A value with a line break leaves a line that does not fit the frame.
    broken = "+---+----+\n|  k|   s|\n+---+----+\n|  1|   a\nb|\n+---+----+\n"
    assert ca.read_table(broken) is None
    # A frame whose count line disagrees with its rows is not trusted.
    odd = "┌───┐\n│ k │\n│ i │\n├───┤\n│ 1 │\n└───┘\n  3 rows\n"
    assert ca.read_table(odd) is None
    assert ca.verdict(None, ca.Answer(1, (("1",),))) == "unread"
    assert ca.verdict(ca.Answer(1, (("1",),)), None) == "unread"


def test_a_line_whose_widths_do_not_add_up_is_split_at_its_bars() -> None:
    # The frame counts the wide character as one cell here, so the columns do not line up with its first line.
    text = "+----+---+\n|   s|  k|\n+----+---+\n|  日本|  1|\n+----+---+\n"
    assert ca.read_table(text) == ca.Answer(1, (("日本", "1"),))
    box = "┌────┬───┐\n│ s  ┆ k │\n╞════╪═══╡\n│ 日本 ┆ 1 │\n└────┴───┘\n"
    assert ca.read_table(box) == ca.Answer(1, (("日本", "1"),))
    # With a bar inside the value as well the line cannot be read.
    assert ca.read_table(text.replace("日本", "日|")) is None


@pytest.mark.parametrize(
    ("a", "b", "clip", "equal"),
    [
        ((("1", "x"), ("2", "y")), (("2", "y"), ("1", "x")), None, True),  # order is not compared
        ((("1", "x"),), (("1", "x"), ("1", "x")), None, False),
        ((("1", "x"),), (("1",),), None, False),
        ((("20",),), (("20.0",),), None, True),
        ((("0.3333333333333333",),), (("0.333333",),), None, True),  # Polars prints six decimals
        ((("0.3333",),), (("0.3334",),), None, False),
        ((("9007199254740993",),), (("9007199254740992",),), None, False),  # integers are compared exactly
        ((("NULL",),), (("",),), None, True),
        ((("NULL",),), (("0",),), None, False),
        ((("1",),), (("one",),), None, False),
        ((("abcdefghijklmnopqrstuvwxyz",),), (("abcdefghijklmnopq...",),), 17, True),
        ((("abcdefghijklmnopqrstuvwxyz",),), (("abcdefghijklmnopq...",),), None, False),
        ((("nan",),), (("nan",),), None, True),  # not a finite number: compared as text
    ],
)
def test_rows_equal(a: tuple, b: tuple, clip: int | None, equal: bool) -> None:
    assert ca.rows_equal(a, b, clip) is equal


def test_verdict_words() -> None:
    one = ca.Answer(1, (("1",),))
    assert ca.verdict(ca.Answer(2, None), one) == "rows 2/1"
    assert ca.verdict(ca.Answer(1, None), one) == "rows"
    assert ca.verdict(ca.Answer(1, (("2",),)), one) == "differs"
    assert ca.verdict(ca.Answer(None, None), one) == "partial"
    assert ca.verdict(ca.Answer(1, (("1",),), 17), one) == "same"


def test_compare_a_run_folder(tmp_path: Path) -> None:
    for entry, texts in (
        ("duckdb-parquet", ("duckdb-3", "duckdb-4", None, "duckdb-5")),
        ("polars", ("polars-3", "polars-4", "polars-1", None)),
        ("krishiv", (None, None, None, None)),
    ):
        folder = tmp_path / "answers" / entry
        folder.mkdir(parents=True)
        for q, sample in enumerate(texts):
            if sample is not None:
                (folder / f"q{q:02d}.txt").write_text((SAMPLES / f"{sample}.txt").read_text())
    (tmp_path / "answers" / "krishiv" / "q00.txt").write_text("10\n")
    (tmp_path / "answers" / "krishiv" / "q01.txt").write_text("119\n")
    (tmp_path / "answers" / "krishiv" / "q03.txt").write_text("Traceback (most recent call last):\n")
    got = ca.compare(tmp_path, ["duckdb-parquet", "polars", "krishiv", "spark"], "duckdb-parquet", 4)
    assert got == {
        "polars": ["same", "rows", "-", "-"],
        "krishiv": ["rows", "rows 119/120", "-", "unread"],
        "spark": ["-", "-", "-", "-"],
    }


def test_a_combining_mark_takes_no_column() -> None:
    text = "+---+---+\n|  s|  k|\n+---+---+\n| éx|  1|\n+---+---+\n"
    assert ca.read_table(text) == ca.Answer(1, (("éx", "1"),))


def test_the_count_line_of_an_earlier_statement_is_not_the_answers() -> None:
    # One text can hold more than one statement's output (a `SET` or `CREATE VIEW` before the query). DuckDB prints
    # no count line under a one-row box, so the `0 rows` above it once made the answer unread.
    one_row = (SAMPLES / "duckdb-1.txt").read_text()
    earlier = "┌─────────┐\n│ Success │\n│ boolean │\n└─────────┘\n  0 rows \n\n"
    alone = ca.read_answer("duckdb-parquet", one_row)
    after = ca.read_answer("duckdb-parquet", earlier + one_row)
    assert alone is not None
    assert alone.count == 1
    assert after == alone
    fetched = "0 row(s) fetched. \nElapsed 0.001 seconds.\n\n" + (SAMPLES / "datafusion-3.txt").read_text()
    table = ca.read_answer("datafusion", fetched)
    assert table is not None
    assert table.count == 10
    shape = ca.read_answer("polars", "0 rows\n" + (SAMPLES / "polars-3.txt").read_text())
    assert shape is not None
    assert shape.count == 10
