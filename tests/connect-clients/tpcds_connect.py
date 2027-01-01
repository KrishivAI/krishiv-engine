# SPDX-License-Identifier: Apache-2.0
"""TPC-DS through Spark Connect: the first run of the 99 queries against ``krishiv server`` (P3 PR-53a leftover).

Report-only. The pinned pyspark client registers the 24 TPC-DS tables with ``CREATE TEMPORARY VIEW ... USING
parquet`` (a SQL command, so it does not need the ``CreateDataFrameView`` Connect command) and runs each query of
``bench/queries/tpcds``. Per query the report has ``ok`` (rows and seconds) or ``error`` (the Spark error class when the
message carries one). With ``--reference`` (a second Connect server, e.g. Spark 4.2 on the same files) the row counts
are compared too.

With ``--check`` every query also runs in an in-process DuckDB on the same files, with Spark's NULL order, and the run
fails on a query that errors or returns other rows, unless ``--known`` names it. Rows are compared as the bench harness
compares them (in order when the query has a top-level ORDER BY, up to ties). A file of two statements matches when
both return DuckDB's rows. DuckDB's ``tpcds_answers()`` is not used: it raises for every scale factor, since it has no
answers for SF10.

    cd bench && uv run python ../tests/connect-clients/tpcds_connect.py --remote sc://127.0.0.1:15002 \
        --data ~/krishiv-data/tpcds --queries q03,q07 --out /tmp/tpcds-connect
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

QUERIES = Path(__file__).resolve().parents[2] / "bench" / "queries" / "tpcds"
CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")


def error_class(message: str) -> str:
    """The first ``[CLASS.SUB]`` in an error message, else ``UNCLASSIFIED``."""
    m = CLASS.search(message)
    return m.group(1) if m else "UNCLASSIFIED"


def statements(sql: str) -> list[str]:
    """A query file's statements (a few TPC-DS queries are two), without empty ones."""
    return [s.strip() for s in sql.split(";") if s.strip()]


def register(spark, data: Path) -> list[str]:
    tables = sorted(p.stem for p in data.glob("*.parquet"))
    for t in tables:
        spark.sql(
            f"CREATE OR REPLACE TEMPORARY VIEW {t} USING parquet OPTIONS (path '{data / (t + '.parquet')}')"
        )
    return tables


# DuckDB divides these decimals in double: 23/40 rounds to 0.57, where Spark's decimal quotient gives 0.58.
_Q78 = "(ss_qty*1.00)/(coalesce(ws_qty,0)+coalesce(cs_qty,0))"
DUCKDB_EXACT = {"q78": (f"round({_Q78},2)", f"round(CAST({_Q78} AS DECIMAL(38,12)),2)")}


def duckdb_statements(name: str) -> list[str]:
    """The statements of one query as DuckDB must run them to give Spark's answer."""
    text = (QUERIES / f"{name}.sql").read_text()
    if name in DUCKDB_EXACT:
        old, new = DUCKDB_EXACT[name]
        assert old in text, f"{name}: the text to replace is gone"
        text = text.replace(old, new)
    return statements(text)


def duckdb_rows(data: Path, names: list[str]) -> dict[str, list[list[tuple]]]:
    """{qNN: one row list per statement} from DuckDB on the same Parquet files."""
    import duckdb
    from krishiv_bench.adapters.duckdb_engine import SPARK_NULL_ORDER

    con = duckdb.connect()
    con.execute(f"SET default_null_order='{SPARK_NULL_ORDER}'")
    for p in sorted(data.glob("*.parquet")):
        path = str(p).replace("'", "''")
        con.execute(f"CREATE VIEW {p.stem} AS SELECT * FROM read_parquet('{path}')")
    return {
        q: [con.execute(stmt).fetchall() for stmt in duckdb_statements(q)]
        for q in names
    }


def check_rows(sql: list[str], rows: list[list], reference: list[list]) -> str:
    """``ok``, or the first statement's difference from the reference."""
    from krishiv_bench.compare import has_top_level_order_by, rows_match

    for stmt, ours, theirs in zip(sql, rows, reference, strict=True):
        ok, message = rows_match(ours, theirs, has_top_level_order_by(stmt), sql=stmt)
        if not ok:
            return message[:300]
    return "ok"


def answer_failures(
    results: dict[str, dict], known: set[str]
) -> tuple[list[str], list[str]]:
    """(queries that failed and are not known, known queries that now match)."""
    bad = {q for q, r in results.items() if r.get("answer") != "ok"}
    return sorted(bad - known), sorted((known & set(results)) - bad)


def run_one(spark, name: str, reference: list[list] | None = None) -> dict:
    from pyspark.errors import PySparkException

    t0 = time.perf_counter()
    try:
        sql = statements((QUERIES / f"{name}.sql").read_text())
        sets = [spark.sql(stmt).collect() for stmt in sql]
        result = {
            "status": "ok",
            "rows": len(sets[-1]),
            "seconds": round(time.perf_counter() - t0, 3),
        }
        if reference is not None:
            result["answer"] = check_rows(sql, sets, reference)
        return result
    except PySparkException as e:
        msg = str(e)
        return {
            "status": "error",
            "class": error_class(msg),
            "message": msg.splitlines()[0][:300] if msg else "",
        }


def summary(results: dict[str, dict], reference: dict[str, dict] | None) -> str:
    ok = [q for q, r in results.items() if r["status"] == "ok"]
    lines = [f"TPC-DS through Connect: {len(ok)}/{len(results)} queries ran.", ""]
    bad = {q: r for q, r in results.items() if r["status"] != "ok"}
    if bad:
        by: dict[str, list[str]] = {}
        for q, r in bad.items():
            by.setdefault(r["class"], []).append(q)
        lines += ["| error class | queries |", "|---|---|"]
        lines += [
            f"| {c} | {', '.join(sorted(qs))} |"
            for c, qs in sorted(by.items(), key=lambda kv: -len(kv[1]))
        ]
    if reference:
        diff = [
            q
            for q in ok
            if reference.get(q, {}).get("status") == "ok"
            and reference[q]["rows"] != results[q]["rows"]
        ]
        lines += [
            "",
            f"Row counts differ from the reference on {len(diff)} queries: {', '.join(sorted(diff)) or 'none'}.",
        ]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--remote", required=True)
    ap.add_argument(
        "--reference", help="a second Connect server on the same files, for row counts"
    )
    ap.add_argument("--data", required=True, help="directory of <table>.parquet files")
    ap.add_argument("--queries", help="comma list, e.g. q03,q07 (default: all)")
    ap.add_argument("--out", default="target/tpcds-connect")
    ap.add_argument(
        "--check", action="store_true", help="check the rows against DuckDB's"
    )
    ap.add_argument(
        "--known", default="", help="comma list of queries whose mismatch is explained"
    )
    a = ap.parse_args(argv)

    from pyspark.sql import SparkSession  # the bench venv has pyspark[connect]

    names = (
        a.queries.split(",")
        if a.queries
        else sorted(p.stem for p in QUERIES.glob("q*.sql"))
    )
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    runs: dict[str, dict[str, dict]] = {}
    expected = duckdb_rows(Path(a.data), names) if a.check else {}
    for label, remote in [("krishiv", a.remote), ("reference", a.reference)]:
        if not remote:
            continue
        spark = SparkSession.builder.remote(remote).getOrCreate()
        # Eight queries name their output columns in double quotes; the bench's Spark adapter sets this too.
        spark.conf.set("spark.sql.ansi.doubleQuotedIdentifiers", "true")
        register(spark, Path(a.data))
        runs[label] = {
            q: run_one(spark, q, expected.get(q) if label == "krishiv" else None)
            for q in names
        }
        spark.stop()
    (out / "tpcds.json").write_text(json.dumps(runs, indent=1, sort_keys=True))
    text = summary(runs["krishiv"], runs.get("reference"))
    (out / "tpcds-summary.md").write_text(text)
    sys.stdout.write(text)
    if not a.check:
        return 0
    known = set(filter(None, a.known.split(",")))
    failed, fixed = answer_failures(runs["krishiv"], known)
    for q in failed:
        r = runs["krishiv"][q]
        print(f"{q}: {r.get('answer') or r.get('message')}")
    for q in fixed:
        print(f"{q}: matches now; remove it from --known")
    print(f"DuckDB check: {len(failed)} unexpected failures.")
    return 1 if failed or fixed else 0


if __name__ == "__main__":
    raise SystemExit(main())
