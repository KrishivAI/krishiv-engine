#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the fixture of `INSERT` query aliases and the `REPLACE` clauses.

Every expectation comes from a REAL Spark run over Spark Connect, never from memory. Every case inserts into
a table that does not exist, so nothing is written: a statement Spark can read fails with
`TABLE_OR_VIEW_NOT_FOUND`, and any other class comes from its parser.

    SPARK_HOME=<empty dir> uv run --no-project --python 3.12 --with 'pyspark-client==4.3.0' \\
      python tests/scripts/gen_insert_query_alias_goldens.py --remote sc://127.0.0.1:15002 \\
      --out tests/fixtures/spark-4.3.0/insert-query-alias.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_insert_query_alias_goldens.py"
T = "insert_alias_missing"
Q = "(select 1 as a)"

CASES: list[tuple[str, str]] = [
    ("on_plain", f"insert into {T} replace on a = 1 select 1 as a"),
    ("on_parens", f"insert into {T} replace on a = 1 {Q}"),
    ("on_alias", f"insert into {T} replace on {T}.a = s.a {Q} s"),
    ("on_as_alias", f"insert into {T} replace on {T}.a = s.a {Q} as s"),
    ("on_quoted_alias", f"insert into {T} replace on {T}.a = `s x`.a {Q} as `s x`"),
    ("on_both_aliases", f"insert into {T} as t replace on t.a = s.a {Q} as s"),
    ("on_target_alias", f"insert into {T} as t replace on t.a = 1 select 1 as a"),
    ("on_alias_columns", f"insert into {T} replace on {T}.a = s.b {Q} as s(b)"),
    ("on_target_alias_columns", f"insert into {T} as t(b) replace on t.b = 1 select 1 as a"),
    ("on_by_name_alias", f"insert into {T} by name replace on {T}.a = s.a {Q} as s"),
    ("on_evolution_alias", f"insert with schema evolution into {T} replace on {T}.a = s.a {Q} as s"),
    ("on_values_alias", f"insert into {T} replace on {T}.a = s.col1 (values (1)) as s"),
    ("on_closed_values_alias", f"insert into {T} replace on ({T}.a = s.col1) (values (1)) as s"),
    ("on_closed_nested_parens_alias", f"insert into {T} replace on ({T}.a = s.a) ((select 1 as a)) as s"),
    ("on_table_alias", f"insert into {T} replace on {T}.a = s.a (table src) as s"),
    ("on_nested_parens_alias", f"insert into {T} replace on {T}.a = s.a ({Q}) as s"),
    ("on_union_alias", f"insert into {T} replace on {T}.a = s.a (select 1 as a union all select 2) as s"),
    ("on_parens_union", f"insert into {T} replace on a = 1 {Q} union all {Q}"),
    ("on_parens_union_alias", f"insert into {T} replace on a = 1 {Q} union all {Q} as s"),
    ("on_parens_order_by", f"insert into {T} replace on a = 1 {Q} order by a"),
    ("on_alias_then_order_by", f"insert into {T} replace on a = 1 {Q} as s order by a"),
    ("on_no_parens_alias", f"insert into {T} replace on a = 1 select 1 as a as s"),
    ("on_values_no_parens_alias", f"insert into {T} replace on a = 1 values (1) as s(a)"),
    ("on_cte_alias", f"with c as (select 1 as a) insert into {T} replace on {T}.a = s.a (select * from c) as s"),
    # A name before the parentheses is a call whenever a call parses, else the condition's last column.
    ("on_column_then_from", f"insert into {T} replace on {T}.a = s.a (from src select a) as s"),
    ("on_column_then_with", f"insert into {T} replace on {T}.a = s.a (with c as (select 1 as a) select * from c) as s"),
    ("on_column_then_two_columns", f"insert into {T} replace on {T}.a = s.a (select a, b from src) as s"),
    ("on_column_then_star", f"insert into {T} replace on {T}.a = s.a (select * from src) as s"),
    ("on_and_column_then_query", f"insert into {T} replace on {T}.a = 1 and s.a {Q} as s"),
    ("on_call_of_select", f"insert into {T} replace on {T}.a = s.a (select (1)) as s"),
    ("on_call_of_select_minus", f"insert into {T} replace on {T}.a = s.a (select -1) as s"),
    ("on_column_then_query_then_query", f"insert into {T} replace on f(select a) select 1"),
    ("using_target_alias_columns", f"insert into {T} as t (a, b) replace using (a) select 1 as a"),
    ("where_target_alias_columns", f"insert into {T} as t (a, b) replace where a = 1 select 1 as a"),
    # A target alias whose column list is broken, and names that only look like one.
    ("where_target_columns_unclosed", f"insert into {T} x(a replace where true select 1"),
    ("on_target_columns_unclosed", f"insert into {T} x(a replace on x.a = 1 select 1 as a"),
    ("on_as_target_columns_unclosed", f"insert into {T} as x(a replace on x.a = 1 select 1 as a"),
    ("where_target_columns_literal", f"insert into {T} x(1) replace where true select 1"),
    ("where_target_columns_empty", f"insert into {T} x() replace where true select 1"),
    ("on_bare_target_alias_columns", f"insert into {T} x(b) replace on x.b = 1 select 1 as a"),
    ("on_bare_target_alias", f"insert into {T} x replace on x.a = 1 select 1 as a"),
    ("into_values", f"insert into {T} values (1)"),
    ("into_values_two_rows", f"insert into {T} values (1), (2)"),
    ("into_values_unclosed", f"insert into {T} values (1"),
    ("into_values_then_word", f"insert into {T} values (1) replace where true"),
    ("using_plain", f"insert into {T} replace using (a) select 1 as a"),
    ("using_alias", f"insert into {T} replace using (a) {Q} as s"),
    ("using_alias_columns", f"insert into {T} replace using (a) {Q} as s(b)"),
    ("using_target_alias", f"insert into {T} as t replace using (a) select 1 as a"),
    ("using_by_name", f"insert into {T} by name replace using (a) select 1 as a"),
    ("where_plain", f"insert into {T} replace where a = 1 select 1 as a"),
    ("where_alias", f"insert into {T} replace where a = 1 {Q} as s"),
    ("where_alias_columns", f"insert into {T} replace where a = 1 {Q} as s(b)"),
    ("where_target_alias", f"insert into {T} as t replace where a = 1 select 1 as a"),
    ("where_by_name", f"insert into {T} by name replace where a = 1 select 1 as a"),
    ("where_evolution", f"insert with schema evolution into {T} replace where a = 1 select 1 as a"),
    ("into_alias", f"insert into {T} {Q} as s"),
    ("into_bare_alias", f"insert into {T} {Q} s"),
    ("into_alias_columns", f"insert into {T} {Q} as s(b)"),
    ("into_columns_alias", f"insert into {T} (a) {Q} as s"),
    ("into_by_name_alias", f"insert into {T} by name {Q} as s"),
    ("into_partition_alias", f"insert into {T} partition (p = 1) {Q} as s"),
    ("into_evolution", f"insert with schema evolution into {T} select 1 as a"),
    ("overwrite_alias", f"insert overwrite {T} {Q} as s"),
    ("overwrite_dir_alias", f"insert overwrite directory '/nosuchdir' using nosuchformat {Q} as s"),
    ("multi_alias", f"from {Q} insert into {T} select a insert into {T} (select a) as s"),
]


def describe(e) -> dict | None:
    """The error's class, SQLSTATE and parameters; `None` for an error without a class."""
    cls = e.getCondition() if hasattr(e, "getCondition") else e.getErrorClass()
    if cls is None:
        return None
    out = {"class": cls, "sql_state": e.getSqlState()}
    if not cls.startswith("TABLE_OR_VIEW_NOT_FOUND"):
        out["parameters"] = dict(sorted((e.getMessageParameters() or {}).items()))
    return out


def outcome(spark, sql: str) -> dict:
    try:
        spark.sql(sql).collect()
    except Exception as e:
        out = describe(e)
        if out is None:
            raise
        return out
    raise SystemExit(f"{sql}: succeeded, the target must not exist")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--remote", required=True)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.remote(args.remote).create()
    cases = [{"name": n, "sql": sql, "error": outcome(spark, sql)} for n, sql in CASES]
    doc = {"format_version": FORMAT_VERSION, "generator": GENERATOR, "spark_version": spark.version, "cases": cases}
    args.out.write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
