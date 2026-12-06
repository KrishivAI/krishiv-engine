#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the bare-alias keyword fixture (`tests/fixtures/spark-4.2.0/bare-alias-keywords.json`).

Unless keywords are enforced, Spark reads any keyword as an alias without `AS` where its keyword
reading cannot go on (`SELECT 1 case FROM t` names the column `case`). For every Spark keyword
(`sql_keywords()`) and every context below, a REAL Spark run records the output column names of the
query, or `ERR <condition>` when it fails, with `spark.sql.ansi.enabled` on and off. The two modes
must agree (ANSI mode changes the parser only together with `spark.sql.ansi.enforceReservedKeywords`);
the generator stops otherwise.

Usage (from repo root, a venv with `pyspark==4.2.0` and Java 17 or 21):

    python3 tests/scripts/gen_bare_alias_keywords.py
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from pyspark.sql import SparkSession

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_bare_alias_keywords.py"
OUT = Path("tests/fixtures/spark-4.2.0/bare-alias-keywords.json")

# `{k}` is the keyword under test (lower case). `s_*`: a select item's alias; `r_*`: a relation's.
CONTEXTS = {
    "s_end": "SELECT 1 {k}",
    "s_comma": "SELECT 1 {k}, 2",
    "s_from": "SELECT 1 {k} FROM VALUES (1) AS t(a)",
    "s_from_where": "SELECT 1 {k} FROM VALUES (1) AS t(a) WHERE true",
    "s_where": "SELECT 1 {k} WHERE true",
    "s_group": "SELECT 1 {k} GROUP BY 1",
    "s_order": "SELECT 1 {k} ORDER BY 1",
    "s_limit": "SELECT 1 {k} LIMIT 1",
    "s_union": "SELECT 1 {k} UNION SELECT 2",
    "r_end": "SELECT * FROM (SELECT 1 a) {k}",
    "r_where": "SELECT * FROM (SELECT 1 a) {k} WHERE true",
    "r_join": "SELECT * FROM (SELECT 1 a) {k} JOIN (SELECT 2 b) ON true",
    "r_comma": "SELECT * FROM (SELECT 1 a) {k}, (SELECT 2 b)",
    "r_group": "SELECT count(*) FROM (SELECT 1 a) {k} GROUP BY a",
    "r_order": "SELECT * FROM (SELECT 1 a) {k} ORDER BY a",
    "r_limit": "SELECT * FROM (SELECT 1 a) {k} LIMIT 1",
    "r_union": "SELECT * FROM (SELECT 1 a) {k} UNION SELECT 2",
    "r_table": "SELECT * FROM range(1) {k}",
    "r_table_where": "SELECT * FROM range(1) {k} WHERE true",
}

# Two keywords in one statement, `{a}` before `{b}`: both read as aliases or one as an alias and
# the other as a clause, as ANTLR resolves it (review of 28b87f741: `SELECT 1 union FROM range(1)
# where LIMIT 1` is one column `union`, not a set operation). Names only: the output columns
# (a set operation shows its left side) say which reading Spark took.
PAIR_CONTEXTS = {
    "p_item_item": "SELECT 1 {a}, 2 {b} FROM range(1)",
    "p_item_rel_limit": "SELECT 1 {a} FROM range(1) {b} LIMIT 1",
    "p_item_rel_where": "SELECT 1 {a} FROM range(1) {b} WHERE true",
    "p_item_rel_order": "SELECT 1 {a} FROM range(1) {b} ORDER BY 1",
    "p_item_rel_end": "SELECT 1 {a} FROM range(1) {b}",
    "p_item_from_rel": "SELECT 1 {a} FROM {b} range(1)",
}
PAIR_KEYWORDS = [
    "and", "as", "between", "case", "end", "from", "group", "having", "in", "is", "join", "like",
    "limit", "not", "offset", "on", "or", "order", "select", "tablesample", "union", "when",
    "where", "window", "rlike", "regexp",
]  # fmt: skip

# The parsed plan's relation and alias (`rel=<table|none> alias=<alias|none>`), over a plain table
# name: an alias after the table decides which of the two readings of `1 and FROM t` (an operator
# with `FROM` as its operand, or an alias and the clause) Spark takes, and the column names of
# `outcome` cannot tell (the analyzer rejects the column `FROM`). `parsePlan` only, no table needed.
PLAN_CONTEXTS = {
    "q_item_rel": "SELECT 1 {k} FROM t",
    "q_item_rel_where": "SELECT 1 {k} FROM t WHERE true",
    "q_rel": "SELECT * FROM t {k}",
    "q_rel_where": "SELECT * FROM t {k} WHERE true",
}
PLAN_PAIR_CONTEXTS = {
    "q_item_rel_rel": "SELECT 1 {a} FROM t {b}",
    "q_item_rel_rel_where": "SELECT 1 {a} FROM t {b} WHERE true",
}


def plan_signature(spark: SparkSession, sql: str) -> str:
    """The relation and the relation alias of the parsed (unresolved) plan, or `ERR <condition>`."""
    try:
        plan = spark._jsparkSession.sessionState().sqlParser().parsePlan(sql).toString()
    except Exception as e:  # every failure is recorded by its condition
        cond = getattr(e, "getCondition", lambda: None)()
        if cond is None:
            found = re.search(r"\[([A-Z][A-Z0-9_.]*)\]", str(e))
            cond = found.group(1) if found else type(e).__name__
        return "ERR " + cond
    rel = re.search(r"UnresolvedRelation \[([^\]]*)\]", plan)
    alias = re.search(r"SubqueryAlias (\S+)", plan)
    name = rel.group(1).split(",")[-1].strip().strip("`").lower() if rel else "none"
    return f"rel={name} alias={alias.group(1).strip('`').lower() if alias else 'none'}"


def plan_results(spark: SparkSession, keywords: list[str]) -> dict[str, dict[str, str]]:
    """`plan_signature` for every keyword and keyword pair (the signature reads the first `SubqueryAlias`
    of the plan: a context with a subquery or a CTE would compare the wrong alias). `JOIN` is left out: the statement then
    has two relations, and the signature reads the first alias of the plan, not the first relation's."""
    plans: dict[str, dict[str, str]] = {c: {} for c in [*PLAN_CONTEXTS, *PLAN_PAIR_CONTEXTS]}
    for kw in keywords:
        if kw == "JOIN":
            continue
        for ctx, template in PLAN_CONTEXTS.items():
            plans[ctx][kw] = plan_signature(spark, template.format(k=kw.lower()))
    for a in PAIR_KEYWORDS:
        for b in PAIR_KEYWORDS:
            if b == "join":
                continue
            for ctx, template in PLAN_PAIR_CONTEXTS.items():
                plans[ctx][f"{a} {b}"] = plan_signature(spark, template.format(a=a, b=b))
    return plans


def outcome(spark: SparkSession, sql: str) -> str:
    """The query's output column names, or `ERR <condition>`."""
    try:
        df = spark.sql(sql)
        df.collect()
        return "cols=" + ",".join(df.columns)
    except Exception as e:  # every failure is recorded by its condition
        cond = getattr(e, "getCondition", lambda: None)()
        if cond is None:
            # A Py4J error carries the condition only in its text: `[CONDITION] message`.
            found = re.search(r"\[([A-Z][A-Z0-9_.]*)\]", str(e))
            cond = found.group(1) if found else type(e).__name__
        return "ERR " + cond


def main() -> None:
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    keywords = [r[0] for r in spark.sql("SELECT keyword FROM sql_keywords() ORDER BY keyword").collect()]
    results: dict[str, dict[str, str]] = {c: {} for c in CONTEXTS}
    for ansi in ("true", "false"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        for kw in keywords:
            for ctx, template in CONTEXTS.items():
                got = outcome(spark, template.format(k=kw.lower()))
                seen = results[ctx].setdefault(kw, got)
                if seen != got:
                    raise SystemExit(f"ANSI on and off differ: {ctx} {kw}: {seen} vs {got}")
    pairs: dict[str, dict[str, str]] = {c: {} for c in PAIR_CONTEXTS}
    for ansi in ("true", "false"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        for a in PAIR_KEYWORDS:
            for b in PAIR_KEYWORDS:
                for ctx, template in PAIR_CONTEXTS.items():
                    got = outcome(spark, template.format(a=a, b=b))
                    seen = pairs[ctx].setdefault(f"{a} {b}", got)
                    if seen != got:
                        raise SystemExit(f"ANSI on and off differ: {ctx} {a} {b}: {seen} vs {got}")
    plans = plan_results(spark, keywords)
    doc = {
        "format_version": FORMAT_VERSION,
        "generator": GENERATOR,
        "spark_version": spark.version,
        "contexts": CONTEXTS,
        "results": results,
        "pair_contexts": PAIR_CONTEXTS,
        "pair_results": pairs,
        "plan_contexts": {**PLAN_CONTEXTS, **PLAN_PAIR_CONTEXTS},
        "plan_results": plans,
    }
    OUT.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    print(f"{OUT}: {len(keywords)} keywords x {len(CONTEXTS)} contexts")


if __name__ == "__main__":
    main()
