#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Regenerate tests/spark-golden/dfspark/<tag>/ from the vendored datafusion-spark `.slt` files (DFS-4).

The `.slt` records (tests/sqllogictest/datafusion-spark/<tag>/, Apache-2.0, see its NOTICE.txt) carry
DataFusion's expected values, which are NOT used here. Each record is parsed and translated with datafusion-spark's
own runner (tests/scripts/dfspark/pyspark_slt_runner.py, imported as a library), run on a real Spark 4.2 session,
and written in Spark's SQLQueryTestSuite golden format (`inputs/*.sql`, `results/*.sql.out`), so the golden runner
(`golden-report --tag dfspark/<tag>`) compares Krishiv with Spark itself, with error classes.

Records the runner cannot run on Spark (unparseable SQL, functions Spark lacks, Arrow-only types, engine-specific
output) are not emitted; they are listed with their reason in `skips.json`.

    uv run --with pyspark==4.2.0 tests/scripts/gen_dfspark_goldens.py [--only math/abs.slt] [--tag v56.1.0]

Needs a JDK 17+ for PySpark. Runs on `local[1]`, UTC.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE / "dfspark"))
import pyspark_slt_runner as slt  # noqa: E402  (vendored; imported as a library)  # ty: ignore[unresolved-import]

SETS = "spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC"
# ANSI is off in the datafusion-spark files; the golden runner's `nonansi/` folder rule turns it off.
FOLDER = "nonansi"


def _children(plan):
    kids = plan.children()
    return [kids.apply(i) for i in range(kids.size())]


def is_semantically_sorted(plan) -> bool:
    """`SQLQueryTestHelper.isSemanticallySorted` (Spark 4.2.0) over a JVM analysed plan.

    A join, aggregate, generate, sample or distinct is unsorted whatever is below; a DESCRIBE is
    sorted; a global Sort under any Project/Filter nodes is sorted; else any child decides. A
    window's own ORDER BY is not a Sort node, so it does not count.
    """
    name = plan.getClass().getSimpleName()
    if name in ("Join", "Aggregate", "Generate", "Sample", "Distinct"):
        return False
    if name.startswith("Describe"):
        return True
    node = plan
    while node.getClass().getSimpleName() in ("Project", "Filter"):
        node = node.children().apply(0)
    if node.getClass().getSimpleName() == "Sort" and getattr(node, "global")():
        return True
    return any(is_semantically_sorted(c) for c in _children(plan))


def hive_rows(runner: slt.SparkRunner, sql: str) -> tuple[str, list[str], bool]:
    """Spark's own text for a query: (schema catalog string, rows text, sorted-by-query)."""
    df = runner.spark.sql(sql)
    jdf = df._jdf
    jvm = runner.spark._jvm
    module = getattr(jvm.org.apache.spark.sql.execution, "HiveResult$").__getattr__("MODULE$")
    text = module.hiveResultString(jdf.queryExecution().executedPlan()).mkString("\n")
    lines = text.split("\n") if text else []
    schema = jdf.schema().catalogString()
    return schema, lines, is_semantically_sorted(jdf.queryExecution().analyzed())


def error_block(e: BaseException) -> str:
    """The `-- !query output` body of a failed statement, in the golden format."""
    from py4j.protocol import Py4JJavaError  # ty: ignore[unresolved-import]
    from pyspark.errors import PySparkException

    jex = e.java_exception if isinstance(e, Py4JJavaError) else getattr(e, "_origin", None)
    if jex is None:
        print("no java exception on", type(e), file=sys.stderr)
    cls = jex.getClass().getName() if jex is not None else type(e).__name__
    if isinstance(e, PySparkException) and e.getCondition():
        params = e.getMessageParameters() or {}
        body = {
            "errorClass": e.getCondition(),
            "sqlState": e.getSqlState(),
            "messageParameters": dict(sorted(params.items())),
        }
        return cls + "\n" + json.dumps(body, indent=2, separators=(",", " : "))
    return cls + "\n" + str(e).splitlines()[0]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="v56.1.0")
    ap.add_argument("--only", action="append", default=[], help="a .slt path relative to the tag dir")
    args = ap.parse_args()

    src = ROOT / "tests" / "sqllogictest" / "datafusion-spark" / args.tag
    dest = ROOT / "tests" / "spark-golden" / "dfspark" / args.tag
    files = sorted(src.rglob("*.slt"))
    if args.only:
        files = [f for f in files if str(f.relative_to(src)) in args.only]

    runner = slt.SparkRunner()
    skips: dict[str, list[dict[str, object]]] = {}
    counts: Counter[str] = Counter()
    for f in files:
        rel = f.relative_to(src).with_suffix("")
        name = f"{FOLDER}/{rel.as_posix()}"
        runner.reset()
        inputs: list[str] = []
        blocks: list[str] = []
        for rec in slt.parse_slt(f):

            def skip(why: str, rel=rel, rec=rec) -> None:
                counts["skipped"] += 1
                skips.setdefault(str(rel) + ".slt", []).append({"line": rec.line, "reason": why})

            if rec.skip_reason:
                skip(rec.skip_reason)
                continue
            setting = slt.parse_setting(rec.sql) if rec.kind == "statement" else None
            if setting is not None:
                key, value = setting
                if key not in slt.SETTINGS:
                    skip(f"no Spark equivalent for {key}")
                    continue
                spark_key = slt.SETTINGS[key]
                try:
                    runner.set(spark_key, value)
                except slt.SparkError:
                    skip(f"Spark rejects {key}={value}")
                    continue
                sql = f"SET {spark_key}={runner.spark.conf.get(spark_key)}"
                inputs.append(sql)
                blocks.append(
                    f"-- !query\n{sql}\n-- !query schema\nstruct<key:string,value:string>\n-- !query output\n"
                    f"{spark_key}\t{runner.spark.conf.get(spark_key)}\n\n"
                )
                continue
            m = slt._ENGINE_SPECIFIC_RE.match(rec.sql)
            if m:
                skip(f"{m.group(1).upper()} output differs between engines")
                continue
            if any("<slt:ignore>" in line for line in rec.expected):
                skip("uses <slt:ignore>")
                continue
            try:
                sql = (
                    slt.translate_statement(rec.sql, runner.time_zone)
                    if rec.kind == "statement"
                    else slt.translate(rec.sql, runner.time_zone)
                )
            except slt.Skip as e:
                skip(str(e))
                continue
            sm = slt._LARGE_STACK_RE.search(sql)
            if sm and slt.MAX_ROWS < int(sm.group(1)) <= slt._MAX_INT:
                skip(f"stack() of more than {slt.MAX_ROWS} rows")
                continue
            sql = sql.strip().rstrip(";")
            try:
                schema, lines, ordered = hive_rows(runner, sql)
                if len(lines) > slt.MAX_ROWS:
                    skip(f"more than {slt.MAX_ROWS} rows")
                    continue
                if not ordered:
                    # Scala String order is UTF-16 code-unit order.
                    lines = sorted(lines, key=lambda x: x.encode("utf-16-be"))
                out = "\n".join(lines)
                blocks.append(f"-- !query\n{sql}\n-- !query schema\n{schema}\n-- !query output\n{out}\n\n")
                counts["ok"] += 1
            except Exception as e:
                if "OutOfMemoryError" in str(e):
                    runner.restart()
                    skip("Spark ran out of memory")
                    continue
                blocks.append(f"-- !query\n{sql}\n-- !query schema\nstruct<>\n-- !query output\n{error_block(e)}\n\n")
                counts["error"] += 1
            inputs.append(sql)
        if not blocks:
            continue
        (dest / "inputs" / Path(name).parent).mkdir(parents=True, exist_ok=True)
        (dest / "results" / Path(name).parent).mkdir(parents=True, exist_ok=True)
        head = f"--SET {SETS}\n\n"
        (dest / "inputs" / f"{name}.sql").write_text(head + ";\n\n".join(inputs) + ";\n")
        (dest / "results" / f"{name}.sql.out").write_text(
            "-- Automatically generated by SQLQueryTestSuite\n" + "".join(blocks)
        )
    if not args.only:
        (dest / "skips.json").write_text(json.dumps(skips, indent=1, sort_keys=True) + "\n")
    print(dict(counts))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
