#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the sverify probe fixture (launch feedback A3 input, decision 2026-11-29).

sverify (github.com/AlexanderNenninger/substrait-lean, MPL-2.0) keeps 293 Spark SQL probes in
`engines/spark/probes/probes.json`. They are an EXTERNAL input: the queries are read from a local clone at test
time and none of its files is copied here. This script runs each probe on a REAL Spark (ANSI on and off, the
session settings sverify's probes record, on `local[2]`: the generator refuses any other master) and writes only
our own oracle output, keyed by the probe's `construct` id: the columns, the rows as Spark's
`CAST(.. AS STRING)` of each column, or the error class and SQLSTATE, once on Spark's default (folded VALUES)
path and once with `ConvertToLocalRelation` and `ConstantFolding` excluded (how a real table runs). Each case
also holds the sha256 of the probe's SQL, so the test can tell a probe that changed upstream. The query text and
sverify's observed values never enter this repo. The fixture's `sverify_rev` is the clone's `git rev-parse HEAD`.

Usage (from repo root), against a Spark Connect server:

    SPARK_HOME=<empty dir> uv run --no-project --python 3.12 --with 'pyspark-client==4.2.0' \\
      python tests/scripts/gen_sverify_probe_goldens.py --probes <clone>/engines/spark/probes/probes.json \\
      --remote sc://127.0.0.1:15012 \\
      --out tests/fixtures/spark-4.2.0/sverify-probes.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_sverify_probe_goldens.py"
# The session settings of sverify's probes (probes.json `settings`), applied to Spark and Krishiv alike.
BASE_CONF = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.timestampType": "TIMESTAMP_NTZ",
    "spark.sql.caseSensitive": "true",
    "spark.sql.parser.escapedStringLiterals": "false",
}


# sverify's second setting: the optimizer does not evaluate a VALUES table on the driver, so the query runs as a
# job, the way a real table does (probes.json `settings`, "codegen path"). Spark's two paths differ on a few probes.
_OPT = "org.apache.spark.sql.catalyst.optimizer"
NOFOLD = f"{_OPT}.ConvertToLocalRelation,{_OPT}.ConstantFolding"
EXCLUDED = "spark.sql.optimizer.excludedRules"
# Set on Spark only (sverify's session value); it changes no Krishiv result.
SPARK_ONLY_CONF = {"spark.sql.shuffle.partitions": "2"}
# Probes read from `local[2]`; a probe over VALUES slices its rows by the default parallelism.
MASTER = "local[2]"


def ordered(sql: str) -> bool:
    """Whether the query has an ORDER BY outside every parenthesis (its rows are compared in order)."""
    depth, out, quote, escaped = 0, [], None, False
    for ch in sql:
        if quote:  # inside a string literal: no parenthesis or ORDER BY counts (a doubled quote reopens at once)
            if escaped:  # Spark reads a backslash as an escape in a quoted string
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == quote:
                quote = None
            out.append(" ")
            continue
        if ch in "'\"":
            quote = ch
            out.append(" ")
            continue
        depth += (ch == "(") - (ch == ")")
        out.append(ch if depth == 0 else " ")
    return re.search(r"\bORDER\s+BY\b", "".join(out), re.IGNORECASE) is not None


def run(spark, sql: str) -> dict:
    df = spark.sql(sql)
    columns = [{"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable} for f in df.schema.fields]
    aliases = ", ".join(f"c{i}" for i in range(len(columns)))
    casts = ", ".join(f"CAST(c{i} AS STRING)" for i in range(len(columns)))
    try:
        rows = spark.sql(f"SELECT {casts} FROM ({sql}) AS _w({aliases})").collect()
    except UnicodeDecodeError:
        # A column holds bytes that are not UTF-8 (Spark's strings are bytes): record every column as hex.
        hexes = ", ".join(f"hex(CAST(CAST(c{i} AS STRING) AS BINARY))" for i in range(len(columns)))
        rows = spark.sql(f"SELECT {hexes} FROM ({sql}) AS _w({aliases})").collect()
        return {"columns": columns, "rows": [list(r) for r in rows], "hex": True}
    return {"columns": columns, "rows": [list(r) for r in rows]}


def main() -> None:
    from pyspark.errors import PySparkException
    from pyspark.sql import SparkSession

    p = argparse.ArgumentParser()
    p.add_argument("--probes", required=True, type=Path)
    p.add_argument("--remote", required=True)
    p.add_argument("--out", required=True, type=Path)
    args = p.parse_args()
    text = args.probes.read_text(encoding="utf-8")
    probes = json.loads(text)["probes"]
    clone = args.probes.resolve().parents[2]  # <clone>/engines/spark/probes/probes.json
    rev = subprocess.run(["git", "-C", str(clone), "rev-parse", "HEAD"], check=True, capture_output=True, text=True)
    sverify_rev = rev.stdout.strip()
    # The fixture's SQL hashes must be reproducible from a clean checkout of the recorded revision.
    probes_path = args.probes.resolve()
    committed = subprocess.run(
        ["git", "-C", str(probes_path.parent), "show", f"{sverify_rev}:./{probes_path.name}"],
        check=True,
        capture_output=True,
        text=True,
    )
    if committed.stdout != text:
        raise SystemExit(f"{args.probes} differs from its committed text at {sverify_rev}: commit or discard the edit")
    spark = SparkSession.builder.remote(args.remote).getOrCreate()
    for k, v in {**BASE_CONF, **SPARK_ONLY_CONF}.items():
        spark.conf.set(k, v)
    master = spark.conf.get("spark.master")
    if master != MASTER:
        raise SystemExit(f"the probes' VALUES slicing depends on the master: run against {MASTER}, not {master}")
    cases = {}
    for probe in probes:
        sql = probe["sql"]
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            case: dict = {"ansi": ansi, "sql_sha256": hashlib.sha256(sql.encode()).hexdigest(), "ordered": ordered(sql)}
            for key, excluded in (("folded", None), ("unfolded", NOFOLD)):
                if excluded is None:
                    spark.conf.unset(EXCLUDED)
                else:
                    spark.conf.set(EXCLUDED, excluded)
                try:
                    case[key] = {"result": run(spark, sql)}
                except PySparkException as e:
                    case[key] = {"error": {"class": e.getCondition(), "sqlstate": e.getSqlState()}}
            spark.conf.unset(EXCLUDED)
            cases[f"{probe['construct']}|ansi={ansi}"] = case
    out = {
        "format_version": FORMAT_VERSION,
        "generator": GENERATOR,
        "spark_version": spark.version,
        "sverify_rev": sverify_rev,
        "conf": BASE_CONF,
        "spark_master": master,
        "cases": cases,
    }
    args.out.write_text(json.dumps(out, indent=1, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    errors = sum("error" in c["folded"] for c in cases.values())
    print(f"{len(cases)} cases, {errors} errors")


if __name__ == "__main__":
    main()
