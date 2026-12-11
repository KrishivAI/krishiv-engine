#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the sverify probe fixture (launch feedback A3 input, decision 2026-11-29).

sverify (github.com/AlexanderNenninger/substrait-lean, MPL-2.0) keeps 293 Spark SQL probes in
`engines/spark/probes/probes.json`. They are an EXTERNAL input: the queries are read from a local clone at test
time and none of its files is copied here. This script runs each probe on a REAL Spark (ANSI on and off, the
session settings sverify's probes record) and writes only our own oracle output, keyed by the probe's
`construct` id: the columns, the rows as Spark's `CAST(.. AS STRING)` of each column, or the error class and
SQLSTATE. The query text and sverify's observed values never enter this repo.

Usage (from repo root), against a Spark Connect server:

    SPARK_HOME=<empty dir> uv run --no-project --python 3.12 --with 'pyspark-client==4.2.0' \\
      python tests/scripts/gen_sverify_probe_goldens.py --probes <clone>/engines/spark/probes/probes.json \\
      --sverify-rev <git rev of the clone> --remote sc://127.0.0.1:15012 \\
      --out tests/fixtures/spark-4.2.0/sverify-probes.json
"""

from __future__ import annotations

import argparse
import json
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
    p.add_argument("--sverify-rev", required=True)
    p.add_argument("--remote", required=True)
    p.add_argument("--out", required=True, type=Path)
    args = p.parse_args()
    probes = json.loads(args.probes.read_text(encoding="utf-8"))["probes"]
    spark = SparkSession.builder.remote(args.remote).getOrCreate()
    for k, v in BASE_CONF.items():
        spark.conf.set(k, v)
    cases = {}
    for probe in probes:
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            case: dict = {"ansi": ansi}
            try:
                case["result"] = run(spark, probe["sql"])
            except PySparkException as e:
                case["error"] = {"class": e.getCondition(), "sqlstate": e.getSqlState()}
            cases[f"{probe['construct']}|ansi={ansi}"] = case
    out = {
        "format_version": FORMAT_VERSION,
        "generator": GENERATOR,
        "spark_version": spark.version,
        "sverify_rev": args.sverify_rev,
        "conf": BASE_CONF,
        "cases": cases,
    }
    args.out.write_text(json.dumps(out, indent=1, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    errors = sum("error" in c for c in cases.values())
    print(f"{len(cases)} cases, {errors} errors")


if __name__ == "__main__":
    main()
