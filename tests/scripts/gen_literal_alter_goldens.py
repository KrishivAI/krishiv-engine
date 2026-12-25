#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Record how each Spark version reads doubled quotes in a string literal, and what it answers to column and constraint
changes a session-catalog Parquet table does not support.

Usage: python3 tests/scripts/gen_literal_alter_goldens.py [3.5.9|4.0.0|4.1.0|4.2.0 ...]

Writes tests/fixtures/spark-<version>/{doubled-quotes,alter-table-refusals}.json from a real Spark run (needs Docker).
"""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
IMAGES = {
    "3.5.9": "apache/spark:3.5.9@sha256:af02a459c8706e031c835c16f9db3c463816776e2543dd0f828af65606bcf392",
    "4.0.0": "apache/spark:4.0.0@sha256:a89782d90529a623fc4471cdddb0f9c32d6eed10a81b256a80207b23c3b1df00",
    "4.1.0": "apache/spark:4.1.0@sha256:370ada682945240b41cc2785aeb0b12c1b276b5bb46fc3930ba6732726ed6836",
    "4.2.0": "apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89",
}
LITERALS = [
    "SELECT 'it''s' AS c",
    'SELECT "a""b" AS c',
    "SELECT '''' AS c",
    "SELECT '''''' AS c",
    "SELECT 'a''''b' AS c",
    "SELECT 'a' 'b' AS c",
    "SELECT 'a'  ''  'b' AS c",
    "SELECT 'a'\"b\" AS c",
    "SELECT 'a\"\"b' AS c",
    "SELECT r'a''b' AS c",
    "SELECT r'a' 'b' AS c",
    "SELECT 'a\\'''  AS c",
    "SELECT 1 AS `a``b`",
    "SELECT 'it''s' = 'its' AS c",
    "SELECT 'it''s'",
    "SELECT DATE'2024-01-01'''",
]
SETUP = [
    "CREATE TABLE t (a INT, b STRING, s STRUCT<x: INT>) USING parquet",
    "CREATE TEMP VIEW tv AS SELECT 1 a",
    "CREATE VIEW pv AS SELECT 1 a",
]
ALTERS = (
    [
        f"ALTER TABLE {t} {change}"
        for t in ("t", "tv", "pv", "nope")
        for change in ("ALTER COLUMN a TYPE BIGINT", "ADD CONSTRAINT c CHECK (a > 0)", "DROP CONSTRAINT c")
    ]
    + [
        f"ALTER TABLE t {change}"
        for change in (
            "ALTER COLUMN a TYPE INT",
            "ALTER COLUMN a TYPE STRING",
            "ALTER COLUMN zz TYPE BIGINT",
            "ALTER COLUMN s.x TYPE BIGINT",
            "ALTER COLUMN a FIRST",
            "ALTER COLUMN a SET NOT NULL",
            "ALTER COLUMN a DROP NOT NULL",
            "ALTER COLUMN a TYPE BIGINT, b TYPE INT",
            "CHANGE COLUMN a a BIGINT",
            "CHANGE COLUMN a TYPE BIGINT",
            "DROP CONSTRAINT IF EXISTS c",
            "ADD CHECK (a > 0)",
            "ADD CONSTRAINT c PRIMARY KEY (a)",
            "ADD CONSTRAINT c UNIQUE (a)",
            "ADD CONSTRAINT c FOREIGN KEY (a) REFERENCES t (a)",
            "ADD CONSTRAINT c CHECK (zz > 0)",
            "ADD CONSTRAINT c CHECK (a > 0) ENFORCED",
            "ADD CONSTRAINT c CHECK (a > 0) NOT ENFORCED",
            "CHANGE COLUMN a a INT",
            "CHANGE a a INT COMMENT 'x'",
            "CHANGE COLUMN a A INT",
            "CHANGE COLUMN a new_a INT",
            "CHANGE COLUMN a a INT FIRST",
            "CHANGE COLUMN a a INT AFTER b",
            "CHANGE COLUMN s.x x BIGINT",
            "CHANGE COLUMN s.x s.x BIGINT",
            "CHANGE COLUMN zz zz INT",
            "CHANGE COLUMN a a INT NOT NULL",
            "CHANGE COLUMN a a INT DEFAULT 3",
            "CHANGE COLUMN a a BIGINT, b b INT",
            "CHANGE COLUMN a TYPE BIGINT, b TYPE INT",
            "CHANGE COLUMN a SET DEFAULT 1",
            "CHANGE COLUMN a a",
            "ALTER COLUMN a a BIGINT",
            "ALTER COLUMN a",
            "ALTER COLUMN a COMMENT 'x', b COMMENT 'y'",
            "ALTER COLUMN a COMMENT 'x', a COMMENT 'y'",
            "ALTER COLUMN a TYPE BIGINT, zz TYPE INT",
            "DROP CONSTRAINT c RESTRICT",
            "DROP CONSTRAINT c CASCADE",
            "DROP CONSTRAINT",
            "ADD CONSTRAINT",
        )
    ]
    + [
        f"ALTER TABLE {t} {change}"
        for t in ("tv", "pv", "nope")
        for change in (
            "CHANGE COLUMN a a BIGINT",
            "CHANGE COLUMN a TYPE BIGINT",
            "ALTER COLUMN a COMMENT 'x', b COMMENT 'y'",
        )
    ]
)
MODES = [(legacy, escaped) for escaped in (None, "true") for legacy in (None, "true", "false")]
RUNNER = r"""
import json, sys
from pyspark.sql import SparkSession
job = json.loads(sys.stdin.read())
s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")\
    .config("spark.sql.warehouse.dir", "/tmp/wh").getOrCreate()
s.sparkContext.setLogLevel("OFF")
def run(sql):
    case = {"sql": sql}
    try:
        df = s.sql(sql)
        case["rows"] = [[None if v is None else str(v) for v in r] for r in df.collect()]
        case["columns"] = df.columns
    except Exception as e:
        get = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
        case["error_class"] = get() if get else None
        if case["error_class"] is None:
            # A Java error without a Spark condition: record only that it is one.
            case["error"] = type(e).__name__
        else:
            case["sqlstate"] = e.getSqlState()
            case["parameters"] = dict(e.getMessageParameters() or {})
    return case
literals = []
for legacy, escaped in job["modes"]:
    for key, value in (("spark.sql.legacy.consecutiveStringLiterals.enabled", legacy),
                       ("spark.sql.parser.escapedStringLiterals", escaped)):
        s.conf.unset(key) if value is None else s.conf.set(key, value)
    for q in job["literals"]:
        literals.append({"legacy": legacy, "escaped": escaped, **run(q)})
s.conf.unset("spark.sql.legacy.consecutiveStringLiterals.enabled")
s.conf.unset("spark.sql.parser.escapedStringLiterals")
for q in job["setup"]:
    s.sql(q)
alters = [run(q) for q in job["alters"]]
print("GOLDEN " + json.dumps({"spark": s.version, "literals": literals, "alters": alters}))
"""


def record(version: str) -> None:
    """Run every statement on one Spark version and write its two fixtures."""
    job = json.dumps({"modes": MODES, "literals": LITERALS, "setup": SETUP, "alters": ALTERS})
    shell = "export PYTHONPATH=$SPARK_HOME/python:$(ls $SPARK_HOME/python/lib/py4j-*.zip); cd /tmp; "
    shell += 'exec python3 -c "$RUNNER"'
    command = ["docker", "run", "--rm", "-i", "--entrypoint", "", "-e", "HOME=/tmp"]
    command += ["-e", "SPARK_HOME=/opt/spark", "-e", f"RUNNER={RUNNER}", IMAGES[version]]
    run = subprocess.run([*command, "bash", "-c", shell], input=job, capture_output=True, text=True)
    lines = [line for line in run.stdout.splitlines() if line.startswith("GOLDEN ")]
    if run.returncode != 0 or not lines:
        sys.exit(f"Spark {version} failed:\n{run.stderr[-2000:]}")
    golden = json.loads(lines[0].removeprefix("GOLDEN "))
    if golden["spark"] != version:
        sys.exit(f"expected Spark {version}, ran {golden['spark']}")
    parts = {
        "doubled-quotes": {"spark": version, "cases": golden["literals"]},
        "alter-table-refusals": {"spark": version, "setup": SETUP, "cases": golden["alters"]},
    }
    for name, content in parts.items():
        out = ROOT / "tests" / "fixtures" / f"spark-{version}" / f"{name}.json"
        out.write_text(json.dumps(content, indent=1) + "\n")
        print(f"{out.relative_to(ROOT)}: {len(content['cases'])} cases")


if __name__ == "__main__":
    for wanted in sys.argv[1:] or list(IMAGES):
        record(wanted)
