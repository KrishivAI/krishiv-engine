#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Record how Spark groups a comma list with the joins and pivots that follow it.

Usage: python3 tests/scripts/gen_comma_join_grouping_goldens.py [4.2.0|3.5.9 ...]

Writes tests/fixtures/spark-<version>/comma-join-grouping.json from a real Spark run (needs Docker).
"""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
IMAGES = {
    "3.5.9": "apache/spark:3.5.9@sha256:af02a459c8706e031c835c16f9db3c463816776e2543dd0f828af65606bcf392",
    "4.2.0": "apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89",
}
SETUP = [
    "CREATE OR REPLACE TEMP VIEW a AS SELECT * FROM VALUES (1), (2) AS v(x)",
    "CREATE OR REPLACE TEMP VIEW b AS SELECT * FROM VALUES (1) AS v(y)",
    "CREATE OR REPLACE TEMP VIEW c AS SELECT * FROM VALUES (2) AS v(z)",
    "CREATE OR REPLACE TEMP VIEW d AS SELECT * FROM VALUES (1, 5) AS v(y, w)",
    "CREATE OR REPLACE TEMP VIEW e AS SELECT * FROM VALUES (2, 7) AS v(x, u)",
    "CREATE OR REPLACE TEMP VIEW p AS SELECT * FROM VALUES (1, 'k', 10), (2, 'm', 20) AS v(i, k, n)",
    # Three views that share the key `x`, so a comma list repeats it on one side of a USING or NATURAL join.
    "CREATE OR REPLACE TEMP VIEW k1 AS SELECT * FROM VALUES (1, 10), (2, 11) AS v(x, p)",
    "CREATE OR REPLACE TEMP VIEW k2 AS SELECT * FROM VALUES (2, 20), (3, 21) AS v(x, q)",
    "CREATE OR REPLACE TEMP VIEW k3 AS SELECT * FROM VALUES (1, 30), (3, 31) AS v(x, r)",
]
KINDS = ["INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"]
QUERIES = (
    [f"SELECT * FROM a, b {k} JOIN c ON b.y = c.z" for k in KINDS]
    + [f"SELECT * FROM a, b {k} JOIN c ON a.x = c.z" for k in KINDS]
    + [f"SELECT * FROM a, b {k} JOIN d USING (y)" for k in KINDS]
    + [f"SELECT * FROM a, b {k} JOIN e USING (x)" for k in KINDS]
    + [f"SELECT * FROM a, b NATURAL {k} JOIN d" for k in KINDS]
    + [f"SELECT * FROM a, b NATURAL {k} JOIN e" for k in KINDS]
    + [f"SELECT * FROM k1, k2 {k} JOIN k3 USING (x)" for k in KINDS]
    + [f"SELECT * FROM k1, k2 NATURAL {k} JOIN k3" for k in KINDS]
    + [f"SELECT * FROM k3 {k} JOIN (SELECT * FROM k1, k2) d USING (x)" for k in KINDS]
    + [f"SELECT * FROM k3 NATURAL {k} JOIN (SELECT * FROM k1, k2) d" for k in KINDS]
    + [
        "SELECT * FROM k1 CROSS JOIN k2 JOIN k3 USING (x)",
        "SELECT x FROM k1, k2 JOIN k3 USING (x)",
        "SELECT k1.x, k2.x, k3.x FROM k1, k2 JOIN k3 USING (x)",
        "SELECT * FROM k1, k2 FULL JOIN k3 USING (x) FULL JOIN k3 AS k4 USING (x)",
        "SELECT * FROM a, b CROSS JOIN c",
        "SELECT * FROM a, b, c RIGHT JOIN d ON a.x = d.y AND c.z = 3",
        "SELECT * FROM a, b RIGHT JOIN c ON b.y = c.z, d",
        "SELECT * FROM a, b RIGHT JOIN c ON b.y = c.z, d FULL JOIN e ON d.y = e.x",
        "SELECT * FROM a, (b RIGHT JOIN c ON b.y = c.z)",
        "SELECT * FROM a, (b JOIN c ON a.x = c.z)",
        "SELECT * FROM a, LATERAL (SELECT a.x + 1 AS l)",
        "SELECT * FROM a, LATERAL (SELECT a.x + 1 AS l) RIGHT JOIN c ON l = c.z",
        "SELECT * FROM a, LATERAL (SELECT a.x + 1 AS l) JOIN c ON a.x = c.z",
        "SELECT * FROM a, b JOIN LATERAL (SELECT b.y + 1 AS l)",
        "SELECT * FROM a, b JOIN LATERAL (SELECT a.x + 1 AS l)",
        "SELECT * FROM a, b LEFT JOIN LATERAL (SELECT a.x AS l WHERE a.x = 2)",
        "SELECT * FROM a, p PIVOT (sum(n) FOR k IN ('k', 'm'))",
        "SELECT * FROM p, a PIVOT (sum(n) FOR k IN ('k', 'm'))",
        "SELECT * FROM a, d UNPIVOT (val FOR name IN (y, w))",
        "SELECT * FROM a, d UNPIVOT (val FOR name IN (x, w))",
    ]
)
MODES = [(ansi, rel) for ansi in ("true", "false") for rel in ("false", "true")]
RUNNER = r"""
import json, sys
from pyspark.sql import SparkSession
job = json.loads(sys.stdin.read())
s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")\
    .config("spark.sql.shuffle.partitions", "1").getOrCreate()
s.sparkContext.setLogLevel("OFF")
for q in job["setup"]:
    s.sql(q)
cases = []
for ansi, rel in job["modes"]:
    s.conf.set("spark.sql.ansi.enabled", ansi)
    s.conf.set("spark.sql.ansi.relationPrecedence", rel)
    for q in job["queries"]:
        case = {"ansi": ansi == "true", "relation_precedence": rel == "true", "sql": q}
        try:
            df = s.sql(q)
            rows = [[None if v is None else str(v) for v in r] for r in df.collect()]
            case["columns"] = df.columns
            case["rows"] = sorted(rows, key=lambda r: [(v is not None, v or "") for v in r])
        except Exception as e:
            get = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
            # Spark refuses NATURAL SEMI/ANTI with a bare `require`, which has no error class.
            case["error_class"] = get() if get else None
            if case["error_class"] is None:
                case["error"] = str(e).splitlines()[0]
        cases.append(case)
print("GOLDEN " + json.dumps({"spark": s.version, "setup": job["setup"], "cases": cases}))
"""


def record(version: str) -> None:
    """Run every query on one Spark version and write its fixture."""
    job = json.dumps({"setup": SETUP, "modes": MODES, "queries": QUERIES})
    shell = 'export PYTHONPATH=$SPARK_HOME/python:$(ls $SPARK_HOME/python/lib/py4j-*.zip); exec python3 -c "$RUNNER"'
    command = ["docker", "run", "--rm", "-i", "--entrypoint", "", "-e", "HOME=/tmp"]
    command += ["-e", "SPARK_HOME=/opt/spark", "-e", f"RUNNER={RUNNER}", IMAGES[version]]
    run = subprocess.run([*command, "bash", "-c", shell], input=job, capture_output=True, text=True)
    lines = [line for line in run.stdout.splitlines() if line.startswith("GOLDEN ")]
    if run.returncode != 0 or not lines:
        sys.exit(f"Spark {version} failed:\n{run.stderr[-2000:]}")
    golden = json.loads(lines[0].removeprefix("GOLDEN "))
    if golden["spark"] != version:
        sys.exit(f"expected Spark {version}, ran {golden['spark']}")
    out = ROOT / "tests" / "fixtures" / f"spark-{version}" / "comma-join-grouping.json"
    out.write_text(json.dumps(golden, indent=1) + "\n")
    print(f"{out.relative_to(ROOT)}: {len(golden['cases'])} cases")


if __name__ == "__main__":
    for wanted in sys.argv[1:] or list(IMAGES):
        record(wanted)
