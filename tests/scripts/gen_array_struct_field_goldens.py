#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Record what each Spark version answers to a dotted field of an array of structs (`items.price`).

Usage: python3 tests/scripts/gen_array_struct_field_goldens.py [3.5.9|4.0.0|4.1.0|4.2.0 ...]

Writes tests/fixtures/spark-<version>/array-struct-field.json from a real Spark run (needs Docker).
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
ITEM = "STRUCT<price: INT, Name: STRING, d: STRUCT<x: INT>, tags: ARRAY<STRUCT<k: INT>>, m: MAP<STRING, INT>>"
SETUP = [
    f"CREATE TABLE t (id INT, items ARRAY<{ITEM}>, o STRUCT<items: ARRAY<{ITEM}>>, "
    "nn ARRAY<INT>, n2 ARRAY<ARRAY<STRUCT<a: INT>>>, "
    "ms MAP<STRING, ARRAY<STRUCT<a: INT>>>) USING json",
    "INSERT INTO t SELECT 1, v, named_struct('items', v), array(1), "
    "array(array(named_struct('a', 7))), map('k', array(named_struct('a', 8))) FROM (SELECT array("
    "named_struct('price', 5, 'Name', 'p', 'd', named_struct('x', 1), 'tags', array(named_struct('k', 9)), "
    "'m', map('z', 3)), named_struct('price', CAST(NULL AS INT), 'Name', 'q', 'd', "
    "CAST(NULL AS STRUCT<x: INT>), 'tags', NULL, 'm', NULL), NULL) AS v)",
    "INSERT INTO t (id) VALUES (2)",
    "INSERT INTO t (id, items) VALUES (3, array())",
    "CREATE TEMP VIEW v AS SELECT array(named_struct('price', 1, 'n', named_struct('x', 2))) AS items",
    "CREATE TEMP VIEW w AS SELECT array(named_struct('a', 1, 'A', 2)) AS dup",
]
# Statements run with the default settings.
QUERIES = [
    "SELECT items.price FROM t ORDER BY id",
    "SELECT t.items.price FROM t ORDER BY id",
    "SELECT spark_catalog.default.t.items.price FROM t ORDER BY id",
    "SELECT items.PRICE, ITEMS.name FROM t ORDER BY id",
    "SELECT items.price AS p FROM t ORDER BY id",
    "SELECT items.price[0], items[0].price FROM t WHERE id = 1",
    "SELECT items['price'] FROM t ORDER BY id",
    "SELECT o.items.price, t.o.items.Name FROM t ORDER BY id",
    "SELECT o.items['price'] FROM t ORDER BY id",
    "SELECT items.d FROM t ORDER BY id",
    "SELECT items.d.x FROM t ORDER BY id",
    "SELECT items.d['x'] FROM t ORDER BY id",
    "SELECT items.tags FROM t ORDER BY id",
    "SELECT items.tags.k FROM t ORDER BY id",
    "SELECT items.m FROM t ORDER BY id",
    "SELECT items.m.z FROM t ORDER BY id",
    "SELECT items.zz FROM t",
    "SELECT o.items.zz FROM t",
    "SELECT items['zz'] FROM t",
    "SELECT items.price.zz FROM t",
    "SELECT nn.a FROM t",
    "SELECT n2.a FROM t",
    "SELECT n2[0].a FROM t ORDER BY id",
    "SELECT ms.k.a FROM t ORDER BY id",
    "SELECT dup.a FROM w",
    "SELECT dup.b FROM w",
    "SELECT array_contains(items.price, 5) FROM t ORDER BY id",
    "SELECT size(items.price), items.price IS NULL FROM t ORDER BY id",
    "SELECT concat_ws(',', items.Name) FROM t ORDER BY id",
    "SELECT id FROM t WHERE array_contains(items.price, 5)",
    "SELECT id FROM t WHERE items.price[0] = 5",
    "SELECT explode(items.price) FROM t ORDER BY id",
    "SELECT id, p FROM t LATERAL VIEW explode(items.price) x AS p ORDER BY id, p",
    "SELECT transform(items.price, x -> x + 1) FROM t ORDER BY id",
    "SELECT transform(array(items), x -> x.price) FROM t ORDER BY id",
    "SELECT items.price, count(*) FROM t WHERE id < 3 GROUP BY items.price ORDER BY count(*), items.price",
    "SELECT count(items.price) FROM t",
    "SELECT a.items.price FROM t a JOIN t b ON a.items.price = b.items.price",
    "SELECT id FROM t ORDER BY items.price, id",
    "SELECT (SELECT max(x.id) FROM t x WHERE x.items.price = t.items.price) FROM t ORDER BY id",
    "SELECT price FROM (SELECT items.price FROM t WHERE id = 1)",
    "SELECT items.price, price[0] FROM t WHERE id = 1",
    "SELECT items.price, items.n, items.n.x FROM v",
    "SELECT v.items.price FROM v",
    "SELECT items.* FROM v",
    # Which outer references need a domain (a column holding a map has none).
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t x WHERE x.items.price = t.items.price) ORDER BY id",
    "SELECT id FROM t WHERE id IN (SELECT x.id FROM t x WHERE x.items.price = t.items.price) ORDER BY id",
    "SELECT id FROM t WHERE EXISTS (SELECT max(x.id) FROM t x WHERE x.items.price = t.items.price) ORDER BY id",
    "SELECT (SELECT max(x.id) FROM t x WHERE x.ms['k'] = t.ms['k']) FROM t ORDER BY id",
    "SELECT (SELECT max(x.id) FROM t x WHERE x.id = t.id AND size(t.items) > 0) FROM t ORDER BY id",
    "SELECT (SELECT max(x.id + size(t.items)) FROM t x WHERE x.id = t.id) FROM t ORDER BY id",
    "SELECT (SELECT size(t.items)) FROM t ORDER BY id",
    "SELECT t.id, s.n FROM t, LATERAL (SELECT size(t.items) AS n) s ORDER BY t.id",
    "SELECT t.id, s.i FROM t, LATERAL (SELECT x.id AS i FROM t x WHERE x.items.price = t.items.price) s ORDER BY t.id",
    (
        "SELECT t.id, s.i FROM t, LATERAL (SELECT max(x.id) AS i FROM t x "
        "WHERE x.items.price = t.items.price) s ORDER BY 1"
    ),
    "SELECT t.id, s.n FROM t, LATERAL (SELECT count(*) AS n FROM explode(t.items)) s ORDER BY t.id",
    "SELECT t.id, s.n FROM t, LATERAL (SELECT size(t.items) + x.id AS n FROM t x WHERE x.id = 1) s ORDER BY t.id",
    "SELECT (SELECT max(x.id) FROM t x WHERE x.items.price = a.items.price) FROM t a ORDER BY id",
    (
        "SELECT (SELECT max(x.id) FROM t x WHERE x.items.price = q.i.price) "
        "FROM (SELECT id, items AS i FROM t) q ORDER BY id"
    ),
]
# The same with `spark.sql.caseSensitive` on.
CASE_SENSITIVE = ["SELECT dup.a, dup.A FROM w", "SELECT items.PRICE FROM t"]
# `df.select(name)` over `t`.
SELECTS = ["items.price", "t.items.price", "items.d.x", "`items`.`price`", "`items.price`", "o.items.price", "items.zz"]
RUNNER = r"""
import json, sys
from pyspark.sql import SparkSession
job = json.loads(sys.stdin.read())
s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")\
    .config("spark.sql.warehouse.dir", "/tmp/wh").config("spark.sql.shuffle.partitions", "1").getOrCreate()
s.sparkContext.setLogLevel("OFF")
def run(case, make):
    try:
        df = make()
        case["schema"] = json.loads(df.schema.json())["fields"]
        case["rows"] = [[None if v is None else str(v) for v in r] for r in df.collect()]
    except Exception as e:
        get = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
        case.pop("schema", None)
        case["error_class"] = get() if get else None
        if case["error_class"] is None:
            case["error"] = type(e).__name__
        else:
            case["sqlstate"] = e.getSqlState()
            case["parameters"] = dict(e.getMessageParameters() or {})
    return case
for q in job["setup"]:
    s.sql(q)
cases = [run({"sql": q}, lambda: s.sql(q)) for q in job["queries"]]
cases += [run({"select": c}, lambda: s.table("t").orderBy("id").select(c)) for c in job["selects"]]
s.conf.set("spark.sql.caseSensitive", "true")
cases += [run({"sql": q, "case_sensitive": True}, lambda: s.sql(q)) for q in job["case_sensitive"]]
print("GOLDEN " + json.dumps({"spark": s.version, "cases": cases}))
"""


def record(version: str) -> None:
    """Run every statement on one Spark version and write its fixture."""
    job = json.dumps({"setup": SETUP, "queries": QUERIES, "selects": SELECTS, "case_sensitive": CASE_SENSITIVE})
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
    out = ROOT / "tests" / "fixtures" / f"spark-{version}" / "array-struct-field.json"
    content = {"spark": version, "setup": SETUP, "cases": golden["cases"]}
    out.write_text(json.dumps(content, indent=1) + "\n")
    print(f"{out.relative_to(ROOT)}: {len(content['cases'])} cases")


if __name__ == "__main__":
    for wanted in sys.argv[1:] or list(IMAGES):
        record(wanted)
