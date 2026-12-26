# SPDX-License-Identifier: Apache-2.0
"""Writes tuple_interop/fixture.json from a real Spark: Tuple sketches (estimation mode), their set operations, and
the bytes of empty sketches and empty differences (Tuple and Theta).

Run in the apache/spark container: spark-submit gen.py <out.json> [<krishiv.json>]
`krishiv.json` (optional, from the Krishiv test's dump) maps `<type>_<a|b>` -> hex of Krishiv's compact sketch; Spark
then reads each one, alone and with its own sketch of the other side, under "krishiv_read_by_spark".
"""

import json
import sys

from pyspark.sql import SparkSession

LG_NOM = 8
# Side a and side b share half of their keys.
SIDES = {"a": (0, 20_000), "b": (10_000, 30_000)}
SRC = {
    "integer": ("id * 100000 + 7", "CAST(id % 10 AS INT)"),
    "double": ("CONCAT('key-', CAST(id AS STRING))", "(id % 10) * 0.5D"),
}
OPS = ["union", "intersection", "difference"]

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)


def one(sql):
    return spark.sql(f"SELECT {sql} AS x").first()["x"]


def answers(ty, s):
    """Spark's estimate and total summary of a sketch, as Spark prints them."""
    return {
        "estimate": one(f"CAST(tuple_sketch_estimate_{ty}({s}) AS STRING)"),
        "summary": one(f"CAST(tuple_sketch_summary_{ty}({s}, 'sum') AS STRING)"),
    }


def op(name, ty, a, b):
    args = {
        "union": f", {LG_NOM}, 'sum'",
        "intersection": ", 'sum'",
        "difference": "",
    }[name]
    return answers(ty, f"tuple_{name}_{ty}({a}, {b}{args})")


out = {"spark_version": spark.version, "lg_nom": LG_NOM, "sketches": {}, "empty": {}}
for ty, (key, summary) in SRC.items():
    hexes = {}
    for side, (lo, hi) in SIDES.items():
        h = one(
            f"(SELECT hex(tuple_sketch_agg_{ty}({key}, {summary}, {LG_NOM}, 'sum')) FROM range({lo}, {hi}, 1, 1))"
        )
        hexes[side] = f"unhex('{h}')"
        out["sketches"][f"{ty}_{side}"] = {
            "type": ty,
            "key": key,
            "summary_expr": summary,
            "from": lo,
            "to": hi,
            "hex": h,
            **answers(ty, hexes[side]),
        }
    out["sketches"][f"{ty}_a"]["with_b"] = {
        o: op(o, ty, hexes["a"], hexes["b"]) for o in OPS
    }
    few = f"(SELECT tuple_sketch_agg_{ty}({key}, {summary}, {LG_NOM}, 'sum') FROM range(0, 10, 1, 1))"
    none = f"(SELECT tuple_sketch_agg_{ty}({key}, {summary}, {LG_NOM}, 'sum') FROM range(0, 0, 1, 1))"
    a = hexes["a"]
    out["empty"][f"tuple_{ty}"] = {
        "no_rows": one(f"hex({none})"),
        "exact_minus_itself": one(f"hex(tuple_difference_{ty}({few}, {few}))"),
        "empty_minus_exact": one(f"hex(tuple_difference_{ty}({none}, {few}))"),
        "estimation_minus_itself": one(f"hex(tuple_difference_{ty}({a}, {a}))"),
    }
few, none, a = (
    f"(SELECT theta_sketch_agg(id, {LG_NOM}) FROM range(0, {n}, 1, 1))"
    for n in (10, 0, 20_000)
)
out["empty"]["theta"] = {
    "no_rows": one(f"hex({none})"),
    "exact_minus_itself": one(f"hex(theta_difference({few}, {few}))"),
    "empty_minus_exact": one(f"hex(theta_difference({none}, {few}))"),
    "estimation_minus_itself": one(f"hex(theta_difference({a}, {a}))"),
}
if len(sys.argv) > 2:
    with open(sys.argv[2]) as fh:
        kr = json.load(fh)
    res = {}
    for name, h in kr.items():
        ty, side = name.rsplit("_", 1)
        res[name] = answers(ty, f"unhex('{h}')")
        if side == "a":
            other = f"unhex('{out['sketches'][ty + '_b']['hex']}')"
            res[name]["with_spark_b"] = {
                o: op(o, ty, f"unhex('{h}')", other) for o in OPS
            }
    out = {"spark_version": spark.version, "krishiv_read_by_spark": res}
with open(sys.argv[1], "w") as fh:
    json.dump(out, fh, indent=1)
    fh.write("\n")
